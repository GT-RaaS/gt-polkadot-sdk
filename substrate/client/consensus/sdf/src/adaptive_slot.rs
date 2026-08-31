// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Transaction-aware Aura slot scheduling.

use std::{
	sync::Arc,
	time::{Duration, Instant},
};

use futures::{future::Either, StreamExt};
use futures_timer::Delay;
use sc_client_api::BlockchainEvents;
use sc_consensus_slots::{InherentDataProviderExt, SlotInfo, SlotWorker};
use sc_transaction_pool_api::{ImportNotificationStream, TransactionPool};
use sp_blockchain::HeaderBackend;
use sp_consensus::{SelectChain, SyncOracle};
use sp_inherents::CreateInherentDataProviders;
use sp_runtime::traits::{Block as BlockT, Header as HeaderT};

const LOG_TARGET: &str = "sdf::adaptive-slot";

/// Parameters for [`start_adaptive_slot_worker`].
pub struct AdaptiveSlotParams<Block: BlockT, Client, Select, Worker, Oracle, Pool, CIDP> {
	/// Client used to observe imported and finalized blocks.
	pub client: Arc<Client>,
	/// Select chain used to obtain the finalized authoring parent.
	pub select_chain: Select,
	/// Worker that performs one complete Aura authoring attempt.
	pub worker: Worker,
	/// Sync oracle used to suspend authoring during major sync.
	pub sync_oracle: Oracle,
	/// Transaction pool used as the early authoring trigger.
	pub transaction_pool: Arc<Pool>,
	/// Creates the normal Aura and timestamp inherent data providers.
	pub create_inherent_data_providers: CIDP,
	/// Empty-pool delay and failed-attempt backoff.
	pub minimum_slot_duration: Duration,
	/// This is a timeout budget, not a delay: a completed proposal returns immediately.
	pub authoring_duration: Duration,
	/// Block type marker.
	pub _marker: std::marker::PhantomData<Block>,
}

impl<Block: BlockT, Client, Select, Worker, Oracle, Pool, CIDP>
	AdaptiveSlotParams<Block, Client, Select, Worker, Oracle, Pool, CIDP>
{
	/// Construct adaptive slot parameters.
	pub fn new(
		client: Arc<Client>,
		select_chain: Select,
		worker: Worker,
		sync_oracle: Oracle,
		transaction_pool: Arc<Pool>,
		create_inherent_data_providers: CIDP,
		minimum_slot_duration: Duration,
		authoring_duration: Duration,
	) -> Self {
		Self {
			client,
			select_chain,
			worker,
			sync_oracle,
			transaction_pool,
			create_inherent_data_providers,
			minimum_slot_duration,
			authoring_duration,
			_marker: Default::default(),
		}
	}
}

async fn wait_until(deadline: Instant) {
	let remaining = deadline.saturating_duration_since(Instant::now());
	if !remaining.is_zero() {
		Delay::new(remaining).await;
	}
}

async fn wait_for_ready_transaction_or_deadline<Pool>(
	pool: &Pool,
	notifications: &mut ImportNotificationStream<Pool::Hash>,
	deadline: Instant,
) where
	Pool: TransactionPool,
{
	loop {
		if pool.ready().next().is_some() {
			return;
		}

		let remaining = deadline.saturating_duration_since(Instant::now());
		if remaining.is_zero() {
			return;
		}

		match futures::future::select(Delay::new(remaining), notifications.next()).await {
			Either::Left(_) => return,
			Either::Right((Some(_), _)) => {},
			Either::Right((None, delay)) => {
				delay.await;
				return;
			},
		}
	}
}

/// Start a transaction-aware Aura worker.
///
/// A ready transaction triggers the worker immediately. When the pool is empty, authoring starts
/// after `minimum_slot_duration`, allowing an empty block to keep the chain moving. The Aura slot
/// itself still comes from the normal timestamp-based inherent provider and may therefore be
/// reused by several sequential blocks. A locally imported proposal pauses the scheduler until
/// that height is finalized, preserving SDF's single-unfinalized-height invariant.
pub async fn start_adaptive_slot_worker<Block, Client, Select, Worker, Oracle, Pool, CIDP>(
	AdaptiveSlotParams {
		client,
		select_chain,
		mut worker,
		sync_oracle,
		transaction_pool,
		create_inherent_data_providers,
		minimum_slot_duration,
		authoring_duration,
		_marker: _,
	}: AdaptiveSlotParams<Block, Client, Select, Worker, Oracle, Pool, CIDP>,
) where
	Block: BlockT,
	Client: BlockchainEvents<Block> + HeaderBackend<Block> + Send + Sync + 'static,
	Select: SelectChain<Block> + Send,
	Worker: SlotWorker<Block> + Send,
	Oracle: SyncOracle + Send,
	Pool: TransactionPool<Block = Block>,
	CIDP: CreateInherentDataProviders<Block, ()> + Send + Sync + 'static,
	CIDP::InherentDataProviders: InherentDataProviderExt + Send + 'static,
{
	if minimum_slot_duration.is_zero() || authoring_duration.is_zero() {
		log::error!(
			target: LOG_TARGET,
			"minimum slot duration and authoring duration must both be non-zero",
		);
		return;
	}

	let mut transaction_notifications = transaction_pool.import_notification_stream();
	let mut finality_notifications = client.finality_notification_stream();

	loop {
		let retry_deadline = Instant::now() + minimum_slot_duration;
		wait_for_ready_transaction_or_deadline(
			transaction_pool.as_ref(),
			&mut transaction_notifications,
			retry_deadline,
		)
		.await;

		if sync_oracle.is_major_syncing() {
			log::debug!(target: LOG_TARGET, "Skipping authoring during major sync");
			wait_until(retry_deadline).await;
			continue;
		}

		let chain_head = match select_chain.best_chain().await {
			Ok(header) => header,
			Err(error) => {
				log::warn!(target: LOG_TARGET, "Unable to select an authoring parent: {error}");
				wait_until(retry_deadline).await;
				continue;
			},
		};
		let inherent_data_providers = match create_inherent_data_providers
			.create_inherent_data_providers(chain_head.hash(), ())
			.await
		{
			Ok(providers) => providers,
			Err(error) => {
				log::warn!(target: LOG_TARGET, "Unable to create inherent data providers: {error}");
				wait_until(retry_deadline).await;
				continue;
			},
		};
		let slot = inherent_data_providers.slot();
		let slot_info = SlotInfo {
			slot,
			ends_at: Instant::now() + authoring_duration,
			create_inherent_data: Box::new(inherent_data_providers),
			duration: authoring_duration,
			chain_head,
			block_size_limit: None,
			storage_proof_recorder: None,
		};

		let Some(block) = worker.on_slot(slot_info).await else {
			wait_until(retry_deadline).await;
			continue;
		};

		let block_hash = block.header().hash();
		let block_number = *block.header().number();
		match client.header(block_hash) {
			Ok(Some(_)) => {},
			Ok(None) => {
				log::warn!(
					target: LOG_TARGET,
					"Authored block {block_hash:?} was not imported; backing off",
				);
				wait_until(retry_deadline).await;
				continue;
			},
			Err(error) => {
				log::warn!(
					target: LOG_TARGET,
					"Unable to check authored block {block_hash:?}: {error}",
				);
				wait_until(retry_deadline).await;
				continue;
			},
		}

		loop {
			if client.info().finalized_number >= block_number {
				break;
			}
			if finality_notifications.next().await.is_none() {
				log::error!(target: LOG_TARGET, "Finality notification stream closed");
				return;
			}
		}
	}
}
