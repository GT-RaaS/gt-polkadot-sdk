// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Transaction-aware authoring within fixed Aura slots.

use std::{
	sync::Arc,
	time::{Duration, Instant},
};

use futures::{future::Either, Stream, StreamExt};
use futures_timer::Delay;
use sc_client_api::BlockchainEvents;
use sc_consensus_slots::{
	time_until_next_slot, InherentDataProviderExt, SimpleSlotWorker, SlotInfo,
};
use sc_transaction_pool_api::TransactionPool;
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
	/// Fixed Aura slot duration and maximum continuous idle time before an empty proposal.
	pub slot_duration: Duration,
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
		slot_duration: Duration,
	) -> Self {
		Self {
			client,
			select_chain,
			worker,
			sync_oracle,
			transaction_pool,
			create_inherent_data_providers,
			slot_duration,
			_marker: Default::default(),
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AuthoringTrigger {
	ReadyTransaction,
	IdleTimeout,
}

async fn wait_for_ready_transaction_or_deadline<Ready, Notifications>(
	mut has_ready_tx: Ready,
	notifications: &mut Notifications,
	deadline: Instant,
) -> AuthoringTrigger
where
	Ready: FnMut() -> bool,
	Notifications: Stream + Unpin,
{
	loop {
		if has_ready_tx() {
			return AuthoringTrigger::ReadyTransaction;
		}

		let remaining = deadline.saturating_duration_since(Instant::now());
		if remaining.is_zero() {
			return AuthoringTrigger::IdleTimeout;
		}

		match futures::future::select(Delay::new(remaining), notifications.next()).await {
			Either::Left(_) => {
				return if has_ready_tx() {
					AuthoringTrigger::ReadyTransaction
				} else {
					AuthoringTrigger::IdleTimeout
				}
			},
			Either::Right((Some(_), _)) => {},
			Either::Right((None, delay)) => {
				delay.await;
				return if has_ready_tx() {
					AuthoringTrigger::ReadyTransaction
				} else {
					AuthoringTrigger::IdleTimeout
				};
			},
		}
	}
}

async fn wait_for_next_slot(slot_duration: Duration) {
	Delay::new(time_until_next_slot(slot_duration)).await;
}

/// Start a transaction-aware Aura worker.
///
/// A ready transaction triggers the worker immediately. If the pool stays empty for one complete
/// `slot_duration`, the worker attempts an empty block to keep the chain moving. Aura slots remain
/// fixed wall-clock authority windows and may be reused by several sequential blocks. Failed
/// attempts retry at the next Aura boundary, while a locally imported proposal pauses the
/// scheduler until that height is finalized, preserving SDF's single-unfinalized-height invariant.
pub async fn start_adaptive_slot_worker<Block, Client, Select, Worker, Oracle, Pool, CIDP>(
	AdaptiveSlotParams {
		client,
		select_chain,
		mut worker,
		sync_oracle,
		transaction_pool,
		create_inherent_data_providers,
		slot_duration,
		_marker: _,
	}: AdaptiveSlotParams<Block, Client, Select, Worker, Oracle, Pool, CIDP>,
) where
	Block: BlockT,
	Client: BlockchainEvents<Block> + HeaderBackend<Block> + Send + Sync + 'static,
	Select: SelectChain<Block> + Send,
	Worker: SimpleSlotWorker<Block> + Send + Sync,
	Oracle: SyncOracle + Send,
	Pool: TransactionPool<Block = Block>,
	CIDP: CreateInherentDataProviders<Block, ()> + Send + Sync + 'static,
	CIDP::InherentDataProviders: InherentDataProviderExt + Send + 'static,
{
	if slot_duration.is_zero() {
		log::error!(target: LOG_TARGET, "slot duration must be non-zero");
		return;
	}

	let mut tx_notifications = transaction_pool.import_notification_stream();
	let mut finality_notifications = client.finality_notification_stream();
	let mut idle_deadline = Instant::now() + slot_duration;

	loop {
		let trigger = wait_for_ready_transaction_or_deadline(
			|| transaction_pool.ready().next().is_some(),
			&mut tx_notifications,
			idle_deadline,
		)
		.await;
		log::trace!(target: LOG_TARGET, "Authoring triggered by {trigger:?}");

		if sync_oracle.is_major_syncing() {
			log::debug!(target: LOG_TARGET, "Skipping authoring during major sync");
			wait_for_next_slot(slot_duration).await;
			continue;
		}

		let chain_head = match select_chain.best_chain().await {
			Ok(header) => header,
			Err(error) => {
				log::warn!(target: LOG_TARGET, "Unable to select an authoring parent: {error}");
				wait_for_next_slot(slot_duration).await;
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
				wait_for_next_slot(slot_duration).await;
				continue;
			},
		};
		let slot = inherent_data_providers.slot();
		let slot_info =
			SlotInfo::new(slot, Box::new(inherent_data_providers), slot_duration, chain_head, None);

		let Some(block) = worker.on_slot(slot_info).await else {
			wait_for_next_slot(slot_duration).await;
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
				wait_for_next_slot(slot_duration).await;
				continue;
			},
			Err(error) => {
				log::warn!(
					target: LOG_TARGET,
					"Unable to check authored block {block_hash:?}: {error}",
				);
				wait_for_next_slot(slot_duration).await;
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
		idle_deadline = Instant::now() + slot_duration;
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use futures::channel::mpsc;
	use std::{
		sync::{
			atomic::{AtomicBool, Ordering},
			Arc,
		},
		task::Poll,
	};

	#[test]
	fn ready_transaction_triggers_immediately() {
		let (_sender, mut notifications) = mpsc::unbounded::<()>();
		let trigger = futures::executor::block_on(wait_for_ready_transaction_or_deadline(
			|| true,
			&mut notifications,
			Instant::now() + Duration::from_secs(60),
		));

		assert_eq!(trigger, AuthoringTrigger::ReadyTransaction);
	}

	#[test]
	fn notification_rechecks_transaction_readiness() {
		futures::executor::block_on(async {
			let ready = Arc::new(AtomicBool::new(false));
			let ready_for_wait = ready.clone();
			let (sender, mut notifications) = mpsc::unbounded::<()>();
			let wait = wait_for_ready_transaction_or_deadline(
				move || ready_for_wait.load(Ordering::Relaxed),
				&mut notifications,
				Instant::now() + Duration::from_secs(60),
			);
			futures::pin_mut!(wait);

			assert_eq!(futures::poll!(&mut wait), Poll::Pending);
			sender.unbounded_send(()).expect("notification receiver is alive");
			assert_eq!(futures::poll!(&mut wait), Poll::Pending);

			ready.store(true, Ordering::Relaxed);
			sender.unbounded_send(()).expect("notification receiver is alive");
			assert_eq!(futures::poll!(&mut wait), Poll::Ready(AuthoringTrigger::ReadyTransaction),);
		});
	}

	#[test]
	fn expired_deadline_triggers_empty_authoring() {
		let (_sender, mut notifications) = mpsc::unbounded::<()>();
		let trigger = futures::executor::block_on(wait_for_ready_transaction_or_deadline(
			|| false,
			&mut notifications,
			Instant::now(),
		));

		assert_eq!(trigger, AuthoringTrigger::IdleTimeout);
	}
}
