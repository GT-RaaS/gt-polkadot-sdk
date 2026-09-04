// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Transaction-aware, block-number-based SDF authoring scheduler.

use std::{marker::PhantomData, ops::Add, sync::Arc, time::Duration};

use futures::{FutureExt, Stream, StreamExt};
use futures_timer::Delay;
use sc_client_api::BlockchainEvents;
use sc_transaction_pool_api::TransactionPool;
use sp_blockchain::HeaderBackend;
use sp_consensus::{Error as ConsensusError, SelectChain, SyncOracle};
use sp_runtime::traits::{Block as BlockT, Header as HeaderT, NumberFor, One};

use crate::digests::ProposalKind;

const LOG_TARGET: &str = "sdf::block-worker";

/// Information supplied to a worker for one proposal attempt.
pub struct BlockInfo<Block: BlockT> {
	/// Current finalized authoring parent.
	pub parent: Block::Header,
	/// Number of the direct child being proposed.
	pub block_number: NumberFor<Block>,
	/// Whether this attempt builds the signed primary or deterministic backup proposal.
	pub kind: ProposalKind,
	/// Maximum time the proposal may take.
	pub max_duration: Duration,
	/// Optional maximum encoded block size for a primary proposal.
	pub block_size_limit: Option<usize>,
}

/// Result of the local proposal attempt allowed for a finalized parent.
pub enum WorkerOutcome<Block: BlockT> {
	/// A proposal was successfully imported locally.
	Imported(Block),
	/// A finality, synchronization, or proposal gate prevented the proposal.
	Blocked,
	/// Proposal construction, signing, or import failed.
	Failed,
}

/// Performs one complete SDF proposal attempt for a block number.
///
/// The scheduler owns transaction and timeout policy. The concrete worker owns authority lookup,
/// proposal construction, sealing, proposal rechecks and import.
#[async_trait::async_trait]
pub trait Worker<Block: BlockT>: Send {
	/// Return the proposal kind this node may build for `block_number`.
	///
	/// The block-number leader returns [`ProposalKind::Primary`], another authority returns
	/// [`ProposalKind::Backup`], and a node without a current authority key returns `None`.
	fn local_proposal_kind(
		&self,
		parent: &Block::Header,
		block_number: NumberFor<Block>,
	) -> Result<Option<ProposalKind>, ConsensusError>;

	/// Attempt to author and import one proposal for `block_number`.
	async fn on_block(&mut self, info: BlockInfo<Block>) -> WorkerOutcome<Block>;

	/// Return whether a proposal of `kind` is already known for the finalized parent.
	fn has_proposal_kind(
		&self,
		parent_hash: Block::Hash,
		kind: ProposalKind,
	) -> Result<bool, ConsensusError>;
}

/// Parameters for [`start_block_worker`].
pub struct BlockWorkerParams<Block: BlockT, Client, Select, W, Oracle, Pool> {
	/// Client used to observe imports and finality.
	pub client: Arc<Client>,
	/// Select chain used to obtain the finalized authoring parent.
	pub select_chain: Select,
	/// Concrete SDF authoring worker.
	pub worker: W,
	/// Sync oracle used to suspend local proposals during major sync.
	pub sync_oracle: Oracle,
	/// Transaction pool used as the primary leader's early proposal trigger.
	pub transaction_pool: Arc<Pool>,
	/// How long a primary leader waits before proposing without ready transactions.
	pub empty_block_delay: Duration,
	/// How long a non-leader authority waits before proposing the deterministic backup.
	pub backup_delay: Duration,
	/// Maximum duration of proposal construction.
	pub proposal_timeout: Duration,
	/// Optional maximum encoded size for authored primary blocks.
	pub block_size_limit: Option<usize>,
	/// Block type marker.
	pub _marker: PhantomData<Block>,
}

impl<Block: BlockT, Client, Select, W, Oracle, Pool>
	BlockWorkerParams<Block, Client, Select, W, Oracle, Pool>
{
	/// Construct block worker parameters without a block size limit.
	pub fn new(
		client: Arc<Client>,
		select_chain: Select,
		worker: W,
		sync_oracle: Oracle,
		transaction_pool: Arc<Pool>,
		empty_block_delay: Duration,
		backup_delay: Duration,
		proposal_timeout: Duration,
	) -> Self {
		Self {
			client,
			select_chain,
			worker,
			sync_oracle,
			transaction_pool,
			empty_block_delay,
			backup_delay,
			proposal_timeout,
			block_size_limit: None,
			_marker: PhantomData,
		}
	}

	/// Set the maximum encoded size for authored primary blocks.
	pub fn with_block_size_limit(mut self, block_size_limit: Option<usize>) -> Self {
		self.block_size_limit = block_size_limit;
		self
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WakeReason {
	Transaction,
	BlockImport,
	Finality,
	Deadline,
	StreamClosed(&'static str),
}

async fn wait_for_wakeup<TxNotifications, ImportNotifications, FinalityNotifications>(
	tx_notifications: &mut TxNotifications,
	import_notifications: &mut ImportNotifications,
	finality_notifications: &mut FinalityNotifications,
	deadline: std::time::Instant,
	wake_for_transactions: bool,
) -> WakeReason
where
	TxNotifications: Stream + Unpin,
	ImportNotifications: Stream + Unpin,
	FinalityNotifications: Stream + Unpin,
{
	let delay = Delay::new(deadline.saturating_duration_since(std::time::Instant::now())).fuse();
	let transaction = async {
		if wake_for_transactions {
			tx_notifications.next().await
		} else {
			futures::future::pending::<Option<TxNotifications::Item>>().await
		}
	}
	.fuse();
	let block_import = import_notifications.next().fuse();
	let finality = finality_notifications.next().fuse();
	futures::pin_mut!(delay, transaction, block_import, finality);

	futures::select_biased! {
		notification = finality => if notification.is_some() {
			WakeReason::Finality
		} else {
			WakeReason::StreamClosed("finality")
		},
		notification = block_import => if notification.is_some() {
			WakeReason::BlockImport
		} else {
			WakeReason::StreamClosed("block import")
		},
		notification = transaction => if notification.is_some() {
			WakeReason::Transaction
		} else {
			WakeReason::StreamClosed("transaction import")
		},
		_ = delay => WakeReason::Deadline,
	}
}

/// Start the transaction-aware SDF block scheduler.
///
/// For every finalized parent, exactly its direct-child block number is scheduled. The selected
/// primary leader proposes immediately when a transaction is ready, or after `empty_block_delay`.
/// A different authority ignores transaction notifications and waits until `backup_delay` before
/// constructing the deterministic backup. A known primary stops all local authoring, while a known
/// backup stops only other backup attempts and never suppresses the primary leader.
pub async fn start_block_worker<Block, Client, Select, W, Oracle, Pool>(
	BlockWorkerParams {
		client,
		select_chain,
		mut worker,
		sync_oracle,
		transaction_pool,
		empty_block_delay,
		backup_delay,
		proposal_timeout,
		block_size_limit,
		_marker: _,
	}: BlockWorkerParams<Block, Client, Select, W, Oracle, Pool>,
) where
	Block: BlockT,
	Client: BlockchainEvents<Block> + HeaderBackend<Block> + Send + Sync + 'static,
	Select: SelectChain<Block> + Send,
	W: Worker<Block>,
	Oracle: SyncOracle + Send,
	Pool: TransactionPool<Block = Block>,
	NumberFor<Block>: Add<Output = NumberFor<Block>> + One,
{
	if empty_block_delay.is_zero() || backup_delay.is_zero() || proposal_timeout.is_zero() {
		log::error!(
			target: LOG_TARGET,
			"empty-block delay, backup delay and proposal timeout must all be non-zero",
		);
		return;
	}
	let Some(primary_deadline) = empty_block_delay.checked_add(proposal_timeout) else {
		log::error!(target: LOG_TARGET, "primary timing exceeds the supported clock range");
		return;
	};
	if backup_delay <= primary_deadline {
		log::error!(
			target: LOG_TARGET,
			"backup delay must be greater than empty-block delay plus proposal timeout",
		);
		return;
	}

	let mut tx_notifications = transaction_pool.import_notification_stream();
	let mut import_notifications = client.import_notification_stream();
	let mut finality_notifications = client.finality_notification_stream();

	'parent: loop {
		let parent = match select_chain.best_chain().await {
			Ok(header) => header,
			Err(error) => {
				log::warn!(target: LOG_TARGET, "Unable to select the finalized parent: {error}");
				Delay::new(empty_block_delay).await;
				continue;
			},
		};
		let parent_hash = parent.hash();
		let parent_number = *parent.number();
		let block_number = parent_number + One::one();
		let chain_info = client.info();
		if chain_info.finalized_hash != parent_hash || chain_info.finalized_number != parent_number
		{
			log::debug!(
				target: LOG_TARGET,
				"Selected parent {parent_hash:?} at #{parent_number:?} is no longer finalized",
			);
			continue;
		}

		let kind = match worker.local_proposal_kind(&parent, block_number) {
			Ok(Some(kind)) => kind,
			Ok(None) => {
				log::trace!(
					target: LOG_TARGET,
					"No local authority key for block #{block_number:?}; waiting for finality",
				);
				match finality_notifications.next().await {
					Some(_) => continue,
					None => {
						log::error!(target: LOG_TARGET, "Finality notification stream closed");
						return;
					},
				}
			},
			Err(error) => {
				log::warn!(
					target: LOG_TARGET,
					"Unable to determine the local role for block #{block_number:?}: {error}",
				);
				Delay::new(empty_block_delay).await;
				continue;
			},
		};

		let delay = match kind {
			ProposalKind::Primary => empty_block_delay,
			ProposalKind::Backup => backup_delay,
		};
		let Some(trigger_deadline) = std::time::Instant::now().checked_add(delay) else {
			log::error!(target: LOG_TARGET, "proposal delay exceeds the supported clock range");
			return;
		};
		log::debug!(
			target: LOG_TARGET,
			"Scheduling {kind:?} proposal for block #{block_number:?} on {parent_hash:?}",
		);

		loop {
			if client.info().finalized_hash != parent_hash {
				continue 'parent;
			}

			let primary_known = match worker.has_proposal_kind(parent_hash, ProposalKind::Primary) {
				Ok(known) => known,
				Err(error) => {
					log::warn!(target: LOG_TARGET, "Unable to inspect primary proposals: {error}");
					Delay::new(empty_block_delay).await;
					continue 'parent;
				},
			};
			let backup_known = if kind == ProposalKind::Backup && !primary_known {
				match worker.has_proposal_kind(parent_hash, ProposalKind::Backup) {
					Ok(known) => known,
					Err(error) => {
						log::warn!(target: LOG_TARGET, "Unable to inspect backup proposals: {error}");
						Delay::new(empty_block_delay).await;
						continue 'parent;
					},
				}
			} else {
				false
			};
			if primary_known || backup_known {
				log::trace!(
					target: LOG_TARGET,
					"Proposal already known for block #{block_number:?}; waiting for finality",
				);
				match finality_notifications.next().await {
					Some(_) => continue 'parent,
					None => {
						log::error!(target: LOG_TARGET, "Finality notification stream closed");
						return;
					},
				}
			}

			let has_ready_transaction =
				kind == ProposalKind::Primary && transaction_pool.ready().next().is_some();
			if has_ready_transaction || std::time::Instant::now() >= trigger_deadline {
				let trigger = if has_ready_transaction {
					"ready transaction"
				} else if kind == ProposalKind::Primary {
					"empty-block delay"
				} else {
					"backup delay"
				};
				log::trace!(
					target: LOG_TARGET,
					"{kind:?} block #{block_number:?} triggered by {trigger}",
				);

				if sync_oracle.is_major_syncing() {
					log::debug!(target: LOG_TARGET, "Skipping block #{block_number:?} during major sync");
					Delay::new(proposal_timeout).await;
					continue 'parent;
				}

				let outcome = worker
					.on_block(BlockInfo {
						parent: parent.clone(),
						block_number,
						kind,
						max_duration: proposal_timeout,
						block_size_limit,
					})
					.await;
				match outcome {
					WorkerOutcome::Imported(block) => log::info!(
						target: LOG_TARGET,
						"Imported {kind:?} proposal {:?} at #{:?}",
						block.header().hash(),
						block.header().number(),
					),
					WorkerOutcome::Blocked => {
						log::debug!(
							target: LOG_TARGET,
							"{kind:?} proposal for block #{block_number:?} was blocked",
						);
						Delay::new(proposal_timeout).await;
						continue 'parent;
					},
					WorkerOutcome::Failed => log::warn!(
						target: LOG_TARGET,
						"{kind:?} proposal for block #{block_number:?} failed",
					),
				}

				// A block number has no retry round. Retrying a primary could create a second signed
				// proposal, while all authorities derive the same backup. Wait for network progress.
				match finality_notifications.next().await {
					Some(_) => continue 'parent,
					None => {
						log::error!(target: LOG_TARGET, "Finality notification stream closed");
						return;
					},
				}
			}

			match wait_for_wakeup(
				&mut tx_notifications,
				&mut import_notifications,
				&mut finality_notifications,
				trigger_deadline,
				kind == ProposalKind::Primary,
			)
			.await
			{
				WakeReason::Finality => continue 'parent,
				WakeReason::Transaction | WakeReason::BlockImport | WakeReason::Deadline => {},
				WakeReason::StreamClosed(stream) => {
					log::error!(target: LOG_TARGET, "{stream} notification stream closed");
					return;
				},
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use futures::channel::mpsc;

	#[test]
	fn transaction_notification_wakes_primary_before_deadline() {
		futures::executor::block_on(async {
			let (tx_sender, mut tx) = mpsc::unbounded::<()>();
			let (_import_sender, mut imports) = mpsc::unbounded::<()>();
			let (_finality_sender, mut finality) = mpsc::unbounded::<()>();
			tx_sender.unbounded_send(()).expect("receiver remains alive");

			assert_eq!(
				wait_for_wakeup(
					&mut tx,
					&mut imports,
					&mut finality,
					std::time::Instant::now() + Duration::from_secs(60),
					true,
				)
				.await,
				WakeReason::Transaction,
			);
		});
	}

	#[test]
	fn backup_ignores_transaction_notification() {
		futures::executor::block_on(async {
			let (tx_sender, mut tx) = mpsc::unbounded::<()>();
			let (_import_sender, mut imports) = mpsc::unbounded::<()>();
			let (_finality_sender, mut finality) = mpsc::unbounded::<()>();
			tx_sender.unbounded_send(()).expect("receiver remains alive");

			assert_eq!(
				wait_for_wakeup(
					&mut tx,
					&mut imports,
					&mut finality,
					std::time::Instant::now(),
					false,
				)
				.await,
				WakeReason::Deadline,
			);
		});
	}
}
