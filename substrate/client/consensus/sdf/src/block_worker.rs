// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Transaction-aware, block-number-based SDF authoring scheduler.

use std::{
	marker::PhantomData,
	ops::Add,
	sync::Arc,
	time::{Duration, Instant},
};

use futures::{FutureExt, Stream, StreamExt};
use futures_timer::Delay;
use parking_lot::Mutex;
use sc_client_api::BlockchainEvents;
use sc_transaction_pool_api::TransactionPool;
use sp_blockchain::HeaderBackend;
use sp_consensus::{Error as ConsensusError, SyncOracle};
use sp_runtime::traits::{Block as BlockT, Header as HeaderT, NumberFor, One};

use crate::digests::ProposalKind;

const LOG_TARGET: &str = "sdf::block-worker";

/// A process-local clock anchored when the current finalized authoring parent is first observed.
///
/// SDF authoring and GRANDPA's backup-target policy share this clock so their deadlines are
/// measured from the same event. Observing the same parent again is idempotent and does not move
/// its deadline. The clock is intentionally not persisted because [`Instant`] is process-local.
#[derive(Clone)]
pub struct SharedFinalizedParentClock<Hash> {
	inner: Arc<Mutex<(Hash, Instant)>>,
}

impl<Hash> SharedFinalizedParentClock<Hash> {
	/// Create a clock initialized with the finalized parent observed at the current instant.
	pub fn new(parent_hash: Hash) -> Self {
		Self { inner: Arc::new(Mutex::new((parent_hash, Instant::now()))) }
	}

	/// Record a finalized parent and return the instant at which it was first observed.
	///
	/// Re-observing the current parent returns its existing instant. A different parent replaces
	/// the observation and starts a new scheduling timeline.
	pub fn observe(&self, parent_hash: Hash) -> Instant
	where
		Hash: PartialEq,
	{
		let mut observation = self.inner.lock();
		if observation.0 == parent_hash {
			return observation.1;
		}

		let observed_at = Instant::now();
		*observation = (parent_hash, observed_at);
		observed_at
	}

	/// Return when `parent_hash` was observed, if it is the current finalized parent.
	pub fn observed_at(&self, parent_hash: &Hash) -> Option<Instant>
	where
		Hash: PartialEq,
	{
		let observation = self.inner.lock();
		(observation.0 == *parent_hash).then_some(observation.1)
	}

	/// Return the time remaining until `delay` after `parent_hash` was first observed.
	///
	/// An elapsed deadline returns [`Duration::ZERO`]. `None` means the clock currently tracks a
	/// different finalized parent or the deadline exceeds the supported clock range.
	pub fn remaining_until(&self, parent_hash: &Hash, delay: Duration) -> Option<Duration>
	where
		Hash: PartialEq,
	{
		self.observed_at(parent_hash)?
			.checked_add(delay)
			.map(|deadline| deadline.saturating_duration_since(Instant::now()))
	}
}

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
	/// Return the current finalized authoring parent.
	fn best_chain(&self) -> Result<Block::Header, ConsensusError>;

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

	/// Return whether an already imported proposal blocks a local proposal of `kind`.
	///
	/// A primary blocks either local kind. A backup blocks only another backup, so that the primary
	/// leader can still replace it.
	fn has_blocking_proposal(
		&self,
		parent_hash: Block::Hash,
		kind: ProposalKind,
	) -> Result<bool, ConsensusError>;
}

/// Parameters for [`start_block_worker`].
pub struct BlockWorkerParams<Block: BlockT, Client, W, Oracle, Pool> {
	/// Client used to inspect chain state and observe finality.
	pub client: Arc<Client>,
	/// Concrete SDF authoring worker.
	pub worker: W,
	/// Sync oracle used to suspend local proposals during major sync.
	pub sync_oracle: Oracle,
	/// Transaction pool used as the primary leader's early proposal trigger.
	pub transaction_pool: Arc<Pool>,
	/// Shared origin for authoring and backup-finality deadlines.
	pub finalized_parent_clock: SharedFinalizedParentClock<Block::Hash>,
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

impl<Block: BlockT, Client, W, Oracle, Pool> BlockWorkerParams<Block, Client, W, Oracle, Pool> {
	/// Construct block worker parameters without a block size limit.
	pub fn new(
		client: Arc<Client>,
		worker: W,
		sync_oracle: Oracle,
		transaction_pool: Arc<Pool>,
		finalized_parent_clock: SharedFinalizedParentClock<Block::Hash>,
		empty_block_delay: Duration,
		backup_delay: Duration,
		proposal_timeout: Duration,
	) -> Self {
		Self {
			client,
			worker,
			sync_oracle,
			transaction_pool,
			finalized_parent_clock,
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
	Finality,
	Deadline,
	StreamClosed(&'static str),
}

/// Wait until some state that may change the current authoring decision is updated.
///
/// Transaction notifications are only a wake-up hint for primary authors. The caller rechecks the
/// ready set after waking, so notifications for transactions that are not ready are harmless.
async fn wait_for_wakeup<TxNotifications, FinalityNotifications>(
	tx_notifications: &mut TxNotifications,
	finality_notifications: &mut FinalityNotifications,
	deadline: std::time::Instant,
	wake_for_transactions: bool,
) -> WakeReason
where
	TxNotifications: Stream + Unpin,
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
	let finality = finality_notifications.next().fuse();
	futures::pin_mut!(delay, transaction, finality);

	futures::select_biased! {
		notification = finality => if notification.is_some() {
			WakeReason::Finality
		} else {
			WakeReason::StreamClosed("finality")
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
pub async fn start_block_worker<Block, Client, W, Oracle, Pool>(
	BlockWorkerParams {
		client,
		mut worker,
		sync_oracle,
		transaction_pool,
		finalized_parent_clock,
		empty_block_delay,
		backup_delay,
		proposal_timeout,
		block_size_limit,
		_marker: _,
	}: BlockWorkerParams<Block, Client, W, Oracle, Pool>,
) where
	Block: BlockT,
	Client: BlockchainEvents<Block> + HeaderBackend<Block> + Send + Sync + 'static,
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
	let mut finality_notifications = client.finality_notification_stream();

	'parent: loop {
		let parent = match worker.best_chain() {
			Ok(header) => header,
			Err(error) => {
				log::error!(target: LOG_TARGET, "Unable to select the finalized parent: {error}");
				return;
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

		let parent_observed_at = finalized_parent_clock.observe(parent_hash);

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
				log::error!(
					target: LOG_TARGET,
					"Unable to determine the local role for block #{block_number:?}: {error}",
				);
				return;
			},
		};

		let delay = match kind {
			ProposalKind::Primary => empty_block_delay,
			ProposalKind::Backup => backup_delay,
		};
		let Some(trigger_deadline) = parent_observed_at.checked_add(delay) else {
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

			let blocking_proposal_known = match worker.has_blocking_proposal(parent_hash, kind) {
				Ok(known) => known,
				Err(error) => {
					log::error!(target: LOG_TARGET, "Unable to inspect imported proposals: {error}");
					return;
				},
			};
			if blocking_proposal_known {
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
			if has_ready_transaction || Instant::now() >= trigger_deadline {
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
				&mut finality_notifications,
				trigger_deadline,
				kind == ProposalKind::Primary,
			)
			.await
			{
				WakeReason::Finality => continue 'parent,
				WakeReason::Transaction | WakeReason::Deadline => {},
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
			let (_finality_sender, mut finality) = mpsc::unbounded::<()>();
			tx_sender.unbounded_send(()).expect("receiver remains alive");

			assert_eq!(
				wait_for_wakeup(
					&mut tx,
					&mut finality,
					Instant::now() + Duration::from_secs(60),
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
			let (_finality_sender, mut finality) = mpsc::unbounded::<()>();
			tx_sender.unbounded_send(()).expect("receiver remains alive");

			assert_eq!(
				wait_for_wakeup(&mut tx, &mut finality, Instant::now(), false).await,
				WakeReason::Deadline,
			);
		});
	}

	#[test]
	fn finalized_parent_clock_does_not_reset_the_current_parent() {
		let clock = SharedFinalizedParentClock::new(1_u64);
		let first_observation = clock.observed_at(&1).expect("initial parent is observed");

		assert_eq!(clock.observe(1), first_observation);
		assert_eq!(clock.observed_at(&1), Some(first_observation));

		let next_observation = clock.observe(2);
		assert!(next_observation >= first_observation);
		assert_eq!(clock.observed_at(&1), None);
		assert_eq!(clock.observed_at(&2), Some(next_observation));
	}

	#[test]
	fn finalized_parent_clock_reports_remaining_time_from_the_shared_origin() {
		let clock = SharedFinalizedParentClock::new(1_u64);

		assert_eq!(clock.remaining_until(&1, Duration::ZERO), Some(Duration::ZERO));
		assert_eq!(clock.remaining_until(&2, Duration::from_secs(1)), None);
		assert!(clock.remaining_until(&1, Duration::from_secs(1)).is_some());
	}
}
