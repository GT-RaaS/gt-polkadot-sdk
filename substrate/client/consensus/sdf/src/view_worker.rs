// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Transaction-aware, view-based SDF authoring scheduler.

use std::{marker::PhantomData, sync::Arc, time::Duration};

use futures::{FutureExt, Stream, StreamExt};
use futures_timer::Delay;
use sc_client_api::BlockchainEvents;
use sc_transaction_pool_api::TransactionPool;
use sp_blockchain::HeaderBackend;
use sp_consensus::{Error as ConsensusError, SelectChain, SyncOracle};
use sp_runtime::traits::{Block as BlockT, Header as HeaderT, Zero};

const LOG_TARGET: &str = "sdf::view-worker";

/// Information supplied to a worker for one proposal attempt.
pub struct ViewInfo<Block: BlockT> {
	/// Current finalized authoring parent.
	pub parent: Block::Header,
	/// View being proposed in.
	pub view: u64,
	/// Maximum time the proposal may take.
	pub max_duration: Duration,
	/// Optional maximum encoded block size.
	pub block_size_limit: Option<usize>,
}

/// Result of the only local proposal attempt allowed in a view.
pub enum WorkerOutcome<Block: BlockT> {
	/// A proposal was successfully imported locally.
	Imported(Block),
	/// This authority is not the leader for the view.
	NotLeader,
	/// A finality, synchronization, or candidate gate prevented the proposal.
	Blocked,
	/// Proposal construction, signing, or import failed.
	Failed,
}

/// Performs one complete SDF proposal attempt for a view.
///
/// The scheduler calls [`Worker::on_view`] at most once for each locally observed `(parent, view)`.
/// The worker owns leader lookup, proposal construction, signing, import, and their final rechecks.
#[async_trait::async_trait]
pub trait Worker<Block: BlockT>: Send {
	/// Refresh candidate state from the chain before scheduling a finalized parent.
	///
	/// Concrete workers can use this hook to recover candidates imported by historical sync,
	/// which intentionally bypasses the live finalized-parent import gate.
	async fn refresh_candidates(&mut self) -> Result<(), ConsensusError> {
		Ok(())
	}

	/// Attempt to author and import one proposal for `view`.
	async fn on_view(&mut self, info: ViewInfo<Block>) -> WorkerOutcome<Block>;

	/// Return whether a candidate is already known for the finalized parent.
	fn has_candidate(&self, parent_hash: Block::Hash) -> bool;

	/// Extract the SDF view from a non-genesis parent header.
	fn parent_view(&self, parent: &Block::Header) -> Result<u64, ConsensusError>;
}

/// Parameters for [`start_view_worker`].
pub struct ViewWorkerParams<Block: BlockT, Client, Select, W, Oracle, Pool> {
	/// Client used to observe imports and finality.
	pub client: Arc<Client>,
	/// Select chain used to obtain the finalized authoring parent.
	pub select_chain: Select,
	/// Concrete SDF authoring worker.
	pub worker: W,
	/// Sync oracle used to suspend local proposals during major sync.
	pub sync_oracle: Oracle,
	/// Transaction pool used as the early proposal trigger.
	pub transaction_pool: Arc<Pool>,
	/// Time to wait for a ready transaction before attempting an empty proposal.
	pub idle_timeout: Duration,
	/// Proposal grace period after the idle deadline.
	///
	/// Consequently, each view lasts `idle_timeout + proposal_timeout` unless a candidate freezes it.
	pub proposal_timeout: Duration,
	/// Optional maximum encoded size for authored blocks.
	pub block_size_limit: Option<usize>,
	/// Block type marker.
	pub _marker: PhantomData<Block>,
}

impl<Block: BlockT, Client, Select, W, Oracle, Pool>
	ViewWorkerParams<Block, Client, Select, W, Oracle, Pool>
{
	/// Construct view worker parameters without a block size limit.
	pub fn new(
		client: Arc<Client>,
		select_chain: Select,
		worker: W,
		sync_oracle: Oracle,
		transaction_pool: Arc<Pool>,
		idle_timeout: Duration,
		proposal_timeout: Duration,
	) -> Self {
		Self {
			client,
			select_chain,
			worker,
			sync_oracle,
			transaction_pool,
			idle_timeout,
			proposal_timeout,
			block_size_limit: None,
			_marker: PhantomData,
		}
	}

	/// Set the maximum encoded size for authored blocks.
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
) -> WakeReason
where
	TxNotifications: Stream + Unpin,
	ImportNotifications: Stream + Unpin,
	FinalityNotifications: Stream + Unpin,
{
	let delay = Delay::new(deadline.saturating_duration_since(std::time::Instant::now())).fuse();
	let transaction = tx_notifications.next().fuse();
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

/// Start the transaction-aware SDF view scheduler.
///
/// The child of genesis starts at view zero. Every later finalized parent starts at its own view
/// plus one. A ready transaction triggers the current leader immediately; otherwise the worker is
/// called at `idle_timeout` so it can author an empty block. There is only one local attempt per
/// view. If no candidate exists at `idle_timeout + proposal_timeout`, the local scheduler advances
/// exactly one view while retaining the same finalized parent.
///
/// Once any candidate is known for the parent, view advancement stops until finality advances.
/// Timeout passage is deliberately only an honest-node scheduling rule: this scheduler does not
/// create or verify a timeout certificate.
pub async fn start_view_worker<Block, Client, Select, W, Oracle, Pool>(
	ViewWorkerParams {
		client,
		select_chain,
		mut worker,
		sync_oracle,
		transaction_pool,
		idle_timeout,
		proposal_timeout,
		block_size_limit,
		_marker: _,
	}: ViewWorkerParams<Block, Client, Select, W, Oracle, Pool>,
) where
	Block: BlockT,
	Client: BlockchainEvents<Block> + HeaderBackend<Block> + Send + Sync + 'static,
	Select: SelectChain<Block> + Send,
	W: Worker<Block>,
	Oracle: SyncOracle + Send,
	Pool: TransactionPool<Block = Block>,
{
	if idle_timeout.is_zero() || proposal_timeout.is_zero() {
		log::error!(
			target: LOG_TARGET,
			"idle timeout and proposal timeout must both be non-zero",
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
				Delay::new(idle_timeout).await;
				continue;
			},
		};
		let parent_hash = parent.hash();
		let parent_number = *parent.number();
		let chain_info = client.info();
		if chain_info.finalized_hash != parent_hash || chain_info.finalized_number != parent_number
		{
			log::debug!(
				target: LOG_TARGET,
				"Selected parent {parent_hash:?} at #{parent_number:?} is no longer finalized",
			);
			continue;
		}
		if let Err(error) = worker.refresh_candidates().await {
			log::warn!(
				target: LOG_TARGET,
				"Unable to rebuild candidates for finalized parent {parent_hash:?}: {error}",
			);
			Delay::new(idle_timeout).await;
			continue;
		}
		let chain_info = client.info();
		if chain_info.finalized_hash != parent_hash || chain_info.finalized_number != parent_number
		{
			log::debug!(
				target: LOG_TARGET,
				"Finalized head changed while rebuilding candidates for {parent_hash:?}",
			);
			continue;
		}

		let mut view = if parent_number.is_zero() {
			0
		} else {
			match worker.parent_view(&parent) {
				Ok(parent_view) => match parent_view.checked_add(1) {
					Some(view) => view,
					None => {
						log::error!(target: LOG_TARGET, "SDF view exhausted at parent {parent_hash:?}");
						return;
					},
				},
				Err(error) => {
					log::error!(
						target: LOG_TARGET,
						"Unable to read the SDF view of finalized parent {parent_hash:?}: {error}",
					);
					return;
				},
			}
		};
		let mut candidate_observed = worker.has_candidate(parent_hash);

		'view: loop {
			let view_started = std::time::Instant::now();
			let Some(idle_deadline) = view_started.checked_add(idle_timeout) else {
				log::error!(target: LOG_TARGET, "idle timeout exceeds the supported clock range");
				return;
			};
			let Some(view_deadline) = idle_deadline.checked_add(proposal_timeout) else {
				log::error!(target: LOG_TARGET, "view timeout exceeds the supported clock range");
				return;
			};
			let mut attempted = false;

			log::debug!(
				target: LOG_TARGET,
				"Starting view {view} on finalized parent {parent_hash:?}",
			);

			loop {
				if client.info().finalized_hash != parent_hash {
					continue 'parent;
				}

				candidate_observed |= worker.has_candidate(parent_hash);
				if candidate_observed {
					log::trace!(
						target: LOG_TARGET,
						"Candidate known for {parent_hash:?}; freezing view {view} until finality",
					);
					match finality_notifications.next().await {
						Some(_) => continue 'parent,
						None => {
							log::error!(target: LOG_TARGET, "Finality notification stream closed");
							return;
						},
					}
				}

				let now = std::time::Instant::now();
				if now >= view_deadline {
					view = match view.checked_add(1) {
						Some(next_view) => next_view,
						None => {
							log::error!(target: LOG_TARGET, "SDF view exhausted at parent {parent_hash:?}");
							return;
						},
					};
					continue 'view;
				}

				let has_ready_transaction = transaction_pool.ready().next().is_some();
				if !attempted && (has_ready_transaction || now >= idle_deadline) {
					attempted = true;
					let trigger =
						if has_ready_transaction { "ready transaction" } else { "idle timeout" };
					log::trace!(target: LOG_TARGET, "View {view} triggered by {trigger}");

					if sync_oracle.is_major_syncing() {
						log::debug!(target: LOG_TARGET, "Skipping view {view} during major sync");
						continue;
					}

					let outcome = worker
						.on_view(ViewInfo {
							parent: parent.clone(),
							view,
							max_duration: proposal_timeout.min(
								view_deadline.saturating_duration_since(std::time::Instant::now()),
							),
							block_size_limit,
						})
						.await;
					match outcome {
						WorkerOutcome::Imported(block) => {
							candidate_observed = true;
							log::info!(
								target: LOG_TARGET,
								"Imported proposal {:?} at #{:?} in view {view}",
								block.header().hash(),
								block.header().number(),
							);
						},
						WorkerOutcome::NotLeader => log::trace!(
							target: LOG_TARGET,
							"Local authority is not the leader for view {view}",
						),
						WorkerOutcome::Blocked => log::debug!(
							target: LOG_TARGET,
							"Proposal for view {view} was blocked",
						),
						WorkerOutcome::Failed => log::warn!(
							target: LOG_TARGET,
							"Proposal for view {view} failed",
						),
					}
					continue;
				}

				let deadline = if attempted { view_deadline } else { idle_deadline };
				match wait_for_wakeup(
					&mut tx_notifications,
					&mut import_notifications,
					&mut finality_notifications,
					deadline,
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
}

#[cfg(test)]
mod tests {
	use super::*;
	use futures::channel::mpsc;

	#[test]
	fn transaction_notification_wakes_before_deadline() {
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
				)
				.await,
				WakeReason::Transaction,
			);
		});
	}

	#[test]
	fn expired_deadline_wakes_scheduler() {
		let (_tx_sender, mut tx) = mpsc::unbounded::<()>();
		let (_import_sender, mut imports) = mpsc::unbounded::<()>();
		let (_finality_sender, mut finality) = mpsc::unbounded::<()>();

		let reason = futures::executor::block_on(wait_for_wakeup(
			&mut tx,
			&mut imports,
			&mut finality,
			std::time::Instant::now(),
		));
		assert_eq!(reason, WakeReason::Deadline);
	}
}
