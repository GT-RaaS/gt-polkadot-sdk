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
use sp_consensus_grandpa::SetId;
use sp_runtime::traits::{Block as BlockT, Header as HeaderT, NumberFor, Zero};

use crate::{CandidateStore, TimeoutCertificate, TimeoutHandle};

const LOG_TARGET: &str = "sdf::view-worker";

/// Information supplied to a worker for one proposal attempt.
pub struct ViewInfo<Block: BlockT> {
	/// Current finalized authoring parent.
	pub parent: Block::Header,
	/// View being proposed in.
	pub view: u64,
	/// Certificate for `view - 1`, required whenever this is above the parent's base view.
	pub timeout_certificate: Option<TimeoutCertificate<Block::Hash, NumberFor<Block>>>,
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

	/// Return the running GRANDPA set id when it is ready to vote on this finalized parent.
	fn ready_set_for_parent(&self, parent: &Block::Header)
		-> Result<Option<SetId>, ConsensusError>;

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
	/// Certified-view candidate state shared with block import and GRANDPA selection.
	pub candidates: CandidateStore<Block>,
	/// Handle for requesting timeout votes and observing completed certificates.
	pub timeout_handle: TimeoutHandle<Block>,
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
		candidates: CandidateStore<Block>,
		timeout_handle: TimeoutHandle<Block>,
		sync_oracle: Oracle,
		transaction_pool: Arc<Pool>,
		idle_timeout: Duration,
		proposal_timeout: Duration,
	) -> Self {
		Self {
			client,
			select_chain,
			worker,
			candidates,
			timeout_handle,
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

#[derive(Clone, Debug, PartialEq, Eq)]
enum WakeReason<Certificate> {
	Transaction,
	BlockImport,
	Finality,
	TimeoutCertificate(Certificate),
	Deadline,
	StreamClosed(&'static str),
}

async fn wait_for_wakeup<
	TxNotifications,
	ImportNotifications,
	FinalityNotifications,
	TimeoutNotifications,
>(
	tx_notifications: &mut TxNotifications,
	import_notifications: &mut ImportNotifications,
	finality_notifications: &mut FinalityNotifications,
	timeout_notifications: &mut TimeoutNotifications,
	deadline: std::time::Instant,
) -> WakeReason<TimeoutNotifications::Item>
where
	TxNotifications: Stream + Unpin,
	ImportNotifications: Stream + Unpin,
	FinalityNotifications: Stream + Unpin,
	TimeoutNotifications: Stream + Unpin,
{
	let delay = Delay::new(deadline.saturating_duration_since(std::time::Instant::now())).fuse();
	let transaction = tx_notifications.next().fuse();
	let block_import = import_notifications.next().fuse();
	let finality = finality_notifications.next().fuse();
	let timeout = timeout_notifications.next().fuse();
	futures::pin_mut!(delay, transaction, block_import, finality, timeout);

	futures::select_biased! {
		notification = finality => if notification.is_some() {
			WakeReason::Finality
		} else {
			WakeReason::StreamClosed("finality")
		},
		certificate = timeout => match certificate {
			Some(certificate) => WakeReason::TimeoutCertificate(certificate),
			None => WakeReason::StreamClosed("timeout certificate"),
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

async fn wait_for_consensus_wakeup<
	ImportNotifications,
	FinalityNotifications,
	TimeoutNotifications,
>(
	import_notifications: &mut ImportNotifications,
	finality_notifications: &mut FinalityNotifications,
	timeout_notifications: &mut TimeoutNotifications,
	deadline: std::time::Instant,
) -> WakeReason<TimeoutNotifications::Item>
where
	ImportNotifications: Stream + Unpin,
	FinalityNotifications: Stream + Unpin,
	TimeoutNotifications: Stream + Unpin,
{
	let delay = Delay::new(deadline.saturating_duration_since(std::time::Instant::now())).fuse();
	let block_import = import_notifications.next().fuse();
	let finality = finality_notifications.next().fuse();
	let timeout = timeout_notifications.next().fuse();
	futures::pin_mut!(delay, block_import, finality, timeout);

	futures::select_biased! {
		notification = finality => if notification.is_some() {
			WakeReason::Finality
		} else {
			WakeReason::StreamClosed("finality")
		},
		certificate = timeout => match certificate {
			Some(certificate) => WakeReason::TimeoutCertificate(certificate),
			None => WakeReason::StreamClosed("timeout certificate"),
		},
		notification = block_import => if notification.is_some() {
			WakeReason::BlockImport
		} else {
			WakeReason::StreamClosed("block import")
		},
		_ = delay => WakeReason::Deadline,
	}
}

/// Start the transaction-aware SDF view scheduler.
///
/// The child of genesis starts at view zero. Every later finalized parent starts at its own view
/// plus one. A ready transaction triggers the current leader immediately; otherwise the worker is
/// called at `idle_timeout` so it can author an empty block. There is only one local attempt per
/// view. If no candidate exists at `idle_timeout + proposal_timeout`, the scheduler signs and
/// gossips a timeout vote, but remains in the same view until a weighted timeout certificate is
/// received.
///
/// `TC(v)` persistently advances the certified floor to `v + 1` and clears any candidate from the
/// closed view. A certificate may therefore unfreeze a scheduler that observed an old proposal.
/// Candidate import and timeout signing share one lock so an honest node never signs a timeout
/// after locally accepting a candidate for that view.
pub async fn start_view_worker<Block, Client, Select, W, Oracle, Pool>(
	ViewWorkerParams {
		client,
		select_chain,
		mut worker,
		candidates,
		timeout_handle,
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
	let mut timeout_notifications = timeout_handle.subscribe();
	if let Err(error) = timeout_handle.wait_until_ready().await {
		log::error!(target: LOG_TARGET, "Timeout pacemaker failed to initialize: {error}");
		return;
	}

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

		let base_view = if parent_number.is_zero() {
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
		let (mut view, mut view_certificate) = candidates
			.certified_round(parent_hash)
			.filter(|(view, _)| *view >= base_view)
			.unwrap_or((base_view, None));

		'view: loop {
			if let Some((certified_view, certificate)) = candidates
				.certified_round(parent_hash)
				.filter(|(certified_view, _)| *certified_view >= view)
			{
				if certified_view > view {
					view = certified_view;
				}
				view_certificate = certificate;
			}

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
			let mut next_timeout_request = view_deadline;

			log::debug!(
				target: LOG_TARGET,
				"Starting view {view} on finalized parent {parent_hash:?}",
			);

			loop {
				if client.info().finalized_hash != parent_hash {
					continue 'parent;
				}
				if let Some((certified_view, certificate)) = candidates
					.certified_round(parent_hash)
					.filter(|(certified_view, _)| *certified_view > view)
				{
					view = certified_view;
					view_certificate = certificate;
					continue 'view;
				}

				if candidates.has_candidate(parent_hash) {
					log::trace!(
						target: LOG_TARGET,
						"Candidate known for {parent_hash:?}; freezing view {view} until finality",
					);
					match wait_for_consensus_wakeup(
						&mut import_notifications,
						&mut finality_notifications,
						&mut timeout_notifications,
						next_timeout_request,
					)
					.await
					{
						WakeReason::Finality => continue 'parent,
						WakeReason::TimeoutCertificate(_) => {},
						WakeReason::BlockImport => {},
						WakeReason::Deadline => {
							next_timeout_request =
								match std::time::Instant::now().checked_add(proposal_timeout) {
									Some(deadline) => deadline,
									None => {
										log::error!(target: LOG_TARGET, "timeout retry exceeds the supported clock range");
										return;
									},
								};
						},
						WakeReason::StreamClosed(stream) => {
							log::error!(target: LOG_TARGET, "{stream} notification stream closed");
							return;
						},
						WakeReason::Transaction => unreachable!(
							"consensus-only wait never polls transaction notifications; qed",
						),
					}
					continue;
				}

				let now = std::time::Instant::now();
				if now >= next_timeout_request {
					next_timeout_request = match now.checked_add(proposal_timeout) {
						Some(deadline) => deadline,
						None => {
							log::error!(target: LOG_TARGET, "timeout retry exceeds the supported clock range");
							return;
						},
					};

					if sync_oracle.is_major_syncing() {
						log::debug!(target: LOG_TARGET, "Deferring timeout vote during major sync");
						continue;
					}

					if client.info().finalized_hash != parent_hash {
						continue 'parent;
					}
					if candidates.has_candidate(parent_hash) {
						continue;
					}
					let set_id = match worker.ready_set_for_parent(&parent) {
						Ok(Some(set_id)) => set_id,
						Ok(None) => {
							log::debug!(
								target: LOG_TARGET,
								"GRANDPA voter is not ready to time out view {view}",
							);
							continue;
						},
						Err(error) => {
							log::warn!(
								target: LOG_TARGET,
								"Unable to identify the timeout voter set for view {view}: {error}",
							);
							continue;
						},
					};
					match timeout_handle
						.request_timeout(parent_hash, parent_number, view, set_id)
						.await
					{
						Ok(()) => log::debug!(
							target: LOG_TARGET,
							"Requested weighted timeout vote for view {view}",
						),
						Err(error) => log::debug!(
							target: LOG_TARGET,
							"Unable to request timeout vote for view {view}: {error}",
						),
					}
					continue;
				}

				let has_ready_transaction = transaction_pool.ready().next().is_some();
				if !attempted && (has_ready_transaction || now >= idle_deadline) {
					if view > base_view && view_certificate.is_none() {
						log::warn!(
							target: LOG_TARGET,
							"Cannot author certified view {view} without TC({})",
							view - 1,
						);
						attempted = true;
						continue;
					}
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
							timeout_certificate: view_certificate.clone(),
							max_duration: proposal_timeout.min(
								view_deadline.saturating_duration_since(std::time::Instant::now()),
							),
							block_size_limit,
						})
						.await;
					match outcome {
						WorkerOutcome::Imported(block) => {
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

				let wake_reason = if attempted {
					wait_for_consensus_wakeup(
						&mut import_notifications,
						&mut finality_notifications,
						&mut timeout_notifications,
						next_timeout_request,
					)
					.await
				} else {
					wait_for_wakeup(
						&mut tx_notifications,
						&mut import_notifications,
						&mut finality_notifications,
						&mut timeout_notifications,
						idle_deadline,
					)
					.await
				};
				match wake_reason {
					WakeReason::Finality => continue 'parent,
					WakeReason::TimeoutCertificate(_) => {},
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
			let (_timeout_sender, mut timeouts) = mpsc::unbounded::<()>();
			tx_sender.unbounded_send(()).expect("receiver remains alive");

			assert_eq!(
				wait_for_wakeup(
					&mut tx,
					&mut imports,
					&mut finality,
					&mut timeouts,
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
		let (_timeout_sender, mut timeouts) = mpsc::unbounded::<()>();

		let reason = futures::executor::block_on(wait_for_wakeup(
			&mut tx,
			&mut imports,
			&mut finality,
			&mut timeouts,
			std::time::Instant::now(),
		));
		assert_eq!(reason, WakeReason::Deadline);
	}
}
