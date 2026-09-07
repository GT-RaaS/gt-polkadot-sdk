// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Networking and aggregation for SDF timeout certificates.

mod gossip;
mod protocol;

pub use protocol::{timeout_peers_set_config, timeout_protocol_name};

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use codec::{DecodeAll, Encode};
use finality_grandpa::voter_set::VoterSet;
use futures::{
	channel::{mpsc, oneshot},
	FutureExt, StreamExt,
};
use futures_timer::Delay;
use prometheus_endpoint::Registry;
use sc_client_api::{backend::AuxStore, BlockchainEvents};
use sc_network::{types::ProtocolName, NetworkPeers, NotificationService};
use sc_network_gossip::GossipEngine;
use sp_api::ProvideRuntimeApi;
use sp_blockchain::HeaderBackend;
use sp_consensus_grandpa::{AuthorityId, AuthorityList, AuthorityPair, GrandpaApi, SetId};
use sp_core::Pair;
use sp_keystore::KeystorePtr;
use sp_runtime::traits::{Block as BlockT, Header as HeaderT, NumberFor, Zero};

use self::{
	gossip::{GossipContext, MessageRelevance, TimeoutGossipValidator},
	protocol::timeout_topic,
};

use crate::{
	find_pre_digest,
	timeout::{
		authority_set_commitment, sign_timeout_vote, verify_timeout_certificate, SignedTimeoutVote,
		TimeoutCertificate, TimeoutContext, TimeoutMessage, TimeoutSigningError, TimeoutStatement,
		TimeoutValidationError, TIMEOUT_DOMAIN,
	},
	CandidateStore, View,
};

const LOG_TARGET: &str = "sdf::timeout-network";
const DEFAULT_REBROADCAST_INTERVAL: Duration = Duration::from_secs(10);
const FINALITY_RECONCILE_BACKOFF: Duration = Duration::from_millis(10);

/// Errors returned when the local scheduler asks the pacemaker to time out a view.
#[derive(Debug, thiserror::Error)]
pub enum TimeoutRequestError {
	/// The timeout networking task has stopped.
	#[error("SDF timeout networking task is not running")]
	WorkerClosed,
	/// The request no longer refers to the current finalized parent and authority set.
	#[error("timeout request does not match the active finalized parent or authority set")]
	ContextMismatch,
	/// The request is not for the pacemaker's current view.
	#[error("timeout request is for view {requested}, but the active view is {active}")]
	WrongView {
		/// Requested view.
		requested: View,
		/// Current certified view.
		active: View,
	},
	/// No GRANDPA authority key from the active set is available locally.
	#[error("no local GRANDPA authority key is available for this timeout vote")]
	NotAuthority,
	/// The view counter cannot advance further.
	#[error("SDF view counter is exhausted")]
	ViewExhausted,
	/// A runtime, signing, or auxiliary-database operation failed.
	#[error("{0}")]
	Internal(String),
}

/// Stream returned by [`TimeoutHandle::subscribe`].
pub type TimeoutCertificateStream<Block> =
	mpsc::UnboundedReceiver<TimeoutCertificate<<Block as BlockT>::Hash, NumberFor<Block>>>;

enum Command<Block: BlockT> {
	WaitUntilReady {
		response: oneshot::Sender<Result<(), TimeoutRequestError>>,
	},
	RequestTimeout {
		parent_hash: Block::Hash,
		view: View,
		set_id: SetId,
		response: oneshot::Sender<Result<(), TimeoutRequestError>>,
	},
	Subscribe {
		subscriber: mpsc::UnboundedSender<TimeoutCertificateStreamItem<Block>>,
	},
}

/// Cloneable interface between the view scheduler and the timeout pacemaker.
#[derive(Clone)]
pub struct TimeoutHandle<Block: BlockT> {
	commands: mpsc::UnboundedSender<Command<Block>>,
}

type TimeoutCertificateStreamItem<Block> =
	TimeoutCertificate<<Block as BlockT>::Hash, NumberFor<Block>>;

fn register_subscriber<Block: BlockT>(
	subscribers: &mut Vec<mpsc::UnboundedSender<TimeoutCertificateStreamItem<Block>>>,
	highest_certificate: Option<&TimeoutCertificateStreamItem<Block>>,
	subscriber: mpsc::UnboundedSender<TimeoutCertificateStreamItem<Block>>,
) {
	if let Some(certificate) = highest_certificate {
		let _ = subscriber.unbounded_send(certificate.clone());
	}
	subscribers.push(subscriber);
}

impl<Block: BlockT> TimeoutHandle<Block> {
	/// Wait until the active round and canonical TC state match the current finalized parent.
	///
	/// Authoring and finality voting should remain fail-closed until this barrier resolves.
	pub async fn wait_until_ready(&self) -> Result<(), TimeoutRequestError> {
		let (response, result) = oneshot::channel();
		self.commands
			.unbounded_send(Command::WaitUntilReady { response })
			.map_err(|_| TimeoutRequestError::WorkerClosed)?;
		result.await.map_err(|_| TimeoutRequestError::WorkerClosed)?
	}

	/// Ask the local GRANDPA authority key to sign a timeout vote for the active view.
	///
	/// Repeating an identical request is idempotent and only re-gossips the in-memory vote. The
	/// request fails if finality, the authority set, or the certified view changed in the meantime.
	pub async fn request_timeout(
		&self,
		parent_hash: Block::Hash,
		view: View,
		set_id: SetId,
	) -> Result<(), TimeoutRequestError> {
		let (response, result) = oneshot::channel();
		self.commands
			.unbounded_send(Command::RequestTimeout { parent_hash, view, set_id, response })
			.map_err(|_| TimeoutRequestError::WorkerClosed)?;
		result.await.map_err(|_| TimeoutRequestError::WorkerClosed)?
	}

	/// Subscribe to fully verified certificates, including the current highest certificate.
	pub fn subscribe(&self) -> TimeoutCertificateStream<Block> {
		let (sender, receiver) = mpsc::unbounded();
		let _ = self.commands.unbounded_send(Command::Subscribe { subscriber: sender });
		receiver
	}
}

/// Parameters used to build the SDF timeout networking task.
pub struct TimeoutNetworkParams<Block: BlockT, Client, Network, SyncService> {
	/// Client used for finality notifications, runtime authorities, and auxiliary persistence.
	pub client: Arc<Client>,
	/// Canonical certified-view state shared with block import and GRANDPA selection.
	pub candidates: CandidateStore<Block>,
	/// Chain genesis hash used for signature domain separation.
	pub genesis_hash: Block::Hash,
	/// Optional keystore. Full nodes without authority keys still verify and aggregate votes.
	pub keystore: Option<KeystorePtr>,
	/// Network service used by the gossip engine.
	pub network: Network,
	/// Sync service used by the gossip engine.
	pub sync: SyncService,
	/// Notification service created by [`timeout_peers_set_config`].
	pub notification_service: Box<dyn NotificationService>,
	/// Chain-specific protocol name returned by [`timeout_protocol_name`].
	pub protocol_name: ProtocolName,
	/// Optional Prometheus registry.
	pub registry: Option<Registry>,
	/// Interval used to force-rebroadcast the highest TC and in-memory local votes.
	pub rebroadcast_interval: Duration,
}

impl<Block: BlockT, Client, Network, SyncService>
	TimeoutNetworkParams<Block, Client, Network, SyncService>
{
	/// Use the default periodic rebroadcast interval.
	pub fn with_default_rebroadcast_interval(
		client: Arc<Client>,
		candidates: CandidateStore<Block>,
		genesis_hash: Block::Hash,
		keystore: Option<KeystorePtr>,
		network: Network,
		sync: SyncService,
		notification_service: Box<dyn NotificationService>,
		protocol_name: ProtocolName,
		registry: Option<Registry>,
	) -> Self {
		Self {
			client,
			candidates,
			genesis_hash,
			keystore,
			network,
			sync,
			notification_service,
			protocol_name,
			registry,
			rebroadcast_interval: DEFAULT_REBROADCAST_INTERVAL,
		}
	}
}

#[derive(Clone, Debug)]
struct ActiveContext<Block: BlockT> {
	genesis_hash: Block::Hash,
	parent_hash: Block::Hash,
	parent_number: NumberFor<Block>,
	set_id: SetId,
	current_view: View,
	authority_set_hash: [u8; 32],
	authorities: AuthorityList,
	voters: VoterSet<AuthorityId>,
}

impl<Block: BlockT> ActiveContext<Block> {
	fn timeout_context(
		&self,
		timed_out_view: View,
	) -> TimeoutContext<Block::Hash, NumberFor<Block>> {
		TimeoutContext {
			genesis_hash: self.genesis_hash,
			set_id: self.set_id,
			parent_hash: self.parent_hash,
			parent_number: self.parent_number,
			timed_out_view,
		}
	}

	fn statement(&self, timed_out_view: View) -> TimeoutStatement<Block::Hash, NumberFor<Block>> {
		TimeoutStatement::new(self.timeout_context(timed_out_view), &self.authorities)
			.expect("active context contains a validated GRANDPA authority set; qed")
	}

	fn matches_statement(
		&self,
		statement: &TimeoutStatement<Block::Hash, NumberFor<Block>>,
	) -> bool {
		statement.genesis_hash == self.genesis_hash
			&& statement.parent_hash == self.parent_hash
			&& statement.parent_number == self.parent_number
			&& statement.set_id == self.set_id
			&& statement.authority_set_hash == self.authority_set_hash
	}

	fn gossip_context(&self) -> GossipContext<Block> {
		GossipContext::new(
			self.genesis_hash,
			self.parent_hash,
			self.parent_number,
			self.set_id,
			self.current_view,
			self.authority_set_hash,
		)
	}
}

fn vote_weight_if_valid<Block: BlockT>(
	context: &ActiveContext<Block>,
	vote: &SignedTimeoutVote<Block::Hash, NumberFor<Block>>,
) -> Option<u64> {
	let statement = &vote.statement;
	if statement.domain != TIMEOUT_DOMAIN
		|| !context.matches_statement(statement)
		|| statement.timed_out_view != context.current_view
		|| statement.certified_view().is_none()
	{
		return None;
	}
	let weight = context.voters.get(&vote.signed.authority)?.weight().get();
	AuthorityPair::verify(
		&vote.signed.signature,
		&statement.signing_payload(),
		&vote.signed.authority,
	)
	.then_some(weight)
}

struct VerifiedCertificate<Block: BlockT> {
	certificate: TimeoutCertificate<Block::Hash, NumberFor<Block>>,
}

impl<Block: BlockT> VerifiedCertificate<Block> {
	fn from_verified(
		context: &ActiveContext<Block>,
		certificate: TimeoutCertificate<Block::Hash, NumberFor<Block>>,
	) -> Self {
		debug_assert!(context.matches_statement(&certificate.statement));
		Self { certificate }
	}

	fn matches(&self, context: &ActiveContext<Block>) -> bool {
		context.matches_statement(&self.certificate.statement)
	}
}

fn verify_certificate<Block: BlockT>(
	context: &ActiveContext<Block>,
	certificate: TimeoutCertificate<Block::Hash, NumberFor<Block>>,
) -> Result<VerifiedCertificate<Block>, TimeoutValidationError> {
	verify_timeout_certificate(
		&certificate,
		&context.timeout_context(certificate.statement.timed_out_view),
		&context.authorities,
	)
	.map(|_| VerifiedCertificate::from_verified(context, certificate))
}

struct VoteAccumulator<Block: BlockT> {
	votes: BTreeMap<AuthorityId, SignedTimeoutVote<Block::Hash, NumberFor<Block>>>,
	weight: u64,
}

impl<Block: BlockT> Default for VoteAccumulator<Block> {
	fn default() -> Self {
		Self { votes: BTreeMap::new(), weight: 0 }
	}
}

impl<Block: BlockT> VoteAccumulator<Block> {
	fn insert_verified(
		&mut self,
		vote: SignedTimeoutVote<Block::Hash, NumberFor<Block>>,
		weight: u64,
	) -> Result<bool, TimeoutRequestError> {
		if self.votes.contains_key(&vote.signed.authority) {
			return Ok(false);
		}
		self.weight = self
			.weight
			.checked_add(weight)
			.ok_or_else(|| TimeoutRequestError::Internal("timeout vote weight overflow".into()))?;
		self.votes.insert(vote.signed.authority.clone(), vote);
		Ok(true)
	}

	fn has_quorum(&self, context: &ActiveContext<Block>) -> bool {
		self.weight >= context.voters.threshold().get()
	}

	fn certificate(&self, context: &ActiveContext<Block>) -> Option<VerifiedCertificate<Block>> {
		self.has_quorum(context).then(|| {
			VerifiedCertificate::from_verified(
				context,
				TimeoutCertificate {
					statement: context.statement(context.current_view),
					signatures: self.votes.values().map(|vote| vote.signed.clone()).collect(),
				},
			)
		})
	}
}

struct ActiveRound<Block: BlockT> {
	context: ActiveContext<Block>,
	local_votes: Vec<SignedTimeoutVote<Block::Hash, NumberFor<Block>>>,
	accumulator: VoteAccumulator<Block>,
}

enum WorkerEvent<Block: BlockT> {
	Command(Command<Block>),
	Message(sc_network_gossip::TopicNotification),
	Finality(sc_client_api::FinalityNotification<Block>),
	Rebroadcast,
	Stopped(&'static str),
}

struct TimeoutNetworkWorker<Block: BlockT, Client, Network> {
	client: Arc<Client>,
	candidates: CandidateStore<Block>,
	genesis_hash: Block::Hash,
	keystore: Option<KeystorePtr>,
	active: Option<ActiveRound<Block>>,
	validator: Arc<TimeoutGossipValidator<Block, Network>>,
	gossip_engine: GossipEngine<Block>,
	incoming: mpsc::Receiver<sc_network_gossip::TopicNotification>,
	commands: mpsc::UnboundedReceiver<Command<Block>>,
	_command_keepalive: mpsc::UnboundedSender<Command<Block>>,
	subscribers: Vec<mpsc::UnboundedSender<TimeoutCertificateStreamItem<Block>>>,
	topic: Block::Hash,
	rebroadcast_interval: Duration,
}

impl<Block, Client, Network> TimeoutNetworkWorker<Block, Client, Network>
where
	Block: BlockT,
	Client: BlockchainEvents<Block>
		+ HeaderBackend<Block>
		+ ProvideRuntimeApi<Block>
		+ AuxStore
		+ Send
		+ Sync
		+ 'static,
	Client::Api: GrandpaApi<Block>,
	Network: NetworkPeers + Send + Sync,
{
	async fn run(mut self) {
		// Subscribe before reading chain info so finality cannot advance in the initialization gap.
		let mut finality = self.client.finality_notification_stream();
		if let Err(error) = self.refresh_best_finalized().await {
			log::error!(target: LOG_TARGET, "Unable to initialize timeout context: {error}");
			return;
		}
		let mut rebroadcast_timer = Delay::new(self.rebroadcast_interval);

		loop {
			let event = {
				let command = self.commands.next().fuse();
				let incoming = self.incoming.next().fuse();
				let finalized = finality.next().fuse();
				let rebroadcast = (&mut rebroadcast_timer).fuse();
				let gossip = (&mut self.gossip_engine).fuse();
				futures::pin_mut!(command, incoming, finalized, rebroadcast, gossip);
				futures::select_biased! {
					finalized = finalized => finalized
						.map(WorkerEvent::Finality)
						.unwrap_or(WorkerEvent::Stopped("finality notification stream")),
					command = command => command
						.map(WorkerEvent::Command)
						.unwrap_or(WorkerEvent::Stopped("timeout command stream")),
					message = incoming => message
						.map(WorkerEvent::Message)
						.unwrap_or(WorkerEvent::Stopped("timeout gossip message stream")),
					_ = rebroadcast => WorkerEvent::Rebroadcast,
					_ = gossip => WorkerEvent::Stopped("timeout gossip engine"),
				}
			};

			match event {
				WorkerEvent::Command(command) => self.handle_command(command).await,
				WorkerEvent::Message(notification) => self.handle_message(notification).await,
				WorkerEvent::Finality(notification) => {
					if let Err(error) = self.refresh_best_finalized().await {
						log::error!(
							target: LOG_TARGET,
							"Unable to refresh timeout context after finalizing {:?}: {error}; terminating SDF timeout task",
							notification.hash,
						);
						return;
					}
				},
				WorkerEvent::Rebroadcast => {
					if let Err(error) = self.maintenance_tick().await {
						log::error!(
							target: LOG_TARGET,
							"Unable to reconcile timeout context: {error}; terminating SDF timeout task",
						);
						return;
					}
					rebroadcast_timer.reset(self.rebroadcast_interval);
				},
				WorkerEvent::Stopped(component) => {
					log::error!(target: LOG_TARGET, "{component} stopped; terminating SDF timeout task");
					return;
				},
			}
		}
	}

	async fn maintenance_tick(&mut self) -> Result<(), TimeoutRequestError> {
		// Poll chain info as a recovery path for a dropped finality notification.
		if let Err(error) = self.refresh_best_finalized().await {
			let info = self.client.info();
			let still_current = self.active.as_ref().is_some_and(|round| {
				round.context.parent_hash == info.finalized_hash
					&& round.context.parent_number == info.finalized_number
			});
			if !still_current {
				return Err(error);
			}
			log::debug!(target: LOG_TARGET, "Unable to refresh timeout context: {error}");
		}

		// Retry transient certificate-formation or persistence failures after quorum.
		if let Some(round) = self.active.as_ref() {
			let context = round.context.clone();
			if round.accumulator.has_quorum(&context) {
				if let Err(error) = self.try_form_certificate(&context).await {
					log::warn!(
						target: LOG_TARGET,
						"Unable to retry timeout certificate formation: {error}",
					);
				}
			}
		}
		self.rebroadcast();
		Ok(())
	}

	fn needs_reconcile(&self) -> bool {
		let info = self.client.info();
		self.active.as_ref().is_none_or(|round| {
			let context = &round.context;
			context.parent_hash != info.finalized_hash
				|| context.parent_number != info.finalized_number
				|| self
					.candidates
					.snapshot(context.parent_hash)
					.is_some_and(|snapshot| snapshot.tc_view > context.current_view)
		})
	}

	async fn refresh_best_finalized(&mut self) -> Result<(), TimeoutRequestError> {
		let mut attempt = 1u64;
		loop {
			let target = self.client.info();
			let header = self
				.client
				.header(target.finalized_hash)
				.map_err(|error| TimeoutRequestError::Internal(error.to_string()))?
				.ok_or_else(|| {
					TimeoutRequestError::Internal(format!(
						"finalized header {:?} is unavailable",
						target.finalized_hash,
					))
				})?;
			match self.activate_header(header).await {
				Ok(()) => {
					let latest = self.client.info();
					if latest.finalized_hash == target.finalized_hash
						&& latest.finalized_number == target.finalized_number
					{
						return Ok(());
					}
				},
				Err(TimeoutRequestError::ContextMismatch) => {},
				Err(error) => return Err(error),
			}

			log::debug!(
				target: LOG_TARGET,
				"Finalized head changed while reconciling timeout context (attempt {attempt})",
			);
			attempt = attempt.saturating_add(1);
			Delay::new(FINALITY_RECONCILE_BACKOFF).await;
		}
	}

	async fn activate_header(&mut self, header: Block::Header) -> Result<(), TimeoutRequestError> {
		let parent_hash = header.hash();
		let parent_number = *header.number();
		if self.active.as_ref().is_some_and(|round| {
			let context = &round.context;
			context.parent_hash == parent_hash
				&& context.parent_number == parent_number
				&& self
					.candidates
					.tc_view(parent_hash)
					.is_none_or(|view| view <= context.current_view)
		}) {
			return Ok(());
		}

		let authorities =
			self.client.runtime_api().grandpa_authorities(parent_hash).map_err(|error| {
				TimeoutRequestError::Internal(format!(
					"failed to read GRANDPA authorities at {parent_hash:?}: {error}",
				))
			})?;
		let set_id = self.client.runtime_api().current_set_id(parent_hash).map_err(|error| {
			TimeoutRequestError::Internal(format!(
				"failed to read GRANDPA set id at {parent_hash:?}: {error}",
			))
		})?;
		let authority_set_hash = authority_set_commitment(&authorities)
			.map_err(|error| TimeoutRequestError::Internal(error.to_string()))?;
		let voters = VoterSet::new(authorities.iter().cloned())
			.ok_or_else(|| TimeoutRequestError::Internal("invalid GRANDPA authority set".into()))?;
		let authorities: AuthorityList = voters
			.iter()
			.map(|(authority, info)| (authority.clone(), info.weight().get()))
			.collect();
		let base_view = if parent_number.is_zero() {
			0
		} else {
			find_pre_digest::<Block>(&header)
				.map_err(|error| TimeoutRequestError::Internal(error.to_string()))?
				.checked_add(1)
				.ok_or(TimeoutRequestError::ViewExhausted)?
		};
		let mut context = ActiveContext {
			genesis_hash: self.genesis_hash,
			parent_hash,
			parent_number,
			set_id,
			current_view: base_view,
			authority_set_hash,
			authorities,
			voters,
		};

		// CandidateStore is the only persistent source of the certified view and its TC.
		let _import_guard = self.candidates.import_lock.lock().await;
		let info = self.client.info();
		if info.finalized_hash != parent_hash || info.finalized_number != parent_number {
			return Err(TimeoutRequestError::ContextMismatch);
		}
		let mut highest_certificate = None;
		if let Some(snapshot) = self.candidates.snapshot(parent_hash) {
			if snapshot.tc_view > base_view {
				let certificate = snapshot.tc.ok_or_else(|| {
					TimeoutRequestError::Internal(format!(
						"certified SDF view {} has no persisted timeout certificate",
						snapshot.tc_view,
					))
				})?;
				let verified = verify_certificate(&context, certificate).map_err(|_| {
					TimeoutRequestError::Internal(
						"CandidateStore contains an invalid timeout certificate".into(),
					)
				})?;
				if verified.certificate.certified_view() != Some(snapshot.tc_view) {
					return Err(TimeoutRequestError::Internal(
						"CandidateStore contains an invalid timeout certificate".into(),
					));
				}
				context.current_view = snapshot.tc_view;
				highest_certificate = Some(verified.certificate);
			}
		}
		let info = self.client.info();
		if info.finalized_hash != parent_hash || info.finalized_number != parent_number {
			return Err(TimeoutRequestError::ContextMismatch);
		}
		drop(_import_guard);

		log::debug!(
			target: LOG_TARGET,
			"Activated timeout context for finalized parent {parent_hash:?} at view {} with GRANDPA set {set_id}",
			context.current_view,
		);
		self.active = Some(ActiveRound {
			context: context.clone(),
			local_votes: Vec::new(),
			accumulator: VoteAccumulator::default(),
		});
		self.validator.update_context(context.gossip_context());
		if let Some(certificate) = highest_certificate {
			self.notify(certificate.clone());
			self.gossip(TimeoutMessage::Certificate(certificate), true);
		}
		Ok(())
	}

	async fn handle_command(&mut self, command: Command<Block>) {
		match command {
			Command::WaitUntilReady { response } => {
				let result = if self.needs_reconcile() {
					self.refresh_best_finalized().await
				} else {
					Ok(())
				};
				let _ = response.send(result);
			},
			Command::RequestTimeout { parent_hash, view, set_id, response } => {
				let result = self.request_timeout(parent_hash, view, set_id).await;
				let _ = response.send(result);
			},
			Command::Subscribe { subscriber } => {
				let highest_certificate = self.active.as_ref().and_then(|round| {
					self.candidates
						.snapshot(round.context.parent_hash)
						.and_then(|snapshot| snapshot.tc)
				});
				register_subscriber::<Block>(
					&mut self.subscribers,
					highest_certificate.as_ref(),
					subscriber,
				);
			},
		}
	}

	async fn request_timeout(
		&mut self,
		parent_hash: Block::Hash,
		view: View,
		set_id: SetId,
	) -> Result<(), TimeoutRequestError> {
		if self.needs_reconcile() {
			self.refresh_best_finalized().await?;
		}
		let import_lock = self.candidates.import_lock.clone();
		let import_guard = import_lock.lock().await;
		let context = self
			.active
			.as_ref()
			.map(|round| round.context.clone())
			.ok_or(TimeoutRequestError::ContextMismatch)?;
		if context.parent_hash != parent_hash || context.set_id != set_id {
			return Err(TimeoutRequestError::ContextMismatch);
		}
		if context.current_view != view {
			return Err(TimeoutRequestError::WrongView {
				requested: view,
				active: context.current_view,
			});
		}
		if view.checked_add(1).is_none() {
			return Err(TimeoutRequestError::ViewExhausted);
		}
		let info = self.client.info();
		let candidate = self
			.candidates
			.snapshot(parent_hash)
			.ok_or(TimeoutRequestError::ContextMismatch)?;
		if info.finalized_hash != parent_hash
			|| info.finalized_number != context.parent_number
			|| candidate.has_candidate
			|| candidate.tc_view != view
		{
			return Err(TimeoutRequestError::ContextMismatch);
		}

		let newly_signed = if self.active.as_ref().is_none_or(|round| round.local_votes.is_empty())
		{
			let keystore = self.keystore.as_ref().ok_or(TimeoutRequestError::NotAuthority)?;
			let statement = context.statement(view);
			let mut verified_votes = Vec::new();
			for (authority, _) in &context.authorities {
				match sign_timeout_vote(statement.clone(), authority, keystore) {
					Ok(vote) => {
						let weight = vote_weight_if_valid(&context, &vote).ok_or_else(|| {
							TimeoutRequestError::Internal(
								"keystore produced an invalid timeout vote".into(),
							)
						})?;
						verified_votes.push((vote, weight));
					},
					Err(TimeoutSigningError::MissingKey(_)) => {},
					Err(error) => return Err(TimeoutRequestError::Internal(error.to_string())),
				}
			}
			if verified_votes.is_empty() {
				return Err(TimeoutRequestError::NotAuthority);
			}
			Some(verified_votes)
		} else {
			None
		};
		let info = self.client.info();
		if info.finalized_hash != parent_hash || info.finalized_number != context.parent_number {
			return Err(TimeoutRequestError::ContextMismatch);
		}
		if let Some(verified_votes) = newly_signed {
			let round = self.active.as_mut().ok_or(TimeoutRequestError::ContextMismatch)?;
			for (vote, weight) in verified_votes {
				round.accumulator.insert_verified(vote.clone(), weight)?;
				round.local_votes.push(vote);
			}
		}

		let local_votes = self
			.active
			.as_ref()
			.map(|round| round.local_votes.clone())
			.ok_or(TimeoutRequestError::ContextMismatch)?;
		for vote in local_votes {
			self.gossip(TimeoutMessage::Vote(vote), false);
		}
		drop(import_guard);
		self.try_form_certificate(&context).await?;
		Ok(())
	}

	async fn handle_message(&mut self, notification: sc_network_gossip::TopicNotification) {
		let Ok(message) = TimeoutMessage::<Block::Hash, NumberFor<Block>>::decode_all(
			&mut &notification.message[..],
		) else {
			return;
		};
		let Some(context) = self.active.as_ref().map(|round| round.context.clone()) else { return };
		let relevance = TimeoutGossipValidator::<Block, Network>::message_relevance(
			&context.gossip_context(),
			&message,
		);
		match message {
			TimeoutMessage::Vote(vote) => {
				if relevance != MessageRelevance::CurrentVote {
					return;
				}
				let Some(weight) = vote_weight_if_valid(&context, &vote) else {
					self.validator.report_invalid(notification.sender);
					return;
				};
				let Some(round) = self.active.as_mut() else { return };
				match round.accumulator.insert_verified(vote.clone(), weight) {
					Ok(true) => self.gossip(TimeoutMessage::Vote(vote), false),
					Ok(false) => return,
					Err(error) => {
						log::warn!(target: LOG_TARGET, "Unable to record timeout vote: {error}");
						return;
					},
				}
				if let Err(error) = self.try_form_certificate(&context).await {
					log::warn!(target: LOG_TARGET, "Unable to form timeout certificate: {error}");
				}
			},
			TimeoutMessage::Certificate(certificate) => {
				if relevance != MessageRelevance::AdvancingCertificate {
					return;
				}
				let verified = match verify_certificate(&context, certificate) {
					Ok(verified) => verified,
					Err(_) => {
						self.validator.report_invalid(notification.sender);
						return;
					},
				};
				if let Err(error) = self.apply_verified_certificate(verified).await {
					log::warn!(target: LOG_TARGET, "Unable to persist timeout certificate: {error}");
				}
			},
		}
	}

	async fn try_form_certificate(
		&mut self,
		context: &ActiveContext<Block>,
	) -> Result<(), TimeoutRequestError> {
		let Some(certificate) =
			self.active.as_ref().and_then(|round| round.accumulator.certificate(context))
		else {
			return Ok(());
		};
		self.apply_verified_certificate(certificate).await
	}

	async fn apply_verified_certificate(
		&mut self,
		verified: VerifiedCertificate<Block>,
	) -> Result<(), TimeoutRequestError> {
		let import_lock = self.candidates.import_lock.clone();
		let import_guard = import_lock.lock().await;
		let mut context = self
			.active
			.as_ref()
			.map(|round| round.context.clone())
			.ok_or(TimeoutRequestError::ContextMismatch)?;
		if !verified.matches(&context) {
			return Err(TimeoutRequestError::ContextMismatch);
		}
		let certificate = verified.certificate;
		let certified_view =
			certificate.certified_view().ok_or(TimeoutRequestError::ViewExhausted)?;
		if certified_view <= context.current_view {
			return Ok(());
		}
		let info = self.client.info();
		if info.finalized_hash != context.parent_hash
			|| info.finalized_number != context.parent_number
		{
			return Err(TimeoutRequestError::ContextMismatch);
		}
		let canonical = self
			.candidates
			.snapshot(context.parent_hash)
			.ok_or(TimeoutRequestError::ContextMismatch)?;
		if canonical.tc_view != context.current_view {
			drop(import_guard);
			return self.refresh_best_finalized().await;
		}

		let candidate_update = self
			.candidates
			.prepare_install_tc(context.parent_hash, certificate.clone())
			.ok_or(TimeoutRequestError::ContextMismatch)?;
		candidate_update
			.persist(self.client.as_ref())
			.map_err(|error| TimeoutRequestError::Internal(error.to_string()))?;
		let info = self.client.info();
		if info.finalized_hash != context.parent_hash
			|| info.finalized_number != context.parent_number
		{
			self.candidates
				.clear_persisted(self.client.as_ref())
				.map_err(|error| TimeoutRequestError::Internal(error.to_string()))?;
			return Err(TimeoutRequestError::ContextMismatch);
		}
		candidate_update.commit(&self.candidates);
		context.current_view = certified_view;
		self.active = Some(ActiveRound {
			context: context.clone(),
			local_votes: Vec::new(),
			accumulator: VoteAccumulator::default(),
		});
		self.validator.update_context(context.gossip_context());
		drop(import_guard);
		self.notify(certificate.clone());
		self.gossip(TimeoutMessage::Certificate(certificate), true);
		log::info!(
			target: LOG_TARGET,
			"⏱️ Certified SDF view {certified_view} for finalized parent {:?}",
			context.parent_hash,
		);
		Ok(())
	}

	fn notify(&mut self, certificate: TimeoutCertificateStreamItem<Block>) {
		self.subscribers
			.retain(|subscriber| subscriber.unbounded_send(certificate.clone()).is_ok());
	}

	fn gossip(&mut self, message: TimeoutMessage<Block::Hash, NumberFor<Block>>, force: bool) {
		self.gossip_engine.gossip_message(self.topic, message.encode(), force);
	}

	fn rebroadcast(&mut self) {
		let certificate = self.active.as_ref().and_then(|round| {
			self.candidates
				.snapshot(round.context.parent_hash)
				.and_then(|snapshot| snapshot.tc)
		});
		if let Some(certificate) = certificate {
			self.gossip(TimeoutMessage::Certificate(certificate), true);
		}
		let local_votes =
			self.active.as_ref().map(|round| round.local_votes.clone()).unwrap_or_default();
		for vote in local_votes {
			self.gossip(TimeoutMessage::Vote(vote), true);
		}
	}
}

/// Build the timeout handle and its long-running network/pacemaker future.
///
/// The returned future must be spawned as an essential task. It tracks finalized heads, validates
/// all incoming timeout messages before gossiping them, aggregates votes on every node, installs
/// the highest TC in [`CandidateStore`], and periodically re-advertises canonical TCs and in-memory
/// local votes.
pub fn build_timeout_network<Block, Client, Network, SyncService>(
	TimeoutNetworkParams {
		client,
		candidates,
		genesis_hash,
		keystore,
		network,
		sync,
		notification_service,
		protocol_name,
		registry,
		rebroadcast_interval,
	}: TimeoutNetworkParams<Block, Client, Network, SyncService>,
) -> (TimeoutHandle<Block>, impl std::future::Future<Output = ()> + Send)
where
	Block: BlockT + 'static,
	Client: BlockchainEvents<Block>
		+ HeaderBackend<Block>
		+ ProvideRuntimeApi<Block>
		+ AuxStore
		+ Send
		+ Sync
		+ 'static,
	Client::Api: GrandpaApi<Block>,
	Network: sc_network_gossip::Network<Block> + NetworkPeers + Clone + Send + Sync + 'static,
	SyncService: sc_network_gossip::Syncing<Block> + Clone + Send + 'static,
{
	let topic = timeout_topic::<Block>();
	let validator = Arc::new(TimeoutGossipValidator::new(topic, network.clone()));
	let mut gossip_engine = GossipEngine::new(
		network,
		sync,
		notification_service,
		protocol_name,
		validator.clone(),
		registry.as_ref(),
	);
	let incoming = gossip_engine.messages_for(topic);
	let (command_sender, commands) = mpsc::unbounded();
	let handle = TimeoutHandle { commands: command_sender.clone() };
	let worker = TimeoutNetworkWorker {
		client,
		candidates,
		genesis_hash,
		keystore,
		active: None,
		validator,
		gossip_engine,
		incoming,
		commands,
		_command_keepalive: command_sender,
		subscribers: Vec::new(),
		topic,
		rebroadcast_interval: if rebroadcast_interval.is_zero() {
			DEFAULT_REBROADCAST_INTERVAL
		} else {
			rebroadcast_interval
		},
	};
	(handle, worker.run())
}

#[cfg(test)]
mod tests {
	use super::*;
	use sp_consensus_grandpa::AuthorityPair;
	use sp_core::H256;
	use substrate_test_runtime_client::runtime::Block;

	fn active_context(current_view: View) -> ActiveContext<Block> {
		let pair = AuthorityPair::from_seed(&[7; 32]);
		let authorities = vec![(pair.public(), 1)];
		let voters = VoterSet::new(authorities.iter().cloned()).unwrap();
		ActiveContext {
			genesis_hash: H256::repeat_byte(1),
			parent_hash: H256::repeat_byte(2),
			parent_number: 42,
			set_id: 3,
			current_view,
			authority_set_hash: authority_set_commitment(&authorities).unwrap(),
			authorities,
			voters,
		}
	}

	#[test]
	fn future_votes_are_rejected_but_future_certificates_enable_catch_up() {
		let context = active_context(5);
		let pair = AuthorityPair::from_seed(&[7; 32]);
		let current_vote = SignedTimeoutVote {
			statement: context.statement(5),
			signed: crate::timeout::SignedTimeout {
				authority: context.authorities[0].0.clone(),
				signature: pair.sign(&context.statement(5).encode()),
			},
		};
		let mut future_vote = current_vote.clone();
		future_vote.statement = context.statement(6);
		let mut wrong_domain_vote = current_vote.clone();
		wrong_domain_vote.statement.domain = [0; 14];
		wrong_domain_vote.signed.signature =
			pair.sign(&wrong_domain_vote.statement.signing_payload());

		assert_eq!(vote_weight_if_valid(&context, &current_vote), Some(1));
		assert_eq!(vote_weight_if_valid(&context, &future_vote), None);
		assert_eq!(vote_weight_if_valid(&context, &wrong_domain_vote), None);
		assert_eq!(
			TimeoutGossipValidator::<Block, ()>::message_relevance(
				&context.gossip_context(),
				&TimeoutMessage::Vote(current_vote.clone()),
			),
			MessageRelevance::CurrentVote,
		);
		assert_eq!(
			TimeoutGossipValidator::<Block, ()>::message_relevance(
				&context.gossip_context(),
				&TimeoutMessage::Vote(future_vote),
			),
			MessageRelevance::Irrelevant,
		);
		// Admission deliberately checks only relevance. The worker must still run the full vote
		// validation above before putting a vote into the accumulator or gossip cache.
		assert_eq!(
			TimeoutGossipValidator::<Block, ()>::message_relevance(
				&context.gossip_context(),
				&TimeoutMessage::Vote(wrong_domain_vote),
			),
			MessageRelevance::CurrentVote,
		);

		let latest = TimeoutCertificate { statement: context.statement(4), signatures: Vec::new() };
		let future = TimeoutCertificate { statement: context.statement(9), signatures: Vec::new() };
		let stale = TimeoutCertificate { statement: context.statement(3), signatures: Vec::new() };
		assert_eq!(
			TimeoutGossipValidator::<Block, ()>::message_relevance(
				&context.gossip_context(),
				&TimeoutMessage::Certificate(latest),
			),
			MessageRelevance::CurrentCertificate,
		);
		assert_eq!(
			TimeoutGossipValidator::<Block, ()>::message_relevance(
				&context.gossip_context(),
				&TimeoutMessage::Certificate(future),
			),
			MessageRelevance::AdvancingCertificate,
		);
		assert_eq!(
			TimeoutGossipValidator::<Block, ()>::message_relevance(
				&context.gossip_context(),
				&TimeoutMessage::Certificate(stale),
			),
			MessageRelevance::Irrelevant,
		);
	}

	#[test]
	fn verified_votes_are_deduplicated_in_the_accumulator() {
		let context = active_context(5);
		let pair = AuthorityPair::from_seed(&[7; 32]);
		let vote = SignedTimeoutVote {
			statement: context.statement(5),
			signed: crate::timeout::SignedTimeout {
				authority: pair.public(),
				signature: pair.sign(&context.statement(5).encode()),
			},
		};
		let mut invalid = vote.clone();
		invalid.signed.signature =
			AuthorityPair::from_seed(&[8; 32]).sign(&invalid.statement.signing_payload());
		assert_eq!(vote_weight_if_valid(&context, &invalid), None);

		let weight = vote_weight_if_valid(&context, &vote).unwrap();
		let mut accumulator = VoteAccumulator::default();
		assert!(accumulator.insert_verified(vote.clone(), weight).unwrap());
		assert!(!accumulator.insert_verified(vote, weight).unwrap());

		assert_eq!(accumulator.votes.len(), 1);
		assert_eq!(accumulator.weight, 1);
		assert!(accumulator.has_quorum(&context));
	}

	#[test]
	fn a_late_subscription_replays_the_highest_certificate() {
		let context = active_context(5);
		let certificate =
			TimeoutCertificate { statement: context.statement(4), signatures: Vec::new() };
		let (sender, mut subscription) = mpsc::unbounded();
		let mut subscribers = Vec::new();
		register_subscriber::<Block>(&mut subscribers, Some(&certificate), sender);

		assert_eq!(futures::executor::block_on(subscription.next()), Some(certificate));
		assert_eq!(subscribers.len(), 1);
	}
}
