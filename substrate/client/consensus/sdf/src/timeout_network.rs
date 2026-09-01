// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Networking, aggregation, and persistence for SDF timeout certificates.

use std::{collections::BTreeMap, marker::PhantomData, sync::Arc, time::Duration};

use codec::{Decode, DecodeAll, Encode};
use finality_grandpa::voter_set::VoterSet;
use futures::{
	channel::{mpsc, oneshot},
	FutureExt, StreamExt,
};
use futures_timer::Delay;
use parking_lot::{Mutex, RwLock};
use prometheus_endpoint::Registry;
use sc_client_api::{backend::AuxStore, BlockchainEvents};
use sc_network::{
	types::ProtocolName, NetworkBackend, NetworkPeers, NotificationService, ReputationChange,
};
use sc_network_gossip::{
	GossipEngine, MessageIntent, ValidationResult, Validator, ValidatorContext,
};
use sc_network_types::PeerId;
use sp_api::ProvideRuntimeApi;
use sp_blockchain::HeaderBackend;
use sp_consensus_grandpa::{AuthorityId, AuthorityList, AuthorityPair, GrandpaApi, SetId};
use sp_core::Pair;
use sp_keystore::KeystorePtr;
use sp_runtime::traits::{Block as BlockT, Hash as HashT, Header as HeaderT, NumberFor, Zero};

use crate::{
	candidate_store::{certified_candidate_auxiliary, certified_candidate_auxiliary_key},
	find_pre_digest,
	timeout::{
		assemble_timeout_certificate, authority_set_commitment, sign_timeout_vote,
		verify_timeout_certificate, SignedTimeoutVote, TimeoutCertificate, TimeoutContext,
		TimeoutMessage, TimeoutSigningError, TimeoutStatement, TimeoutValidationError,
		TIMEOUT_DOMAIN,
	},
	CandidateStore, View,
};

const LOG_TARGET: &str = "sdf::timeout-network";
const TIMEOUT_STATE_KEY: &[u8] = b"sdf/timeout-state/v1";
const MAX_TIMEOUT_MESSAGE_SIZE: usize = 256 * 1024;
const DEFAULT_REBROADCAST_INTERVAL: Duration = Duration::from_secs(30);
const FINALITY_RECONCILE_BACKOFF: Duration = Duration::from_millis(10);

const BAD_PACKET: ReputationChange = ReputationChange::new(-500, "SDF timeout: bad packet");
const INVALID_MESSAGE: ReputationChange =
	ReputationChange::new(-1000, "SDF timeout: invalid signature or certificate");
const VALID_MESSAGE: ReputationChange = ReputationChange::new(50, "SDF timeout: valid message");

/// Return the chain-specific SDF timeout notification protocol name.
pub fn timeout_protocol_name<Hash: AsRef<[u8]>>(
	genesis_hash: &Hash,
	fork_id: Option<&str>,
) -> ProtocolName {
	let genesis = genesis_hash
		.as_ref()
		.iter()
		.map(|byte| format!("{byte:02x}"))
		.collect::<String>();
	match fork_id {
		Some(fork_id) => format!("/{genesis}/{fork_id}/sdf-timeout/1").into(),
		None => format!("/{genesis}/sdf-timeout/1").into(),
	}
}

/// Build the network notification-set configuration used by SDF timeout gossip.
pub fn timeout_peers_set_config<B, N>(
	protocol_name: ProtocolName,
	metrics: sc_network::service::NotificationMetrics,
	peer_store_handle: Arc<dyn sc_network::peer_store::PeerStoreProvider>,
) -> (N::NotificationProtocolConfig, Box<dyn NotificationService>)
where
	B: BlockT,
	N: NetworkBackend<B, B::Hash>,
{
	N::notification_config(
		protocol_name,
		Vec::new(),
		MAX_TIMEOUT_MESSAGE_SIZE as u64,
		None,
		sc_network::config::SetConfig {
			in_peers: 25,
			out_peers: 25,
			reserved_nodes: Vec::new(),
			non_reserved_mode: sc_network::config::NonReservedPeerMode::Accept,
		},
		metrics,
		peer_store_handle,
	)
}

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
	/// A runtime, signing, encoding, or auxiliary-database operation failed.
	#[error("{0}")]
	Internal(String),
}

/// Stream returned by [`TimeoutHandle::subscribe`].
pub type TimeoutCertificateStream<Block> =
	mpsc::UnboundedReceiver<TimeoutCertificate<<Block as BlockT>::Hash, NumberFor<Block>>>;

#[derive(Clone)]
struct SharedState<Block: BlockT> {
	parent_hash: Option<Block::Hash>,
	current_view: Option<View>,
	highest_certificate: Option<TimeoutCertificate<Block::Hash, NumberFor<Block>>>,
}

impl<Block: BlockT> Default for SharedState<Block> {
	fn default() -> Self {
		Self { parent_hash: None, current_view: None, highest_certificate: None }
	}
}

enum Command<Block: BlockT> {
	WaitUntilReady {
		response: oneshot::Sender<Result<(), TimeoutRequestError>>,
	},
	RequestTimeout {
		parent_hash: Block::Hash,
		parent_number: NumberFor<Block>,
		view: View,
		set_id: SetId,
		response: oneshot::Sender<Result<(), TimeoutRequestError>>,
	},
}

/// Cloneable interface between the view scheduler and the timeout pacemaker.
#[derive(Clone)]
pub struct TimeoutHandle<Block: BlockT> {
	commands: mpsc::UnboundedSender<Command<Block>>,
	shared: Arc<RwLock<SharedState<Block>>>,
	subscribers: Arc<Mutex<Vec<mpsc::UnboundedSender<TimeoutCertificateStreamItem<Block>>>>>,
}

type TimeoutCertificateStreamItem<Block> =
	TimeoutCertificate<<Block as BlockT>::Hash, NumberFor<Block>>;

impl<Block: BlockT> TimeoutHandle<Block> {
	/// Wait until persisted timeout state has been reconciled with the current finalized parent.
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
	/// Repeating an identical request is idempotent and only re-gossips the persisted vote. The
	/// request fails if finality, the authority set, or the certified view changed in the meantime.
	pub async fn request_timeout(
		&self,
		parent_hash: Block::Hash,
		parent_number: NumberFor<Block>,
		view: View,
		set_id: SetId,
	) -> Result<(), TimeoutRequestError> {
		let (response, result) = oneshot::channel();
		self.commands
			.unbounded_send(Command::RequestTimeout {
				parent_hash,
				parent_number,
				view,
				set_id,
				response,
			})
			.map_err(|_| TimeoutRequestError::WorkerClosed)?;
		result.await.map_err(|_| TimeoutRequestError::WorkerClosed)?
	}

	/// Subscribe to fully verified certificates, including the current highest certificate.
	pub fn subscribe(&self) -> TimeoutCertificateStream<Block> {
		let (sender, receiver) = mpsc::unbounded();
		let mut subscribers = self.subscribers.lock();
		if let Some(certificate) = self.shared.read().highest_certificate.clone() {
			let _ = sender.unbounded_send(certificate);
		}
		subscribers.push(sender);
		receiver
	}

	/// Return the highest certificate known for `parent_hash`.
	pub fn highest_tc(
		&self,
		parent_hash: Block::Hash,
	) -> Option<TimeoutCertificate<Block::Hash, NumberFor<Block>>> {
		let shared = self.shared.read();
		(shared.parent_hash == Some(parent_hash))
			.then(|| shared.highest_certificate.clone())
			.flatten()
	}

	/// Return the currently certified view for `parent_hash`.
	pub fn current_view(&self, parent_hash: Block::Hash) -> Option<View> {
		let shared = self.shared.read();
		(shared.parent_hash == Some(parent_hash))
			.then_some(shared.current_view)
			.flatten()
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
	/// Interval used to force-rebroadcast the highest TC and outstanding local votes.
	pub rebroadcast_interval: Duration,
	/// Block type marker.
	pub _marker: PhantomData<Block>,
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
			_marker: PhantomData,
		}
	}
}

#[derive(Clone, Debug)]
struct ActiveContext<Block: BlockT> {
	genesis_hash: Block::Hash,
	parent_hash: Block::Hash,
	parent_number: NumberFor<Block>,
	set_id: SetId,
	base_view: View,
	current_view: View,
	authority_set_hash: [u8; 32],
	threshold: u64,
	authorities: AuthorityList,
	authority_weights: BTreeMap<AuthorityId, u64>,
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
}

#[derive(Clone, Debug, Encode, Decode)]
struct PersistedTimeoutState<Hash, Number> {
	parent_hash: Hash,
	parent_number: Number,
	set_id: SetId,
	authority_set_hash: [u8; 32],
	local_votes: Vec<SignedTimeoutVote<Hash, Number>>,
	highest_certificate: Option<TimeoutCertificate<Hash, Number>>,
}

struct TimeoutStore<Block: BlockT, Client> {
	client: Arc<Client>,
	_marker: PhantomData<Block>,
}

#[derive(Debug, thiserror::Error)]
enum TimeoutStoreLoadError {
	#[error(transparent)]
	Backend(#[from] sp_blockchain::Error),
	#[error("failed to decode persisted SDF timeout state: {0}")]
	Decode(codec::Error),
}

impl<Block: BlockT, Client: AuxStore> TimeoutStore<Block, Client> {
	fn new(client: Arc<Client>) -> Self {
		Self { client, _marker: PhantomData }
	}

	fn load(
		&self,
	) -> Result<Option<PersistedTimeoutState<Block::Hash, NumberFor<Block>>>, TimeoutStoreLoadError>
	{
		self.client
			.get_aux(TIMEOUT_STATE_KEY)
			.map_err(TimeoutStoreLoadError::Backend)?
			.map(|encoded| {
				PersistedTimeoutState::decode_all(&mut &encoded[..])
					.map_err(TimeoutStoreLoadError::Decode)
			})
			.transpose()
	}

	fn persist(
		&self,
		state: &PersistedTimeoutState<Block::Hash, NumberFor<Block>>,
	) -> Result<(), TimeoutRequestError> {
		let encoded = state.encode();
		let insert = (TIMEOUT_STATE_KEY, &encoded[..]);
		self.client
			.insert_aux([&insert], [])
			.map_err(|error| TimeoutRequestError::Internal(error.to_string()))
	}

	fn persist_with_candidate(
		&self,
		state: &PersistedTimeoutState<Block::Hash, NumberFor<Block>>,
		candidate: Option<(Vec<u8>, Vec<u8>)>,
	) -> Result<(), TimeoutRequestError> {
		let timeout_encoded = state.encode();
		let timeout_insert = (TIMEOUT_STATE_KEY, &timeout_encoded[..]);
		if let Some((candidate_key, candidate_encoded)) = candidate.as_ref() {
			let candidate_insert = (&candidate_key[..], &candidate_encoded[..]);
			self.client
				.insert_aux([&timeout_insert, &candidate_insert], [])
				.map_err(|error| TimeoutRequestError::Internal(error.to_string()))
		} else {
			self.client
				.insert_aux([&timeout_insert], [])
				.map_err(|error| TimeoutRequestError::Internal(error.to_string()))
		}
	}

	fn clear(&self) -> Result<(), TimeoutRequestError> {
		let key = TIMEOUT_STATE_KEY;
		self.client
			.insert_aux([], [&key])
			.map_err(|error| TimeoutRequestError::Internal(error.to_string()))
	}

	fn clear_with_candidate(&self) -> Result<(), TimeoutRequestError> {
		let timeout_key = TIMEOUT_STATE_KEY;
		let candidate_key = certified_candidate_auxiliary_key();
		self.client
			.insert_aux([], [&timeout_key, &candidate_key])
			.map_err(|error| TimeoutRequestError::Internal(error.to_string()))
	}
}

fn timeout_topic<Block: BlockT>() -> Block::Hash {
	<<Block::Header as HeaderT>::Hashing as HashT>::hash(b"sdf-timeout-v1")
}

fn vote_is_valid<Block: BlockT>(
	context: &ActiveContext<Block>,
	vote: &SignedTimeoutVote<Block::Hash, NumberFor<Block>>,
) -> bool {
	vote_weight_if_valid(context, vote).is_some()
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
	let weight = context.authority_weights.get(&vote.signed.authority).copied()?;
	AuthorityPair::verify(
		&vote.signed.signature,
		&statement.signing_payload(),
		&vote.signed.authority,
	)
	.then_some(weight)
}

fn certificate_is_valid<Block: BlockT>(
	context: &ActiveContext<Block>,
	certificate: &TimeoutCertificate<Block::Hash, NumberFor<Block>>,
) -> bool {
	context.matches_statement(&certificate.statement)
		&& certificate.signatures.len() <= context.authorities.len()
		&& verify_timeout_certificate(
			certificate,
			&context.timeout_context(certificate.statement.timed_out_view),
			&context.authorities,
		)
		.is_ok()
}

struct TimeoutGossipValidator<Block: BlockT, Network> {
	topic: Block::Hash,
	context: Arc<RwLock<Option<ActiveContext<Block>>>>,
	network: Network,
}

impl<Block: BlockT, Network> TimeoutGossipValidator<Block, Network> {
	fn new(
		topic: Block::Hash,
		context: Arc<RwLock<Option<ActiveContext<Block>>>>,
		network: Network,
	) -> Self {
		Self { topic, context, network }
	}

	fn update_context(&self, context: ActiveContext<Block>) {
		*self.context.write() = Some(context);
	}

	fn message_retained(
		context: &ActiveContext<Block>,
		message: &TimeoutMessage<Block::Hash, NumberFor<Block>>,
	) -> bool {
		match message {
			TimeoutMessage::Vote(vote) => {
				context.matches_statement(&vote.statement)
					&& vote.statement.timed_out_view == context.current_view
			},
			TimeoutMessage::Certificate(certificate) => {
				context.matches_statement(&certificate.statement)
					&& certificate
						.statement
						.timed_out_view
						.checked_add(1)
						.is_some_and(|view| view >= context.current_view)
			},
		}
	}

	fn message_should_process(
		context: &ActiveContext<Block>,
		message: &TimeoutMessage<Block::Hash, NumberFor<Block>>,
	) -> bool {
		match message {
			TimeoutMessage::Vote(vote) => {
				context.matches_statement(&vote.statement)
					&& vote.statement.timed_out_view == context.current_view
			},
			TimeoutMessage::Certificate(certificate) => {
				context.matches_statement(&certificate.statement)
					&& certificate.certified_view().is_some_and(|view| view > context.current_view)
			},
		}
	}

	fn message_valid(
		context: &ActiveContext<Block>,
		message: &TimeoutMessage<Block::Hash, NumberFor<Block>>,
	) -> bool {
		match message {
			TimeoutMessage::Vote(vote) => vote_is_valid(context, vote),
			TimeoutMessage::Certificate(certificate) => certificate_is_valid(context, certificate),
		}
	}
}

impl<Block, Network> Validator<Block> for TimeoutGossipValidator<Block, Network>
where
	Block: BlockT,
	Network: NetworkPeers + Send + Sync,
{
	fn new_peer(
		&self,
		context: &mut dyn ValidatorContext<Block>,
		who: &PeerId,
		_role: sc_network_common::role::ObservedRole,
	) {
		// The topic retains only live messages. Sending it on connection makes the latest TC and
		// outstanding current-view votes available to a recovering peer immediately.
		context.send_topic(who, self.topic, true);
	}

	fn validate(
		&self,
		context: &mut dyn ValidatorContext<Block>,
		sender: &PeerId,
		data: &[u8],
	) -> ValidationResult<Block::Hash> {
		if data.len() > MAX_TIMEOUT_MESSAGE_SIZE {
			self.network.report_peer(*sender, BAD_PACKET);
			return ValidationResult::Discard;
		}

		let Ok(message) =
			TimeoutMessage::<Block::Hash, NumberFor<Block>>::decode_all(&mut &data[..])
		else {
			self.network.report_peer(*sender, BAD_PACKET);
			return ValidationResult::Discard;
		};

		let active = self.context.read();
		let Some(active) = active.as_ref() else {
			return ValidationResult::Discard;
		};
		// Stale/future votes and certificates for another locally known context are normal under
		// network reordering or finality lag. Drop them neutrally. In particular, an already applied
		// TC must not be verified and rewarded again on every replay.
		if !Self::message_should_process(active, &message) {
			return ValidationResult::Discard;
		}
		if !Self::message_valid(active, &message) {
			self.network.report_peer(*sender, INVALID_MESSAGE);
			return ValidationResult::Discard;
		}

		self.network.report_peer(*sender, VALID_MESSAGE);
		match message {
			TimeoutMessage::Vote(_) => {
				context.broadcast_message(self.topic, data.to_vec(), false);
				ValidationResult::ProcessAndKeep(self.topic)
			},
			// A certificate can arrive in many valid signature subsets for one statement. Let the
			// worker persist and gossip only the first certificate that actually advances its view,
			// rather than retaining every subset in GossipEngine's cache.
			TimeoutMessage::Certificate(_) => ValidationResult::ProcessAndDiscard(self.topic),
		}
	}

	fn message_expired<'a>(&'a self) -> Box<dyn FnMut(Block::Hash, &[u8]) -> bool + 'a> {
		let active = self.context.read();
		Box::new(move |topic, data| {
			if topic != self.topic {
				return true;
			}
			let Some(active) = active.as_ref() else { return true };
			let Ok(message) =
				TimeoutMessage::<Block::Hash, NumberFor<Block>>::decode_all(&mut &data[..])
			else {
				return true;
			};
			!Self::message_retained(active, &message)
		})
	}

	fn message_allowed<'a>(
		&'a self,
	) -> Box<dyn FnMut(&PeerId, MessageIntent, &Block::Hash, &[u8]) -> bool + 'a> {
		let active = self.context.read();
		Box::new(move |_who, intent, topic, data| {
			// The worker owns a slower explicit rebroadcast timer. Suppressing GossipEngine's
			// generic 750ms maintenance rebroadcast avoids flooding every TC signature repeatedly.
			if intent == MessageIntent::PeriodicRebroadcast {
				return false;
			}
			if topic != &self.topic {
				return false;
			}
			let Some(active) = active.as_ref() else { return false };
			TimeoutMessage::<Block::Hash, NumberFor<Block>>::decode_all(&mut &data[..])
				.map(|message| Self::message_retained(active, &message))
				.unwrap_or(false)
		})
	}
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
	store: TimeoutStore<Block, Client>,
	context: Option<ActiveContext<Block>>,
	local_votes: Vec<SignedTimeoutVote<Block::Hash, NumberFor<Block>>>,
	votes: BTreeMap<AuthorityId, SignedTimeoutVote<Block::Hash, NumberFor<Block>>>,
	votes_weight: u64,
	highest_certificate: Option<TimeoutCertificate<Block::Hash, NumberFor<Block>>>,
	validator: Arc<TimeoutGossipValidator<Block, Network>>,
	gossip_engine: GossipEngine<Block>,
	incoming: mpsc::Receiver<sc_network_gossip::TopicNotification>,
	commands: mpsc::UnboundedReceiver<Command<Block>>,
	_command_keepalive: mpsc::UnboundedSender<Command<Block>>,
	shared: Arc<RwLock<SharedState<Block>>>,
	subscribers: Arc<Mutex<Vec<mpsc::UnboundedSender<TimeoutCertificateStreamItem<Block>>>>>,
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
		let mut next_rebroadcast = std::time::Instant::now()
			.checked_add(self.rebroadcast_interval)
			.unwrap_or_else(|| std::time::Instant::now() + DEFAULT_REBROADCAST_INTERVAL);

		loop {
			let event = {
				let command = self.commands.next().fuse();
				let incoming = self.incoming.next().fuse();
				let finalized = finality.next().fuse();
				let rebroadcast = Delay::new(
					next_rebroadcast.saturating_duration_since(std::time::Instant::now()),
				)
				.fuse();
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
				WorkerEvent::Message(notification) => {
					self.handle_message(notification.message).await
				},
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
					// Also poll chain info periodically as a recovery path for a dropped notification.
					if let Err(error) = self.refresh_best_finalized().await {
						let info = self.client.info();
						let still_current = self.context.as_ref().is_some_and(|context| {
							context.parent_hash == info.finalized_hash
								&& context.parent_number == info.finalized_number
						});
						if !still_current {
							log::error!(
								target: LOG_TARGET,
								"Unable to reconcile timeout context with finalized head {:?}: {error}; terminating SDF timeout task",
								info.finalized_hash,
							);
							return;
						}
						log::debug!(target: LOG_TARGET, "Unable to refresh timeout context: {error}");
					}
					// If forming or persisting a TC failed transiently after quorum was reached,
					// periodically retry it even when no new unique vote arrives.
					if let Some(context) = self.context.clone() {
						if self.votes_weight >= context.threshold {
							if let Err(error) = self.try_form_certificate(&context).await {
								log::warn!(
									target: LOG_TARGET,
									"Unable to retry timeout certificate formation: {error}",
								);
							}
						}
					}
					self.rebroadcast();
					next_rebroadcast = std::time::Instant::now()
						.checked_add(self.rebroadcast_interval)
						.unwrap_or_else(|| {
							std::time::Instant::now() + DEFAULT_REBROADCAST_INTERVAL
						});
				},
				WorkerEvent::Stopped(component) => {
					log::error!(target: LOG_TARGET, "{component} stopped; terminating SDF timeout task");
					return;
				},
			}
		}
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
					let context_matches = self.context.as_ref().is_some_and(|context| {
						context.parent_hash == target.finalized_hash
							&& context.parent_number == target.finalized_number
					});
					if latest.finalized_hash == target.finalized_hash
						&& latest.finalized_number == target.finalized_number
						&& context_matches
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
		if self.context.as_ref().is_some_and(|context| {
			context.parent_hash == parent_hash
				&& context.parent_number == parent_number
				&& self
					.candidates
					.certified_view(parent_hash)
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
		let threshold = voters.threshold().get();
		let authorities: AuthorityList = voters
			.iter()
			.map(|(authority, info)| (authority.clone(), info.weight().get()))
			.collect();
		let authority_weights = authorities.iter().cloned().collect();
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
			base_view,
			current_view: base_view,
			authority_set_hash,
			threshold,
			authorities,
			authority_weights,
		};

		let persisted = match self.store.load() {
			Ok(persisted) => persisted,
			Err(TimeoutStoreLoadError::Decode(error)) => {
				log::warn!(
					target: LOG_TARGET,
					"Discarding corrupt persisted SDF timeout state: {error}",
				);
				self.store.clear()?;
				None
			},
			Err(TimeoutStoreLoadError::Backend(error)) => {
				return Err(TimeoutRequestError::Internal(error.to_string()))
			},
		};
		let mut local_votes = Vec::new();
		let mut highest_certificate = None;
		if let Some(persisted) = persisted {
			if persisted.parent_hash == context.parent_hash
				&& persisted.parent_number == context.parent_number
				&& persisted.set_id == context.set_id
				&& persisted.authority_set_hash == context.authority_set_hash
			{
				if let Some(certificate) = persisted.highest_certificate {
					if certificate_is_valid(&context, &certificate) {
						if let Some(certified_view) = certificate.certified_view() {
							if certified_view >= context.base_view {
								context.current_view = certified_view;
								highest_certificate = Some(certificate);
							}
						}
					}
				}
				local_votes = persisted
					.local_votes
					.into_iter()
					.filter(|vote| {
						vote.statement.timed_out_view == context.current_view
							&& vote_is_valid(&context, vote)
					})
					.collect();
			} else if let Err(error) = self.store.clear() {
				log::warn!(target: LOG_TARGET, "Unable to clear stale timeout state: {error}");
			}
		}

		// CandidateStore is the canonical state consumed by both the scheduler and GRANDPA. Reconcile
		// a TC recovered from either auxiliary record before publishing this network context.
		let _import_guard = self.candidates.import_lock.lock().await;
		let info = self.client.info();
		if info.finalized_hash != parent_hash || info.finalized_number != parent_number {
			return Err(TimeoutRequestError::ContextMismatch);
		}
		if let Some((candidate_view, candidate_certificate)) =
			self.candidates.certified_round(parent_hash)
		{
			if candidate_view > context.base_view {
				let certificate = candidate_certificate.ok_or_else(|| {
					TimeoutRequestError::Internal(format!(
						"certified SDF view {candidate_view} has no persisted timeout certificate",
					))
				})?;
				if !certificate_is_valid(&context, &certificate)
					|| certificate.certified_view() != Some(candidate_view)
				{
					return Err(TimeoutRequestError::Internal(
						"CandidateStore contains an invalid timeout certificate".into(),
					));
				}
				if candidate_view > context.current_view {
					context.current_view = candidate_view;
					highest_certificate = Some(certificate);
				}
			}
		}
		local_votes.retain(|vote| {
			vote.statement.timed_out_view == context.current_view && vote_is_valid(&context, vote)
		});
		let candidate_update = highest_certificate.clone().and_then(|certificate| {
			self.candidates.prepare_install_certificate(parent_hash, certificate)
		});
		let persisted = PersistedTimeoutState {
			parent_hash,
			parent_number,
			set_id,
			authority_set_hash,
			local_votes: local_votes.clone(),
			highest_certificate: highest_certificate.clone(),
		};
		let candidate_aux = candidate_update.as_ref().map(|(encoded, _)| {
			let (key, value) = certified_candidate_auxiliary(encoded.clone());
			(key, value.expect("certified candidate updates always insert a value; qed"))
		});
		self.store.persist_with_candidate(&persisted, candidate_aux)?;
		if self.client.info().finalized_hash != parent_hash {
			// Finality cleanup may have run immediately before the batch write above. Remove the
			// now-stale records while import_lock still excludes a candidate for the new parent.
			self.store.clear_with_candidate()?;
			return Err(TimeoutRequestError::ContextMismatch);
		}
		if let Some((_, state)) = candidate_update {
			self.candidates.commit(state);
		}
		drop(_import_guard);

		log::debug!(
			target: LOG_TARGET,
			"Activated timeout context for finalized parent {parent_hash:?} at view {} with GRANDPA set {set_id}",
			context.current_view,
		);
		self.local_votes = local_votes;
		self.votes.clear();
		self.votes_weight = 0;
		self.highest_certificate = highest_certificate;
		self.context = Some(context.clone());
		self.validator.update_context(context.clone());
		self.update_shared(&context);
		for vote in self.local_votes.clone() {
			self.record_vote(&context, vote.clone())?;
			self.gossip(TimeoutMessage::Vote(vote), false);
		}
		if let Some(certificate) = self.highest_certificate.clone() {
			self.notify(certificate.clone());
			self.gossip(TimeoutMessage::Certificate(certificate), true);
		}
		Ok(())
	}

	async fn handle_command(&mut self, command: Command<Block>) {
		match command {
			Command::WaitUntilReady { response } => {
				let info = self.client.info();
				let current = self.context.as_ref().is_some_and(|context| {
					context.parent_hash == info.finalized_hash
						&& context.parent_number == info.finalized_number
				});
				let result = if current {
					Ok(())
				} else {
					match self.refresh_best_finalized().await {
						Ok(()) => {
							let info = self.client.info();
							self.context
								.as_ref()
								.filter(|context| {
									context.parent_hash == info.finalized_hash
										&& context.parent_number == info.finalized_number
								})
								.map(|_| ())
								.ok_or(TimeoutRequestError::ContextMismatch)
						},
						Err(error) => Err(error),
					}
				};
				let _ = response.send(result);
			},
			Command::RequestTimeout { parent_hash, parent_number, view, set_id, response } => {
				let result = self.request_timeout(parent_hash, parent_number, view, set_id).await;
				let _ = response.send(result);
			},
		}
	}

	async fn request_timeout(
		&mut self,
		parent_hash: Block::Hash,
		parent_number: NumberFor<Block>,
		view: View,
		set_id: SetId,
	) -> Result<(), TimeoutRequestError> {
		// A verified high-view candidate can advance CandidateStore without arriving through this
		// gossip task. Reconcile that canonical floor before comparing the requested view. This is
		// especially important after recovery when the TC survives but no preferred child does.
		self.refresh_best_finalized().await?;
		let import_lock = self.candidates.import_lock.clone();
		let import_guard = import_lock.lock().await;
		let context = self.context.clone().ok_or(TimeoutRequestError::ContextMismatch)?;
		if context.parent_hash != parent_hash
			|| context.parent_number != parent_number
			|| context.set_id != set_id
		{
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
		if info.finalized_hash != parent_hash
			|| info.finalized_number != parent_number
			|| self.candidates.has_candidate(parent_hash)
			|| self.candidates.certified_view(parent_hash) != Some(view)
		{
			return Err(TimeoutRequestError::ContextMismatch);
		}

		if self.local_votes.iter().all(|vote| vote.statement.timed_out_view != view) {
			let keystore = self.keystore.as_ref().ok_or(TimeoutRequestError::NotAuthority)?;
			let statement = context.statement(view);
			let mut votes = Vec::new();
			for (authority, _) in &context.authorities {
				match sign_timeout_vote(statement.clone(), authority, keystore) {
					Ok(vote) => votes.push(vote),
					Err(TimeoutSigningError::MissingKey(_)) => {},
					Err(error) => return Err(TimeoutRequestError::Internal(error.to_string())),
				}
			}
			if votes.is_empty() {
				return Err(TimeoutRequestError::NotAuthority);
			}
			let info = self.client.info();
			if info.finalized_hash != parent_hash
				|| info.finalized_number != parent_number
				|| self.candidates.has_candidate(parent_hash)
				|| self.candidates.certified_view(parent_hash) != Some(view)
			{
				return Err(TimeoutRequestError::ContextMismatch);
			}

			// Persist before publication so a restart cannot accidentally sign a conflicting context.
			let persisted = PersistedTimeoutState {
				parent_hash: context.parent_hash,
				parent_number: context.parent_number,
				set_id: context.set_id,
				authority_set_hash: context.authority_set_hash,
				local_votes: votes.clone(),
				highest_certificate: self.highest_certificate.clone(),
			};
			self.store.persist(&persisted)?;
			self.local_votes = votes;
		}
		let info = self.client.info();
		if info.finalized_hash != parent_hash || info.finalized_number != parent_number {
			return Err(TimeoutRequestError::ContextMismatch);
		}

		for vote in self.local_votes.clone() {
			self.record_vote(&context, vote.clone())?;
			self.gossip(TimeoutMessage::Vote(vote), false);
		}
		drop(import_guard);
		self.try_form_certificate(&context).await?;
		Ok(())
	}

	async fn handle_message(&mut self, data: Vec<u8>) {
		let Ok(message) =
			TimeoutMessage::<Block::Hash, NumberFor<Block>>::decode_all(&mut &data[..])
		else {
			return;
		};
		let Some(context) = self.context.clone() else { return };
		match message {
			TimeoutMessage::Vote(vote) if vote.statement.timed_out_view == context.current_view => {
				match self.record_vote(&context, vote) {
					Ok(true) => {},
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
				if let Some(certified_view) = certificate.certified_view() {
					if certified_view > context.current_view {
						if let Err(error) = self.apply_certificate(certificate).await {
							log::warn!(target: LOG_TARGET, "Unable to persist timeout certificate: {error}");
						}
					}
				}
			},
			_ => {},
		}
	}

	fn record_vote(
		&mut self,
		context: &ActiveContext<Block>,
		vote: SignedTimeoutVote<Block::Hash, NumberFor<Block>>,
	) -> Result<bool, TimeoutRequestError> {
		if self.votes.contains_key(&vote.signed.authority) {
			return Ok(false);
		}
		let weight = vote_weight_if_valid(context, &vote)
			.ok_or_else(|| TimeoutRequestError::Internal("invalid timeout vote".into()))?;
		self.votes_weight = self
			.votes_weight
			.checked_add(weight)
			.ok_or_else(|| TimeoutRequestError::Internal("timeout vote weight overflow".into()))?;
		self.votes.insert(vote.signed.authority.clone(), vote);
		Ok(true)
	}

	async fn try_form_certificate(
		&mut self,
		context: &ActiveContext<Block>,
	) -> Result<(), TimeoutRequestError> {
		if context.current_view.checked_add(1).is_none() {
			return Err(TimeoutRequestError::ViewExhausted);
		}
		if self.votes_weight < context.threshold {
			return Ok(());
		}
		let statement = context.statement(context.current_view);
		let votes = self.votes.values().cloned().collect::<Vec<_>>();
		match assemble_timeout_certificate(
			statement,
			votes,
			&context.timeout_context(context.current_view),
			&context.authorities,
		) {
			Ok(certificate) => self.apply_certificate(certificate).await,
			Err(TimeoutValidationError::InsufficientWeight { .. }) => Ok(()),
			Err(error) => Err(TimeoutRequestError::Internal(format!(
				"failed to aggregate verified timeout votes: {error}",
			))),
		}
	}

	async fn apply_certificate(
		&mut self,
		certificate: TimeoutCertificate<Block::Hash, NumberFor<Block>>,
	) -> Result<(), TimeoutRequestError> {
		let import_lock = self.candidates.import_lock.clone();
		let import_guard = import_lock.lock().await;
		let mut context = self.context.clone().ok_or(TimeoutRequestError::ContextMismatch)?;
		if !certificate_is_valid(&context, &certificate) {
			return Err(TimeoutRequestError::Internal(
				"attempted to apply an invalid timeout certificate".into(),
			));
		}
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

		context.current_view = certified_view;
		let persisted = PersistedTimeoutState {
			parent_hash: context.parent_hash,
			parent_number: context.parent_number,
			set_id: context.set_id,
			authority_set_hash: context.authority_set_hash,
			local_votes: Vec::new(),
			highest_certificate: Some(certificate.clone()),
		};
		let candidate_update = self
			.candidates
			.prepare_install_certificate(context.parent_hash, certificate.clone());
		let candidate_aux = candidate_update.as_ref().map(|(encoded, _)| {
			let (key, value) = certified_candidate_auxiliary(encoded.clone());
			(key, value.expect("certified candidate updates always insert a value; qed"))
		});
		self.store.persist_with_candidate(&persisted, candidate_aux)?;
		if self.client.info().finalized_hash != context.parent_hash {
			// See the equivalent activation check: never leave an old-parent batch behind if
			// finality advanced between the pre-write and post-write checks.
			self.store.clear_with_candidate()?;
			return Err(TimeoutRequestError::ContextMismatch);
		}
		if let Some((_, state)) = candidate_update {
			self.candidates.commit(state);
		}

		self.local_votes.clear();
		self.highest_certificate = Some(certificate.clone());
		self.votes.clear();
		self.votes_weight = 0;
		self.context = Some(context.clone());
		self.validator.update_context(context.clone());
		self.update_shared(&context);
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

	fn update_shared(&self, context: &ActiveContext<Block>) {
		*self.shared.write() = SharedState {
			parent_hash: Some(context.parent_hash),
			current_view: Some(context.current_view),
			highest_certificate: self.highest_certificate.clone(),
		};
	}

	fn notify(&self, certificate: TimeoutCertificateStreamItem<Block>) {
		self.subscribers
			.lock()
			.retain(|subscriber| subscriber.unbounded_send(certificate.clone()).is_ok());
	}

	fn gossip(&mut self, message: TimeoutMessage<Block::Hash, NumberFor<Block>>, force: bool) {
		self.gossip_engine.gossip_message(self.topic, message.encode(), force);
	}

	fn rebroadcast(&mut self) {
		if let Some(certificate) = self.highest_certificate.clone() {
			self.gossip(TimeoutMessage::Certificate(certificate), true);
		}
		for vote in self.local_votes.clone() {
			self.gossip(TimeoutMessage::Vote(vote), true);
		}
	}
}

/// Build the timeout handle and its long-running network/pacemaker future.
///
/// The returned future must be spawned as an essential task. It tracks finalized heads, validates
/// all incoming timeout messages before gossiping them, aggregates votes on every node, persists
/// local votes and the highest TC, and periodically re-advertises recovery state.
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
		_marker: _,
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
	let validator_context = Arc::new(RwLock::new(None));
	let validator =
		Arc::new(TimeoutGossipValidator::new(topic, validator_context, network.clone()));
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
	let shared = Arc::new(RwLock::new(SharedState::default()));
	let subscribers = Arc::new(Mutex::new(Vec::new()));
	let handle = TimeoutHandle {
		commands: command_sender.clone(),
		shared: shared.clone(),
		subscribers: subscribers.clone(),
	};
	let store = TimeoutStore::new(client.clone());
	let worker = TimeoutNetworkWorker {
		client,
		candidates,
		genesis_hash,
		keystore,
		store,
		context: None,
		local_votes: Vec::new(),
		votes: BTreeMap::new(),
		votes_weight: 0,
		highest_certificate: None,
		validator,
		gossip_engine,
		incoming,
		commands,
		_command_keepalive: command_sender,
		shared,
		subscribers,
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
	use std::collections::HashMap;
	use substrate_test_runtime_client::runtime::Block;

	#[derive(Default)]
	struct MemoryAuxStore(Mutex<HashMap<Vec<u8>, Vec<u8>>>);

	impl AuxStore for MemoryAuxStore {
		fn insert_aux<
			'a,
			'b: 'a,
			'c: 'a,
			I: IntoIterator<Item = &'a (&'c [u8], &'c [u8])>,
			D: IntoIterator<Item = &'a &'b [u8]>,
		>(
			&self,
			insert: I,
			delete: D,
		) -> sp_blockchain::Result<()> {
			let mut values = self.0.lock();
			for (key, value) in insert {
				values.insert(key.to_vec(), value.to_vec());
			}
			for key in delete {
				values.remove(*key);
			}
			Ok(())
		}

		fn get_aux(&self, key: &[u8]) -> sp_blockchain::Result<Option<Vec<u8>>> {
			Ok(self.0.lock().get(key).cloned())
		}
	}

	fn active_context(current_view: View) -> ActiveContext<Block> {
		let pair = AuthorityPair::from_seed(&[7; 32]);
		let authorities = vec![(pair.public(), 1)];
		let authority_weights = authorities.iter().cloned().collect();
		ActiveContext {
			genesis_hash: H256::repeat_byte(1),
			parent_hash: H256::repeat_byte(2),
			parent_number: 42,
			set_id: 3,
			base_view: 4,
			current_view,
			authority_set_hash: authority_set_commitment(&authorities).unwrap(),
			threshold: 1,
			authorities,
			authority_weights,
		}
	}

	#[test]
	fn protocol_name_is_chain_and_fork_specific() {
		assert_eq!(timeout_protocol_name(&[1u8, 2], None).to_string(), "/0102/sdf-timeout/1");
		assert_eq!(
			timeout_protocol_name(&[1u8, 2], Some("fork-a")).to_string(),
			"/0102/fork-a/sdf-timeout/1",
		);
	}

	#[test]
	fn future_votes_are_rejected_but_future_certificates_enable_catch_up() {
		let context = active_context(5);
		let current_vote = SignedTimeoutVote {
			statement: context.statement(5),
			signed: crate::timeout::SignedTimeout {
				authority: context.authorities[0].0.clone(),
				signature: AuthorityPair::from_seed(&[7; 32]).sign(&context.statement(5).encode()),
			},
		};
		let mut future_vote = current_vote.clone();
		future_vote.statement = context.statement(6);

		assert_eq!(vote_weight_if_valid(&context, &current_vote), Some(1));
		assert_eq!(vote_weight_if_valid(&context, &future_vote), None);
		assert!(TimeoutGossipValidator::<Block, ()>::message_retained(
			&context,
			&TimeoutMessage::Vote(current_vote.clone()),
		));
		assert!(TimeoutGossipValidator::<Block, ()>::message_should_process(
			&context,
			&TimeoutMessage::Vote(current_vote),
		));
		assert!(!TimeoutGossipValidator::<Block, ()>::message_retained(
			&context,
			&TimeoutMessage::Vote(future_vote),
		));

		let latest = TimeoutCertificate { statement: context.statement(4), signatures: Vec::new() };
		let future = TimeoutCertificate { statement: context.statement(9), signatures: Vec::new() };
		let stale = TimeoutCertificate { statement: context.statement(3), signatures: Vec::new() };
		assert!(TimeoutGossipValidator::<Block, ()>::message_retained(
			&context,
			&TimeoutMessage::Certificate(latest.clone()),
		));
		assert!(!TimeoutGossipValidator::<Block, ()>::message_should_process(
			&context,
			&TimeoutMessage::Certificate(latest),
		));
		assert!(TimeoutGossipValidator::<Block, ()>::message_should_process(
			&context,
			&TimeoutMessage::Certificate(future),
		));
		assert!(!TimeoutGossipValidator::<Block, ()>::message_retained(
			&context,
			&TimeoutMessage::Certificate(stale),
		));
	}

	#[test]
	fn timeout_state_round_trips_and_clears() {
		let client = Arc::new(MemoryAuxStore::default());
		let store = TimeoutStore::<Block, _>::new(client);
		let state = PersistedTimeoutState {
			parent_hash: H256::repeat_byte(3),
			parent_number: 11,
			set_id: 2,
			authority_set_hash: [9; 32],
			local_votes: Vec::new(),
			highest_certificate: None,
		};

		store.persist(&state).unwrap();
		let loaded = store.load().unwrap().unwrap();
		assert_eq!(loaded.parent_hash, state.parent_hash);
		assert_eq!(loaded.parent_number, state.parent_number);
		assert_eq!(loaded.set_id, state.set_id);
		assert_eq!(loaded.authority_set_hash, state.authority_set_hash);
		store.clear().unwrap();
		assert!(store.load().unwrap().is_none());
	}

	#[test]
	fn corrupt_timeout_state_can_be_detected_and_cleared() {
		let client = Arc::new(MemoryAuxStore::default());
		let bad = [0xff, 0x00, 0x7f];
		let insert = (TIMEOUT_STATE_KEY, &bad[..]);
		client.insert_aux([&insert], std::iter::empty::<&&[u8]>()).unwrap();
		let store = TimeoutStore::<Block, _>::new(client);

		assert!(matches!(store.load(), Err(TimeoutStoreLoadError::Decode(_))));
		store.clear().unwrap();
		assert!(store.load().unwrap().is_none());
	}

	#[test]
	fn stale_timeout_and_candidate_state_are_cleared_together() {
		let client = Arc::new(MemoryAuxStore::default());
		let timeout_bytes = [1u8];
		let candidate_bytes = [2u8];
		let timeout_insert = (TIMEOUT_STATE_KEY, &timeout_bytes[..]);
		let candidate_key = certified_candidate_auxiliary_key();
		let candidate_insert = (candidate_key, &candidate_bytes[..]);
		client
			.insert_aux([&timeout_insert, &candidate_insert], std::iter::empty::<&&[u8]>())
			.unwrap();
		let store = TimeoutStore::<Block, _>::new(client.clone());

		store.clear_with_candidate().unwrap();

		assert!(client.get_aux(TIMEOUT_STATE_KEY).unwrap().is_none());
		assert!(client.get_aux(candidate_key).unwrap().is_none());
	}

	#[test]
	fn a_late_subscription_replays_the_highest_certificate() {
		let context = active_context(5);
		let certificate =
			TimeoutCertificate { statement: context.statement(4), signatures: Vec::new() };
		let (commands, _receiver) = mpsc::unbounded();
		let handle = TimeoutHandle::<Block> {
			commands,
			shared: Arc::new(RwLock::new(SharedState {
				parent_hash: Some(context.parent_hash),
				current_view: Some(context.current_view),
				highest_certificate: Some(certificate.clone()),
			})),
			subscribers: Arc::new(Mutex::new(Vec::new())),
		};
		let mut subscription = handle.subscribe();

		assert_eq!(futures::executor::block_on(subscription.next()), Some(certificate));
	}
}
