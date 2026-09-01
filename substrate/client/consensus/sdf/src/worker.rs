// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Finality-aware, view-based block authoring.

use std::{
	future::Future,
	marker::PhantomData,
	sync::Arc,
	time::{Duration, Instant},
};

use codec::Codec;
use futures::future::{select, Either};
use futures_timer::Delay;
use sc_client_api::backend::AuxStore;
use sc_consensus::{
	BlockImport, BlockImportParams, ImportResult, JustificationSyncLink, StateAction,
};
use sc_consensus_grandpa::SharedVoterReady;
use sc_telemetry::{telemetry, TelemetryHandle, CONSENSUS_DEBUG, CONSENSUS_INFO};
use sp_api::{ApiExt, ProvideRuntimeApi};
use sp_application_crypto::AppPublic;
use sp_blockchain::HeaderBackend;
use sp_consensus::{
	BlockOrigin, Environment, Error as ConsensusError, ProposeArgs, Proposer, SyncOracle,
};
use sp_consensus_aura::AuraApi;
use sp_core::crypto::Pair;
use sp_inherents::{CreateInherentDataProviders, InherentDataProvider};
use sp_keystore::KeystorePtr;
use sp_runtime::traits::{Block as BlockT, Header as HeaderT, Member, NumberFor};

use crate::{
	digests,
	view_worker::{ViewInfo, Worker, WorkerOutcome},
	CandidateStore, ProposalLockStore,
};

const LOG_TARGET: &str = "sdf::worker";

/// Rebuilds the candidate snapshot from the current finalized head and its direct children.
pub type CandidateRebuilder = Arc<dyn Fn() -> sp_blockchain::Result<()> + Send + Sync>;

/// Parameters used to construct an [`SdfWorker`].
pub struct BuildSdfWorkerParams<Block: BlockT, Client, Import, ProposerFactory, Oracle, Link, CIDP>
{
	/// Client used for chain-state and Aura authority queries.
	pub client: Arc<Client>,
	/// Finalized-parent block importer used for locally authored blocks.
	pub block_import: Import,
	/// Factory used to create a proposer on the finalized parent.
	pub proposer_factory: ProposerFactory,
	/// Creates the inherent data providers required by the runtime.
	pub create_inherent_data_providers: CIDP,
	/// Keystore containing this node's Aura authority key.
	pub keystore: KeystorePtr,
	/// Sync status used to suppress unsafe or wasteful authoring attempts.
	pub sync_oracle: Oracle,
	/// Link used to request or clear justifications after importing a block.
	pub justification_sync_link: Link,
	/// Whether authoring is allowed while the node considers itself offline.
	pub force_authoring: bool,
	/// Candidate state shared with block import and deterministic selection.
	pub candidates: CandidateStore<Block>,
	/// Recovers candidates that entered the database through historical synchronization.
	pub candidate_rebuilder: CandidateRebuilder,
	/// Persistent guard against signing two proposals in one view.
	pub proposal_locks: Arc<ProposalLockStore<Block, Client>>,
	/// Readiness barrier exported by the running GRANDPA voter.
	pub voter_ready: SharedVoterReady<Block>,
	/// Optional consensus telemetry handle.
	pub telemetry: Option<TelemetryHandle>,
}

/// A concrete SDF authoring worker.
///
/// Aura's runtime authority list and application key are retained as the identity source, but
/// leader selection, proposal digests and seals are driven by the SDF view rather than a wall-clock
/// slot.
pub struct SdfWorker<Block: BlockT, Client, Import, ProposerFactory, Pair, Oracle, Link, CIDP> {
	client: Arc<Client>,
	block_import: Import,
	proposer_factory: ProposerFactory,
	create_inherent_data_providers: CIDP,
	keystore: KeystorePtr,
	sync_oracle: Oracle,
	justification_sync_link: Link,
	force_authoring: bool,
	candidates: CandidateStore<Block>,
	candidate_rebuilder: CandidateRebuilder,
	proposal_locks: Arc<ProposalLockStore<Block, Client>>,
	voter_ready: SharedVoterReady<Block>,
	telemetry: Option<TelemetryHandle>,
	_marker: PhantomData<fn() -> Pair>,
}

/// Build a view-based SDF authoring worker.
pub fn build_sdf_worker<P, Block: BlockT, Client, Import, ProposerFactory, Oracle, Link, CIDP>(
	params: BuildSdfWorkerParams<Block, Client, Import, ProposerFactory, Oracle, Link, CIDP>,
) -> SdfWorker<Block, Client, Import, ProposerFactory, P, Oracle, Link, CIDP> {
	SdfWorker {
		client: params.client,
		block_import: params.block_import,
		proposer_factory: params.proposer_factory,
		create_inherent_data_providers: params.create_inherent_data_providers,
		keystore: params.keystore,
		sync_oracle: params.sync_oracle,
		justification_sync_link: params.justification_sync_link,
		force_authoring: params.force_authoring,
		candidates: params.candidates,
		candidate_rebuilder: params.candidate_rebuilder,
		proposal_locks: params.proposal_locks,
		voter_ready: params.voter_ready,
		telemetry: params.telemetry,
		_marker: PhantomData,
	}
}

impl<Block, Client, Import, ProposerFactory, P, Oracle, Link, CIDP>
	SdfWorker<Block, Client, Import, ProposerFactory, P, Oracle, Link, CIDP>
where
	Block: BlockT,
	Client: HeaderBackend<Block>,
	NumberFor<Block>: Ord,
{
	fn ready_set_for_parent(&self, parent: &Block::Header) -> Result<Option<u64>, ConsensusError> {
		let info = self.client.info();
		if parent.hash() != info.finalized_hash || *parent.number() != info.finalized_number {
			return Ok(None);
		}

		let Some(ready) = self.voter_ready.state() else { return Ok(None) };
		if ready.base_number > info.finalized_number {
			return Ok(None);
		}

		match self
			.client
			.hash(ready.base_number)
			.map_err(|error| ConsensusError::ChainLookup(error.to_string()))?
		{
			Some(hash) if hash == ready.base_hash => Ok(Some(ready.set_id)),
			_ => Ok(None),
		}
	}

	fn parent_is_authorable(&self, parent: &Block::Header) -> Result<Option<u64>, ConsensusError> {
		let set_id = self.ready_set_for_parent(parent)?;
		Ok(set_id.filter(|_| !self.candidates.has_candidate(parent.hash())))
	}
}

async fn until<F: Future>(future: F, deadline: Instant) -> Option<F::Output> {
	let remaining = deadline.saturating_duration_since(Instant::now());
	if remaining.is_zero() {
		return None;
	}

	futures::pin_mut!(future);
	match select(future, Delay::new(remaining)).await {
		Either::Left((output, _)) => Some(output),
		Either::Right(_) => None,
	}
}

#[async_trait::async_trait]
impl<Block, Client, Import, ProposerFactory, P, Oracle, Link, CIDP> Worker<Block>
	for SdfWorker<Block, Client, Import, ProposerFactory, P, Oracle, Link, CIDP>
where
	Block: BlockT,
	Client: ProvideRuntimeApi<Block> + HeaderBackend<Block> + AuxStore + Send + Sync + 'static,
	Client::Api: AuraApi<Block, P::Public> + ApiExt<Block>,
	Import: BlockImport<Block> + Send + Sync + 'static,
	ProposerFactory: Environment<Block> + Send + Sync + 'static,
	ProposerFactory::Proposer: Proposer<Block> + Send,
	P: Pair,
	P::Public: AppPublic + Member,
	P::Signature: Codec + Member + TryFrom<Vec<u8>>,
	Oracle: SyncOracle + Send + Sync,
	Link: JustificationSyncLink<Block> + Send + Sync,
	CIDP: CreateInherentDataProviders<Block, ()> + Send + Sync + 'static,
	CIDP::InherentDataProviders: InherentDataProvider + Send,
	NumberFor<Block>: Ord,
{
	async fn refresh_candidates(&mut self) -> Result<(), ConsensusError> {
		let _import_guard = self.candidates.import_lock.lock().await;
		(self.candidate_rebuilder)().map_err(|error| {
			ConsensusError::ChainLookup(format!(
				"unable to rebuild SDF candidates from the finalized head: {error}",
			))
		})
	}

	async fn on_view(&mut self, info: ViewInfo<Block>) -> WorkerOutcome<Block> {
		let parent_hash = info.parent.hash();
		let set_id = match self.parent_is_authorable(&info.parent) {
			Ok(Some(set_id)) => set_id,
			Ok(None) => {
				log::debug!(
					target: LOG_TARGET,
					"Skipping view {}: parent {parent_hash:?} is no longer authorable",
					info.view,
				);
				return WorkerOutcome::Blocked;
			},
			Err(error) => {
				log::warn!(
					target: LOG_TARGET,
					"Unable to check the authoring parent for view {}: {error}",
					info.view,
				);
				return WorkerOutcome::Failed;
			},
		};

		if self.sync_oracle.is_major_syncing() {
			log::debug!(target: LOG_TARGET, "Skipping view {} during major sync", info.view);
			return WorkerOutcome::Blocked;
		}

		let authorities = match digests::fetch_authorities::<P::Public, Block, Client>(
			self.client.as_ref(),
			parent_hash,
		) {
			Ok(authorities) if !authorities.is_empty() => authorities,
			Ok(_) => {
				log::warn!(target: LOG_TARGET, "Cannot author view {} with no authorities", info.view);
				return WorkerOutcome::Failed;
			},
			Err(error) => {
				log::warn!(
					target: LOG_TARGET,
					"Unable to fetch authorities for view {}: {error}",
					info.view,
				);
				return WorkerOutcome::Failed;
			},
		};

		if !self.force_authoring && self.sync_oracle.is_offline() && authorities.len() > 1 {
			log::debug!(
				target: LOG_TARGET,
				"Skipping view {} while waiting for the network",
				info.view,
			);
			return WorkerOutcome::Blocked;
		}

		let Some(leader) = digests::claim_view::<P>(info.view, &authorities, &self.keystore).await
		else {
			return WorkerOutcome::NotLeader;
		};
		let telemetry = self.telemetry.clone();
		telemetry!(
			telemetry;
			CONSENSUS_DEBUG;
			"sdf.starting_authorship";
			"view" => info.view,
			"parent_hash" => ?parent_hash,
		);

		if info.max_duration == Duration::ZERO {
			log::debug!(target: LOG_TARGET, "No proposal time remains in view {}", info.view);
			return WorkerOutcome::Failed;
		}
		let deadline = Instant::now() + info.max_duration;

		let inherent_data_providers = match until(
			self.create_inherent_data_providers
				.create_inherent_data_providers(parent_hash, ()),
			deadline,
		)
		.await
		{
			Some(Ok(providers)) => providers,
			Some(Err(error)) => {
				log::warn!(
					target: LOG_TARGET,
					"Unable to create inherent data providers for view {}: {error}",
					info.view,
				);
				return WorkerOutcome::Failed;
			},
			None => {
				log::warn!(target: LOG_TARGET, "Creating inherents timed out in view {}", info.view);
				return WorkerOutcome::Failed;
			},
		};
		let inherent_data =
			match until(inherent_data_providers.create_inherent_data(), deadline).await {
				Some(Ok(inherent_data)) => inherent_data,
				Some(Err(error)) => {
					log::warn!(
						target: LOG_TARGET,
						"Unable to create inherent data for view {}: {error}",
						info.view,
					);
					return WorkerOutcome::Failed;
				},
				None => {
					log::warn!(target: LOG_TARGET, "Creating inherents timed out in view {}", info.view);
					return WorkerOutcome::Failed;
				},
			};

		let proposer = match until(self.proposer_factory.init(&info.parent), deadline).await {
			Some(Ok(proposer)) => proposer,
			Some(Err(error)) => {
				log::warn!(
					target: LOG_TARGET,
					"Unable to initialize proposer for view {}: {error}",
					info.view,
				);
				return WorkerOutcome::Failed;
			},
			None => {
				log::warn!(target: LOG_TARGET, "Initializing proposer timed out in view {}", info.view);
				return WorkerOutcome::Failed;
			},
		};

		let proposing_duration = deadline.saturating_duration_since(Instant::now());
		if proposing_duration.is_zero() {
			return WorkerOutcome::Failed;
		}
		let proposal = proposer.propose(ProposeArgs {
			inherent_data,
			inherent_digests: sp_runtime::generic::Digest {
				logs: vec![digests::pre_digest(info.view)],
			},
			max_duration: proposing_duration * 98 / 100,
			block_size_limit: info.block_size_limit,
			..Default::default()
		});
		let proposal = match until(proposal, deadline).await {
			Some(Ok(proposal)) => proposal,
			Some(Err(error)) => {
				log::warn!(target: LOG_TARGET, "Proposing failed in view {}: {error}", info.view);
				return WorkerOutcome::Failed;
			},
			None => {
				log::warn!(target: LOG_TARGET, "Discarding proposal: view {} timed out", info.view);
				return WorkerOutcome::Failed;
			},
		};

		let current_set_id = match self.parent_is_authorable(&info.parent) {
			Ok(Some(current_set_id)) if current_set_id == set_id => current_set_id,
			Ok(_) => {
				log::debug!(
					target: LOG_TARGET,
					"Finalized head, voter set, or candidate changed while proposing view {}; discarding proposal",
					info.view,
				);
				return WorkerOutcome::Blocked;
			},
			Err(error) => {
				log::warn!(
					target: LOG_TARGET,
					"Unable to recheck view {} proposal parent: {error}",
					info.view,
				);
				return WorkerOutcome::Failed;
			},
		};

		let (header, body) = proposal.block.deconstruct();
		if *header.parent_hash() != parent_hash {
			log::warn!(
				target: LOG_TARGET,
				"Proposer returned a block for the wrong parent in view {}",
				info.view,
			);
			return WorkerOutcome::Failed;
		}
		match digests::find_pre_digest::<Block>(&header) {
			Ok(view) if view == info.view => {},
			Ok(view) => {
				log::warn!(
					target: LOG_TARGET,
					"Proposer returned view {view} while authoring view {}",
					info.view,
				);
				return WorkerOutcome::Failed;
			},
			Err(error) => {
				log::warn!(
					target: LOG_TARGET,
					"Proposer returned an invalid SDF digest in view {}: {error}",
					info.view,
				);
				return WorkerOutcome::Failed;
			},
		}

		let preseal_hash = header.hash();
		if let Err(error) =
			self.proposal_locks
				.check_and_lock(current_set_id, parent_hash, info.view, preseal_hash)
		{
			log::warn!(
				target: LOG_TARGET,
				"Refusing to sign proposal in view {}: {error}",
				info.view,
			);
			return WorkerOutcome::Failed;
		}

		let seal = match digests::seal::<_, P>(&preseal_hash, &leader, &self.keystore) {
			Ok(seal) => seal,
			Err(error) => {
				log::warn!(target: LOG_TARGET, "Unable to seal proposal in view {}: {error}", info.view);
				return WorkerOutcome::Failed;
			},
		};

		let mut import_params = BlockImportParams::new(BlockOrigin::Own, header);
		import_params.post_digests.push(seal);
		import_params.body = Some(body.clone());
		import_params.state_action = StateAction::from(proposal.storage_changes);
		let post_header: Block::Header = import_params.post_header();

		log::info!(
			target: LOG_TARGET,
			"🔖 Pre-sealed block #{} for view {}. Hash now {:?}, previously {:?}.",
			post_header.number(),
			info.view,
			post_header.hash(),
			preseal_hash,
		);
		telemetry!(
			telemetry;
			CONSENSUS_INFO;
			"sdf.pre_sealed_block";
			"view" => info.view,
			"header_num" => ?post_header.number(),
			"hash_now" => ?post_header.hash(),
			"hash_previously" => ?preseal_hash,
		);

		let result = match self.block_import.import_block(import_params).await {
			Ok(result) => result,
			Err(error) => {
				log::warn!(
					target: LOG_TARGET,
					"Error importing block built on {parent_hash:?} in view {}: {error}",
					info.view,
				);
				return WorkerOutcome::Failed;
			},
		};
		result.handle_justification(
			&post_header.hash(),
			*post_header.number(),
			&self.justification_sync_link,
		);

		match result {
			ImportResult::Imported(_) | ImportResult::AlreadyInChain => {
				WorkerOutcome::Imported(Block::new(post_header, body))
			},
			other => {
				log::warn!(
					target: LOG_TARGET,
					"Locally authored block in view {} was not imported: {other:?}",
					info.view,
				);
				WorkerOutcome::Failed
			},
		}
	}

	fn has_candidate(&self, parent: Block::Hash) -> bool {
		self.candidates.has_candidate(parent)
	}

	fn parent_view(&self, parent: &Block::Header) -> Result<u64, ConsensusError> {
		digests::find_pre_digest::<Block>(parent).map_err(|error| {
			ConsensusError::ClientImport(format!(
				"unable to read the finalized parent's SDF view: {error}",
			))
		})
	}
}
