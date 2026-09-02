// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Finality-aware, view-based block authoring.

use std::{future::Future, marker::PhantomData, sync::Arc, time::Instant};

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
	BlockOrigin, Environment, Error as ConsensusError, Proposal as ConsensusProposal, ProposeArgs,
	Proposer, SyncOracle,
};
use sp_consensus_aura::AuraApi;
use sp_consensus_grandpa::{GrandpaApi, SetId};
use sp_core::crypto::Pair;
use sp_inherents::{CreateInherentDataProviders, InherentDataProvider};
use sp_keystore::KeystorePtr;
use sp_runtime::traits::{Block as BlockT, Header as HeaderT, Member, NumberFor, Zero};

use crate::{
	block_import::{VerifiedCandidateView, VERIFIED_CANDIDATE_VIEW_INTERMEDIATE},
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

enum AttemptError {
	NotLeader,
	Blocked(String),
	Failed(String),
}

struct PreparedView<Block: BlockT, Public> {
	parent_hash: Block::Hash,
	set_id: SetId,
	leader: Public,
	deadline: Instant,
}

struct SealedProposal<Block: BlockT> {
	import_params: BlockImportParams<Block>,
	post_header: Block::Header,
	body: Vec<Block::Extrinsic>,
}

impl<Block, Client, Import, ProposerFactory, P, Oracle, Link, CIDP>
	SdfWorker<Block, Client, Import, ProposerFactory, P, Oracle, Link, CIDP>
where
	Block: BlockT,
	Client: ProvideRuntimeApi<Block> + HeaderBackend<Block> + AuxStore + Send + Sync + 'static,
	Client::Api: AuraApi<Block, P::Public> + GrandpaApi<Block> + ApiExt<Block>,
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
	fn authoring_set(&self, info: &ViewInfo<Block>) -> Result<SetId, AttemptError> {
		let parent_hash = info.parent.hash();
		let set_id = self
			.parent_is_authorable(&info.parent)
			.map_err(|error| {
				AttemptError::Failed(format!(
					"unable to check the authoring parent for view {}: {error}",
					info.view,
				))
			})?
			.ok_or_else(|| {
				AttemptError::Blocked(format!(
					"parent {parent_hash:?} is no longer authorable in view {}",
					info.view,
				))
			})?;
		if self.candidates.tc_round(parent_hash)
			!= Some((info.view, info.timeout_certificate.clone()))
		{
			return Err(AttemptError::Blocked(format!(
				"view {} is no longer canonical on parent {parent_hash:?}",
				info.view,
			)));
		}
		Ok(set_id)
	}

	async fn prepare_view(
		&self,
		info: &ViewInfo<Block>,
	) -> Result<PreparedView<Block, P::Public>, AttemptError> {
		let parent_hash = info.parent.hash();
		let set_id = self.authoring_set(info)?;
		let parent_view = if info.parent.number().is_zero() {
			None
		} else {
			Some(self.parent_view(&info.parent).map_err(|error| {
				AttemptError::Failed(format!("unable to read the finalized parent view: {error}"))
			})?)
		};
		let genesis_hash = self
			.client
			.hash(Zero::zero())
			.map_err(|error| {
				AttemptError::Failed(format!("unable to read the SDF genesis hash: {error}"))
			})?
			.ok_or_else(|| AttemptError::Failed("SDF genesis header is unavailable".into()))?;

		let mut runtime_api = self.client.runtime_api();
		runtime_api.set_call_context(sp_core::traits::CallContext::Onchain { import: false });
		let timeout_authorities =
			runtime_api.grandpa_authorities(parent_hash).map_err(|error| {
				AttemptError::Failed(format!(
					"unable to fetch GRANDPA timeout authorities for view {}: {error}",
					info.view,
				))
			})?;
		let runtime_set_id = runtime_api.current_set_id(parent_hash).map_err(|error| {
			AttemptError::Failed(format!(
				"unable to fetch GRANDPA timeout set id for view {}: {error}",
				info.view,
			))
		})?;
		drop(runtime_api);
		if runtime_set_id != set_id {
			return Err(AttemptError::Blocked(format!(
				"GRANDPA runtime set {runtime_set_id} is not ready voter set {set_id}",
			)));
		}
		digests::check_timeout_certificate::<Block>(
			info.timeout_certificate.clone(),
			info.view,
			parent_view,
			genesis_hash,
			parent_hash,
			*info.parent.number(),
			set_id,
			&timeout_authorities,
		)
		.map_err(|error| {
			AttemptError::Failed(format!(
				"invalid timeout certificate for view {}: {error}",
				info.view,
			))
		})?;

		if self.sync_oracle.is_major_syncing() {
			return Err(AttemptError::Blocked(format!(
				"major sync prevents authoring view {}",
				info.view,
			)));
		}
		let authorities = digests::fetch_authorities::<P::Public, Block, Client>(
			self.client.as_ref(),
			parent_hash,
		)
		.map_err(|error| {
			AttemptError::Failed(format!(
				"unable to fetch authorities for view {}: {error}",
				info.view,
			))
		})?;
		if authorities.is_empty() {
			return Err(AttemptError::Failed(format!(
				"cannot author view {} with no authorities",
				info.view,
			)));
		}
		if !self.force_authoring && self.sync_oracle.is_offline() && authorities.len() > 1 {
			return Err(AttemptError::Blocked(
				format!("network is offline in view {}", info.view,),
			));
		}
		let leader = digests::claim_view::<P>(info.view, &authorities, &self.keystore)
			.await
			.ok_or(AttemptError::NotLeader)?;

		telemetry!(
			self.telemetry;
			CONSENSUS_DEBUG;
			"sdf.starting_authorship";
			"view" => info.view,
			"parent_hash" => ?parent_hash,
		);
		let deadline = Instant::now().checked_add(info.max_duration).ok_or_else(|| {
			AttemptError::Failed(format!("proposal deadline overflows in view {}", info.view))
		})?;
		if info.max_duration.is_zero() {
			return Err(AttemptError::Failed(format!(
				"no proposal time remains in view {}",
				info.view,
			)));
		}

		Ok(PreparedView { parent_hash, set_id, leader, deadline })
	}

	async fn build_proposal(
		&mut self,
		info: &ViewInfo<Block>,
		prepared: &PreparedView<Block, P::Public>,
	) -> Result<ConsensusProposal<Block>, AttemptError> {
		let inherent_data_providers = until(
			self.create_inherent_data_providers
				.create_inherent_data_providers(prepared.parent_hash, ()),
			prepared.deadline,
		)
		.await
		.ok_or_else(|| {
			AttemptError::Failed(format!("creating inherents timed out in view {}", info.view))
		})?
		.map_err(|error| {
			AttemptError::Failed(format!(
				"unable to create inherent data providers for view {}: {error}",
				info.view,
			))
		})?;
		let inherent_data =
			until(inherent_data_providers.create_inherent_data(), prepared.deadline)
				.await
				.ok_or_else(|| {
					AttemptError::Failed(format!(
						"creating inherent data timed out in view {}",
						info.view,
					))
				})?
				.map_err(|error| {
					AttemptError::Failed(format!(
						"unable to create inherent data for view {}: {error}",
						info.view,
					))
				})?;
		let proposer = until(self.proposer_factory.init(&info.parent), prepared.deadline)
			.await
			.ok_or_else(|| {
				AttemptError::Failed(format!(
					"initializing proposer timed out in view {}",
					info.view,
				))
			})?
			.map_err(|error| {
				AttemptError::Failed(format!(
					"unable to initialize proposer for view {}: {error}",
					info.view,
				))
			})?;

		let proposing_duration = prepared.deadline.saturating_duration_since(Instant::now());
		if proposing_duration.is_zero() {
			return Err(AttemptError::Failed(format!(
				"no proposal time remains in view {}",
				info.view,
			)));
		}
		let mut digest_logs = vec![digests::pre_digest(info.view)];
		if let Some(certificate) = info.timeout_certificate.clone() {
			digest_logs.push(digests::timeout_certificate_digest::<Block>(certificate));
		}
		let proposal = proposer.propose(ProposeArgs {
			inherent_data,
			inherent_digests: sp_runtime::generic::Digest { logs: digest_logs },
			max_duration: proposing_duration * 98 / 100,
			block_size_limit: info.block_size_limit,
			..Default::default()
		});
		until(proposal, prepared.deadline)
			.await
			.ok_or_else(|| {
				AttemptError::Failed(format!("proposal timed out in view {}", info.view))
			})?
			.map_err(|error| {
				AttemptError::Failed(format!("proposing failed in view {}: {error}", info.view))
			})
	}

	async fn seal_proposal(
		&self,
		info: &ViewInfo<Block>,
		prepared: &PreparedView<Block, P::Public>,
		proposal: ConsensusProposal<Block>,
	) -> Result<SealedProposal<Block>, AttemptError> {
		let import_lock = self.candidates.import_lock.clone();
		let import_guard = import_lock.lock().await;
		if Instant::now() >= prepared.deadline {
			return Err(AttemptError::Failed(format!(
				"proposal completed after the signing deadline for view {}",
				info.view,
			)));
		}
		let current_set_id = self.authoring_set(info)?;
		if current_set_id != prepared.set_id {
			return Err(AttemptError::Blocked(format!(
				"voter set changed while proposing view {}",
				info.view,
			)));
		}

		let ConsensusProposal { block, storage_changes } = proposal;
		let (header, body) = block.deconstruct();
		if *header.parent_hash() != prepared.parent_hash {
			return Err(AttemptError::Failed(format!(
				"proposer returned the wrong parent in view {}",
				info.view,
			)));
		}
		match digests::find_pre_digest::<Block>(&header) {
			Ok(view) if view == info.view => {},
			Ok(view) => {
				return Err(AttemptError::Failed(format!(
					"proposer returned view {view} while authoring view {}",
					info.view,
				)))
			},
			Err(error) => {
				return Err(AttemptError::Failed(format!(
					"proposer returned an invalid SDF digest in view {}: {error}",
					info.view,
				)))
			},
		}
		match digests::find_timeout_certificate::<Block>(&header) {
			Ok(certificate) if certificate == info.timeout_certificate => {},
			Ok(_) => {
				return Err(AttemptError::Failed(format!(
					"proposer changed the timeout certificate in view {}",
					info.view,
				)))
			},
			Err(error) => {
				return Err(AttemptError::Failed(format!(
					"proposer returned an invalid timeout digest in view {}: {error}",
					info.view,
				)))
			},
		}

		let preseal_hash = header.hash();
		self.proposal_locks
			.check_and_lock(prepared.set_id, prepared.parent_hash, info.view, preseal_hash)
			.map_err(|error| {
				AttemptError::Failed(format!(
					"refusing to sign proposal in view {}: {error}",
					info.view,
				))
			})?;
		if Instant::now() >= prepared.deadline {
			return Err(AttemptError::Failed(format!(
				"refusing to seal proposal after the deadline for view {}",
				info.view,
			)));
		}
		let seal = digests::seal::<_, P>(&preseal_hash, &prepared.leader, &self.keystore).map_err(
			|error| {
				AttemptError::Failed(format!(
					"unable to seal proposal in view {}: {error}",
					info.view,
				))
			},
		)?;

		let mut import_params = BlockImportParams::new(BlockOrigin::Own, header);
		import_params.insert_intermediate(
			VERIFIED_CANDIDATE_VIEW_INTERMEDIATE,
			VerifiedCandidateView::<Block> {
				view: info.view,
				timeout_certificate: info.timeout_certificate.clone(),
			},
		);
		import_params.post_digests.push(seal);
		import_params.body = Some(body.clone());
		import_params.state_action = StateAction::from(storage_changes);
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
			self.telemetry;
			CONSENSUS_INFO;
			"sdf.pre_sealed_block";
			"view" => info.view,
			"header_num" => ?post_header.number(),
			"hash_now" => ?post_header.hash(),
			"hash_previously" => ?preseal_hash,
		);
		drop(import_guard);

		Ok(SealedProposal { import_params, post_header, body })
	}

	async fn import_proposal(
		&mut self,
		sealed: SealedProposal<Block>,
		view: u64,
	) -> Result<Block, AttemptError> {
		let SealedProposal { import_params, post_header, body } = sealed;
		let parent_hash = *post_header.parent_hash();
		let result = self.block_import.import_block(import_params).await.map_err(|error| {
			AttemptError::Failed(format!(
				"error importing block built on {parent_hash:?} in view {view}: {error}",
			))
		})?;
		result.handle_justification(
			&post_header.hash(),
			*post_header.number(),
			&self.justification_sync_link,
		);
		match result {
			ImportResult::Imported(_) | ImportResult::AlreadyInChain => {
				Ok(Block::new(post_header, body))
			},
			other => Err(AttemptError::Failed(format!(
				"locally authored block in view {view} was not imported: {other:?}",
			))),
		}
	}

	async fn try_on_view(&mut self, info: &ViewInfo<Block>) -> Result<Block, AttemptError> {
		let prepared = self.prepare_view(info).await?;
		let proposal = self.build_proposal(info, &prepared).await?;
		let sealed = self.seal_proposal(info, &prepared, proposal).await?;
		self.import_proposal(sealed, info.view).await
	}
}

#[async_trait::async_trait]
impl<Block, Client, Import, ProposerFactory, P, Oracle, Link, CIDP> Worker<Block>
	for SdfWorker<Block, Client, Import, ProposerFactory, P, Oracle, Link, CIDP>
where
	Block: BlockT,
	Client: ProvideRuntimeApi<Block> + HeaderBackend<Block> + AuxStore + Send + Sync + 'static,
	Client::Api: AuraApi<Block, P::Public> + GrandpaApi<Block> + ApiExt<Block>,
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
		match self.try_on_view(&info).await {
			Ok(block) => WorkerOutcome::Imported(block),
			Err(AttemptError::NotLeader) => WorkerOutcome::NotLeader,
			Err(AttemptError::Blocked(reason)) => {
				log::debug!(target: LOG_TARGET, "Proposal for view {} blocked: {reason}", info.view);
				WorkerOutcome::Blocked
			},
			Err(AttemptError::Failed(reason)) => {
				log::warn!(target: LOG_TARGET, "Proposal for view {} failed: {reason}", info.view);
				WorkerOutcome::Failed
			},
		}
	}

	fn ready_set_for_parent(&self, parent: &Block::Header) -> Result<Option<u64>, ConsensusError> {
		SdfWorker::ready_set_for_parent(self, parent)
	}

	fn parent_view(&self, parent: &Block::Header) -> Result<u64, ConsensusError> {
		digests::find_pre_digest::<Block>(parent).map_err(|error| {
			ConsensusError::ClientImport(format!(
				"unable to read the finalized parent's SDF view: {error}",
			))
		})
	}
}
