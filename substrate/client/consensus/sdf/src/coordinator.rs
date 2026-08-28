// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Finality-aware wrapper for an Aura slot worker.

use std::{sync::Arc, time::Duration};

use sc_consensus::BlockImportParams;
use sc_consensus_grandpa::SharedVoterReady;
use sc_consensus_slots::{SimpleSlotWorker, SlotInfo, StorageChanges};
use sc_telemetry::TelemetryHandle;
use sp_blockchain::HeaderBackend;
use sp_consensus::{Error as ConsensusError, Proposal};
use sp_consensus_slots::Slot;
use sp_runtime::traits::{Block as BlockT, Header as HeaderT};

use crate::{CandidateDataProvider, CandidateStore, ProposalLockStore};

/// An Aura worker wrapper that coordinates proposal creation with GRANDPA finality.
///
/// Supply this worker to `SimpleSlotWorkerToSlotWorker`, together with a
/// [`crate::FinalizedHeadSelectChain`]. It delegates Aura claiming, proposal construction and
/// sealing to the wrapped worker while adding three gates:
///
/// 1. the proposal parent is the current finalized head;
/// 2. the GRANDPA voter is ready on a canonical finalized base; and
/// 3. no candidate is already known for that parent.
///
/// Immediately before the wrapped Aura worker seals the header, this wrapper persists a local
/// proposal lock keyed by `(GRANDPA set, finalized parent, Aura slot)`. The stored value is the
/// pre-seal header hash, which is available before the Aura signature is created.
pub struct AuthoringCoordinator<Block: BlockT, Client, Worker, Provider> {
	client: Arc<Client>,
	worker: Worker,
	candidates: CandidateStore<Block>,
	proposal_locks: Arc<ProposalLockStore<Block, Client>>,
	voter_ready: SharedVoterReady<Block>,
	provider: Provider,
}

impl<Block: BlockT, Client, Worker, Provider>
	AuthoringCoordinator<Block, Client, Worker, Provider>
{
	/// Wrap an Aura worker with finalized-parent coordination.
	pub fn new(
		client: Arc<Client>,
		worker: Worker,
		candidates: CandidateStore<Block>,
		proposal_locks: Arc<ProposalLockStore<Block, Client>>,
		voter_ready: SharedVoterReady<Block>,
		provider: Provider,
	) -> Self {
		Self { client, worker, candidates, proposal_locks, voter_ready, provider }
	}

	/// Access the wrapped Aura worker.
	pub fn inner(&self) -> &Worker {
		&self.worker
	}

	/// Mutably access the wrapped Aura worker.
	pub fn inner_mut(&mut self) -> &mut Worker {
		&mut self.worker
	}

	/// Consume the coordinator and return the wrapped worker.
	pub fn into_inner(self) -> Worker {
		self.worker
	}
}

impl<Block, Client, Worker, Provider> AuthoringCoordinator<Block, Client, Worker, Provider>
where
	Block: BlockT,
	Client: HeaderBackend<Block>,
{
	fn ready_set_for_parent(&self, parent: &Block::Header) -> Option<u64> {
		let info = self.client.info();
		if parent.hash() != info.finalized_hash || *parent.number() != info.finalized_number {
			return None;
		}

		let ready = self.voter_ready.state()?;
		if ready.base_number > info.finalized_number {
			return None;
		}
		match self.client.hash(ready.base_number) {
			Ok(Some(hash)) if hash == ready.base_hash => Some(ready.set_id),
			_ => None,
		}
	}

	fn can_author_on(&self, parent: &Block::Header) -> bool {
		self.ready_set_for_parent(parent).is_some() && !self.candidates.has_candidate(parent.hash())
	}
}

#[async_trait::async_trait]
impl<Block, Client, Worker, Provider> SimpleSlotWorker<Block>
	for AuthoringCoordinator<Block, Client, Worker, Provider>
where
	Block: BlockT,
	Client: HeaderBackend<Block> + sc_client_api::backend::AuxStore + Send + Sync + 'static,
	Worker: SimpleSlotWorker<Block> + Send + Sync,
	Provider: CandidateDataProvider<Block>,
{
	type BlockImport = Worker::BlockImport;
	type SyncOracle = Worker::SyncOracle;
	type JustificationSyncLink = Worker::JustificationSyncLink;
	type CreateProposer = Worker::CreateProposer;
	type Proposer = Worker::Proposer;
	type Claim = Worker::Claim;
	type AuxData = Worker::AuxData;

	fn logging_target(&self) -> &'static str {
		"sdf"
	}

	fn block_import(&mut self) -> &mut Self::BlockImport {
		self.worker.block_import()
	}

	fn aux_data(
		&self,
		header: &Block::Header,
		slot: Slot,
	) -> Result<Self::AuxData, ConsensusError> {
		self.worker.aux_data(header, slot)
	}

	fn authorities_len(&self, aux_data: &Self::AuxData) -> Option<usize> {
		self.worker.authorities_len(aux_data)
	}

	async fn claim_slot(
		&mut self,
		header: &Block::Header,
		slot: Slot,
		aux_data: &Self::AuxData,
	) -> Option<Self::Claim> {
		self.worker.claim_slot(header, slot, aux_data).await
	}

	fn notify_slot(&self, header: &Block::Header, slot: Slot, aux_data: &Self::AuxData) {
		self.worker.notify_slot(header, slot, aux_data)
	}

	fn pre_digest_data(&self, slot: Slot, claim: &Self::Claim) -> Vec<sp_runtime::DigestItem> {
		self.worker.pre_digest_data(slot, claim)
	}

	async fn block_import_params(
		&self,
		header: Block::Header,
		header_hash: &Block::Hash,
		body: Vec<Block::Extrinsic>,
		storage_changes: StorageChanges<Block>,
		public: Self::Claim,
		aux_data: Self::AuxData,
	) -> Result<BlockImportParams<Block>, ConsensusError> {
		let parent_hash = *header.parent_hash();
		let set_id = self
			.ready_set_for_parent(
				&self
					.client
					.header(parent_hash)
					.map_err(|error| ConsensusError::ChainLookup(error.to_string()))?
					.ok_or_else(|| {
						ConsensusError::ChainLookup(format!(
							"missing proposal parent {parent_hash:?}"
						))
					})?,
			)
			.ok_or_else(|| {
				ConsensusError::ClientImport(
					"finalized head changed or GRANDPA voter is not ready; discarding proposal"
						.into(),
				)
			})?;

		if self.candidates.has_candidate(parent_hash) {
			return Err(ConsensusError::ClientImport(
				"a candidate is already known for the finalized parent; discarding proposal".into(),
			));
		}

		let (view, _) =
			self.provider.candidate_data(&header).map_err(ConsensusError::ClientImport)?;
		self.proposal_locks
			.check_and_lock(set_id, parent_hash, view, *header_hash)
			.map_err(|error| ConsensusError::ClientImport(error.to_string()))?;

		self.worker
			.block_import_params(header, header_hash, body, storage_changes, public, aux_data)
			.await
	}

	fn force_authoring(&self) -> bool {
		self.worker.force_authoring()
	}

	fn should_backoff(&self, slot: Slot, chain_head: &Block::Header) -> bool {
		!self.can_author_on(chain_head) || self.worker.should_backoff(slot, chain_head)
	}

	fn sync_oracle(&mut self) -> &mut Self::SyncOracle {
		self.worker.sync_oracle()
	}

	fn justification_sync_link(&mut self) -> &mut Self::JustificationSyncLink {
		self.worker.justification_sync_link()
	}

	fn proposer(&mut self, block: &Block::Header) -> Self::CreateProposer {
		self.worker.proposer(block)
	}

	fn telemetry(&self) -> Option<TelemetryHandle> {
		self.worker.telemetry()
	}

	fn proposing_remaining_duration(&self, slot_info: &SlotInfo<Block>) -> Duration {
		self.worker.proposing_remaining_duration(slot_info)
	}

	async fn propose(
		&mut self,
		proposer: Self::Proposer,
		claim: &Self::Claim,
		slot_info: SlotInfo<Block>,
		end_proposing_at: std::time::Instant,
	) -> Option<Proposal<Block>> {
		self.worker.propose(proposer, claim, slot_info, end_proposing_at).await
	}
}
