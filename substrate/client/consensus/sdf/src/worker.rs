// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Finality-aware, block-number-based SDF authoring.

use std::{
	future::Future,
	marker::PhantomData,
	ops::Add,
	sync::Arc,
	time::{Duration, Instant},
};

use codec::{Codec, Decode, Encode};
use futures::future::{select, Either};
use futures_timer::Delay;
use parking_lot::Mutex;
use sc_block_builder::BlockBuilderBuilder;
use sc_client_api::{backend::AuxStore, Backend as ClientBackend};
use sc_consensus::{
	BlockImport, BlockImportParams, ImportResult, JustificationSyncLink, StateAction,
};
use sc_telemetry::{telemetry, TelemetryHandle, CONSENSUS_DEBUG, CONSENSUS_INFO};
use sp_api::{ApiExt, CallApiAt, ProvideRuntimeApi};
use sp_application_crypto::{AppCrypto, AppPublic};
use sp_blockchain::HeaderBackend;
use sp_consensus::{
	BlockOrigin, Environment, Error as ConsensusError, ProposeArgs, Proposer, SyncOracle,
};
use sp_consensus_aura::AuraApi;
use sp_core::crypto::{ByteArray, Pair};
use sp_inherents::{CreateInherentDataProviders, InherentDataProvider};
use sp_keystore::KeystorePtr;
use sp_runtime::{
	traits::{Block as BlockT, Header as HeaderT, Member, NumberFor, One},
	Digest,
};

use crate::{
	block_worker::{BlockInfo, Worker, WorkerOutcome},
	digests::{self, ProposalKind},
};

const LOG_TARGET: &str = "sdf::worker";
const PROPOSAL_LOCK_PREFIX: &[u8] = b"sdf/proposal-lock/v3/";

/// Result of checking a persistent local proposal lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProposalLockOutcome {
	/// The proposal hash was persisted for the first time.
	Locked,
	/// The same proposal was already persisted and may safely be retransmitted.
	AlreadyLocked,
}

/// Error returned when checking or writing a local proposal lock.
#[derive(Debug, thiserror::Error)]
pub enum ProposalLockError<Block: BlockT> {
	/// The authority has already committed to another proposal at this block number.
	#[error("proposal equivocation prevented: locked {locked:?}, attempted {attempted:?}")]
	Conflict {
		/// Previously persisted proposal hash.
		locked: Block::Hash,
		/// Newly attempted proposal hash.
		attempted: Block::Hash,
	},
	/// Auxiliary database failure.
	#[error(transparent)]
	Backend(#[from] sp_blockchain::Error),
	/// A persisted lock could not be decoded.
	#[error("failed to decode proposal lock: {0}")]
	Decode(codec::Error),
}

/// Persistent protection against signing two SDF primary proposals at one block number.
pub struct ProposalLockStore<Block: BlockT, Client> {
	client: Arc<Client>,
	serialize: Mutex<()>,
	_marker: PhantomData<Block>,
}

impl<Block: BlockT, Client> ProposalLockStore<Block, Client> {
	/// Create a proposal lock store backed by the client's auxiliary database.
	pub fn new(client: Arc<Client>) -> Self {
		Self { client, serialize: Mutex::new(()), _marker: PhantomData }
	}
}

impl<Block, Client> ProposalLockStore<Block, Client>
where
	Block: BlockT,
	Client: AuxStore,
{
	/// Persist the pre-seal `proposal_hash` before signing it.
	///
	/// Repeating the same hash is permitted; attempting another hash for the same finalized parent
	/// and block number is rejected, including across GRANDPA authority-set changes.
	pub fn check_and_lock(
		&self,
		parent_hash: Block::Hash,
		block_number: NumberFor<Block>,
		proposal_hash: Block::Hash,
	) -> Result<ProposalLockOutcome, ProposalLockError<Block>> {
		let _guard = self.serialize.lock();
		let mut key = PROPOSAL_LOCK_PREFIX.to_vec();
		key.extend((parent_hash, block_number).encode());

		if let Some(encoded) = self.client.get_aux(&key)? {
			let locked =
				Block::Hash::decode(&mut &encoded[..]).map_err(ProposalLockError::Decode)?;
			return if locked == proposal_hash {
				Ok(ProposalLockOutcome::AlreadyLocked)
			} else {
				Err(ProposalLockError::Conflict { locked, attempted: proposal_hash })
			};
		}

		let encoded = proposal_hash.encode();
		let insert = (&key[..], &encoded[..]);
		self.client.insert_aux([&insert], [])?;
		Ok(ProposalLockOutcome::Locked)
	}
}

fn imported_proposal_blocks(local_kind: ProposalKind, imported_kind: ProposalKind) -> bool {
	imported_kind == ProposalKind::Primary || local_kind == ProposalKind::Backup
}

fn has_blocking_proposal_in_chain<Block, Chain>(
	chain: &Chain,
	parent_hash: Block::Hash,
	local_kind: ProposalKind,
) -> sp_blockchain::Result<bool>
where
	Block: BlockT,
	Chain: sp_blockchain::Backend<Block>,
	NumberFor<Block>: Add<Output = NumberFor<Block>> + One,
{
	let parent = chain.header(parent_hash)?.ok_or_else(|| {
		sp_blockchain::Error::UnknownBlock(format!("missing SDF proposal parent {parent_hash:?}"))
	})?;
	let block_number = *parent.number() + One::one();

	for hash in chain.children(parent_hash)? {
		let Some(header) = chain.header(hash)? else { continue };
		if *header.parent_hash() != parent_hash || *header.number() != block_number {
			continue;
		}

		let proposal_kind = digests::find_pre_digest::<Block>(&header).map_err(|error| {
			sp_blockchain::Error::Backend(format!(
				"failed to read SDF proposal {hash:?}: {error:?}",
			))
		})?;
		if imported_proposal_blocks(local_kind, proposal_kind) {
			return Ok(true);
		}
	}

	Ok(false)
}

/// Parameters used to construct an [`SdfWorker`].
pub struct BuildSdfWorkerParams<
	Block: BlockT,
	Client,
	Backend,
	Import,
	ProposerFactory,
	Oracle,
	Link,
	CIDP,
> {
	/// Client used for chain state, runtime APIs and local proposal locks.
	pub client: Arc<Client>,
	/// Backend used as the authoritative source of imported sibling proposals.
	pub backend: Arc<Backend>,
	/// Finalized-parent block importer used for locally authored blocks.
	pub block_import: Import,
	/// Factory used to create a transaction-aware primary proposer.
	pub proposer_factory: ProposerFactory,
	/// Creates inherent data providers for either a primary or backup proposal.
	pub create_inherent_data_providers: CIDP,
	/// Keystore containing this node's Aura-compatible authority key.
	pub keystore: KeystorePtr,
	/// Sync status used to suppress unsafe or wasteful authoring attempts.
	pub sync_oracle: Oracle,
	/// Link used to request or clear justifications after importing a block.
	pub justification_sync_link: Link,
	/// Persistent guard against signing two primary proposals at one block number.
	pub proposal_locks: Arc<ProposalLockStore<Block, Client>>,
	/// Optional consensus telemetry handle.
	pub telemetry: Option<TelemetryHandle>,
}

/// A concrete SDF authoring worker.
///
/// Aura's runtime authority list and application key remain the identity source. SDF selects the
/// primary author from the block number and lets every other local authority build the single,
/// deterministic backup proposal.
pub struct SdfWorker<
	Block: BlockT,
	Client,
	Backend,
	Import,
	ProposerFactory,
	Pair,
	Oracle,
	Link,
	CIDP,
> {
	client: Arc<Client>,
	backend: Arc<Backend>,
	block_import: Import,
	proposer_factory: ProposerFactory,
	create_inherent_data_providers: CIDP,
	keystore: KeystorePtr,
	sync_oracle: Oracle,
	justification_sync_link: Link,
	proposal_locks: Arc<ProposalLockStore<Block, Client>>,
	telemetry: Option<TelemetryHandle>,
	_marker: PhantomData<fn() -> Pair>,
}

/// Build a block-number-based SDF authoring worker.
pub fn build_sdf_worker<
	P,
	Block: BlockT,
	Client,
	Backend,
	Import,
	ProposerFactory,
	Oracle,
	Link,
	CIDP,
>(
	params: BuildSdfWorkerParams<
		Block,
		Client,
		Backend,
		Import,
		ProposerFactory,
		Oracle,
		Link,
		CIDP,
	>,
) -> SdfWorker<Block, Client, Backend, Import, ProposerFactory, P, Oracle, Link, CIDP> {
	SdfWorker {
		client: params.client,
		backend: params.backend,
		block_import: params.block_import,
		proposer_factory: params.proposer_factory,
		create_inherent_data_providers: params.create_inherent_data_providers,
		keystore: params.keystore,
		sync_oracle: params.sync_oracle,
		justification_sync_link: params.justification_sync_link,
		proposal_locks: params.proposal_locks,
		telemetry: params.telemetry,
		_marker: PhantomData,
	}
}

impl<Block, Client, Backend, Import, ProposerFactory, P, Oracle, Link, CIDP>
	SdfWorker<Block, Client, Backend, Import, ProposerFactory, P, Oracle, Link, CIDP>
where
	Block: BlockT,
	Client: HeaderBackend<Block>,
{
	fn parent_is_finalized(&self, parent: &Block::Header) -> bool {
		let info = self.client.info();
		parent.hash() == info.finalized_hash && *parent.number() == info.finalized_number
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
impl<Block, Client, Backend, Import, ProposerFactory, P, Oracle, Link, CIDP> Worker<Block>
	for SdfWorker<Block, Client, Backend, Import, ProposerFactory, P, Oracle, Link, CIDP>
where
	Block: BlockT,
	Client: ProvideRuntimeApi<Block>
		+ CallApiAt<Block>
		+ HeaderBackend<Block>
		+ AuxStore
		+ Send
		+ Sync
		+ 'static,
	Client::Api: AuraApi<Block, P::Public> + sp_block_builder::BlockBuilder<Block> + ApiExt<Block>,
	Backend: ClientBackend<Block> + 'static,
	Import: BlockImport<Block> + Send + Sync + 'static,
	ProposerFactory: Environment<Block> + Send + Sync + 'static,
	ProposerFactory::Proposer: Proposer<Block> + Send,
	P: Pair,
	P::Public: AppPublic + Member,
	P::Signature: Codec + Member + TryFrom<Vec<u8>>,
	Oracle: SyncOracle + Send + Sync,
	Link: JustificationSyncLink<Block> + Send + Sync,
	CIDP: CreateInherentDataProviders<Block, ProposalKind> + Send + Sync + 'static,
	CIDP::InherentDataProviders: InherentDataProvider + Send,
	NumberFor<Block>: Add<Output = NumberFor<Block>> + One + Ord + TryInto<u64>,
{
	fn best_chain(&self) -> Result<Block::Header, ConsensusError> {
		let hash = self.client.info().finalized_hash;
		self.client
			.header(hash)
			.map_err(|error| ConsensusError::ChainLookup(error.to_string()))?
			.ok_or(ConsensusError::ChainLookup(format!("missing finalized header {hash:?}")))
	}

	fn local_proposal_kind(
		&self,
		parent: &Block::Header,
		block_number: NumberFor<Block>,
	) -> Result<Option<ProposalKind>, ConsensusError> {
		let authorities = digests::fetch_authorities::<P::Public, Block, Client>(
			self.client.as_ref(),
			parent.hash(),
		)?;
		if authorities.is_empty() {
			return Err(ConsensusError::InvalidAuthoritiesSet);
		}

		let Some(leader) = digests::block_author(block_number, &authorities) else {
			return Err(ConsensusError::InvalidAuthoritiesSet);
		};
		if self.keystore.has_keys(&[(leader.to_raw_vec(), <P::Public as AppCrypto>::ID)]) {
			return Ok(Some(ProposalKind::Primary));
		}

		Ok(authorities
			.iter()
			.any(|authority| {
				self.keystore
					.has_keys(&[(authority.to_raw_vec(), <P::Public as AppCrypto>::ID)])
			})
			.then_some(ProposalKind::Backup))
	}

	fn has_blocking_proposal(
		&self,
		parent_hash: Block::Hash,
		kind: ProposalKind,
	) -> Result<bool, ConsensusError> {
		has_blocking_proposal_in_chain::<Block, _>(self.backend.blockchain(), parent_hash, kind)
			.map_err(|error| ConsensusError::ChainLookup(error.to_string()))
	}

	async fn on_block(&mut self, info: BlockInfo<Block>) -> WorkerOutcome<Block> {
		let parent_hash = info.parent.hash();
		let block_number = info.block_number;
		let kind = info.kind;
		if !self.parent_is_finalized(&info.parent) {
			log::debug!(
				target: LOG_TARGET,
				"Skipping {kind:?} proposal #{block_number:?}: parent {parent_hash:?} is no longer finalized",
			);
			return WorkerOutcome::Blocked;
		}

		if self.sync_oracle.is_major_syncing() {
			log::debug!(target: LOG_TARGET, "Skipping proposal #{block_number:?} during major sync");
			return WorkerOutcome::Blocked;
		}

		let authorities = match digests::fetch_authorities::<P::Public, Block, Client>(
			self.client.as_ref(),
			parent_hash,
		) {
			Ok(authorities) if !authorities.is_empty() => authorities,
			Ok(_) => {
				log::warn!(target: LOG_TARGET, "Cannot author block #{block_number:?} with no authorities");
				return WorkerOutcome::Failed;
			},
			Err(error) => {
				log::warn!(
					target: LOG_TARGET,
					"Unable to fetch authorities for block #{block_number:?}: {error}",
				);
				return WorkerOutcome::Failed;
			},
		};

		let local_kind = match self.local_proposal_kind(&info.parent, block_number) {
			Ok(local_kind) => local_kind,
			Err(error) => {
				log::warn!(
					target: LOG_TARGET,
					"Unable to determine local role for block #{block_number:?}: {error}",
				);
				return WorkerOutcome::Failed;
			},
		};
		if local_kind != Some(kind) {
			log::debug!(
				target: LOG_TARGET,
				"Local authority role changed while scheduling block #{block_number:?}",
			);
			return WorkerOutcome::Blocked;
		}

		let already_known = match self.has_blocking_proposal(parent_hash, kind) {
			Ok(known) => known,
			Err(error) => {
				log::warn!(target: LOG_TARGET, "Unable to inspect imported proposals: {error}");
				return WorkerOutcome::Failed;
			},
		};
		if already_known {
			return WorkerOutcome::Blocked;
		}

		if info.max_duration == Duration::ZERO {
			log::debug!(target: LOG_TARGET, "No proposal time remains for block #{block_number:?}");
			return WorkerOutcome::Failed;
		}
		let deadline = Instant::now() + info.max_duration;
		let telemetry = self.telemetry.clone();
		telemetry!(
			telemetry;
			CONSENSUS_DEBUG;
			"sdf.starting_authorship";
			"block_number" => ?block_number,
			"kind" => ?kind,
			"parent_hash" => ?parent_hash,
		);

		let inherent_data_providers = match until(
			self.create_inherent_data_providers
				.create_inherent_data_providers(parent_hash, kind),
			deadline,
		)
		.await
		{
			Some(Ok(providers)) => providers,
			Some(Err(error)) => {
				log::warn!(
					target: LOG_TARGET,
					"Unable to create inherent providers for block #{block_number:?}: {error}",
				);
				return WorkerOutcome::Failed;
			},
			None => {
				log::warn!(target: LOG_TARGET, "Creating inherents timed out for block #{block_number:?}");
				return WorkerOutcome::Failed;
			},
		};
		let inherent_data =
			match until(inherent_data_providers.create_inherent_data(), deadline).await {
				Some(Ok(inherent_data)) => inherent_data,
				Some(Err(error)) => {
					log::warn!(
						target: LOG_TARGET,
						"Unable to create inherent data for block #{block_number:?}: {error}",
					);
					return WorkerOutcome::Failed;
				},
				None => {
					log::warn!(target: LOG_TARGET, "Creating inherents timed out for block #{block_number:?}");
					return WorkerOutcome::Failed;
				},
			};

		let inherent_digests = Digest { logs: vec![digests::pre_digest(kind)] };
		let (header, body, storage_changes) = match kind {
			ProposalKind::Primary => {
				let proposer = match until(self.proposer_factory.init(&info.parent), deadline).await
				{
					Some(Ok(proposer)) => proposer,
					Some(Err(error)) => {
						log::warn!(
							target: LOG_TARGET,
							"Unable to initialize proposer for block #{block_number:?}: {error}",
						);
						return WorkerOutcome::Failed;
					},
					None => {
						log::warn!(target: LOG_TARGET, "Initializing proposer timed out for block #{block_number:?}");
						return WorkerOutcome::Failed;
					},
				};

				let proposing_duration = deadline.saturating_duration_since(Instant::now());
				if proposing_duration.is_zero() {
					return WorkerOutcome::Failed;
				}
				let proposal = proposer.propose(ProposeArgs {
					inherent_data,
					inherent_digests,
					max_duration: proposing_duration * 98 / 100,
					block_size_limit: info.block_size_limit,
					..Default::default()
				});
				let proposal = match until(proposal, deadline).await {
					Some(Ok(proposal)) => proposal,
					Some(Err(error)) => {
						log::warn!(target: LOG_TARGET, "Proposing block #{block_number:?} failed: {error}");
						return WorkerOutcome::Failed;
					},
					None => {
						log::warn!(target: LOG_TARGET, "Discarding proposal #{block_number:?}: timed out");
						return WorkerOutcome::Failed;
					},
				};
				let (header, body) = proposal.block.deconstruct();
				(header, body, proposal.storage_changes)
			},
			ProposalKind::Backup => {
				let mut builder = match BlockBuilderBuilder::new(self.client.as_ref())
					.on_parent_block(parent_hash)
					.with_parent_block_number(*info.parent.number())
					.with_inherent_digests(inherent_digests)
					.build()
				{
					Ok(builder) => builder,
					Err(error) => {
						log::warn!(target: LOG_TARGET, "Unable to initialize backup builder: {error}");
						return WorkerOutcome::Failed;
					},
				};
				let inherents = match builder.create_inherents(inherent_data) {
					Ok(inherents) => inherents,
					Err(error) => {
						log::warn!(target: LOG_TARGET, "Unable to create backup inherents: {error}");
						return WorkerOutcome::Failed;
					},
				};
				for inherent in inherents {
					if let Err(error) = builder.push(inherent) {
						log::warn!(target: LOG_TARGET, "Unable to apply backup inherent: {error}");
						return WorkerOutcome::Failed;
					}
				}
				let block = match builder.build() {
					Ok(block) => block,
					Err(error) => {
						log::warn!(target: LOG_TARGET, "Unable to finalize backup block: {error}");
						return WorkerOutcome::Failed;
					},
				};
				let (block, storage_changes) = block.into_inner();
				let (header, body) = block.deconstruct();
				(header, body, storage_changes)
			},
		};

		if *header.parent_hash() != parent_hash || *header.number() != block_number {
			log::warn!(
				target: LOG_TARGET,
				"Builder returned a block with the wrong parent or number for #{block_number:?}",
			);
			return WorkerOutcome::Failed;
		}
		match digests::find_pre_digest::<Block>(&header) {
			Ok(header_kind) => {
				if header_kind != kind {
					log::warn!(
						target: LOG_TARGET,
						"Builder returned {header_kind:?} while authoring {kind:?} block #{block_number:?}",
					);
					return WorkerOutcome::Failed;
				}
			},
			Err(error) => {
				log::warn!(
					target: LOG_TARGET,
					"Builder returned an invalid SDF digest for block #{block_number:?}: {error}",
				);
				return WorkerOutcome::Failed;
			},
		}

		if !self.parent_is_finalized(&info.parent) {
			log::debug!(
				target: LOG_TARGET,
				"Finalized head changed while proposing block #{block_number:?}; discarding",
			);
			return WorkerOutcome::Blocked;
		}

		let blocking_proposal_known = match self.has_blocking_proposal(parent_hash, kind) {
			Ok(known) => known,
			Err(error) => {
				log::warn!(target: LOG_TARGET, "Unable to recheck imported proposals: {error}");
				return WorkerOutcome::Failed;
			},
		};
		if blocking_proposal_known {
			log::debug!(
				target: LOG_TARGET,
				"A preferred proposal arrived while building {kind:?} block #{block_number:?}; discarding",
			);
			return WorkerOutcome::Blocked;
		}

		let preseal_hash = header.hash();
		let seal = match kind {
			ProposalKind::Primary => {
				if let Err(error) =
					self.proposal_locks.check_and_lock(parent_hash, block_number, preseal_hash)
				{
					log::warn!(
						target: LOG_TARGET,
						"Refusing to sign primary proposal #{block_number:?}: {error}",
					);
					return WorkerOutcome::Failed;
				}
				let Some(leader) =
					digests::claim_primary::<P, _>(block_number, &authorities, &self.keystore)
						.await
				else {
					log::warn!(target: LOG_TARGET, "Primary key disappeared before sealing #{block_number:?}");
					return WorkerOutcome::Failed;
				};
				match digests::primary_seal::<_, P>(&preseal_hash, &leader, &self.keystore) {
					Ok(seal) => seal,
					Err(error) => {
						log::warn!(target: LOG_TARGET, "Unable to seal primary #{block_number:?}: {error}");
						return WorkerOutcome::Failed;
					},
				}
			},
			ProposalKind::Backup => digests::backup_seal::<P::Signature>(),
		};

		let mut import_params = BlockImportParams::new(BlockOrigin::Own, header);
		import_params.post_digests.push(seal);
		import_params.body = Some(body.clone());
		import_params.state_action = StateAction::from(storage_changes);
		let post_header: Block::Header = import_params.post_header();

		log::info!(
			target: LOG_TARGET,
			"🔖 Built {kind:?} block #{}: {:?}",
			post_header.number(),
			post_header.hash(),
		);
		telemetry!(
			telemetry;
			CONSENSUS_INFO;
			"sdf.built_block";
			"kind" => ?kind,
			"header_num" => ?post_header.number(),
			"hash" => ?post_header.hash(),
		);

		let result = match self.block_import.import_block(import_params).await {
			Ok(result) => result,
			Err(error) => {
				log::warn!(
					target: LOG_TARGET,
					"Error importing {kind:?} block built on {parent_hash:?}: {error}",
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
					"Locally authored {kind:?} block #{block_number:?} was not imported: {other:?}",
				);
				WorkerOutcome::Failed
			},
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::collections::HashMap;
	use substrate_test_runtime_client::runtime::{Block, H256};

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

	#[test]
	fn proposal_lock_is_keyed_by_parent_and_number() {
		let client = Arc::new(MemoryAuxStore::default());
		let parent = H256::repeat_byte(1);
		let other_parent = H256::repeat_byte(4);
		let first = H256::repeat_byte(2);
		let conflicting = H256::repeat_byte(3);

		let locks = ProposalLockStore::<Block, _>::new(client.clone());
		assert_eq!(locks.check_and_lock(parent, 11, first).unwrap(), ProposalLockOutcome::Locked,);

		let after_restart = ProposalLockStore::<Block, _>::new(client);
		assert_eq!(
			after_restart.check_and_lock(parent, 11, first).unwrap(),
			ProposalLockOutcome::AlreadyLocked,
		);
		assert!(matches!(
			after_restart.check_and_lock(parent, 11, conflicting),
			Err(ProposalLockError::Conflict { locked, attempted })
				if locked == first && attempted == conflicting
		));
		assert_eq!(
			after_restart.check_and_lock(other_parent, 11, conflicting).unwrap(),
			ProposalLockOutcome::Locked,
		);
		assert_eq!(
			after_restart.check_and_lock(parent, 12, conflicting).unwrap(),
			ProposalLockOutcome::Locked,
		);
	}

	#[test]
	fn imported_proposal_priority_blocks_only_equal_or_lower_priority_authors() {
		assert!(imported_proposal_blocks(ProposalKind::Primary, ProposalKind::Primary));
		assert!(!imported_proposal_blocks(ProposalKind::Primary, ProposalKind::Backup));
		assert!(imported_proposal_blocks(ProposalKind::Backup, ProposalKind::Primary));
		assert!(imported_proposal_blocks(ProposalKind::Backup, ProposalKind::Backup));
	}
}
