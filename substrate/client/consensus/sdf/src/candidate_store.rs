// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Persistent candidate and local proposal state.

use std::{marker::PhantomData, ops::Add, sync::Arc};

use codec::{Codec, Decode, Encode};
use parking_lot::{Mutex, RwLock};
use sc_client_api::{backend::AuxStore, OnFinalityAction, PreCommitActions};
use sp_runtime::traits::{Block as BlockT, Header as HeaderT, NumberFor, One};

const CANDIDATE_STATE_KEY: &[u8] = b"sdf/candidates/v1";
const PROPOSAL_LOCK_PREFIX: &[u8] = b"sdf/proposal-lock/v1/";

/// A verified direct child of a finalized block.
#[derive(Clone, Debug, PartialEq, Eq, Encode, Decode)]
pub struct Candidate<Block: BlockT> {
	/// Candidate parent, which was the local finalized head when imported.
	pub parent_hash: Block::Hash,
	/// Candidate block number.
	pub number: NumberFor<Block>,
	/// Aura slot, used as the proposal view.
	pub view: u64,
	/// Full block hash, including the Aura seal.
	pub hash: Block::Hash,
	/// Optional encoded author identity, for diagnostics and equivocation reporting.
	pub author: Option<Vec<u8>>,
}

impl<Block: BlockT> Candidate<Block> {
	fn rank(&self) -> (u64, Block::Hash) {
		(self.view, self.hash)
	}
}

#[derive(Clone, Debug, PartialEq, Eq, Encode, Decode)]
pub(crate) struct CandidateSnapshot<Block: BlockT> {
	parent_hash: Block::Hash,
	parent_number: NumberFor<Block>,
	candidates: Vec<Candidate<Block>>,
}

impl<Block: BlockT> CandidateSnapshot<Block> {
	fn preferred(&self) -> Option<&Candidate<Block>> {
		self.candidates.iter().min_by_key(|candidate| candidate.rank())
	}
}

/// Extract protocol metadata from a consensus-verified candidate header.
pub trait CandidateDataProvider<Block: BlockT>: Clone + Send + Sync + 'static {
	/// Return `(view, encoded author)` for a candidate.
	fn candidate_data(&self, header: &Block::Header) -> Result<(u64, Option<Vec<u8>>), String>;
}

/// Candidate metadata provider for Aura headers.
///
/// Aura signature and expected-author checks remain the responsibility of `AuraVerifier`; this
/// provider extracts the already-verified slot used for deterministic ranking.
pub struct AuraCandidateDataProvider<Signature>(PhantomData<Signature>);

impl<Signature> Copy for AuraCandidateDataProvider<Signature> {}

impl<Signature> Clone for AuraCandidateDataProvider<Signature> {
	fn clone(&self) -> Self {
		*self
	}
}

impl<Signature> Default for AuraCandidateDataProvider<Signature> {
	fn default() -> Self {
		Self::new()
	}
}

impl<Signature> AuraCandidateDataProvider<Signature> {
	/// Create an Aura candidate metadata provider.
	pub fn new() -> Self {
		Self(PhantomData)
	}
}

impl<Block, Signature> CandidateDataProvider<Block> for AuraCandidateDataProvider<Signature>
where
	Block: BlockT,
	Signature: Codec + Send + Sync + 'static,
{
	fn candidate_data(&self, header: &Block::Header) -> Result<(u64, Option<Vec<u8>>), String> {
		let slot = sc_consensus_aura::find_pre_digest::<Block, Signature>(header)
			.map_err(|e| e.to_string())?;
		Ok((*slot, None))
	}
}

/// Persistent candidates for the one currently unfinalized height.
///
/// The complete snapshot is attached to the same auxiliary transaction as block import. The
/// in-memory value is published only after the inner importer reports `Imported`.
#[derive(Clone)]
pub struct CandidateStore<Block: BlockT> {
	state: Arc<RwLock<Option<CandidateSnapshot<Block>>>>,
	pub(crate) import_lock: Arc<futures::lock::Mutex<()>>,
}

impl<Block: BlockT> CandidateStore<Block> {
	/// Load candidate state from the client's auxiliary database.
	pub fn load(client: &impl AuxStore) -> sp_blockchain::Result<Self> {
		let state = client
			.get_aux(CANDIDATE_STATE_KEY)?
			.map(|encoded| {
				CandidateSnapshot::<Block>::decode(&mut &encoded[..]).map_err(|error| {
					sp_blockchain::Error::Backend(format!(
						"Failed to decode SDF candidates: {error}",
					))
				})
			})
			.transpose()?;

		Ok(Self { state: Arc::new(RwLock::new(state)), import_lock: Default::default() })
	}

	/// Create an empty store. This is useful for a new database or tests.
	pub fn empty() -> Self {
		Self { state: Arc::new(RwLock::new(None)), import_lock: Default::default() }
	}

	/// Return all candidates known for `parent_hash`.
	pub fn candidates(&self, parent_hash: Block::Hash) -> Vec<Candidate<Block>> {
		self.state
			.read()
			.as_ref()
			.filter(|state| state.parent_hash == parent_hash)
			.map(|state| state.candidates.clone())
			.unwrap_or_default()
	}

	/// Return the preferred candidate for `parent_hash`.
	pub fn preferred(&self, parent_hash: Block::Hash) -> Option<Candidate<Block>> {
		self.state
			.read()
			.as_ref()
			.filter(|state| state.parent_hash == parent_hash)
			.and_then(|state| state.preferred().cloned())
	}

	/// Return whether any candidate is known for `parent_hash`.
	pub fn has_candidate(&self, parent_hash: Block::Hash) -> bool {
		self.preferred(parent_hash).is_some()
	}

	/// Rebuild candidates from all direct children of the current finalized head.
	///
	/// Call this after initial, warp or gap sync has stopped and before authoring is enabled. Those
	/// historical import modes intentionally bypass the live finalized-parent gate, so their last
	/// unfinalized height must be reconstructed from the backend rather than import-time state.
	pub fn rebuild_from_chain<Chain, Client, Provider>(
		&self,
		chain: &Chain,
		client: &Client,
		provider: &Provider,
	) -> sp_blockchain::Result<()>
	where
		Chain: sp_blockchain::Backend<Block>,
		Client: AuxStore,
		Provider: CandidateDataProvider<Block>,
		NumberFor<Block>: Add<Output = NumberFor<Block>> + One,
	{
		let info = chain.info();
		let next_number = info.finalized_number + One::one();
		let mut candidates = Vec::new();
		for hash in chain.children(info.finalized_hash)? {
			let Some(header) = chain.header(hash)? else { continue };
			if *header.number() != next_number || *header.parent_hash() != info.finalized_hash {
				continue;
			}
			let (view, author) = provider.candidate_data(&header).map_err(|error| {
				sp_blockchain::Error::Backend(format!(
					"Failed to rebuild SDF candidate {hash:?}: {error}",
				))
			})?;
			candidates.push(Candidate {
				parent_hash: info.finalized_hash,
				number: next_number,
				view,
				hash,
				author,
			});
		}

		if candidates.is_empty() {
			let key: &[u8] = CANDIDATE_STATE_KEY;
			client.insert_aux([], [&key])?;
			*self.state.write() = None;
		} else {
			let snapshot = CandidateSnapshot {
				parent_hash: info.finalized_hash,
				parent_number: info.finalized_number,
				candidates,
			};
			let encoded = snapshot.encode();
			let insert = (CANDIDATE_STATE_KEY, &encoded[..]);
			client.insert_aux([&insert], [])?;
			*self.state.write() = Some(snapshot);
		}

		Ok(())
	}

	pub(crate) fn prepare_insert(
		&self,
		parent_number: NumberFor<Block>,
		candidate: Candidate<Block>,
	) -> (Vec<u8>, bool, CandidateSnapshot<Block>) {
		let mut next = self
			.state
			.read()
			.as_ref()
			.filter(|state| state.parent_hash == candidate.parent_hash)
			.cloned()
			.unwrap_or_else(|| CandidateSnapshot {
				parent_hash: candidate.parent_hash,
				parent_number,
				candidates: Vec::new(),
			});

		if !next.candidates.iter().any(|known| known.hash == candidate.hash) {
			next.candidates.push(candidate.clone());
		}
		let is_preferred = next.preferred().map(|known| known.hash) == Some(candidate.hash);
		(next.encode(), is_preferred, next)
	}

	pub(crate) fn commit(&self, snapshot: CandidateSnapshot<Block>) {
		*self.state.write() = Some(snapshot);
	}

	/// Register atomic cleanup of the active candidate snapshot whenever finality advances.
	pub fn register_finality_cleanup(&self, client: &impl PreCommitActions<Block>) {
		let state = self.state.clone();
		let action: OnFinalityAction<Block> = Box::new(move |_| {
			*state.write() = None;
			vec![(CANDIDATE_STATE_KEY.to_vec(), None)]
		});
		client.register_finality_action(action);
	}
}

impl<Block: BlockT> Default for CandidateStore<Block> {
	fn default() -> Self {
		Self::empty()
	}
}

pub(crate) fn candidate_auxiliary(encoded: Vec<u8>) -> (Vec<u8>, Option<Vec<u8>>) {
	(CANDIDATE_STATE_KEY.to_vec(), Some(encoded))
}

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
	/// The authority has already committed to another proposal in this view.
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

/// Persistent protection against signing two Aura proposals in one view.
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
	/// Persist `proposal_hash` before signing it. For Aura this is the pre-seal header hash.
	///
	/// Repeating the same hash is permitted; attempting another hash for the same
	/// `(GRANDPA set, finalized parent, Aura view)` is rejected.
	pub fn check_and_lock(
		&self,
		set_id: u64,
		parent_hash: Block::Hash,
		view: u64,
		proposal_hash: Block::Hash,
	) -> Result<ProposalLockOutcome, ProposalLockError<Block>> {
		let _guard = self.serialize.lock();
		let mut key = PROPOSAL_LOCK_PREFIX.to_vec();
		key.extend((set_id, parent_hash, view).encode());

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
		self.client.insert_aux([&insert], std::iter::empty::<&&[u8]>())?;
		Ok(ProposalLockOutcome::Locked)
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

	fn candidate(parent: H256, hash: H256, view: u64) -> Candidate<Block> {
		Candidate { parent_hash: parent, number: 1, view, hash, author: None }
	}

	#[test]
	fn candidate_order_is_independent_of_import_order() {
		let parent = H256::repeat_byte(1);
		let early = candidate(parent, H256::repeat_byte(9), 4);
		let late = candidate(parent, H256::repeat_byte(1), 5);

		for order in [[late.clone(), early.clone()], [early.clone(), late.clone()]] {
			let store = CandidateStore::<Block>::empty();
			for value in order {
				let (_, _, next) = store.prepare_insert(0, value);
				store.commit(next);
			}
			assert_eq!(store.preferred(parent).map(|value| value.hash), Some(early.hash));
		}
	}

	#[test]
	fn block_hash_breaks_same_view_ties() {
		let parent = H256::repeat_byte(1);
		let high = candidate(parent, H256::repeat_byte(9), 4);
		let low = candidate(parent, H256::repeat_byte(2), 4);
		let store = CandidateStore::<Block>::empty();
		let (_, _, next) = store.prepare_insert(0, high);
		store.commit(next);
		let (_, preferred, next) = store.prepare_insert(0, low.clone());
		store.commit(next);

		assert!(preferred);
		assert_eq!(store.preferred(parent).map(|value| value.hash), Some(low.hash));
	}

	#[test]
	fn candidate_snapshot_survives_restart() {
		let client = MemoryAuxStore::default();
		let parent = H256::repeat_byte(1);
		let value = candidate(parent, H256::repeat_byte(2), 4);
		let store = CandidateStore::<Block>::empty();
		let (encoded, _, next) = store.prepare_insert(0, value.clone());
		store.commit(next);
		let (key, encoded) = candidate_auxiliary(encoded);
		let encoded = encoded.unwrap();
		let insert = (&key[..], &encoded[..]);
		client.insert_aux([&insert], std::iter::empty::<&&[u8]>()).unwrap();

		let after_restart = CandidateStore::<Block>::load(&client).unwrap();
		assert_eq!(after_restart.preferred(parent), Some(value));
	}

	#[test]
	fn proposal_lock_survives_restart_and_rejects_equivocation() {
		let client = Arc::new(MemoryAuxStore::default());
		let parent = H256::repeat_byte(1);
		let first = H256::repeat_byte(2);
		let conflicting = H256::repeat_byte(3);

		let locks = ProposalLockStore::<Block, _>::new(client.clone());
		assert_eq!(
			locks.check_and_lock(7, parent, 11, first).unwrap(),
			ProposalLockOutcome::Locked,
		);

		let after_restart = ProposalLockStore::<Block, _>::new(client);
		assert_eq!(
			after_restart.check_and_lock(7, parent, 11, first).unwrap(),
			ProposalLockOutcome::AlreadyLocked,
		);
		assert!(matches!(
			after_restart.check_and_lock(7, parent, 11, conflicting),
			Err(ProposalLockError::Conflict { locked, attempted })
				if locked == first && attempted == conflicting
		));
	}
}
