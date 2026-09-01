// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Persistent candidate and local proposal state.

use std::{marker::PhantomData, ops::Add, sync::Arc};

use codec::{Decode, Encode};
use parking_lot::{Mutex, RwLock};
use sc_client_api::{backend::AuxStore, OnFinalityAction, PreCommitActions};
use sp_runtime::traits::{Block as BlockT, Header as HeaderT, NumberFor, One};

use crate::digests::find_pre_digest;

const PREFERRED_CANDIDATE_KEY: &[u8] = b"sdf/preferred-candidate/v1";
const PROPOSAL_LOCK_PREFIX: &[u8] = b"sdf/proposal-lock/v1/";

/// A verified direct child of a finalized block.
#[derive(Clone, Debug, PartialEq, Eq, Encode, Decode)]
pub struct Candidate<Block: BlockT> {
	/// Candidate parent, which was the local finalized head when imported.
	pub parent_hash: Block::Hash,
	/// Candidate block number.
	pub number: NumberFor<Block>,
	/// SDF proposal view.
	pub view: u64,
	/// Full block hash, including the SDF seal.
	pub hash: Block::Hash,
}

impl<Block: BlockT> Candidate<Block> {
	fn rank(&self) -> (u64, Block::Hash) {
		(self.view, self.hash)
	}
}

/// Persistent preferred candidate for the one currently unfinalized height.
///
/// Only the running minimum by `(view, hash)` is retained. It is attached to the same auxiliary
/// transaction as block import and published in memory only after the inner importer reports
/// `Imported`.
#[derive(Clone)]
pub struct CandidateStore<Block: BlockT> {
	state: Arc<RwLock<Option<Candidate<Block>>>>,
	pub(crate) import_lock: Arc<futures::lock::Mutex<()>>,
}

impl<Block: BlockT> CandidateStore<Block> {
	/// Load candidate state from the client's auxiliary database.
	pub fn load(client: &impl AuxStore) -> sp_blockchain::Result<Self> {
		let state = client
			.get_aux(PREFERRED_CANDIDATE_KEY)?
			.map(|encoded| {
				Candidate::<Block>::decode(&mut &encoded[..]).map_err(|error| {
					sp_blockchain::Error::Backend(format!(
						"Failed to decode the preferred SDF candidate: {error}",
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

	/// Return the preferred candidate for `parent_hash`.
	pub fn preferred(&self, parent_hash: Block::Hash) -> Option<Candidate<Block>> {
		self.state
			.read()
			.as_ref()
			.filter(|candidate| candidate.parent_hash == parent_hash)
			.cloned()
	}

	/// Return whether any candidate is known for `parent_hash`.
	pub fn has_candidate(&self, parent_hash: Block::Hash) -> bool {
		self.preferred(parent_hash).is_some()
	}

	/// Rebuild the preferred candidate from all direct children of the finalized head.
	///
	/// Call this before scheduling each finalized parent. Initial, warp and gap sync intentionally
	/// bypass the live finalized-parent gate, so the next unfinalized height may need to be recovered
	/// from the backend rather than import-time state.
	pub fn rebuild_from_chain<Chain, Client>(
		&self,
		chain: &Chain,
		client: &Client,
	) -> sp_blockchain::Result<()>
	where
		Chain: sp_blockchain::Backend<Block>,
		Client: AuxStore,
		NumberFor<Block>: Add<Output = NumberFor<Block>> + One,
	{
		let info = chain.info();
		let next_number = info.finalized_number + One::one();
		let mut preferred: Option<Candidate<Block>> = None;
		for hash in chain.children(info.finalized_hash)? {
			let Some(header) = chain.header(hash)? else { continue };
			if *header.number() != next_number || *header.parent_hash() != info.finalized_hash {
				continue;
			}
			let view = find_pre_digest::<Block>(&header).map_err(|e| {
				sp_blockchain::Error::Backend(format!(
					"failed to rebuild SDF candidate {hash:?}: {e:?}",
				))
			})?;
			let candidate =
				Candidate { parent_hash: info.finalized_hash, number: next_number, view, hash };
			if preferred.as_ref().is_none_or(|known| candidate.rank() < known.rank()) {
				preferred = Some(candidate);
			}
		}

		if let Some(candidate) = preferred {
			let encoded = candidate.encode();
			let insert = (PREFERRED_CANDIDATE_KEY, &encoded[..]);
			client.insert_aux([&insert], [])?;
			*self.state.write() = Some(candidate);
		} else {
			let key: &[u8] = PREFERRED_CANDIDATE_KEY;
			client.insert_aux([], [&key])?;
			*self.state.write() = None;
		}

		Ok(())
	}

	pub(crate) fn prepare_insert(
		&self,
		candidate: Candidate<Block>,
	) -> (Vec<u8>, bool, Candidate<Block>) {
		let next = match self
			.state
			.read()
			.as_ref()
			.filter(|known| known.parent_hash == candidate.parent_hash)
		{
			Some(known) if known.rank() <= candidate.rank() => known.clone(),
			_ => candidate.clone(),
		};
		let is_preferred = next.hash == candidate.hash;
		(next.encode(), is_preferred, next)
	}

	pub(crate) fn commit(&self, candidate: Candidate<Block>) {
		*self.state.write() = Some(candidate);
	}

	/// Register atomic cleanup of the preferred candidate whenever finality advances.
	pub fn register_finality_cleanup(&self, client: &impl PreCommitActions<Block>) {
		let state = self.state.clone();
		let action: OnFinalityAction<Block> = Box::new(move |_| {
			*state.write() = None;
			vec![(PREFERRED_CANDIDATE_KEY.to_vec(), None)]
		});
		client.register_finality_action(action);
	}
}

impl<Block: BlockT> Default for CandidateStore<Block> {
	fn default() -> Self {
		Self::empty()
	}
}

pub(crate) fn preferred_candidate_auxiliary(encoded: Vec<u8>) -> (Vec<u8>, Option<Vec<u8>>) {
	(PREFERRED_CANDIDATE_KEY.to_vec(), Some(encoded))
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

/// Persistent protection against signing two SDF proposals in one view.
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
	/// Repeating the same hash is permitted; attempting another hash for the same
	/// `(GRANDPA set, finalized parent, SDF view)` is rejected.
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
		self.client.insert_aux([&insert], [])?;
		Ok(ProposalLockOutcome::Locked)
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use sc_client_api::Backend as _;
	use sp_blockchain::HeaderBackend as _;
	use sp_consensus::BlockOrigin;
	use sp_runtime::generic::Digest;
	use std::collections::HashMap;
	use substrate_test_runtime_client::prelude::BlockBuilderBuilder;
	use substrate_test_runtime_client::{
		runtime::{Block, H256},
		ClientBlockImportExt, ClientExt, DefaultTestClientBuilderExt, TestClientBuilder,
		TestClientBuilderExt,
	};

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
		Candidate { parent_hash: parent, number: 1, view, hash }
	}

	#[test]
	fn candidate_order_is_independent_of_import_order() {
		let parent = H256::repeat_byte(1);
		let early = candidate(parent, H256::repeat_byte(9), 4);
		let late = candidate(parent, H256::repeat_byte(1), 5);

		for order in [[late.clone(), early.clone()], [early.clone(), late.clone()]] {
			let store = CandidateStore::<Block>::empty();
			for value in order {
				let (_, _, next) = store.prepare_insert(value);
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
		let (_, _, next) = store.prepare_insert(high);
		store.commit(next);
		let (_, preferred, next) = store.prepare_insert(low.clone());
		store.commit(next);

		assert!(preferred);
		assert_eq!(store.preferred(parent).map(|value| value.hash), Some(low.hash));
	}

	#[test]
	fn worse_candidate_does_not_replace_preferred() {
		let parent = H256::repeat_byte(1);
		let preferred = candidate(parent, H256::repeat_byte(9), 4);
		let worse = candidate(parent, H256::repeat_byte(1), 5);
		let store = CandidateStore::<Block>::empty();
		let (_, _, next) = store.prepare_insert(preferred.clone());
		store.commit(next);

		let (_, is_preferred, next) = store.prepare_insert(worse);
		assert!(!is_preferred);
		assert_eq!(next, preferred);
		store.commit(next);
		assert_eq!(store.preferred(parent), Some(preferred));
	}

	#[test]
	fn changing_parent_resets_preferred_candidate() {
		let old_parent = H256::repeat_byte(1);
		let new_parent = H256::repeat_byte(2);
		let old = candidate(old_parent, H256::repeat_byte(3), 1);
		let new = candidate(new_parent, H256::repeat_byte(4), 99);
		let store = CandidateStore::<Block>::empty();
		let (_, _, next) = store.prepare_insert(old);
		store.commit(next);

		let (_, is_preferred, next) = store.prepare_insert(new.clone());
		assert!(is_preferred);
		assert_eq!(next, new);
		store.commit(next);
		assert_eq!(store.preferred(old_parent), None);
		assert_eq!(store.preferred(new_parent), Some(new));
	}

	#[test]
	fn preferred_candidate_survives_restart() {
		let client = MemoryAuxStore::default();
		let parent = H256::repeat_byte(1);
		let value = candidate(parent, H256::repeat_byte(2), 4);
		let store = CandidateStore::<Block>::empty();
		let (encoded, _, next) = store.prepare_insert(value.clone());
		store.commit(next);
		let (key, encoded) = preferred_candidate_auxiliary(encoded);
		let encoded = encoded.unwrap();
		let insert = (&key[..], &encoded[..]);
		client.insert_aux([&insert], std::iter::empty::<&&[u8]>()).unwrap();

		let after_restart = CandidateStore::<Block>::load(&client).unwrap();
		assert_eq!(after_restart.preferred(parent), Some(value));
	}

	#[test]
	fn rebuild_recovers_a_child_imported_before_its_parent_was_finalized() {
		let (client, backend) = TestClientBuilder::new().build_with_backend();
		let client = Arc::new(client);
		let genesis = client.info();
		let parent = BlockBuilderBuilder::new(&*client)
			.on_parent_block(genesis.finalized_hash)
			.with_parent_block_number(genesis.finalized_number)
			.with_inherent_digests(Digest { logs: vec![crate::digests::pre_digest(0)] })
			.build()
			.unwrap()
			.build()
			.unwrap()
			.block;
		futures::executor::block_on(client.import(BlockOrigin::Own, parent.clone())).unwrap();

		let child = BlockBuilderBuilder::new(&*client)
			.on_parent_block(parent.hash())
			.with_parent_block_number(1)
			.with_inherent_digests(Digest { logs: vec![crate::digests::pre_digest(1)] })
			.build()
			.unwrap()
			.build()
			.unwrap()
			.block;
		futures::executor::block_on(client.import(BlockOrigin::Own, child.clone())).unwrap();

		client.finalize_block(parent.hash(), None).unwrap();
		let store = CandidateStore::<Block>::empty();
		store.rebuild_from_chain(backend.blockchain(), client.as_ref()).unwrap();

		assert_eq!(
			store.preferred(parent.hash()).map(|candidate| (candidate.hash, candidate.view)),
			Some((child.hash(), 1)),
		);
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
