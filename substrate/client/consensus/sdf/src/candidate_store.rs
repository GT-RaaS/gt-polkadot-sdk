// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Persistent candidate and local proposal state.

use std::{fmt::Debug, marker::PhantomData, ops::Add, sync::Arc};

use codec::{Codec, Decode, DecodeAll, Encode};
use parking_lot::{Mutex, RwLock};
use sc_client_api::{backend::AuxStore, OnFinalityAction, PreCommitActions};
use sp_api::{ApiExt, ProvideRuntimeApi};
use sp_consensus_aura::AuraApi;
use sp_consensus_grandpa::GrandpaApi;
use sp_core::crypto::Pair;
use sp_runtime::traits::{Block as BlockT, Header as HeaderT, NumberFor, One, Zero};

use crate::{
	digests::{
		check_header_timeout_certificate, check_header_view_and_seal, check_timeout_certificate,
		fetch_authorities, find_pre_digest,
	},
	TimeoutCertificate,
};

const CERTIFIED_CANDIDATE_STATE_KEY: &[u8] = b"sdf/certified-candidate/v2";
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

/// The certified view and preferred candidate for the current finalized parent.
///
/// A timeout certificate for view `v` advances `certified_view` to `v + 1`. Candidates below
/// that floor remain valid imported blocks, but are deliberately absent from `preferred`.
#[derive(Clone, Debug, PartialEq, Eq, Encode, Decode)]
pub(crate) struct CertifiedCandidateState<Block: BlockT> {
	parent_hash: Block::Hash,
	tc_view: u64,
	tc: Option<TimeoutCertificate<Block::Hash, NumberFor<Block>>>,
	preferred: Option<Candidate<Block>>,
}

impl<Block: BlockT> CertifiedCandidateState<Block> {
	fn new(parent_hash: Block::Hash, tc_view: u64) -> Self {
		Self { parent_hash, tc_view, tc: None, preferred: None }
	}

	/// Consider a candidate whose verifier marker carries the certificate checked for its view.
	fn consider(
		&mut self,
		candidate: Candidate<Block>,
		verified: bool,
		tc: Option<TimeoutCertificate<Block::Hash, NumberFor<Block>>>,
	) -> bool {
		debug_assert_eq!(self.parent_hash, candidate.parent_hash);

		if !verified || candidate.view < self.tc_view {
			return false;
		}

		if candidate.view > self.tc_view {
			if tc.as_ref().and_then(TimeoutCertificate::certified_view) != Some(candidate.view) {
				return false;
			}
			self.tc_view = candidate.view;
			self.tc = tc;
			self.preferred = Some(candidate);
			return true;
		}
		if tc.as_ref().and_then(TimeoutCertificate::certified_view) == Some(candidate.view) {
			self.tc = tc;
		}

		match &self.preferred {
			Some(known) if known.hash <= candidate.hash => known.hash == candidate.hash,
			_ => {
				self.preferred = Some(candidate);
				true
			},
		}
	}

	fn install_tc(&mut self, tc: TimeoutCertificate<Block::Hash, NumberFor<Block>>) -> bool {
		let Some(tc_view) = tc.certified_view() else { return false };
		if tc_view < self.tc_view || (tc_view == self.tc_view && self.tc.as_ref() == Some(&tc)) {
			return false;
		}

		if tc_view > self.tc_view {
			self.tc_view = tc_view;
			self.preferred = None;
		}
		self.tc = Some(tc);
		true
	}
}

/// One coherent read of the timeout-certified state for a finalized parent.
///
/// Keeping these fields in one snapshot prevents callers from observing a view, certificate, and
/// candidate presence that came from different [`CandidateStore`] revisions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CandidateSnapshot<Block: BlockT> {
	pub(crate) tc_view: u64,
	pub(crate) tc: Option<TimeoutCertificate<Block::Hash, NumberFor<Block>>>,
	pub(crate) has_candidate: bool,
}

/// A timeout-certificate update prepared from one in-memory candidate-state snapshot.
///
/// Callers that coordinate with block import must hold [`CandidateStore::import_lock`] from
/// preparation through persistence and commit. Persisting and committing are intentionally
/// separate so the timeout worker can recheck finality after the auxiliary write and before
/// publishing the new state in memory.
#[must_use = "a prepared timeout-certificate update must be persisted and committed"]
pub(crate) struct PreparedTcUpdate<Block: BlockT> {
	state: CertifiedCandidateState<Block>,
}

impl<Block: BlockT> PreparedTcUpdate<Block> {
	/// Atomically persist the complete certified-candidate state under its private auxiliary key.
	pub(crate) fn persist(&self, client: &impl AuxStore) -> sp_blockchain::Result<()> {
		let encoded = self.state.encode();
		let insert = (CERTIFIED_CANDIDATE_STATE_KEY, &encoded[..]);
		client.insert_aux([&insert], [])
	}

	/// Publish a successfully persisted update to the in-memory store.
	pub(crate) fn commit(self, store: &CandidateStore<Block>) {
		store.commit(self.state);
	}
}

/// Persistent certified view and preferred candidate for the one currently unfinalized height.
///
/// Only the running minimum hash in the highest certified view is retained. Candidate updates are
/// attached to the same auxiliary transaction as block import and published in memory only after
/// the inner importer reports `Imported`.
#[derive(Clone)]
pub struct CandidateStore<Block: BlockT> {
	state: Arc<RwLock<Option<CertifiedCandidateState<Block>>>>,
	pub(crate) import_lock: Arc<futures::lock::Mutex<()>>,
}

impl<Block: BlockT> CandidateStore<Block> {
	/// Load candidate state from the client's auxiliary database.
	pub fn load(client: &impl AuxStore) -> sp_blockchain::Result<Self> {
		let state = client
			.get_aux(CERTIFIED_CANDIDATE_STATE_KEY)?
			.map(|encoded| {
				CertifiedCandidateState::<Block>::decode_all(&mut &encoded[..]).map_err(|error| {
					sp_blockchain::Error::Backend(format!(
						"Failed to decode the certified SDF candidate state: {error}",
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
			.filter(|state| state.parent_hash == parent_hash)
			.and_then(|state| state.preferred.clone())
	}

	/// Read the certified view, its TC, and candidate presence from one store revision.
	pub(crate) fn snapshot(&self, parent_hash: Block::Hash) -> Option<CandidateSnapshot<Block>> {
		self.state
			.read()
			.as_ref()
			.filter(|state| state.parent_hash == parent_hash)
			.map(|state| CandidateSnapshot {
				tc_view: state.tc_view,
				tc: state.tc.clone(),
				has_candidate: state.preferred.is_some(),
			})
	}

	/// Return the highest timeout certified view for `parent_hash`.
	pub fn tc_view(&self, parent_hash: Block::Hash) -> Option<u64> {
		self.snapshot(parent_hash).map(|snapshot| snapshot.tc_view)
	}

	/// Return the certified view together with the TC required to propose in it.
	pub fn tc_round(
		&self,
		parent_hash: Block::Hash,
	) -> Option<(u64, Option<TimeoutCertificate<Block::Hash, NumberFor<Block>>>)> {
		self.snapshot(parent_hash).map(|snapshot| (snapshot.tc_view, snapshot.tc))
	}

	/// Return whether any candidate is known for `parent_hash`.
	pub fn has_candidate(&self, parent_hash: Block::Hash) -> bool {
		self.snapshot(parent_hash).is_some_and(|snapshot| snapshot.has_candidate)
	}

	/// Rebuild the certified view and preferred candidate from the finalized head and its children.
	///
	/// Call this before scheduling each finalized parent. Initial, warp and gap sync intentionally
	/// bypass the live finalized-parent gate, so the next unfinalized height may need to be recovered
	/// from the backend rather than import-time state.
	pub fn rebuild_from_chain<P, Chain, Client>(
		&self,
		chain: &Chain,
		client: &Client,
	) -> sp_blockchain::Result<()>
	where
		P: Pair,
		P::Public: Codec + Debug + PartialEq,
		P::Signature: Codec,
		Chain: sp_blockchain::Backend<Block>,
		Client: AuxStore + sp_blockchain::HeaderBackend<Block> + ProvideRuntimeApi<Block>,
		Client::Api: AuraApi<Block, P::Public> + GrandpaApi<Block> + ApiExt<Block>,
		NumberFor<Block>: Add<Output = NumberFor<Block>> + One + Zero,
	{
		let info = chain.info();
		let next_number = info.finalized_number + One::one();
		let (parent, parent_view, base_view) = if info.finalized_number.is_zero() {
			let parent = chain.header(info.finalized_hash)?.ok_or_else(|| {
				sp_blockchain::Error::Backend(format!(
					"missing finalized SDF header {:?}",
					info.finalized_hash,
				))
			})?;
			(parent, None, 0)
		} else {
			let parent = chain.header(info.finalized_hash)?.ok_or_else(|| {
				sp_blockchain::Error::Backend(format!(
					"missing finalized SDF header {:?}",
					info.finalized_hash,
				))
			})?;
			let parent_view = find_pre_digest::<Block>(&parent).map_err(|error| {
				sp_blockchain::Error::Backend(format!(
					"failed to read finalized SDF view {:?}: {error:?}",
					info.finalized_hash,
				))
			})?;
			let base_view = parent_view
				.checked_add(1)
				.ok_or_else(|| sp_blockchain::Error::Backend("SDF view exhausted".into()))?;
			(parent, Some(parent_view), base_view)
		};
		let genesis_hash = client
			.hash(Zero::zero())?
			.ok_or_else(|| sp_blockchain::Error::Backend("missing SDF genesis header".into()))?;
		let leader_authorities =
			fetch_authorities::<P::Public, Block, Client>(client, info.finalized_hash)
				.map_err(|error| sp_blockchain::Error::Backend(error.to_string()))?;
		let mut runtime_api = client.runtime_api();
		runtime_api.set_call_context(sp_core::traits::CallContext::Onchain { import: false });
		let timeout_authorities = runtime_api
			.grandpa_authorities(info.finalized_hash)
			.map_err(|error| sp_blockchain::Error::Backend(error.to_string()))?;
		let set_id = runtime_api
			.current_set_id(info.finalized_hash)
			.map_err(|error| sp_blockchain::Error::Backend(error.to_string()))?;
		let mut state = match self
			.state
			.read()
			.as_ref()
			.filter(|state| state.parent_hash == info.finalized_hash && state.tc_view >= base_view)
			.cloned()
		{
			Some(mut state) => {
				// Recompute the running minimum from the backend, but preserve only a fully
				// revalidated bare TC that advanced the floor before any proposal arrived.
				state.tc = check_timeout_certificate::<Block>(
					state.tc,
					state.tc_view,
					parent_view,
					genesis_hash,
					info.finalized_hash,
					*parent.number(),
					set_id,
					&timeout_authorities,
				)
				.map_err(|error| {
					sp_blockchain::Error::Backend(format!(
						"invalid persisted SDF certified-view state for {:?}: {error}",
						info.finalized_hash,
					))
				})?;
				state.preferred = None;
				state
			},
			None => CertifiedCandidateState::new(info.finalized_hash, base_view),
		};
		for hash in chain.children(info.finalized_hash)? {
			let Some(header) = chain.header(hash)? else { continue };
			if *header.number() != next_number || *header.parent_hash() != info.finalized_hash {
				continue;
			}
			let (pre_header, view, _) = match check_header_view_and_seal::<Block, P>(
				header,
				&leader_authorities,
				parent_view,
			) {
				Ok(verified) => verified,
				Err(error) => {
					log::warn!(
						target: "sdf::candidate-store",
						"Ignoring unverified SDF child {hash:?} while rebuilding: {error}",
					);
					continue;
				},
			};
			let certificate = match check_header_timeout_certificate::<Block>(
				&pre_header,
				view,
				parent_view,
				genesis_hash,
				info.finalized_hash,
				*parent.number(),
				set_id,
				&timeout_authorities,
			) {
				Ok(certificate) => certificate,
				Err(error) => {
					log::warn!(
						target: "sdf::candidate-store",
						"Ignoring uncertified SDF child {hash:?} while rebuilding: {error}",
					);
					continue;
				},
			};
			let candidate =
				Candidate { parent_hash: info.finalized_hash, number: next_number, view, hash };
			state.consider(candidate, true, certificate);
		}

		let encoded = state.encode();
		let insert = (CERTIFIED_CANDIDATE_STATE_KEY, &encoded[..]);
		client.insert_aux([&insert], [])?;
		*self.state.write() = Some(state);

		Ok(())
	}

	pub(crate) fn prepare_insert(
		&self,
		candidate: Candidate<Block>,
		base_view: u64,
		verified: bool,
		certificate: Option<TimeoutCertificate<Block::Hash, NumberFor<Block>>>,
	) -> (Vec<u8>, bool, CertifiedCandidateState<Block>) {
		let mut next = match self
			.state
			.read()
			.as_ref()
			.filter(|state| state.parent_hash == candidate.parent_hash)
		{
			Some(state) => state.clone(),
			None => CertifiedCandidateState::new(candidate.parent_hash, base_view),
		};
		let is_preferred = next.consider(candidate, verified, certificate);
		(next.encode(), is_preferred, next)
	}

	pub(crate) fn prepare_install_tc(
		&self,
		parent_hash: Block::Hash,
		tc: TimeoutCertificate<Block::Hash, NumberFor<Block>>,
	) -> Option<PreparedTcUpdate<Block>> {
		let tc_view = tc.certified_view()?;
		let next = if let Some(state) =
			self.state.read().as_ref().filter(|state| state.parent_hash == parent_hash)
		{
			let mut next = state.clone();
			if !next.install_tc(tc) {
				return None;
			}
			next
		} else {
			let mut next = CertifiedCandidateState::new(parent_hash, tc_view);
			next.tc = Some(tc);
			next
		};

		Some(PreparedTcUpdate { state: next })
	}

	/// Remove the persisted candidate snapshot without publishing an in-memory replacement.
	///
	/// This is used when finality advances after a prepared TC update was written. The caller must
	/// hold [`Self::import_lock`] so a new-parent candidate cannot be deleted concurrently.
	pub(crate) fn clear_persisted(&self, client: &impl AuxStore) -> sp_blockchain::Result<()> {
		let key = CERTIFIED_CANDIDATE_STATE_KEY;
		client.insert_aux([], [&key])
	}

	pub(crate) fn commit(&self, state: CertifiedCandidateState<Block>) {
		*self.state.write() = Some(state);
	}

	/// Register atomic cleanup of the certified candidate state whenever finality advances.
	pub fn register_finality_cleanup(&self, client: &impl PreCommitActions<Block>) {
		let action: OnFinalityAction<Block> =
			Box::new(move |_| vec![(CERTIFIED_CANDIDATE_STATE_KEY.to_vec(), None)]);
		client.register_finality_action(action);
	}
}

impl<Block: BlockT> Default for CandidateStore<Block> {
	fn default() -> Self {
		Self::empty()
	}
}

pub(crate) fn certified_candidate_auxiliary(encoded: Vec<u8>) -> (Vec<u8>, Option<Vec<u8>>) {
	(CERTIFIED_CANDIDATE_STATE_KEY.to_vec(), Some(encoded))
}

pub(crate) fn certified_candidate_auxiliary_key() -> &'static [u8] {
	CERTIFIED_CANDIDATE_STATE_KEY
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
	use sp_consensus_grandpa::AuthorityPair;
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

	fn certificate_for(parent: H256, certified_view: u64) -> TimeoutCertificate<H256, u64> {
		let pair = AuthorityPair::from_seed(&[7; 32]);
		let authorities = vec![(pair.public(), 1)];
		let statement = crate::TimeoutStatement::new(
			crate::TimeoutContext {
				genesis_hash: H256::repeat_byte(9),
				set_id: 3,
				parent_hash: parent,
				parent_number: 0,
				timed_out_view: certified_view - 1,
			},
			&authorities,
		)
		.unwrap();
		let signature = pair.sign(&statement.encode());
		TimeoutCertificate {
			statement,
			signatures: vec![crate::SignedTimeout { authority: pair.public(), signature }],
		}
	}

	#[test]
	fn highest_certified_view_wins_independently_of_import_order() {
		let parent = H256::repeat_byte(1);
		let old_view = candidate(parent, H256::repeat_byte(9), 4);
		let certified_view = candidate(parent, H256::repeat_byte(1), 5);

		for order in
			[[certified_view.clone(), old_view.clone()], [old_view.clone(), certified_view.clone()]]
		{
			let store = CandidateStore::<Block>::empty();
			for value in order {
				let certificate = (value.view > 4).then(|| certificate_for(parent, value.view));
				let (_, _, next) = store.prepare_insert(value, 4, true, certificate);
				store.commit(next);
			}
			assert_eq!(store.preferred(parent).map(|value| value.hash), Some(certified_view.hash),);
			assert_eq!(store.tc_view(parent), Some(5));
		}
	}

	#[test]
	fn block_hash_breaks_same_view_ties() {
		let parent = H256::repeat_byte(1);
		let high = candidate(parent, H256::repeat_byte(9), 4);
		let low = candidate(parent, H256::repeat_byte(2), 4);
		let store = CandidateStore::<Block>::empty();
		let (_, _, next) = store.prepare_insert(high, 4, true, None);
		store.commit(next);
		let (_, preferred, next) = store.prepare_insert(low.clone(), 4, true, None);
		store.commit(next);

		assert!(preferred);
		assert_eq!(store.preferred(parent).map(|value| value.hash), Some(low.hash));
	}

	#[test]
	fn unverified_higher_view_does_not_advance_the_certified_floor() {
		let parent = H256::repeat_byte(1);
		let high = candidate(parent, H256::repeat_byte(9), 7);
		let store = CandidateStore::<Block>::empty();
		let (_, preferred, next) = store.prepare_insert(high, 4, false, None);
		store.commit(next);

		assert!(!preferred);
		assert_eq!(store.tc_view(parent), Some(4));
		assert_eq!(store.preferred(parent), None);
	}

	#[test]
	fn unverified_base_view_candidate_is_not_preferred() {
		let parent = H256::repeat_byte(1);
		let base = candidate(parent, H256::repeat_byte(9), 4);
		let store = CandidateStore::<Block>::empty();
		let (_, preferred, next) = store.prepare_insert(base, 4, false, None);
		store.commit(next);

		assert!(!preferred);
		assert_eq!(store.tc_view(parent), Some(4));
		assert_eq!(store.preferred(parent), None);
	}

	#[test]
	fn old_view_candidate_does_not_replace_preferred() {
		let parent = H256::repeat_byte(1);
		let preferred = candidate(parent, H256::repeat_byte(9), 5);
		let old = candidate(parent, H256::repeat_byte(1), 4);
		let store = CandidateStore::<Block>::empty();
		let (_, _, next) =
			store.prepare_insert(preferred.clone(), 4, true, Some(certificate_for(parent, 5)));
		store.commit(next);

		let (_, is_preferred, next) = store.prepare_insert(old, 4, true, None);
		assert!(!is_preferred);
		store.commit(next);
		assert_eq!(store.preferred(parent), Some(preferred));
	}

	#[test]
	fn timeout_certificate_closes_the_old_view() {
		let parent = H256::repeat_byte(1);
		let old = candidate(parent, H256::repeat_byte(2), 4);
		let store = CandidateStore::<Block>::empty();
		let (_, _, next) = store.prepare_insert(old.clone(), 4, true, None);
		store.commit(next);

		store
			.prepare_install_tc(parent, certificate_for(parent, 5))
			.unwrap()
			.commit(&store);
		assert_eq!(store.tc_view(parent), Some(5));
		assert_eq!(store.preferred(parent), None);
		assert!(!store.has_candidate(parent));

		let (_, is_preferred, next) = store.prepare_insert(old, 4, true, None);
		assert!(!is_preferred);
		store.commit(next);
		assert_eq!(store.preferred(parent), None);

		let current = candidate(parent, H256::repeat_byte(3), 5);
		let (_, is_preferred, next) =
			store.prepare_insert(current.clone(), 4, true, Some(certificate_for(parent, 5)));
		assert!(is_preferred);
		store.commit(next);
		assert_eq!(store.preferred(parent), Some(current));
	}

	#[test]
	fn stale_timeout_certificate_cannot_regress_the_certified_view() {
		let parent = H256::repeat_byte(1);
		let store = CandidateStore::<Block>::empty();
		let high = certificate_for(parent, 7);
		store.prepare_install_tc(parent, high.clone()).unwrap().commit(&store);

		assert!(store.prepare_install_tc(parent, certificate_for(parent, 5)).is_none());
		assert_eq!(store.tc_round(parent), Some((7, Some(high))));
	}

	#[test]
	fn snapshot_reads_one_coherent_candidate_revision() {
		let parent = H256::repeat_byte(1);
		let other_parent = H256::repeat_byte(2);
		let value = candidate(parent, H256::repeat_byte(3), 4);
		let store = CandidateStore::<Block>::empty();
		assert_eq!(store.snapshot(parent), None);

		let (_, _, next) = store.prepare_insert(value, 4, true, None);
		store.commit(next);
		assert_eq!(
			store.snapshot(parent),
			Some(CandidateSnapshot { tc_view: 4, tc: None, has_candidate: true }),
		);
		assert_eq!(store.snapshot(other_parent), None);

		let certificate = certificate_for(parent, 5);
		store.prepare_install_tc(parent, certificate.clone()).unwrap().commit(&store);
		assert_eq!(
			store.snapshot(parent),
			Some(CandidateSnapshot { tc_view: 5, tc: Some(certificate), has_candidate: false }),
		);
	}

	#[test]
	fn changing_parent_resets_preferred_candidate() {
		let old_parent = H256::repeat_byte(1);
		let new_parent = H256::repeat_byte(2);
		let old = candidate(old_parent, H256::repeat_byte(3), 1);
		let new = candidate(new_parent, H256::repeat_byte(4), 99);
		let store = CandidateStore::<Block>::empty();
		let (_, _, next) = store.prepare_insert(old, 1, true, None);
		store.commit(next);

		let (_, is_preferred, next) = store.prepare_insert(new.clone(), 99, true, None);
		assert!(is_preferred);
		assert_eq!(next.preferred, Some(new.clone()));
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
		let (encoded, _, next) = store.prepare_insert(value.clone(), 4, true, None);
		store.commit(next);
		let (key, encoded) = certified_candidate_auxiliary(encoded);
		let encoded = encoded.unwrap();
		let insert = (&key[..], &encoded[..]);
		client.insert_aux([&insert], std::iter::empty::<&&[u8]>()).unwrap();

		let after_restart = CandidateStore::<Block>::load(&client).unwrap();
		assert_eq!(after_restart.preferred(parent), Some(value));
		assert_eq!(after_restart.tc_view(parent), Some(4));
	}

	#[test]
	fn certified_view_without_candidate_survives_restart() {
		let client = MemoryAuxStore::default();
		let parent = H256::repeat_byte(1);
		let store = CandidateStore::<Block>::empty();
		let certificate = certificate_for(parent, 7);
		let update = store.prepare_install_tc(parent, certificate.clone()).unwrap();
		update.persist(&client).unwrap();
		assert_eq!(store.snapshot(parent), None);
		update.commit(&store);

		let after_restart = CandidateStore::<Block>::load(&client).unwrap();
		assert_eq!(after_restart.tc_view(parent), Some(7));
		assert_eq!(after_restart.tc_round(parent), Some((7, Some(certificate))));
		assert_eq!(after_restart.preferred(parent), None);

		store.clear_persisted(&client).unwrap();
		assert_eq!(CandidateStore::<Block>::load(&client).unwrap().snapshot(parent), None);
	}

	#[test]
	fn candidate_state_decode_rejects_trailing_bytes() {
		let client = MemoryAuxStore::default();
		let mut encoded = CertifiedCandidateState::<Block>::new(H256::repeat_byte(1), 0).encode();
		encoded.push(0xff);
		let insert = (CERTIFIED_CANDIDATE_STATE_KEY, &encoded[..]);
		client.insert_aux([&insert], std::iter::empty::<&&[u8]>()).unwrap();

		assert!(CandidateStore::<Block>::load(&client).is_err());
	}

	#[test]
	fn rebuild_rejects_a_persisted_certificate_for_the_base_view() {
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
		client.finalize_block(parent.hash(), None).unwrap();

		let store = CandidateStore::<Block>::empty();
		store
			.prepare_install_tc(parent.hash(), certificate_for(parent.hash(), 1))
			.unwrap()
			.commit(&store);

		let error = store
			.rebuild_from_chain::<sp_consensus_aura::sr25519::AuthorityPair, _, _>(
				backend.blockchain(),
				client.as_ref(),
			)
			.unwrap_err();
		assert!(error.to_string().contains("unexpectedly carries a timeout certificate"));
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
		let (child_header, child_body) = child.deconstruct();
		let leader = sp_consensus_aura::sr25519::AuthorityPair::from_string("//Bob", None)
			.expect("Bob test key is valid");
		let signature = leader.sign(child_header.hash().as_ref());
		let seal = sp_runtime::DigestItem::Seal(crate::SDF_ENGINE_ID, signature.encode());
		let mut full_header = child_header.clone();
		full_header.digest_mut().push(seal.clone());
		let child_hash = full_header.hash();
		let mut child_import = sc_consensus::BlockImportParams::new(BlockOrigin::Own, child_header);
		child_import.body = Some(child_body);
		child_import.post_digests.push(seal);
		child_import.fork_choice = Some(sc_consensus::ForkChoiceStrategy::LongestChain);
		futures::executor::block_on(sc_consensus::BlockImport::import_block(
			client.as_ref(),
			child_import,
		))
		.unwrap();

		client.finalize_block(parent.hash(), None).unwrap();
		let store = CandidateStore::<Block>::empty();
		store
			.rebuild_from_chain::<sp_consensus_aura::sr25519::AuthorityPair, _, _>(
				backend.blockchain(),
				client.as_ref(),
			)
			.unwrap();

		assert_eq!(
			store.preferred(parent.hash()).map(|candidate| (candidate.hash, candidate.view)),
			Some((child_hash, 1)),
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
