// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Finalized-parent block import policy.

use std::{ops::Add, sync::Arc};

use sc_client_api::PreCommitActions;
use sc_consensus::{
	BlockCheckParams, BlockImport, BlockImportParams, ForkChoiceStrategy, ImportResult,
};
use sp_blockchain::HeaderBackend;
use sp_consensus::{BlockOrigin, Error as ConsensusError};
use sp_runtime::traits::{Block as BlockT, Header as HeaderT, NumberFor, One};

use crate::{
	candidate_store::preferred_candidate_auxiliary, digests::find_pre_digest, Candidate,
	CandidateStore,
};

/// Error produced by [`FinalizedParentBlockImport`].
#[derive(Debug, thiserror::Error)]
pub enum FinalizedParentImportError<Block: BlockT, Inner> {
	/// The wrapped importer failed.
	#[error(transparent)]
	Inner(Inner),
	/// A blockchain lookup failed.
	#[error(transparent)]
	Blockchain(#[from] sp_blockchain::Error),
	/// A live candidate did not contain usable consensus metadata.
	#[error("invalid SDF candidate: {0}")]
	InvalidCandidate(String),
	/// Local authoring raced with finality or attempted to build on an unfinalized parent.
	#[error(
		"refusing local proposal {hash:?} at #{number:?}: parent {parent_hash:?} is not the current finalized head"
	)]
	StaleLocalProposal {
		/// Proposal hash.
		hash: Block::Hash,
		/// Proposal number.
		number: NumberFor<Block>,
		/// Proposal parent.
		parent_hash: Block::Hash,
	},
	/// A live block arrived before its parent was locally finalized.
	#[error(
		"refusing live candidate {hash:?}: parent {parent_hash:?} is not yet the finalized head"
	)]
	UnfinalizedParent {
		/// Candidate block hash.
		hash: Block::Hash,
		/// Candidate parent hash.
		parent_hash: Block::Hash,
	},
}

impl<Block, Inner> From<FinalizedParentImportError<Block, Inner>> for ConsensusError
where
	Block: BlockT,
	Inner: Into<ConsensusError>,
{
	fn from(error: FinalizedParentImportError<Block, Inner>) -> Self {
		match error {
			FinalizedParentImportError::Inner(error) => error.into(),
			FinalizedParentImportError::Blockchain(error) => {
				ConsensusError::ChainLookup(error.to_string())
			},
			FinalizedParentImportError::InvalidCandidate(error) => {
				ConsensusError::ClientImport(format!("invalid SDF candidate: {error}"))
			},
			FinalizedParentImportError::StaleLocalProposal {
				hash,
				number,
				parent_hash,
			} => ConsensusError::ClientImport(format!(
				"refusing local proposal {hash:?} at #{number:?}: parent {parent_hash:?} is not the current finalized head"
			)),
			FinalizedParentImportError::UnfinalizedParent { hash, parent_hash } => {
				ConsensusError::ClientImport(format!(
					"refusing live candidate {hash:?}: parent {parent_hash:?} is not yet the finalized head"
				))
			},
		}
	}
}

enum LiveImportState {
	DirectChild,
	WaitForParent,
	Stale,
}

/// A block importer that limits live imports to direct children of the finalized head.
///
/// A live block whose parent is imported but not locally finalized is rejected without blocking the
/// serial import queue; peers may retry it after finality advances. Historical initial-sync,
/// warp-sync, gap-sync and state imports bypass this policy. A sync block that is already a direct
/// child of the current finalized head is still registered as the active candidate so the scheduler
/// and GRANDPA can resume correctly when sync reaches the live tip.
pub struct FinalizedParentBlockImport<Block: BlockT, Client, Inner> {
	client: Arc<Client>,
	inner: Inner,
	candidates: CandidateStore<Block>,
}

impl<Block, Client, Inner> FinalizedParentBlockImport<Block, Client, Inner>
where
	Block: BlockT,
	Client: PreCommitActions<Block>,
{
	/// Construct a finalized-parent import wrapper.
	pub fn new(client: Arc<Client>, inner: Inner, candidates: CandidateStore<Block>) -> Self {
		candidates.register_finality_cleanup(&*client);
		Self { client, inner, candidates }
	}

	/// Access the persistent candidate store shared with authoring and GRANDPA selection.
	pub fn candidates(&self) -> &CandidateStore<Block> {
		&self.candidates
	}

	/// Access the wrapped importer.
	pub fn inner(&self) -> &Inner {
		&self.inner
	}
}

impl<Block, Client, Inner> Clone for FinalizedParentBlockImport<Block, Client, Inner>
where
	Block: BlockT,
	Inner: Clone,
{
	fn clone(&self) -> Self {
		Self {
			client: self.client.clone(),
			inner: self.inner.clone(),
			candidates: self.candidates.clone(),
		}
	}
}

fn live_import_state<Block, Client>(
	client: &Client,
	number: NumberFor<Block>,
	parent_hash: Block::Hash,
) -> Result<LiveImportState, sp_blockchain::Error>
where
	Block: BlockT,
	Client: HeaderBackend<Block>,
	NumberFor<Block>: Copy + Ord + One + Add<Output = NumberFor<Block>>,
{
	let info = client.info();
	let next_number = info.finalized_number + One::one();

	if number == next_number && parent_hash == info.finalized_hash {
		//       100      <-       101      <-     ...
		//        |                 |
		// finalized_number    next_number
		//                          number
		//                      (direct child)
		Ok(LiveImportState::DirectChild)
	} else if number > next_number {
		//       100      <-       101      <-       102     <-    103
		//        |                 |                 |             |
		// finalized_number    next_number       parent_number    number
		//                     (wait for parent)
		Ok(LiveImportState::WaitForParent)
	} else {
		Ok(LiveImportState::Stale)
	}
}

#[async_trait::async_trait]
impl<Block, Client, Inner> BlockImport<Block> for FinalizedParentBlockImport<Block, Client, Inner>
where
	Block: BlockT,
	Client: HeaderBackend<Block> + Send + Sync,
	Inner: BlockImport<Block> + Send + Sync,
	Inner::Error: Into<ConsensusError>,
	NumberFor<Block>: Copy + Ord + One + Add<Output = NumberFor<Block>>,
{
	type Error = ConsensusError;

	async fn check_block(
		&self,
		block: BlockCheckParams<Block>,
	) -> Result<ImportResult, Self::Error> {
		self.inner.check_block(block).await.map_err(Into::into)
	}

	async fn import_block(
		&self,
		mut block: BlockImportParams<Block>,
	) -> Result<ImportResult, Self::Error> {
		if block.with_state() || block.finalized {
			return self.inner.import_block(block).await.map_err(Into::into);
		}

		let hash = block.post_hash();
		let number = *block.header.number();
		let parent_hash = *block.header.parent_hash();
		let historical_origin = matches!(
			block.origin,
			BlockOrigin::NetworkInitialSync | BlockOrigin::WarpSync | BlockOrigin::GapSync
		);
		if historical_origin {
			let state = live_import_state::<Block, _>(self.client.as_ref(), number, parent_hash)
				.map_err(FinalizedParentImportError::<Block, Inner::Error>::Blockchain)?;
			if !matches!(state, LiveImportState::DirectChild) {
				return self.inner.import_block(block).await.map_err(Into::into);
			}
		}

		let state = live_import_state::<Block, _>(self.client.as_ref(), number, parent_hash)
			.map_err(FinalizedParentImportError::<Block, Inner::Error>::Blockchain)?;
		if matches!(state, LiveImportState::WaitForParent) {
			return Err(FinalizedParentImportError::<Block, Inner::Error>::UnfinalizedParent {
				hash,
				parent_hash,
			}
			.into());
		}

		let _guard = self.candidates.import_lock.lock().await;
		let state = live_import_state::<Block, _>(&*self.client, number, parent_hash)
			.map_err(FinalizedParentImportError::<Block, Inner::Error>::Blockchain)?;

		match state {
			LiveImportState::WaitForParent => {
				return Err(FinalizedParentImportError::<Block, Inner::Error>::UnfinalizedParent {
					hash,
					parent_hash,
				}
				.into())
			},
			LiveImportState::Stale => {
				if block.origin == BlockOrigin::Own {
					return Err(
						FinalizedParentImportError::<Block, Inner::Error>::StaleLocalProposal {
							hash,
							number,
							parent_hash,
						}
						.into(),
					);
				}
				block.fork_choice = Some(ForkChoiceStrategy::Custom(false));
				return self.inner.import_block(block).await.map_err(Into::into);
			},
			LiveImportState::DirectChild => {
				let view = find_pre_digest::<Block>(&block.header).map_err(|error| {
					FinalizedParentImportError::<Block, Inner::Error>::InvalidCandidate(format!(
						"{error:?}"
					))
				})?;
				let candidate = Candidate { parent_hash, number, view, hash };
				let (encoded, preferred, next) = self.candidates.prepare_insert(candidate);
				block.auxiliary.push(preferred_candidate_auxiliary(encoded));
				block.fork_choice = Some(ForkChoiceStrategy::Custom(preferred));

				let result = self.inner.import_block(block).await.map_err(Into::into)?;
				if matches!(result, ImportResult::Imported(_)) {
					// A concurrent finality action may already have advanced the head. Never publish an
					// obsolete snapshot back into memory in that case.
					if self.client.info().finalized_hash == parent_hash {
						self.candidates.commit(next);
					}
				}
				Ok(result)
			},
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use parking_lot::Mutex;
	use sc_consensus::ImportedAux;
	use sp_runtime::generic::Digest;
	use substrate_test_runtime_client::{
		runtime::{Block, Header},
		DefaultTestClientBuilderExt, TestClient, TestClientBuilder, TestClientBuilderExt,
	};

	#[derive(Clone)]
	struct RecordingImport {
		result_is_imported: bool,
		observed: Arc<Mutex<Option<(ForkChoiceStrategy, usize)>>>,
	}

	#[async_trait::async_trait]
	impl BlockImport<Block> for RecordingImport {
		type Error = sp_consensus::Error;

		async fn check_block(
			&self,
			_block: BlockCheckParams<Block>,
		) -> Result<ImportResult, Self::Error> {
			Ok(ImportResult::AlreadyInChain)
		}

		async fn import_block(
			&self,
			block: BlockImportParams<Block>,
		) -> Result<ImportResult, Self::Error> {
			*self.observed.lock() = Some((block.fork_choice.unwrap(), block.auxiliary.len()));
			Ok(if self.result_is_imported {
				ImportResult::Imported(ImportedAux::default())
			} else {
				ImportResult::AlreadyInChain
			})
		}
	}

	fn child_of_finalized(client: &TestClient) -> Header {
		let parent = client.info().finalized_hash;
		Header::new(
			1,
			Default::default(),
			Default::default(),
			parent,
			Digest { logs: vec![crate::pre_digest(5)] },
		)
	}

	#[test]
	fn imported_candidate_is_published_with_deterministic_fork_choice() {
		let client = Arc::new(TestClientBuilder::new().build());
		let store = CandidateStore::<Block>::empty();
		let observed = Arc::new(Mutex::new(None));
		let inner = RecordingImport { result_is_imported: true, observed: observed.clone() };
		let importer = FinalizedParentBlockImport::new(client.clone(), inner, store.clone());
		let header = child_of_finalized(&client);
		let hash = header.hash();

		let result = futures::executor::block_on(
			importer.import_block(BlockImportParams::new(BlockOrigin::NetworkBroadcast, header)),
		)
		.unwrap();

		assert!(matches!(result, ImportResult::Imported(_)));
		assert_eq!(*observed.lock(), Some((ForkChoiceStrategy::Custom(true), 1)));
		assert_eq!(
			store.preferred(client.info().finalized_hash).map(|value| value.hash),
			Some(hash)
		);
	}

	#[test]
	fn non_import_result_rolls_back_candidate_state() {
		let client = Arc::new(TestClientBuilder::new().build());
		let store = CandidateStore::<Block>::empty();
		let inner =
			RecordingImport { result_is_imported: false, observed: Arc::new(Mutex::new(None)) };
		let importer = FinalizedParentBlockImport::new(client.clone(), inner, store.clone());

		let result = futures::executor::block_on(importer.import_block(BlockImportParams::new(
			BlockOrigin::NetworkBroadcast,
			child_of_finalized(&client),
		)))
		.unwrap();

		assert_eq!(result, ImportResult::AlreadyInChain);
		assert!(!store.has_candidate(client.info().finalized_hash));
	}

	#[test]
	fn initial_sync_tip_is_registered_as_a_candidate() {
		let client = Arc::new(TestClientBuilder::new().build());
		let store = CandidateStore::<Block>::empty();
		let inner =
			RecordingImport { result_is_imported: true, observed: Arc::new(Mutex::new(None)) };
		let importer = FinalizedParentBlockImport::new(client.clone(), inner, store.clone());
		let header = child_of_finalized(&client);
		let hash = header.hash();

		futures::executor::block_on(
			importer.import_block(BlockImportParams::new(BlockOrigin::NetworkInitialSync, header)),
		)
		.unwrap();

		assert_eq!(
			store.preferred(client.info().finalized_hash).map(|candidate| candidate.hash),
			Some(hash),
		);
	}

	#[test]
	fn live_grandchild_is_rejected_without_calling_inner_import() {
		let client = Arc::new(TestClientBuilder::new().build());
		let observed = Arc::new(Mutex::new(None));
		let inner = RecordingImport { result_is_imported: true, observed: observed.clone() };
		let importer = FinalizedParentBlockImport::new(client, inner, CandidateStore::empty());
		let header = Header::new(
			2,
			Default::default(),
			Default::default(),
			Default::default(),
			Default::default(),
		);

		let error = futures::executor::block_on(
			importer.import_block(BlockImportParams::new(BlockOrigin::NetworkBroadcast, header)),
		)
		.unwrap_err();

		assert!(error.to_string().contains("is not yet the finalized head"));
		assert!(observed.lock().is_none());
	}
}
