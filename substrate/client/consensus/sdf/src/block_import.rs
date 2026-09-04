// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Finalized-parent block import policy.

use std::{ops::Add, sync::Arc};

use sc_client_api::Backend as ClientBackend;
use sc_consensus::{
	BlockCheckParams, BlockImport, BlockImportParams, ForkChoiceStrategy, ImportResult,
};
use sp_consensus::{BlockOrigin, Error as ConsensusError};
use sp_runtime::traits::{Block as BlockT, Header as HeaderT, NumberFor, One};

use crate::{
	digests::find_pre_digest,
	select_chain::{preferred_proposal, proposal_priority},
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
	/// A live proposal did not contain usable consensus metadata.
	#[error("invalid SDF proposal: {0}")]
	InvalidProposal(String),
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
		"refusing live proposal {hash:?}: parent {parent_hash:?} is not yet the finalized head"
	)]
	UnfinalizedParent {
		/// Proposal block hash.
		hash: Block::Hash,
		/// Proposal parent hash.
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
			FinalizedParentImportError::InvalidProposal(error) => {
				ConsensusError::ClientImport(format!("invalid SDF proposal: {error}"))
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
					"refusing live proposal {hash:?}: parent {parent_hash:?} is not yet the finalized head"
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
/// child of the current finalized head still participates in the normal fork-choice calculation.
pub struct FinalizedParentBlockImport<Block: BlockT, Backend, Inner> {
	backend: Arc<Backend>,
	inner: Inner,
	import_lock: Arc<futures::lock::Mutex<()>>,
	_marker: std::marker::PhantomData<Block>,
}

impl<Block, Backend, Inner> FinalizedParentBlockImport<Block, Backend, Inner>
where
	Block: BlockT,
{
	/// Construct a finalized-parent import wrapper.
	pub fn new(backend: Arc<Backend>, inner: Inner) -> Self {
		Self { backend, inner, import_lock: Default::default(), _marker: Default::default() }
	}

	/// Access the backend used as the source of proposal state.
	pub fn backend(&self) -> &Arc<Backend> {
		&self.backend
	}

	/// Access the wrapped importer.
	pub fn inner(&self) -> &Inner {
		&self.inner
	}
}

impl<Block, Backend, Inner> Clone for FinalizedParentBlockImport<Block, Backend, Inner>
where
	Block: BlockT,
	Inner: Clone,
{
	fn clone(&self) -> Self {
		Self {
			backend: self.backend.clone(),
			inner: self.inner.clone(),
			import_lock: self.import_lock.clone(),
			_marker: Default::default(),
		}
	}
}

fn live_import_state<Block, Chain>(
	chain: &Chain,
	number: NumberFor<Block>,
	parent_hash: Block::Hash,
) -> Result<LiveImportState, sp_blockchain::Error>
where
	Block: BlockT,
	Chain: sp_blockchain::Backend<Block>,
	NumberFor<Block>: Copy + Ord + One + Add<Output = NumberFor<Block>>,
{
	let info = chain.info();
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
impl<Block, Backend, Inner> BlockImport<Block> for FinalizedParentBlockImport<Block, Backend, Inner>
where
	Block: BlockT,
	Backend: ClientBackend<Block> + Send + Sync,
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
		let chain = self.backend.blockchain();
		if historical_origin {
			let state = live_import_state::<Block, _>(chain, number, parent_hash)
				.map_err(FinalizedParentImportError::<Block, Inner::Error>::Blockchain)?;
			if !matches!(state, LiveImportState::DirectChild) {
				return self.inner.import_block(block).await.map_err(Into::into);
			}
		}

		let state = live_import_state::<Block, _>(chain, number, parent_hash)
			.map_err(FinalizedParentImportError::<Block, Inner::Error>::Blockchain)?;
		if matches!(state, LiveImportState::WaitForParent) {
			return Err(FinalizedParentImportError::<Block, Inner::Error>::UnfinalizedParent {
				hash,
				parent_hash,
			}
			.into());
		}

		let _guard = self.import_lock.lock().await;
		let chain = self.backend.blockchain();
		let state = live_import_state::<Block, _>(chain, number, parent_hash)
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
				let kind = find_pre_digest::<Block>(&block.header).map_err(|error| {
					FinalizedParentImportError::<Block, Inner::Error>::InvalidProposal(format!(
						"{error:?}"
					))
				})?;
				let proposal_preference = (proposal_priority(kind), hash);
				let preferred = preferred_proposal::<Block, _>(chain, parent_hash)
					.map_err(FinalizedParentImportError::<Block, Inner::Error>::Blockchain)?
					.is_none_or(|(known_kind, known_hash, _)| {
						proposal_preference <= (proposal_priority(known_kind), known_hash)
					});
				block.fork_choice = Some(ForkChoiceStrategy::Custom(preferred));
				self.inner.import_block(block).await.map_err(Into::into)
			},
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use parking_lot::Mutex;
	use sc_client_api::HeaderBackend;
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
			Digest { logs: vec![crate::pre_digest(crate::ProposalKind::Primary)] },
		)
	}

	#[test]
	fn imported_proposal_uses_deterministic_fork_choice() {
		let (client, backend) = TestClientBuilder::new().build_with_backend();
		let client = Arc::new(client);
		let observed = Arc::new(Mutex::new(None));
		let inner = RecordingImport { result_is_imported: true, observed: observed.clone() };
		let importer = FinalizedParentBlockImport::new(backend, inner);
		let header = child_of_finalized(&client);

		let result = futures::executor::block_on(
			importer.import_block(BlockImportParams::new(BlockOrigin::NetworkBroadcast, header)),
		)
		.unwrap();

		assert!(matches!(result, ImportResult::Imported(_)));
		assert_eq!(*observed.lock(), Some((ForkChoiceStrategy::Custom(true), 0)));
	}

	#[test]
	fn non_import_result_does_not_create_auxiliary_proposal_state() {
		let (client, backend) = TestClientBuilder::new().build_with_backend();
		let client = Arc::new(client);
		let observed = Arc::new(Mutex::new(None));
		let inner = RecordingImport { result_is_imported: false, observed: observed.clone() };
		let importer = FinalizedParentBlockImport::new(backend, inner);

		let result = futures::executor::block_on(importer.import_block(BlockImportParams::new(
			BlockOrigin::NetworkBroadcast,
			child_of_finalized(&client),
		)))
		.unwrap();

		assert_eq!(result, ImportResult::AlreadyInChain);
		assert_eq!(*observed.lock(), Some((ForkChoiceStrategy::Custom(true), 0)));
	}

	#[test]
	fn initial_sync_tip_direct_child_uses_live_fork_choice() {
		let (client, backend) = TestClientBuilder::new().build_with_backend();
		let client = Arc::new(client);
		let observed = Arc::new(Mutex::new(None));
		let inner = RecordingImport { result_is_imported: true, observed: observed.clone() };
		let importer = FinalizedParentBlockImport::new(backend, inner);
		let header = child_of_finalized(&client);

		futures::executor::block_on(
			importer.import_block(BlockImportParams::new(BlockOrigin::NetworkInitialSync, header)),
		)
		.unwrap();

		assert_eq!(*observed.lock(), Some((ForkChoiceStrategy::Custom(true), 0)));
	}

	#[test]
	fn live_grandchild_is_rejected_without_calling_inner_import() {
		let (_client, backend) = TestClientBuilder::new().build_with_backend();
		let observed = Arc::new(Mutex::new(None));
		let inner = RecordingImport { result_is_imported: true, observed: observed.clone() };
		let importer = FinalizedParentBlockImport::new(backend, inner);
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
