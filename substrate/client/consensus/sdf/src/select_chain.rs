// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Select-chain implementations for authoring and GRANDPA.

use std::sync::Arc;

use sp_blockchain::HeaderBackend;
use sp_consensus::{Error as ConsensusError, SelectChain};
use sp_runtime::traits::{Block as BlockT, NumberFor};

use crate::CandidateStore;

/// A select chain that exposes only the current finalized head to block authors.
pub struct FinalizedHeadSelectChain<Block: BlockT, Client> {
	client: Arc<Client>,
	_marker: std::marker::PhantomData<Block>,
}

impl<Block: BlockT, Client> Clone for FinalizedHeadSelectChain<Block, Client> {
	fn clone(&self) -> Self {
		Self { client: self.client.clone(), _marker: Default::default() }
	}
}

impl<Block: BlockT, Client> FinalizedHeadSelectChain<Block, Client> {
	/// Create a finalized-head authoring select chain.
	pub fn new(client: Arc<Client>) -> Self {
		Self { client, _marker: Default::default() }
	}
}

#[async_trait::async_trait]
impl<Block, Client> SelectChain<Block> for FinalizedHeadSelectChain<Block, Client>
where
	Block: BlockT,
	Client: HeaderBackend<Block>,
{
	async fn leaves(&self) -> Result<Vec<Block::Hash>, ConsensusError> {
		Ok(vec![self.client.info().finalized_hash])
	}

	async fn best_chain(&self) -> Result<Block::Header, ConsensusError> {
		let hash = self.client.info().finalized_hash;
		self.client
			.header(hash)
			.map_err(|error| ConsensusError::ChainLookup(error.to_string()))?
			.ok_or(ConsensusError::ChainLookup(format!("missing finalized header {hash:?}")))
	}

	async fn finality_target(
		&self,
		base_hash: Block::Hash,
		_maybe_max_number: Option<NumberFor<Block>>,
	) -> Result<Block::Hash, ConsensusError> {
		Ok(base_hash)
	}
}

/// GRANDPA select chain for a finalized head and the preferred candidate in its certified view.
pub struct DeterministicCandidateSelectChain<Block: BlockT, Client> {
	client: Arc<Client>,
	candidates: CandidateStore<Block>,
}

impl<Block: BlockT, Client> Clone for DeterministicCandidateSelectChain<Block, Client> {
	fn clone(&self) -> Self {
		Self { client: self.client.clone(), candidates: self.candidates.clone() }
	}
}

impl<Block: BlockT, Client> DeterministicCandidateSelectChain<Block, Client> {
	/// Create a candidate select chain.
	pub fn new(client: Arc<Client>, candidates: CandidateStore<Block>) -> Self {
		Self { client, candidates }
	}

	/// Access the candidate store used for selection.
	pub fn candidates(&self) -> &CandidateStore<Block> {
		&self.candidates
	}
}

impl<Block, Client> DeterministicCandidateSelectChain<Block, Client>
where
	Block: BlockT,
	Client: HeaderBackend<Block>,
{
	fn preferred_or_finalized(&self) -> Result<(Block::Hash, NumberFor<Block>), ConsensusError> {
		let info = self.client.info();
		if let Some(candidate) = self.candidates.preferred(info.finalized_hash) {
			if self
				.client
				.header(candidate.hash)
				.map_err(|error| ConsensusError::ChainLookup(error.to_string()))?
				.is_some()
			{
				return Ok((candidate.hash, candidate.number));
			}
		}
		Ok((info.finalized_hash, info.finalized_number))
	}

	fn canonical_number(&self, hash: Block::Hash) -> Result<NumberFor<Block>, ConsensusError> {
		let number = self
			.client
			.number(hash)
			.map_err(|error| ConsensusError::ChainLookup(error.to_string()))?
			.ok_or(ConsensusError::ChainLookup(format!("unknown GRANDPA base {hash:?}")))?;
		let canonical = self
			.client
			.hash(number)
			.map_err(|error| ConsensusError::ChainLookup(error.to_string()))?;
		if canonical != Some(hash) {
			return Err(ConsensusError::ChainLookup(format!(
				"GRANDPA base {hash:?} is not canonical"
			)));
		}
		Ok(number)
	}
}

#[async_trait::async_trait]
impl<Block, Client> SelectChain<Block> for DeterministicCandidateSelectChain<Block, Client>
where
	Block: BlockT,
	Client: HeaderBackend<Block>,
{
	async fn leaves(&self) -> Result<Vec<Block::Hash>, ConsensusError> {
		Ok(vec![self.preferred_or_finalized()?.0])
	}

	async fn best_chain(&self) -> Result<Block::Header, ConsensusError> {
		let hash = self.preferred_or_finalized()?.0;
		self.client
			.header(hash)
			.map_err(|error| ConsensusError::ChainLookup(error.to_string()))?
			.ok_or(ConsensusError::ChainLookup(format!("missing selected header {hash:?}")))
	}

	async fn finality_target(
		&self,
		base_hash: Block::Hash,
		maybe_max_number: Option<NumberFor<Block>>,
	) -> Result<Block::Hash, ConsensusError> {
		let info = self.client.info();
		let preferred = self.candidates.preferred(info.finalized_hash);
		if preferred.as_ref().map(|candidate| candidate.hash) == Some(base_hash) {
			return Ok(base_hash);
		}

		let base_number = self.canonical_number(base_hash)?;
		if base_number > info.finalized_number {
			return Err(ConsensusError::ChainLookup(format!(
				"GRANDPA base {base_hash:?} is neither finalized nor the preferred candidate"
			)));
		}

		let max_number = maybe_max_number.unwrap_or_else(|| {
			preferred
				.as_ref()
				.map(|candidate| candidate.number)
				.unwrap_or(info.finalized_number)
		});
		if let Some(candidate) = preferred {
			if candidate.number <= max_number {
				return Ok(candidate.hash);
			}
		}

		let target_number =
			std::cmp::max(base_number, std::cmp::min(info.finalized_number, max_number));
		self.client
			.hash(target_number)
			.map_err(|error| ConsensusError::ChainLookup(error.to_string()))?
			.ok_or(ConsensusError::ChainLookup(format!(
				"missing canonical block #{target_number:?}"
			)))
	}
}
