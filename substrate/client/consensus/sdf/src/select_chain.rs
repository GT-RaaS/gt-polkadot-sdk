// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Select-chain implementations for authoring and GRANDPA.

use std::{ops::Add, sync::Arc};

use sc_client_api::Backend as ClientBackend;
use sp_blockchain::HeaderBackend;
use sp_consensus::{Error as ConsensusError, SelectChain};
use sp_runtime::traits::{Block as BlockT, Header as HeaderT, NumberFor, One};

use crate::digests::{find_pre_digest, ProposalKind};

/// Return the protocol priority of a proposal kind.
///
/// Lower values are preferred. The block hash is used separately to break ties between proposals
/// of the same kind.
pub(crate) fn proposal_priority(kind: ProposalKind) -> u8 {
	match kind {
		ProposalKind::Primary => 0,
		ProposalKind::Backup => 1,
	}
}

/// Return all valid SDF proposals that directly extend `parent_hash`, ordered by preference.
pub(crate) fn direct_proposals<Block, Chain>(
	chain: &Chain,
	parent_hash: Block::Hash,
) -> sp_blockchain::Result<Vec<(ProposalKind, Block::Hash, NumberFor<Block>)>>
where
	Block: BlockT,
	Chain: sp_blockchain::Backend<Block>,
	NumberFor<Block>: Add<Output = NumberFor<Block>> + One,
{
	let parent = chain.header(parent_hash)?.ok_or_else(|| {
		sp_blockchain::Error::UnknownBlock(format!("missing SDF proposal parent {parent_hash:?}"))
	})?;
	let number = *parent.number() + One::one();
	let mut proposals = Vec::new();

	for hash in chain.children(parent_hash)? {
		let Some(header) = chain.header(hash)? else { continue };
		if *header.number() != number || *header.parent_hash() != parent_hash {
			continue;
		}

		let kind = find_pre_digest::<Block>(&header).map_err(|error| {
			sp_blockchain::Error::Backend(format!(
				"failed to read SDF proposal {hash:?}: {error:?}",
			))
		})?;
		proposals.push((kind, hash, number));
	}

	proposals.sort_by_key(|(kind, hash, _)| (proposal_priority(*kind), *hash));
	Ok(proposals)
}

/// Return the preferred direct proposal extending `parent_hash`.
pub(crate) fn preferred_proposal<Block, Chain>(
	chain: &Chain,
	parent_hash: Block::Hash,
) -> sp_blockchain::Result<Option<(ProposalKind, Block::Hash, NumberFor<Block>)>>
where
	Block: BlockT,
	Chain: sp_blockchain::Backend<Block>,
	NumberFor<Block>: Add<Output = NumberFor<Block>> + One,
{
	Ok(direct_proposals::<Block, _>(chain, parent_hash)?.into_iter().next())
}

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

/// GRANDPA select chain for a finalized head and its deterministically ranked direct proposals.
pub struct ProposalSelectChain<Block: BlockT, Backend> {
	backend: Arc<Backend>,
	_marker: std::marker::PhantomData<Block>,
}

impl<Block: BlockT, Backend> Clone for ProposalSelectChain<Block, Backend> {
	fn clone(&self) -> Self {
		Self { backend: self.backend.clone(), _marker: Default::default() }
	}
}

impl<Block: BlockT, Backend> ProposalSelectChain<Block, Backend> {
	/// Create a proposal select chain.
	pub fn new(backend: Arc<Backend>) -> Self {
		Self { backend, _marker: Default::default() }
	}

	/// Access the blockchain backend used as the source of proposal state.
	pub fn backend(&self) -> &Arc<Backend> {
		&self.backend
	}
}

impl<Block, Backend> ProposalSelectChain<Block, Backend>
where
	Block: BlockT,
	Backend: ClientBackend<Block>,
	NumberFor<Block>: Add<Output = NumberFor<Block>> + One,
{
	fn preferred_or_finalized(&self) -> Result<(Block::Hash, NumberFor<Block>), ConsensusError> {
		let chain = self.backend.blockchain();
		let info = chain.info();
		if let Some((_, hash, number)) = preferred_proposal::<Block, _>(chain, info.finalized_hash)
			.map_err(|error| ConsensusError::ChainLookup(error.to_string()))?
		{
			return Ok((hash, number));
		}
		Ok((info.finalized_hash, info.finalized_number))
	}

	fn canonical_number(&self, hash: Block::Hash) -> Result<NumberFor<Block>, ConsensusError> {
		let chain = self.backend.blockchain();
		let number = chain
			.number(hash)
			.map_err(|error| ConsensusError::ChainLookup(error.to_string()))?
			.ok_or(ConsensusError::ChainLookup(format!("unknown GRANDPA base {hash:?}")))?;
		let canonical = chain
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
impl<Block, Backend> SelectChain<Block> for ProposalSelectChain<Block, Backend>
where
	Block: BlockT,
	Backend: ClientBackend<Block>,
	NumberFor<Block>: Add<Output = NumberFor<Block>> + One,
{
	async fn leaves(&self) -> Result<Vec<Block::Hash>, ConsensusError> {
		Ok(vec![self.preferred_or_finalized()?.0])
	}

	async fn best_chain(&self) -> Result<Block::Header, ConsensusError> {
		let hash = self.preferred_or_finalized()?.0;
		self.backend
			.blockchain()
			.header(hash)
			.map_err(|error| ConsensusError::ChainLookup(error.to_string()))?
			.ok_or(ConsensusError::ChainLookup(format!("missing selected header {hash:?}")))
	}

	async fn finality_target(
		&self,
		base_hash: Block::Hash,
		maybe_max_number: Option<NumberFor<Block>>,
	) -> Result<Block::Hash, ConsensusError> {
		let chain = self.backend.blockchain();
		let info = chain.info();
		let proposals = direct_proposals::<Block, _>(chain, info.finalized_hash)
			.map_err(|error| ConsensusError::ChainLookup(error.to_string()))?;
		let preferred = proposals.first();
		if preferred.map(|(_, hash, _)| *hash) == Some(base_hash) {
			return Ok(base_hash);
		}
		// A target must descend from GRANDPA's base. If a previously selected sibling is already the
		// base, a newly arrived higher-priority sibling cannot replace it in this round.
		if proposals.iter().any(|(_, hash, _)| *hash == base_hash) {
			return Ok(base_hash);
		}

		let base_number = self.canonical_number(base_hash)?;
		if base_number > info.finalized_number {
			return Err(ConsensusError::ChainLookup(format!(
				"GRANDPA base {base_hash:?} is neither finalized nor a direct proposal"
			)));
		}

		let max_number = maybe_max_number.unwrap_or_else(|| {
			preferred.map(|(_, _, number)| *number).unwrap_or(info.finalized_number)
		});
		if let Some((_, hash, number)) = preferred {
			if *number <= max_number {
				return Ok(*hash);
			}
		}

		let target_number =
			std::cmp::max(base_number, std::cmp::min(info.finalized_number, max_number));
		chain
			.hash(target_number)
			.map_err(|error| ConsensusError::ChainLookup(error.to_string()))?
			.ok_or(ConsensusError::ChainLookup(format!(
				"missing canonical block #{target_number:?}"
			)))
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use sp_core::H256;

	fn preference(kind: ProposalKind, hash: H256) -> (u8, H256) {
		(proposal_priority(kind), hash)
	}

	#[test]
	fn primary_proposals_are_preferred_over_backups() {
		let primary = preference(ProposalKind::Primary, H256::repeat_byte(255));
		let backup = preference(ProposalKind::Backup, H256::repeat_byte(0));
		assert!(primary < backup);
	}

	#[test]
	fn hash_deterministically_breaks_ties_between_proposals_of_the_same_kind() {
		let low = preference(ProposalKind::Primary, H256::repeat_byte(1));
		let high = preference(ProposalKind::Primary, H256::repeat_byte(2));
		assert!(low < high);
	}
}
