// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Glue for a sequential Aura + GRANDPA finality scheme.
//!
//! The components in this crate enforce an unfinalized depth of one:
//!
//! - authors build only on the current finalized head;
//! - live import waits for a block's parent to become finalized;
//! - siblings are ranked by `(Aura slot, block hash)`;
//! - GRANDPA votes directly for the preferred sibling; and
//! - an authority cannot sign two local proposals for one `(set, parent, slot)`.
//!
//! Historical initial, warp and gap sync imports bypass the live gate. The Aura header verifier and
//! GRANDPA's voter, networking, quorum and justification machinery are intentionally reused.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod adaptive_slot;
mod block_import;
mod candidate_store;
mod coordinator;
mod select_chain;

pub use adaptive_slot::{start_adaptive_slot_worker, AdaptiveSlotParams};
pub use block_import::{FinalizedParentBlockImport, FinalizedParentImportError};
pub use candidate_store::{
	AuraCandidateViewProvider, Candidate, CandidateStore, CandidateViewProvider, ProposalLockError,
	ProposalLockOutcome, ProposalLockStore,
};
pub use coordinator::AuthoringCoordinator;
pub use select_chain::{DeterministicCandidateSelectChain, FinalizedHeadSelectChain};

use sc_consensus_grandpa::{VotingRule, VotingRulesBuilder};
use sp_blockchain::HeaderBackend;
use sp_runtime::traits::Block as BlockT;

/// Build the GRANDPA voting rule required by the sequential finality scheme.
///
/// Unlike [`VotingRulesBuilder::default`], this rule does not keep votes behind the selected tip.
/// With only one unfinalized height, delaying the target would prevent the candidate from ever
/// being finalized.
pub fn direct_grandpa_voting_rule<Block, Client>() -> impl VotingRule<Block, Client> + Clone
where
	Block: BlockT,
	Client: HeaderBackend<Block> + 'static,
{
	VotingRulesBuilder::new().build()
}
