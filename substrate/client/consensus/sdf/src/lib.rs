// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Sequential deterministic finality with block-number-based authoring and GRANDPA finality.
//!
//! The components in this crate enforce an unfinalized depth of one:
//!
//! - authors build only on the current finalized head;
//! - live import accepts proposals only when their parent is the current finalized head;
//! - the authority selected by block number signs the primary proposal;
//! - other authorities may construct one deterministic, permissionless backup proposal;
//! - primary siblings rank ahead of backup siblings, with block hash breaking same-kind ties;
//! - GRANDPA votes directly for the preferred sibling; and
//! - an authority cannot sign two local primary proposals for one `(parent, number)`.
//!
//! Historical initial, warp and gap sync imports bypass the live gate. Aura authority identities
//! and GRANDPA's voter, networking, quorum and justification machinery are intentionally reused;
//! SDF owns scheduling, header digests, leader selection and seal verification.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod block_import;
mod block_worker;
mod digests;
mod import_queue;
mod select_chain;
mod worker;

pub use block_import::{FinalizedParentBlockImport, FinalizedParentImportError};
pub use block_worker::{start_block_worker, BlockInfo, BlockWorkerParams, Worker, WorkerOutcome};
pub use digests::{
	backup_authority, backup_seal, block_author, check_header_and_seal, claim_primary,
	find_pre_digest, pre_digest, primary_seal, PreDigestLookupError, ProposalKind, SdfSeal,
	SealVerificationError, SDF_ENGINE_ID,
};
pub use import_queue::{import_queue, ImportQueueParams, SdfVerifier};
pub use select_chain::{FinalizedHeadSelectChain, ProposalSelectChain};
pub use worker::{
	build_sdf_worker, BuildSdfWorkerParams, ProposalLockError, ProposalLockOutcome,
	ProposalLockStore, SdfWorker,
};

use sc_consensus_grandpa::{VotingRule, VotingRulesBuilder, VotingTargetDelay};
use sp_blockchain::HeaderBackend;
use sp_runtime::traits::Block as BlockT;
use std::time::Duration;

/// Delay a GRANDPA voting target when its SDF header identifies it as a backup proposal.
///
/// Missing or malformed SDF pre-runtime digests do not trigger the delay. Header validation is
/// handled separately by the SDF import pipeline.
pub fn backup_voting_target_delay<Block: BlockT>(duration: Duration) -> VotingTargetDelay<Block> {
	VotingTargetDelay::new(duration, |header| {
		matches!(find_pre_digest::<Block>(header), Ok(ProposalKind::Backup))
	})
}

/// Build the GRANDPA voting rule required by the sequential finality scheme.
///
/// Unlike [`VotingRulesBuilder::default`], this rule does not restrict votes to an ancestor of the
/// selected proposal. With only one unfinalized height, voting below that proposal would prevent it
/// from ever being finalized.
pub fn direct_grandpa_voting_rule<Block, Client>() -> impl VotingRule<Block, Client> + Clone
where
	Block: BlockT,
	Client: HeaderBackend<Block> + 'static,
{
	VotingRulesBuilder::new().build()
}
