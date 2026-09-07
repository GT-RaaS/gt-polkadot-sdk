// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Sequential deterministic finality with view-based authoring and GRANDPA finality.
//!
//! The components in this crate enforce an unfinalized depth of one:
//!
//! - authors build only on the current finalized head;
//! - live import accepts candidates only when their parent is the current finalized head;
//! - a weighted timeout certificate advances the current certified view;
//! - only candidates in that view participate, with the smallest block hash preferred;
//! - GRANDPA votes directly for the preferred sibling; and
//! - an authority cannot sign two local proposals for one `(set, parent, view)`.
//!
//! Historical initial, warp and gap sync imports bypass the live gate. Aura authority identities
//! are reused for leaders, while GRANDPA authority identities and weights sign timeout votes over
//! a separate SDF gossip protocol. GRANDPA's finality voter remains independent; SDF owns
//! scheduling, timeout certification, header digests, leader selection and seal verification.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod block_import;
mod candidate_store;
mod timeout_network;
mod digests;
mod import_queue;
mod select_chain;
mod timeout;
mod view_worker;
mod worker;

pub use block_import::{FinalizedParentBlockImport, FinalizedParentImportError};
pub use candidate_store::{
	Candidate, CandidateStore, ProposalLockError, ProposalLockOutcome, ProposalLockStore,
};
pub use timeout_network::{
	build_timeout_network, timeout_peers_set_config, timeout_protocol_name,
	TimeoutCertificateStream, TimeoutHandle, TimeoutNetworkParams, TimeoutRequestError,
};
pub use digests::{
	check_header_timeout_certificate, check_header_view_and_seal, check_timeout_certificate,
	claim_view, find_pre_digest, find_timeout_certificate, pre_digest, seal,
	timeout_certificate_digest, view_author, ConsensusLog, PreDigestLookupError,
	SealVerificationError, TimeoutDigestLookupError, View, ViewCertificateError, SDF_ENGINE_ID,
};
pub use import_queue::{import_queue, ImportQueueParams, SdfVerifier};
pub use select_chain::{DeterministicCandidateSelectChain, FinalizedHeadSelectChain};
pub use timeout::{
	assemble_timeout_certificate, authority_set_commitment, verify_timeout_certificate,
	verify_timeout_statement, verify_timeout_vote, AuthoritySetHash, CertificateWeight,
	SignedTimeout, SignedTimeoutVote, TimeoutCertificate, TimeoutContext, TimeoutMessage,
	TimeoutStatement, TimeoutValidationError, TIMEOUT_DOMAIN,
};
pub use view_worker::{start_view_worker, ViewInfo, ViewWorkerParams, Worker, WorkerOutcome};
pub use worker::{build_sdf_worker, BuildSdfWorkerParams, CandidateRebuilder, SdfWorker};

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
