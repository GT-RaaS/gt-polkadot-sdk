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
//! - GRANDPA votes directly for a preferred primary, but delays an immature backup; and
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
mod voting_rule;
mod worker;

pub use block_import::{FinalizedParentBlockImport, FinalizedParentImportError};
pub use block_worker::{
	start_block_worker, BlockInfo, BlockWorkerParams, SharedFinalizedParentClock, Worker,
	WorkerOutcome,
};
pub use digests::{
	backup_seal, block_author, check_header_and_seal, claim_primary, find_pre_digest, pre_digest,
	primary_seal, PreDigestLookupError, ProposalKind, SdfSeal, SealVerificationError,
	SDF_ENGINE_ID,
};
pub use import_queue::{import_queue, ImportQueueParams, SdfVerifier};
pub use select_chain::ProposalSelectChain;
pub use voting_rule::create_voting_rule;
pub use worker::{
	build_sdf_worker, BuildSdfWorkerParams, ProposalLockError, ProposalLockOutcome,
	ProposalLockStore, SdfWorker,
};
