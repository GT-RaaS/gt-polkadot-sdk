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
pub use worker::{
	build_sdf_worker, BuildSdfWorkerParams, ProposalLockError, ProposalLockOutcome,
	ProposalLockStore, SdfWorker,
};

use sc_consensus_grandpa::{VotingRule, VotingRuleResult};
use sp_blockchain::HeaderBackend;
use sp_runtime::traits::{Block as BlockT, Header as HeaderT};
use std::time::Duration;

#[derive(Clone)]
struct BackupVotingRule<Hash> {
	finalized_parent_clock: SharedFinalizedParentClock<Hash>,
	voting_delay_from_parent: Duration,
}

impl<Block, Client> VotingRule<Block, Client> for BackupVotingRule<Block::Hash>
where
	Block: BlockT,
	Client: HeaderBackend<Block>,
{
	fn restrict_vote(
		&self,
		_backend: std::sync::Arc<Client>,
		base: &Block::Header,
		_best_target: &Block::Header,
		current_target: &Block::Header,
	) -> VotingRuleResult<Block> {
		// A missing observation is conservative: without the common parent-relative origin, this
		// node cannot establish that the backup voting deadline has elapsed.
		let is_immature_backup =
			matches!(find_pre_digest::<Block>(current_target), Ok(ProposalKind::Backup))
				&& !matches!(
					self.finalized_parent_clock.remaining_until(
						current_target.parent_hash(),
						self.voting_delay_from_parent,
					),
					Some(remaining) if remaining.is_zero()
				);
		let restriction = is_immature_backup.then(|| (base.hash(), *base.number()));

		Box::pin(std::future::ready(restriction))
	}
}

/// Build the GRANDPA voting rule required by the sequential finality scheme.
///
/// Unlike GRANDPA's default voting-rule set, this rule does not restrict votes to an ancestor of
/// the selected proposal in the normal case. An immature backup target is restricted to the round
/// base until its finalized parent's shared `backup_delay + finality_grace` deadline has elapsed.
/// Primary targets and headers without a valid backup digest are never restricted by this rule.
pub fn direct_grandpa_voting_rule<Block, Client>(
	finalized_parent_clock: SharedFinalizedParentClock<Block::Hash>,
	backup_delay: Duration,
	finality_grace: Duration,
) -> impl VotingRule<Block, Client> + Clone
where
	Block: BlockT,
	Client: HeaderBackend<Block> + 'static,
{
	BackupVotingRule {
		finalized_parent_clock,
		voting_delay_from_parent: backup_delay.saturating_add(finality_grace),
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use sp_runtime::generic::Digest;
	use substrate_test_runtime_client::{
		runtime::{Block, Header},
		DefaultTestClientBuilderExt, TestClient, TestClientBuilder, TestClientBuilderExt,
	};

	fn proposal_header(parent_hash: <Block as BlockT>::Hash, kind: Option<ProposalKind>) -> Header {
		let logs = kind.into_iter().map(pre_digest).collect();
		Header::new(1, Default::default(), Default::default(), parent_hash, Digest { logs })
	}

	fn restrict_vote(
		clock: SharedFinalizedParentClock<<Block as BlockT>::Hash>,
		delay: Duration,
		base: &Header,
		target: &Header,
	) -> Option<(<Block as BlockT>::Hash, u64)> {
		let client = std::sync::Arc::new(TestClientBuilder::new().build());
		let rule = direct_grandpa_voting_rule::<Block, TestClient>(clock, delay, Duration::ZERO);
		futures::executor::block_on(rule.restrict_vote(client, base, target, target))
	}

	#[test]
	fn immature_backup_is_restricted_to_round_base() {
		let client = TestClientBuilder::new().build();
		let base = client.header(client.info().genesis_hash).unwrap().unwrap();
		let target = proposal_header(base.hash(), Some(ProposalKind::Backup));
		let clock = SharedFinalizedParentClock::new(base.hash());

		assert_eq!(
			restrict_vote(clock, Duration::from_secs(60), &base, &target),
			Some((base.hash(), *base.number())),
		);
	}

	#[test]
	fn mature_backup_is_not_restricted() {
		let client = TestClientBuilder::new().build();
		let base = client.header(client.info().genesis_hash).unwrap().unwrap();
		let target = proposal_header(base.hash(), Some(ProposalKind::Backup));
		let clock = SharedFinalizedParentClock::new(base.hash());

		assert_eq!(restrict_vote(clock, Duration::ZERO, &base, &target), None);
	}

	#[test]
	fn backup_without_parent_observation_is_restricted_to_round_base() {
		let client = TestClientBuilder::new().build();
		let base = client.header(client.info().genesis_hash).unwrap().unwrap();
		let target = proposal_header(base.hash(), Some(ProposalKind::Backup));
		let unrelated_parent = proposal_header(base.hash(), Some(ProposalKind::Primary)).hash();
		assert_ne!(unrelated_parent, base.hash());
		let clock = SharedFinalizedParentClock::new(unrelated_parent);

		assert_eq!(
			restrict_vote(clock, Duration::ZERO, &base, &target),
			Some((base.hash(), *base.number())),
		);
	}

	#[test]
	fn primary_and_non_sdf_targets_are_not_restricted() {
		let client = TestClientBuilder::new().build();
		let base = client.header(client.info().genesis_hash).unwrap().unwrap();
		let clock = SharedFinalizedParentClock::new(base.hash());
		let primary = proposal_header(base.hash(), Some(ProposalKind::Primary));
		let non_sdf = proposal_header(base.hash(), None);

		assert_eq!(restrict_vote(clock.clone(), Duration::from_secs(60), &base, &primary), None,);
		assert_eq!(restrict_vote(clock, Duration::from_secs(60), &base, &non_sdf), None);
	}
}
