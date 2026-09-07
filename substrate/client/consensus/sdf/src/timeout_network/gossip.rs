// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Admission and retention policy for timeout gossip.

use std::sync::Arc;

use codec::DecodeAll;
use parking_lot::RwLock;
use sc_network::{NetworkPeers, ReputationChange};
use sc_network_gossip::{MessageIntent, ValidationResult, Validator, ValidatorContext};
use sc_network_types::PeerId;
use sp_consensus_grandpa::SetId;
use sp_runtime::traits::{Block as BlockT, NumberFor};

use crate::{
	timeout::{TimeoutMessage, TimeoutStatement},
	View,
};

use super::protocol::MAX_TIMEOUT_MESSAGE_SIZE;

const BAD_PACKET: ReputationChange = ReputationChange::new(-500, "SDF timeout: bad packet");
const INVALID_MESSAGE: ReputationChange =
	ReputationChange::new(-1000, "SDF timeout: invalid signature or certificate");

/// The small immutable snapshot needed for gossip admission decisions.
#[derive(Clone, Debug)]
pub(super) struct GossipContext<Block: BlockT> {
	genesis_hash: Block::Hash,
	parent_hash: Block::Hash,
	parent_number: NumberFor<Block>,
	set_id: SetId,
	current_view: View,
	authority_set_hash: [u8; 32],
}

impl<Block: BlockT> GossipContext<Block> {
	pub(super) fn new(
		genesis_hash: Block::Hash,
		parent_hash: Block::Hash,
		parent_number: NumberFor<Block>,
		set_id: SetId,
		current_view: View,
		authority_set_hash: [u8; 32],
	) -> Self {
		Self { genesis_hash, parent_hash, parent_number, set_id, current_view, authority_set_hash }
	}

	fn matches_statement(
		&self,
		statement: &TimeoutStatement<Block::Hash, NumberFor<Block>>,
	) -> bool {
		statement.genesis_hash == self.genesis_hash
			&& statement.parent_hash == self.parent_hash
			&& statement.parent_number == self.parent_number
			&& statement.set_id == self.set_id
			&& statement.authority_set_hash == self.authority_set_hash
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MessageRelevance {
	CurrentVote,
	CurrentCertificate,
	AdvancingCertificate,
	Irrelevant,
}

impl MessageRelevance {
	fn should_process(self) -> bool {
		matches!(self, Self::CurrentVote | Self::AdvancingCertificate)
	}

	fn should_retain(self) -> bool {
		!matches!(self, Self::Irrelevant)
	}
}

pub(super) struct TimeoutGossipValidator<Block: BlockT, Network> {
	topic: Block::Hash,
	context: Arc<RwLock<Option<GossipContext<Block>>>>,
	network: Network,
}

impl<Block: BlockT, Network> TimeoutGossipValidator<Block, Network> {
	pub(super) fn new(topic: Block::Hash, network: Network) -> Self {
		Self { topic, context: Arc::new(RwLock::new(None)), network }
	}

	pub(super) fn update_context(&self, context: GossipContext<Block>) {
		*self.context.write() = Some(context);
	}

	pub(super) fn message_relevance(
		context: &GossipContext<Block>,
		message: &TimeoutMessage<Block::Hash, NumberFor<Block>>,
	) -> MessageRelevance {
		match message {
			TimeoutMessage::Vote(vote) => {
				if context.matches_statement(&vote.statement)
					&& vote.statement.timed_out_view == context.current_view
				{
					MessageRelevance::CurrentVote
				} else {
					MessageRelevance::Irrelevant
				}
			},
			TimeoutMessage::Certificate(certificate) => {
				if !context.matches_statement(&certificate.statement) {
					return MessageRelevance::Irrelevant;
				}
				match certificate.certified_view() {
					Some(view) if view > context.current_view => {
						MessageRelevance::AdvancingCertificate
					},
					Some(view) if view == context.current_view => {
						MessageRelevance::CurrentCertificate
					},
					_ => MessageRelevance::Irrelevant,
				}
			},
		}
	}
}

impl<Block: BlockT, Network: NetworkPeers> TimeoutGossipValidator<Block, Network> {
	pub(super) fn report_invalid(&self, sender: Option<PeerId>) {
		if let Some(sender) = sender {
			self.network.report_peer(sender, INVALID_MESSAGE);
		}
	}
}

impl<Block, Network> Validator<Block> for TimeoutGossipValidator<Block, Network>
where
	Block: BlockT,
	Network: NetworkPeers + Send + Sync,
{
	fn new_peer(
		&self,
		context: &mut dyn ValidatorContext<Block>,
		who: &PeerId,
		_role: sc_network_common::role::ObservedRole,
	) {
		// The topic retains only live messages. Sending it on connection makes the latest TC and
		// outstanding current-view votes available to a recovering peer immediately.
		context.send_topic(who, self.topic, true);
	}

	fn validate(
		&self,
		_context: &mut dyn ValidatorContext<Block>,
		sender: &PeerId,
		data: &[u8],
	) -> ValidationResult<Block::Hash> {
		if data.len() > MAX_TIMEOUT_MESSAGE_SIZE {
			self.network.report_peer(*sender, BAD_PACKET);
			return ValidationResult::Discard;
		}

		let Ok(message) =
			TimeoutMessage::<Block::Hash, NumberFor<Block>>::decode_all(&mut &data[..])
		else {
			self.network.report_peer(*sender, BAD_PACKET);
			return ValidationResult::Discard;
		};

		let active = self.context.read();
		let Some(active) = active.as_ref() else {
			return ValidationResult::Discard;
		};
		// Stale/future votes and certificates for another locally known context are normal under
		// network reordering or finality lag. Drop them neutrally. In particular, an already applied
		// TC must not be verified and rewarded again on every replay.
		if !Self::message_relevance(active, &message).should_process() {
			return ValidationResult::Discard;
		}

		// The worker is the sole cryptographic and persistence boundary. It rechecks the live
		// context, verifies the message once, and only then places it in the gossip cache.
		ValidationResult::ProcessAndDiscard(self.topic)
	}

	fn message_expired<'a>(&'a self) -> Box<dyn FnMut(Block::Hash, &[u8]) -> bool + 'a> {
		let active = self.context.read();
		Box::new(move |topic, data| {
			if topic != self.topic {
				return true;
			}
			let Some(active) = active.as_ref() else { return true };
			let Ok(message) =
				TimeoutMessage::<Block::Hash, NumberFor<Block>>::decode_all(&mut &data[..])
			else {
				return true;
			};
			!Self::message_relevance(active, &message).should_retain()
		})
	}

	fn message_allowed<'a>(
		&'a self,
	) -> Box<dyn FnMut(&PeerId, MessageIntent, &Block::Hash, &[u8]) -> bool + 'a> {
		let active = self.context.read();
		Box::new(move |_who, intent, topic, data| {
			// The worker owns a slower explicit rebroadcast timer. Suppressing GossipEngine's
			// generic 750ms maintenance rebroadcast avoids flooding every TC signature repeatedly.
			if intent == MessageIntent::PeriodicRebroadcast {
				return false;
			}
			if topic != &self.topic {
				return false;
			}
			let Some(active) = active.as_ref() else { return false };
			TimeoutMessage::<Block::Hash, NumberFor<Block>>::decode_all(&mut &data[..])
				.map(|message| Self::message_relevance(active, &message).should_retain())
				.unwrap_or(false)
		})
	}
}
