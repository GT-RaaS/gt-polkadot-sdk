// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Timeout notification protocol configuration.

use std::sync::Arc;

use sc_network::{
	config::{NonReservedPeerMode, SetConfig},
	peer_store::PeerStoreProvider,
	service::NotificationMetrics,
	types::ProtocolName,
	NetworkBackend, NotificationService,
};
use sp_runtime::traits::{Block as BlockT, Hash as HashT, Header as HeaderT};

pub(super) const MAX_TIMEOUT_MESSAGE_SIZE: usize = 256 * 1024;

/// Return the chain-specific SDF timeout notification protocol name.
pub fn timeout_protocol_name<Hash: AsRef<[u8]>>(
	genesis_hash: &Hash,
	fork_id: Option<&str>,
) -> ProtocolName {
	let genesis = genesis_hash
		.as_ref()
		.iter()
		.map(|byte| format!("{byte:02x}"))
		.collect::<String>();
	match fork_id {
		Some(fork_id) => format!("/{genesis}/{fork_id}/sdf-timeout/1").into(),
		None => format!("/{genesis}/sdf-timeout/1").into(),
	}
}

/// Build the network notification-set configuration used by SDF timeout gossip.
pub fn timeout_peers_set_config<B, N>(
	protocol_name: ProtocolName,
	metrics: NotificationMetrics,
	peer_store_handle: Arc<dyn PeerStoreProvider>,
) -> (N::NotificationProtocolConfig, Box<dyn NotificationService>)
where
	B: BlockT,
	N: NetworkBackend<B, B::Hash>,
{
	N::notification_config(
		protocol_name,
		Vec::new(),
		MAX_TIMEOUT_MESSAGE_SIZE as u64,
		None,
		SetConfig {
			in_peers: 25,
			out_peers: 25,
			reserved_nodes: Vec::new(),
			non_reserved_mode: NonReservedPeerMode::Accept,
		},
		metrics,
		peer_store_handle,
	)
}

pub(super) fn timeout_topic<Block: BlockT>() -> Block::Hash {
	<<Block::Header as HeaderT>::Hashing as HashT>::hash(b"sdf-timeout-v1")
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn protocol_name_is_chain_and_fork_specific() {
		assert_eq!(timeout_protocol_name(&[1u8, 2], None).to_string(), "/0102/sdf-timeout/1");
		assert_eq!(
			timeout_protocol_name(&[1u8, 2], Some("fork-a")).to_string(),
			"/0102/fork-a/sdf-timeout/1",
		);
	}
}
