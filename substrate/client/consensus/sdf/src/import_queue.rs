// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Import-queue verification for SDF headers.

use std::{fmt::Debug, marker::PhantomData, sync::Arc};

use codec::Codec;
use log::trace;
use prometheus_endpoint::Registry;
use sc_consensus::{
	block_import::{BlockImport, BlockImportParams, ForkChoiceStrategy},
	import_queue::{BasicQueue, BoxJustificationImport, DefaultImportQueue, Verifier},
};
use sp_api::{ApiExt, ProvideRuntimeApi};
use sp_block_builder::BlockBuilder as BlockBuilderApi;
use sp_blockchain::HeaderBackend;
use sp_consensus::Error as ConsensusError;
use sp_consensus_aura::AuraApi;
use sp_consensus_grandpa::GrandpaApi;
use sp_core::crypto::Pair;
use sp_inherents::{CreateInherentDataProviders, InherentDataProvider};
use sp_runtime::traits::{Block as BlockT, Header as HeaderT, Zero};

use crate::block_import::{VerifiedCandidateView, VERIFIED_CANDIDATE_VIEW_INTERMEDIATE};
use crate::digests::{
	check_header_timeout_certificate, check_header_view_and_seal, find_pre_digest,
};

const LOG_TARGET: &str = "sdf::import-queue";

/// Verifies SDF view monotonicity, leader selection, signatures and runtime inherents.
pub struct SdfVerifier<C, P: Pair, CIDP, B: BlockT> {
	client: Arc<C>,
	create_inherent_data_providers: CIDP,
	_marker: PhantomData<(P, B)>,
}

impl<C, P: Pair, CIDP, B: BlockT> SdfVerifier<C, P, CIDP, B> {
	/// Construct an SDF import verifier.
	pub fn new(client: Arc<C>, create_inherent_data_providers: CIDP) -> Self {
		Self { client, create_inherent_data_providers, _marker: PhantomData }
	}
}

#[async_trait::async_trait]
impl<B, C, P, CIDP> Verifier<B> for SdfVerifier<C, P, CIDP, B>
where
	B: BlockT,
	C: HeaderBackend<B> + ProvideRuntimeApi<B> + Send + Sync,
	C::Api: BlockBuilderApi<B> + AuraApi<B, P::Public> + GrandpaApi<B> + ApiExt<B>,
	P: Pair + Send + Sync,
	P::Public: Codec + Debug + PartialEq,
	P::Signature: Codec,
	CIDP: CreateInherentDataProviders<B, ()> + Send + Sync,
	CIDP::InherentDataProviders: InherentDataProvider + Send + Sync,
{
	async fn verify(
		&self,
		mut block: BlockImportParams<B>,
	) -> Result<BlockImportParams<B>, String> {
		// State and trusted gap/warp imports cannot execute all checks and are anchored by their
		// finality proof, matching the standard Substrate import-queue convention.
		if block.with_state() || block.state_action.skip_execution_checks() {
			block.fork_choice = Some(ForkChoiceStrategy::Custom(block.with_state()));
			return Ok(block);
		}

		let hash = block.header.hash();
		let parent_hash = *block.header.parent_hash();
		let parent = self
			.client
			.header(parent_hash)
			.map_err(|error| format!("Could not read SDF parent {parent_hash:?}: {error}"))?
			.ok_or(format!("SDF parent header {parent_hash:?} is unavailable"))?;
		let parent_view = if parent.number().is_zero() {
			None
		} else {
			Some(find_pre_digest::<B>(&parent).map_err(|error| {
				format!("Could not read SDF view from parent {parent_hash:?}: {error}")
			})?)
		};

		let authorities =
			crate::digests::fetch_authorities::<P::Public, B, C>(self.client.as_ref(), parent_hash)
				.map_err(|error| {
					format!("Could not fetch authorities at {parent_hash:?}: {error}")
				})?;

		let (pre_header, view, seal) =
			check_header_view_and_seal::<B, P>(block.header, &authorities, parent_view)
				.map_err(|error| format!("SDF header {hash:?} rejected: {error}"))?;

		let genesis_hash = self
			.client
			.hash(Zero::zero())
			.map_err(|error| format!("Could not read SDF genesis hash: {error}"))?
			.ok_or("SDF genesis header is unavailable")?;
		let mut runtime_api = self.client.runtime_api();
		runtime_api.set_call_context(sp_core::traits::CallContext::Onchain { import: false });
		let timeout_authorities =
			runtime_api.grandpa_authorities(parent_hash).map_err(|error| {
				format!("Could not fetch GRANDPA authorities at {parent_hash:?}: {error}")
			})?;
		let timeout_set_id = runtime_api.current_set_id(parent_hash).map_err(|error| {
			format!("Could not fetch GRANDPA set id at {parent_hash:?}: {error}")
		})?;
		let timeout_certificate = check_header_timeout_certificate::<B>(
			&pre_header,
			view,
			parent_view,
			genesis_hash,
			parent_hash,
			*parent.number(),
			timeout_set_id,
			&timeout_authorities,
		)
		.map_err(|error| format!("SDF header {hash:?} rejected: {error}"))?;

		if let Some(inner_body) = block.body.take() {
			let checked_block = B::new(pre_header.clone(), inner_body);
			if self
				.client
				.runtime_api()
				.has_api_with::<dyn BlockBuilderApi<B>, _>(parent_hash, |version| version >= 2)
				.map_err(|error| error.to_string())?
			{
				let inherent_data_providers = self
					.create_inherent_data_providers
					.create_inherent_data_providers(parent_hash, ())
					.await
					.map_err(|error| {
						format!("Could not create SDF inherent data providers: {error}")
					})?;
				let inherent_data = inherent_data_providers
					.create_inherent_data()
					.await
					.map_err(|error| format!("Could not create SDF inherent data: {error}"))?;

				sp_block_builder::check_inherents_with_data(
					self.client.clone(),
					parent_hash,
					checked_block.clone(),
					&inherent_data_providers,
					inherent_data,
				)
				.await
				.map_err(|error| format!("Error checking SDF block inherents: {error:?}"))?;
			}

			let (_, inner_body) = checked_block.deconstruct();
			block.body = Some(inner_body);
		}

		trace!(target: LOG_TARGET, "Checked SDF header {hash:?} at view {view}; importing");
		block.header = pre_header;
		block.insert_intermediate(
			VERIFIED_CANDIDATE_VIEW_INTERMEDIATE,
			VerifiedCandidateView::<B> { view, timeout_certificate },
		);
		block.post_digests.push(seal);
		block.fork_choice = Some(ForkChoiceStrategy::LongestChain);
		block.post_hash = Some(hash);
		Ok(block)
	}
}

/// Parameters for [`import_queue`].
pub struct ImportQueueParams<'a, Block: BlockT, I, C, S, CIDP> {
	/// The block importer that receives verified blocks.
	pub block_import: I,
	/// The optional justification importer.
	pub justification_import: Option<BoxJustificationImport<Block>>,
	/// The client used for parent headers and runtime APIs.
	pub client: Arc<C>,
	/// Factory for the runtime's inherent-data providers.
	pub create_inherent_data_providers: CIDP,
	/// Spawner used by the basic import queue.
	pub spawner: &'a S,
	/// Optional metrics registry.
	pub registry: Option<&'a Registry>,
}

/// Start an import queue that verifies SDF headers.
pub fn import_queue<P, Block, I, C, S, CIDP>(
	ImportQueueParams {
		block_import,
		justification_import,
		client,
		create_inherent_data_providers,
		spawner,
		registry,
	}: ImportQueueParams<Block, I, C, S, CIDP>,
) -> Result<DefaultImportQueue<Block>, ConsensusError>
where
	Block: BlockT,
	C: 'static + ProvideRuntimeApi<Block> + HeaderBackend<Block> + Send + Sync,
	C::Api: BlockBuilderApi<Block> + AuraApi<Block, P::Public> + GrandpaApi<Block> + ApiExt<Block>,
	I: BlockImport<Block, Error = ConsensusError> + Send + Sync + 'static,
	P: Pair + Send + Sync + 'static,
	P::Public: Codec + Debug + PartialEq,
	P::Signature: Codec,
	S: sp_core::traits::SpawnEssentialNamed,
	CIDP: CreateInherentDataProviders<Block, ()> + Send + Sync + 'static,
	CIDP::InherentDataProviders: InherentDataProvider + Send + Sync,
{
	let verifier = SdfVerifier::<_, P, _, Block>::new(client, create_inherent_data_providers);
	Ok(BasicQueue::new(verifier, Box::new(block_import), justification_import, spawner, registry))
}
