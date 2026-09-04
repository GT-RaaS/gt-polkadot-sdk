// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! SDF consensus digests, block-number-based leader selection and header verification.

use std::fmt::Debug;

use codec::{Codec, Decode, DecodeAll, Encode};
use sp_api::{ApiExt, ProvideRuntimeApi};
use sp_application_crypto::{AppCrypto, AppPublic};
use sp_consensus::Error as ConsensusError;
use sp_consensus_aura::AuraApi;
use sp_core::crypto::{ByteArray, Pair};
use sp_keystore::KeystorePtr;
use sp_runtime::{
	traits::{Block as BlockT, Header as HeaderT},
	ConsensusEngineId, DigestItem,
};

/// The consensus engine identifier used by the block-number-based SDF protocol.
///
/// This differs from the former view-based protocol deliberately: the digest format is a hard
/// fork and old SDF headers must not be decoded as the new format.
pub const SDF_ENGINE_ID: ConsensusEngineId = *b"sdf1";

/// The kind of proposal announced by an SDF pre-runtime digest.
#[derive(Clone, Copy, Debug, Decode, Encode, PartialEq, Eq)]
pub enum ProposalKind {
	/// A proposal signed by the authority selected for the block number.
	Primary,
	/// A deterministic, inherent-only fallback proposal.
	///
	/// Backup proposals are permissionless and have the semantic author `0`; that synthetic author
	/// is not a member of the authority set.
	Backup,
}

/// The final SDF seal carried by a proposal.
#[derive(Clone, Debug, Decode, Encode, PartialEq, Eq)]
pub enum SdfSeal<Signature> {
	/// A signature made by the authority selected for the block number.
	Primary(Signature),
	/// The fixed marker for a permissionless backup proposal.
	Backup,
}

/// Return the synthetic all-zero authority identity assigned to backup proposals.
///
/// The returned identity is only metadata describing an unsigned proposal. It must never be added
/// to the runtime authority set or used as a signing key.
pub fn backup_authority<A: ByteArray>() -> A {
	let bytes = vec![0_u8; A::LEN];
	A::from_slice(&bytes)
		.expect("the all-zero buffer has exactly the length required by the byte-array type; qed")
}

/// Fetch the Aura-compatible authority identities stored by the runtime.
///
/// SDF deliberately calls only `authorities`; Aura slot duration and client-side scheduling are
/// not used.
pub(crate) fn fetch_authorities<A, B, C>(
	client: &C,
	parent_hash: B::Hash,
) -> Result<Vec<A>, ConsensusError>
where
	A: Codec + Debug,
	B: BlockT,
	C: ProvideRuntimeApi<B>,
	C::Api: AuraApi<B, A> + ApiExt<B>,
{
	let mut runtime_api = client.runtime_api();
	runtime_api.set_call_context(sp_core::traits::CallContext::Onchain { import: false });
	runtime_api
		.authorities(parent_hash)
		.map_err(|_| ConsensusError::InvalidAuthoritiesSet)
}

/// Return the authority expected to lead `block_number`.
///
/// Block number one is assigned to the first authority, so the zero-based index is
/// `(block_number - 1) % authorities.len()`. Genesis and an empty authority set have no leader.
pub fn block_author<N, A>(block_number: N, authorities: &[A]) -> Option<&A>
where
	N: Copy + TryInto<u64>,
{
	let authority_count = u64::try_from(authorities.len()).ok()?;
	if authority_count == 0 {
		return None;
	}

	let block_number = block_number.try_into().ok()?;
	let index = block_number.checked_sub(1)? % authority_count;
	let index = usize::try_from(index).ok()?;
	authorities.get(index)
}

/// Return the expected block leader when its Aura key is present in the local keystore.
///
/// SDF reuses Aura authority identities and application-key identifiers, but scheduling and
/// header digests are independent of Aura slots.
pub async fn claim_primary<P, N>(
	block_number: N,
	authorities: &[P::Public],
	keystore: &KeystorePtr,
) -> Option<P::Public>
where
	P: Pair,
	P::Public: AppPublic,
	N: Copy + TryInto<u64>,
{
	let expected = block_author(block_number, authorities)?;
	keystore
		.has_keys(&[(expected.to_raw_vec(), <P::Public as AppCrypto>::ID)])
		.then_some(expected.clone())
}

/// Produce the pre-runtime digest that announces an SDF proposal kind.
pub fn pre_digest(kind: ProposalKind) -> DigestItem {
	DigestItem::PreRuntime(SDF_ENGINE_ID, kind.encode())
}

/// Produce a primary SDF seal by signing a pre-seal header hash with an Aura authority key.
///
/// The key type is deliberately Aura-compatible so existing authority provisioning and runtime
/// authority storage can be reused. The resulting digest belongs to [`SDF_ENGINE_ID`].
pub fn primary_seal<Hash, P>(
	header_hash: &Hash,
	public: &P::Public,
	keystore: &KeystorePtr,
) -> Result<DigestItem, ConsensusError>
where
	Hash: AsRef<[u8]>,
	P: Pair,
	P::Signature: Codec + TryFrom<Vec<u8>>,
	P::Public: AppPublic,
{
	let signature = keystore
		.sign_with(
			<P::Public as AppCrypto>::ID,
			<P::Public as AppCrypto>::CRYPTO_ID,
			public.as_slice(),
			header_hash.as_ref(),
		)
		.map_err(|error| ConsensusError::CannotSign(format!("{error}. Key: {public:?}")))?
		.ok_or(ConsensusError::CannotSign(format!(
			"Could not find key in keystore. Key: {public:?}",
		)))?;

	let signature: P::Signature = signature
		.as_slice()
		.try_into()
		.map_err(|_| ConsensusError::InvalidSignature(signature, public.to_raw_vec()))?;

	Ok(DigestItem::Seal(SDF_ENGINE_ID, SdfSeal::Primary(signature).encode()))
}

/// Produce the fixed, unsigned seal marker for a backup proposal.
pub fn backup_seal<Signature: Encode>() -> DigestItem {
	DigestItem::Seal(SDF_ENGINE_ID, SdfSeal::<Signature>::Backup.encode())
}

/// Errors encountered while locating an SDF proposal-kind digest.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum PreDigestLookupError {
	/// More than one SDF pre-runtime digest was present.
	#[error("multiple SDF pre-runtime digests")]
	MultipleHeaders,
	/// No SDF pre-runtime digest was present.
	#[error("no SDF pre-runtime digest found")]
	NoDigestFound,
	/// The SDF pre-runtime digest payload was malformed.
	#[error("malformed SDF pre-runtime digest: {0}")]
	Malformed(codec::Error),
}

/// Extract the proposal kind from an SDF header.
///
/// Every non-genesis SDF header must contain exactly one well-formed SDF pre-runtime digest.
pub fn find_pre_digest<B: BlockT>(
	header: &B::Header,
) -> Result<ProposalKind, PreDigestLookupError> {
	let mut found = None;
	for item in header.digest().logs() {
		let DigestItem::PreRuntime(engine, encoded) = item else { continue };
		if engine != &SDF_ENGINE_ID {
			continue;
		}
		if found.is_some() {
			return Err(PreDigestLookupError::MultipleHeaders);
		}
		found = Some(
			ProposalKind::decode_all(&mut &encoded[..]).map_err(PreDigestLookupError::Malformed)?,
		);
	}

	found.ok_or(PreDigestLookupError::NoDigestFound)
}

/// Errors encountered while checking an SDF proposal kind and seal.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SealVerificationError {
	/// The header did not end in a seal.
	#[error("header is unsealed")]
	Unsealed,
	/// The final digest was not a well-formed SDF seal.
	#[error("header has a malformed SDF seal")]
	BadSeal,
	/// The pre-runtime proposal kind and final seal kind differ.
	#[error("SDF pre-runtime proposal kind {pre_digest:?} does not match seal kind {seal:?}")]
	MismatchedProposalKind {
		/// The kind announced before execution.
		pre_digest: ProposalKind,
		/// The kind encoded by the final seal.
		seal: ProposalKind,
	},
	/// The primary seal was not signed by the leader selected for the block number.
	#[error("header has a bad SDF signature")]
	BadSignature,
	/// SDF cannot operate without a real authority set, even though backup proposals are unsigned.
	#[error("SDF authority set is empty")]
	EmptyAuthoritySet,
	/// No authority can be selected for the block number.
	#[error("no SDF leader for block number")]
	BlockAuthorNotFound,
	/// A backup contained author-controlled digest data beyond its canonical SDF pre-digest.
	#[error("backup header contains a non-canonical pre-runtime digest or embedded seal")]
	NonCanonicalBackupDigest,
	/// The header did not contain exactly one valid SDF proposal-kind digest.
	#[error("invalid SDF pre-runtime digest: {0}")]
	InvalidPreDigest(#[from] PreDigestLookupError),
}

/// Verify an SDF header's proposal kind and seal.
///
/// Primary proposals must carry a signature from the authority selected by their block number.
/// Backup proposals carry only the fixed [`SdfSeal::Backup`] marker and require no signature. Body
/// determinism and the inherent-only restriction are checked by the import verifier, not here.
pub fn check_header_and_seal<B, P>(
	mut header: B::Header,
	authorities: &[P::Public],
) -> Result<(B::Header, ProposalKind, DigestItem), SealVerificationError>
where
	B: BlockT,
	P: Pair,
	P::Public: PartialEq,
	P::Signature: Codec,
{
	let seal = header.digest_mut().pop().ok_or(SealVerificationError::Unsealed)?;
	let decoded_seal = match &seal {
		DigestItem::Seal(engine, encoded) if engine == &SDF_ENGINE_ID => {
			SdfSeal::<P::Signature>::decode_all(&mut &encoded[..])
				.map_err(|_| SealVerificationError::BadSeal)?
		},
		_ => return Err(SealVerificationError::BadSeal),
	};

	let proposal_kind = find_pre_digest::<B>(&header)?;
	if authorities.is_empty() {
		return Err(SealVerificationError::EmptyAuthoritySet);
	}
	if proposal_kind == ProposalKind::Backup
		&& header.digest().logs().iter().any(|item| {
			matches!(item, DigestItem::PreRuntime(engine, _) if engine != &SDF_ENGINE_ID)
				|| matches!(item, DigestItem::Seal(_, _))
		}) {
		return Err(SealVerificationError::NonCanonicalBackupDigest);
	}
	match (proposal_kind, decoded_seal) {
		(ProposalKind::Primary, SdfSeal::Primary(signature)) => {
			let expected_author = block_author(*header.number(), authorities)
				.ok_or(SealVerificationError::BlockAuthorNotFound)?;
			let pre_hash = header.hash();
			if !P::verify(&signature, pre_hash.as_ref(), expected_author) {
				return Err(SealVerificationError::BadSignature);
			}
		},
		(ProposalKind::Backup, SdfSeal::Backup) => {},
		(pre_digest, seal) => {
			let seal = match seal {
				SdfSeal::Primary(_) => ProposalKind::Primary,
				SdfSeal::Backup => ProposalKind::Backup,
			};
			return Err(SealVerificationError::MismatchedProposalKind { pre_digest, seal });
		},
	}

	Ok((header, proposal_kind, seal))
}

#[cfg(test)]
mod tests {
	use super::*;
	use sp_core::sr25519;
	use sp_runtime::generic::Digest;
	use substrate_test_runtime_client::runtime::{Block, Header};

	fn header(number: u64, kind: Option<ProposalKind>) -> Header {
		let mut digest = Digest::default();
		if let Some(kind) = kind {
			digest.push(pre_digest(kind));
		}
		Header::new(number, Default::default(), Default::default(), Default::default(), digest)
	}

	fn primary_header(pair: &sr25519::Pair, number: u64) -> Header {
		let mut header = header(number, Some(ProposalKind::Primary));
		let signature = pair.sign(header.hash().as_ref());
		header
			.digest_mut()
			.push(DigestItem::Seal(SDF_ENGINE_ID, SdfSeal::Primary(signature).encode()));
		header
	}

	fn backup_header(number: u64) -> Header {
		let mut header = header(number, Some(ProposalKind::Backup));
		header.digest_mut().push(backup_seal::<sr25519::Signature>());
		header
	}

	#[test]
	fn requires_exactly_one_proposal_kind_digest() {
		assert_eq!(
			find_pre_digest::<Block>(&header(1, None)),
			Err(PreDigestLookupError::NoDigestFound),
		);

		let mut duplicate = header(1, Some(ProposalKind::Primary));
		duplicate.digest_mut().push(pre_digest(ProposalKind::Backup));
		assert_eq!(
			find_pre_digest::<Block>(&duplicate),
			Err(PreDigestLookupError::MultipleHeaders),
		);
	}

	#[test]
	fn leader_rotates_by_block_number_starting_at_one() {
		let authorities = [10, 20, 30];
		assert_eq!(block_author(0_u64, &authorities), None);
		assert_eq!(block_author(1_u64, &authorities), Some(&10));
		assert_eq!(block_author(2_u64, &authorities), Some(&20));
		assert_eq!(block_author(3_u64, &authorities), Some(&30));
		assert_eq!(block_author(4_u64, &authorities), Some(&10));
		assert_eq!(block_author(1_u64, &[] as &[u8]), None);
	}

	#[test]
	fn primary_signature_must_come_from_block_leader() {
		let alice = sr25519::Pair::from_seed(&[1; 32]);
		let bob = sr25519::Pair::from_seed(&[2; 32]);
		let authorities = [alice.public(), bob.public()];

		assert!(check_header_and_seal::<Block, sr25519::Pair>(
			primary_header(&alice, 1),
			&authorities,
		)
		.is_ok());

		let error =
			check_header_and_seal::<Block, sr25519::Pair>(primary_header(&alice, 2), &authorities)
				.unwrap_err();
		assert_eq!(error, SealVerificationError::BadSignature);
	}

	#[test]
	fn backup_uses_fixed_unsigned_seal() {
		let authority = sr25519::Pair::from_seed(&[3; 32]).public();
		let checked = check_header_and_seal::<Block, sr25519::Pair>(backup_header(7), &[authority]);
		assert!(checked.is_ok());
	}

	#[test]
	fn backup_author_is_zero_but_not_an_authority() {
		let author = backup_authority::<sr25519::Public>();
		let author_bytes: &[u8] = author.as_ref();
		assert_eq!(author_bytes, &[0_u8; 32]);

		let error =
			check_header_and_seal::<Block, sr25519::Pair>(backup_header(7), &[]).unwrap_err();
		assert_eq!(error, SealVerificationError::EmptyAuthoritySet);
	}

	#[test]
	fn pre_digest_and_seal_kind_must_match() {
		let mut header = header(1, Some(ProposalKind::Primary));
		header.digest_mut().push(backup_seal::<sr25519::Signature>());
		let authority = sr25519::Pair::from_seed(&[4; 32]).public();
		let error =
			check_header_and_seal::<Block, sr25519::Pair>(header, &[authority]).unwrap_err();
		assert_eq!(
			error,
			SealVerificationError::MismatchedProposalKind {
				pre_digest: ProposalKind::Primary,
				seal: ProposalKind::Backup,
			},
		);
	}

	#[test]
	fn backup_rejects_author_controlled_digest_variants() {
		let authority = sr25519::Pair::from_seed(&[5; 32]).public();
		let mut foreign_pre_runtime = header(1, Some(ProposalKind::Backup));
		foreign_pre_runtime
			.digest_mut()
			.push(DigestItem::PreRuntime(*b"test", vec![1, 2, 3]));
		foreign_pre_runtime.digest_mut().push(backup_seal::<sr25519::Signature>());
		assert_eq!(
			check_header_and_seal::<Block, sr25519::Pair>(foreign_pre_runtime, &[authority])
				.unwrap_err(),
			SealVerificationError::NonCanonicalBackupDigest,
		);

		let authority = sr25519::Pair::from_seed(&[6; 32]).public();
		let mut embedded_seal = header(1, Some(ProposalKind::Backup));
		embedded_seal.digest_mut().push(DigestItem::Seal(*b"test", vec![4, 5, 6]));
		embedded_seal.digest_mut().push(backup_seal::<sr25519::Signature>());
		assert_eq!(
			check_header_and_seal::<Block, sr25519::Pair>(embedded_seal, &[authority]).unwrap_err(),
			SealVerificationError::NonCanonicalBackupDigest,
		);
	}
}
