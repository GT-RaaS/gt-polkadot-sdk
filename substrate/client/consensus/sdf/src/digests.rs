// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! SDF consensus digests and header-seal verification.

use std::fmt::Debug;

use codec::{Codec, Decode, DecodeAll, DecodeWithMemTracking, Encode};
use sp_api::{ApiExt, ProvideRuntimeApi};
use sp_application_crypto::{AppCrypto, AppPublic};
use sp_consensus::Error as ConsensusError;
use sp_consensus_aura::AuraApi;
use sp_consensus_grandpa::{AuthorityList, SetId};
use sp_core::crypto::{ByteArray, Pair};
use sp_keystore::KeystorePtr;
use sp_runtime::{
	traits::{Block as BlockT, Header as HeaderT, NumberFor, Zero},
	ConsensusEngineId, DigestItem,
};

use crate::timeout::{
	verify_timeout_certificate, TimeoutCertificate, TimeoutContext, TimeoutValidationError,
};

/// The consensus engine identifier used by SDF pre-runtime digests and seals.
pub const SDF_ENGINE_ID: ConsensusEngineId = *b"sdf0";

/// A monotonically increasing SDF proposal view.
pub type View = u64;

/// SDF consensus messages committed to a candidate header before it is sealed.
#[derive(Clone, Debug, Decode, DecodeWithMemTracking, Encode, PartialEq, Eq)]
pub enum ConsensusLog<Hash, Number> {
	/// A weighted GRANDPA timeout certificate authorizing this proposal's view.
	TimeoutCertificate(TimeoutCertificate<Hash, Number>),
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

/// Return the authority expected to lead `view`.
pub fn view_author<A>(view: View, authorities: &[A]) -> Option<&A> {
	if authorities.is_empty() {
		return None;
	}

	let index = view % authorities.len() as u64;
	assert!(index <= usize::MAX as u64, "a vector cannot be longer than the address space; qed",);
	authorities.get(index as usize)
}

/// Return the expected view leader when its Aura key is present in the local keystore.
///
/// SDF reuses Aura authority identities and application-key identifiers, but its scheduling and
/// header digests are independent of Aura slots.
pub async fn claim_view<P: Pair>(
	view: View,
	authorities: &[P::Public],
	keystore: &KeystorePtr,
) -> Option<P::Public>
where
	P::Public: AppPublic,
{
	let expected = view_author(view, authorities)?;
	keystore
		.has_keys(&[(expected.to_raw_vec(), <P::Public as AppCrypto>::ID)])
		.then_some(expected.clone())
}

/// Produce the pre-runtime digest that announces an SDF view.
pub fn pre_digest(view: View) -> DigestItem {
	DigestItem::PreRuntime(SDF_ENGINE_ID, view.encode())
}

/// Produce the consensus digest carrying a timeout certificate.
pub fn timeout_certificate_digest<B: BlockT>(
	certificate: TimeoutCertificate<B::Hash, NumberFor<B>>,
) -> DigestItem {
	DigestItem::Consensus(SDF_ENGINE_ID, ConsensusLog::TimeoutCertificate(certificate).encode())
}

/// Produce an SDF seal by signing a pre-seal header hash with an Aura authority key.
///
/// The key type is deliberately Aura-compatible so existing authority provisioning and runtime
/// authority storage can be reused. The resulting digest belongs to [`SDF_ENGINE_ID`].
pub fn seal<Hash, P>(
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

	Ok(DigestItem::Seal(SDF_ENGINE_ID, signature.encode()))
}

/// Errors encountered while locating an SDF view digest.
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

/// Errors encountered while locating an SDF timeout-certificate digest.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum TimeoutDigestLookupError {
	/// More than one SDF timeout certificate was present.
	#[error("multiple SDF timeout-certificate digests")]
	MultipleCertificates,
	/// An SDF consensus digest payload was malformed.
	#[error("malformed SDF timeout-certificate digest: {0}")]
	Malformed(codec::Error),
}

/// Extract the view from an SDF header.
///
/// Non-genesis headers must contain exactly one well-formed SDF pre-runtime digest. Genesis has no
/// proposal view and is represented as view zero when queried as a parent.
pub fn find_pre_digest<B: BlockT>(header: &B::Header) -> Result<View, PreDigestLookupError> {
	if header.number().is_zero() {
		return Ok(0);
	}

	let mut found = None;
	for item in header.digest().logs() {
		let DigestItem::PreRuntime(engine, encoded) = item else { continue };
		if engine != &SDF_ENGINE_ID {
			continue;
		}
		if found.is_some() {
			return Err(PreDigestLookupError::MultipleHeaders);
		}
		found = Some(View::decode_all(&mut &encoded[..]).map_err(PreDigestLookupError::Malformed)?);
	}

	found.ok_or(PreDigestLookupError::NoDigestFound)
}

/// Extract the optional timeout certificate from an SDF header.
///
/// A proposal contains no certificate in its base view and exactly one certificate after a
/// certified timeout. Any SDF consensus log that cannot be decoded is rejected rather than
/// silently ignored.
pub fn find_timeout_certificate<B: BlockT>(
	header: &B::Header,
) -> Result<Option<TimeoutCertificate<B::Hash, NumberFor<B>>>, TimeoutDigestLookupError> {
	let mut found = None;
	for item in header.digest().logs() {
		let DigestItem::Consensus(engine, encoded) = item else { continue };
		if engine != &SDF_ENGINE_ID {
			continue;
		}

		let log = ConsensusLog::<B::Hash, NumberFor<B>>::decode_all(&mut &encoded[..])
			.map_err(TimeoutDigestLookupError::Malformed)?;
		let ConsensusLog::TimeoutCertificate(certificate) = log;
		if found.replace(certificate).is_some() {
			return Err(TimeoutDigestLookupError::MultipleCertificates);
		}
	}
	Ok(found)
}

/// Errors encountered while checking whether a timeout certificate authorizes a proposal view.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ViewCertificateError {
	/// The finalized parent is already at the largest representable view.
	#[error("SDF view cannot advance beyond its finalized parent")]
	ViewOverflow,
	/// The candidate view is older than the base view derived from its finalized parent.
	#[error("SDF view {candidate} is below the base view {base}")]
	ViewBelowBase {
		/// The candidate's announced view.
		candidate: View,
		/// The first view allowed for this parent without a timeout certificate.
		base: View,
	},
	/// A base-view proposal carried a timeout certificate that it must not need.
	#[error("base SDF view {view} unexpectedly carries a timeout certificate")]
	UnexpectedCertificate {
		/// The candidate's base view.
		view: View,
	},
	/// A proposal above the base view did not carry a timeout certificate.
	#[error("SDF view {view} requires a timeout certificate for view {timed_out_view}")]
	MissingCertificate {
		/// The candidate's announced view.
		view: View,
		/// The immediately preceding view that must have timed out.
		timed_out_view: View,
	},
	/// The header did not contain at most one well-formed SDF timeout digest.
	#[error("invalid SDF timeout-certificate digest: {0}")]
	InvalidDigest(#[from] TimeoutDigestLookupError),
	/// The certificate failed its chain context, authority, signature, or quorum checks.
	#[error("invalid SDF timeout certificate: {0}")]
	InvalidCertificate(#[from] TimeoutValidationError),
}

/// Verify that the candidate's view is either its base view or is unlocked by `TC(view - 1)`.
///
/// The GRANDPA authority list and set id must be queried at the finalized parent because that is
/// the set responsible for finalizing its descendants. A valid high-view proposal carries only the
/// immediately preceding TC; the honest timeout-voting rule inductively proves entry into earlier
/// views.
pub fn check_header_timeout_certificate<B: BlockT>(
	header: &B::Header,
	view: View,
	parent_view: Option<View>,
	genesis_hash: B::Hash,
	parent_hash: B::Hash,
	parent_number: NumberFor<B>,
	set_id: SetId,
	authorities: &AuthorityList,
) -> Result<Option<TimeoutCertificate<B::Hash, NumberFor<B>>>, ViewCertificateError> {
	let certificate = find_timeout_certificate::<B>(header)?;
	check_timeout_certificate::<B>(
		certificate,
		view,
		parent_view,
		genesis_hash,
		parent_hash,
		parent_number,
		set_id,
		authorities,
	)
}

/// Verify a supplied timeout certificate against a proposal view and finalized parent.
///
/// This is the digest-independent counterpart of [`check_header_timeout_certificate`] and is used
/// by local authoring before the certificate is inserted into a proposal header.
pub fn check_timeout_certificate<B: BlockT>(
	certificate: Option<TimeoutCertificate<B::Hash, NumberFor<B>>>,
	view: View,
	parent_view: Option<View>,
	genesis_hash: B::Hash,
	parent_hash: B::Hash,
	parent_number: NumberFor<B>,
	set_id: SetId,
	authorities: &AuthorityList,
) -> Result<Option<TimeoutCertificate<B::Hash, NumberFor<B>>>, ViewCertificateError> {
	let base_view = match parent_view {
		None => 0,
		Some(parent_view) => {
			parent_view.checked_add(1).ok_or(ViewCertificateError::ViewOverflow)?
		},
	};
	if view < base_view {
		return Err(ViewCertificateError::ViewBelowBase { candidate: view, base: base_view });
	}

	if view == base_view {
		return match certificate {
			Some(_) => Err(ViewCertificateError::UnexpectedCertificate { view }),
			None => Ok(None),
		};
	}

	let timed_out_view = view - 1;
	let certificate =
		certificate.ok_or(ViewCertificateError::MissingCertificate { view, timed_out_view })?;
	let context =
		TimeoutContext { genesis_hash, set_id, parent_hash, parent_number, timed_out_view };
	verify_timeout_certificate(&certificate, &context, authorities)?;
	Ok(Some(certificate))
}

/// Errors encountered while checking an SDF view and seal.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SealVerificationError {
	/// The header did not end in a seal.
	#[error("header is unsealed")]
	Unsealed,
	/// The final digest was not a well-formed SDF seal.
	#[error("header has a malformed SDF seal")]
	BadSeal,
	/// The seal was not signed by the leader selected for the announced view.
	#[error("header has a bad SDF signature")]
	BadSignature,
	/// No authority can be selected because the authority set is empty.
	#[error("no SDF leader for the announced view")]
	ViewAuthorNotFound,
	/// The header did not contain exactly one valid SDF view digest.
	#[error("invalid SDF pre-runtime digest: {0}")]
	InvalidPreDigest(#[from] PreDigestLookupError),
	/// The candidate view did not advance beyond its non-genesis parent's view.
	#[error("SDF view {candidate} is not greater than parent view {parent}")]
	NonMonotonicView {
		/// The view extracted from the parent header.
		parent: View,
		/// The view claimed by the candidate header.
		candidate: View,
	},
}

/// Verify an SDF header's view, selected leader and signature.
///
/// `parent_view` must be `None` for a genesis parent, which has no view to compare against. Honest
/// scheduling starts its child at view zero but may advance before the first block is produced. For
/// every other parent the candidate view must be strictly greater. Call
/// [`check_header_timeout_certificate`] on the returned pre-seal header to prove any advancement
/// beyond the parent's base view.
pub fn check_header_view_and_seal<B, P>(
	mut header: B::Header,
	authorities: &[P::Public],
	parent_view: Option<View>,
) -> Result<(B::Header, View, DigestItem), SealVerificationError>
where
	B: BlockT,
	P: Pair,
	P::Public: PartialEq,
	P::Signature: Codec,
{
	let seal = header.digest_mut().pop().ok_or(SealVerificationError::Unsealed)?;
	let signature = match &seal {
		DigestItem::Seal(engine, encoded) if engine == &SDF_ENGINE_ID => {
			P::Signature::decode_all(&mut &encoded[..])
				.map_err(|_| SealVerificationError::BadSeal)?
		},
		_ => return Err(SealVerificationError::BadSeal),
	};

	let view = find_pre_digest::<B>(&header)?;
	if let Some(parent) = parent_view {
		if view <= parent {
			return Err(SealVerificationError::NonMonotonicView { parent, candidate: view });
		}
	}

	let expected_author =
		view_author(view, authorities).ok_or(SealVerificationError::ViewAuthorNotFound)?;
	let pre_hash = header.hash();
	if !P::verify(&signature, pre_hash.as_ref(), expected_author) {
		return Err(SealVerificationError::BadSignature);
	}

	Ok((header, view, seal))
}

#[cfg(test)]
mod tests {
	use super::*;
	use sp_consensus_grandpa::{AuthorityPair, AuthoritySignature};
	use sp_core::{sr25519, H256};
	use sp_runtime::generic::Digest;
	use substrate_test_runtime_client::runtime::{Block, Header};

	fn timeout_certificate(
		timed_out_view: View,
		genesis_hash: H256,
		parent_hash: H256,
		parent_number: u64,
	) -> (TimeoutCertificate<H256, u64>, AuthorityList) {
		let pair = AuthorityPair::from_seed(&[11; 32]);
		let authorities = vec![(pair.public(), 1)];
		let statement = crate::TimeoutStatement::new(
			TimeoutContext { genesis_hash, set_id: 3, parent_hash, parent_number, timed_out_view },
			&authorities,
		)
		.unwrap();
		let signature: AuthoritySignature = pair.sign(&statement.encode());
		(
			TimeoutCertificate {
				statement,
				signatures: vec![crate::SignedTimeout { authority: pair.public(), signature }],
			},
			authorities,
		)
	}

	fn header(number: u64, view: Option<View>) -> Header {
		let mut digest = Digest::default();
		if let Some(view) = view {
			digest.push(pre_digest(view));
		}
		Header::new(number, Default::default(), Default::default(), Default::default(), digest)
	}

	fn signed_header(pair: &sr25519::Pair, view: View) -> Header {
		let mut header = header(1, Some(view));
		let signature = pair.sign(header.hash().as_ref());
		header.digest_mut().push(DigestItem::Seal(SDF_ENGINE_ID, signature.encode()));
		header
	}

	#[test]
	fn requires_exactly_one_view_digest() {
		assert_eq!(
			find_pre_digest::<Block>(&header(1, None)),
			Err(PreDigestLookupError::NoDigestFound),
		);

		let mut duplicate = header(1, Some(4));
		duplicate.digest_mut().push(pre_digest(5));
		assert_eq!(
			find_pre_digest::<Block>(&duplicate),
			Err(PreDigestLookupError::MultipleHeaders),
		);
	}

	#[test]
	fn genesis_child_accepts_view_zero() {
		let pair = sr25519::Pair::from_seed(&[7; 32]);
		let checked = check_header_view_and_seal::<Block, sr25519::Pair>(
			signed_header(&pair, 0),
			&[pair.public()],
			None,
		);
		assert!(checked.is_ok());
	}

	#[test]
	fn genesis_child_accepts_a_later_view_after_timeouts() {
		let pair = sr25519::Pair::from_seed(&[7; 32]);
		let checked = check_header_view_and_seal::<Block, sr25519::Pair>(
			signed_header(&pair, 1),
			&[pair.public()],
			None,
		);
		assert!(checked.is_ok());
	}

	#[test]
	fn non_genesis_child_must_advance_view() {
		let pair = sr25519::Pair::from_seed(&[9; 32]);
		let error = check_header_view_and_seal::<Block, sr25519::Pair>(
			signed_header(&pair, 3),
			&[pair.public()],
			Some(3),
		)
		.unwrap_err();
		assert_eq!(error, SealVerificationError::NonMonotonicView { parent: 3, candidate: 3 });
	}

	#[test]
	fn signature_must_come_from_view_leader() {
		let alice = sr25519::Pair::from_seed(&[1; 32]);
		let bob = sr25519::Pair::from_seed(&[2; 32]);
		let error = check_header_view_and_seal::<Block, sr25519::Pair>(
			signed_header(&alice, 1),
			&[alice.public(), bob.public()],
			Some(0),
		)
		.unwrap_err();
		assert_eq!(error, SealVerificationError::BadSignature);
	}

	#[test]
	fn high_view_requires_the_immediately_preceding_certificate() {
		let genesis_hash = H256::repeat_byte(1);
		let parent_hash = H256::repeat_byte(2);
		let (certificate, authorities) = timeout_certificate(4, genesis_hash, parent_hash, 8);

		assert_eq!(
			check_timeout_certificate::<Block>(
				Some(certificate.clone()),
				5,
				Some(3),
				genesis_hash,
				parent_hash,
				8,
				3,
				&authorities,
			),
			Ok(Some(certificate)),
		);
		assert_eq!(
			check_timeout_certificate::<Block>(
				None,
				5,
				Some(3),
				genesis_hash,
				parent_hash,
				8,
				3,
				&authorities,
			),
			Err(ViewCertificateError::MissingCertificate { view: 5, timed_out_view: 4 }),
		);
	}

	#[test]
	fn base_view_rejects_a_certificate() {
		let genesis_hash = H256::repeat_byte(1);
		let parent_hash = H256::repeat_byte(2);
		let (certificate, authorities) = timeout_certificate(3, genesis_hash, parent_hash, 8);
		assert_eq!(
			check_timeout_certificate::<Block>(
				Some(certificate),
				4,
				Some(3),
				genesis_hash,
				parent_hash,
				8,
				3,
				&authorities,
			),
			Err(ViewCertificateError::UnexpectedCertificate { view: 4 }),
		);
	}

	#[test]
	fn timeout_digest_must_be_unique() {
		let genesis_hash = H256::repeat_byte(1);
		let parent_hash = H256::repeat_byte(2);
		let (certificate, _) = timeout_certificate(4, genesis_hash, parent_hash, 8);
		let mut header = header(9, Some(5));
		header
			.digest_mut()
			.push(timeout_certificate_digest::<Block>(certificate.clone()));
		assert_eq!(find_timeout_certificate::<Block>(&header), Ok(Some(certificate.clone())));
		header.digest_mut().push(timeout_certificate_digest::<Block>(certificate));
		assert_eq!(
			find_timeout_certificate::<Block>(&header),
			Err(TimeoutDigestLookupError::MultipleCertificates),
		);
	}
}
