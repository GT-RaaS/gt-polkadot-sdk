// This file is part of Substrate.

// Copyright (C) GTLab
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

//! Timeout votes and certificates for advancing an SDF view.

use codec::{Decode, DecodeAll, DecodeWithMemTracking, Encode};
use finality_grandpa::voter_set::VoterSet;
use sp_application_crypto::AppCrypto;
use sp_consensus_grandpa::{
	AuthorityId, AuthorityList, AuthorityPair, AuthoritySignature, SetId, KEY_TYPE,
};
use sp_core::{crypto::ByteArray, Pair};
use sp_crypto_hashing::blake2_256;
use sp_keystore::KeystorePtr;

use crate::digests::View;

/// Domain separator included in every signed timeout statement.
pub const TIMEOUT_DOMAIN: [u8; 14] = *b"SDF_TIMEOUT_V1";

const AUTHORITY_SET_DOMAIN: &[u8] = b"SDF_AUTHORITY_SET_V1";

/// A hash committing to a canonical GRANDPA authority set and its weights.
pub type AuthoritySetHash = [u8; 32];

/// Chain state against which a timeout statement is checked.
#[derive(Clone, Debug, Decode, DecodeWithMemTracking, Encode, PartialEq, Eq)]
pub struct TimeoutContext<Hash, Number> {
	/// Hash of the chain genesis block, preventing cross-chain replay.
	pub genesis_hash: Hash,
	/// GRANDPA authority set signing this timeout.
	pub set_id: SetId,
	/// Finalized parent for which no candidate was finalized in time.
	pub parent_hash: Hash,
	/// Number of the finalized parent.
	pub parent_number: Number,
	/// View that timed out.
	pub timed_out_view: View,
}

/// The statement signed by authorities when an SDF view times out.
#[derive(Clone, Debug, Decode, DecodeWithMemTracking, Encode, PartialEq, Eq)]
pub struct TimeoutStatement<Hash, Number> {
	/// Protocol domain separator.
	pub domain: [u8; 14],
	/// Hash of the chain genesis block, preventing cross-chain replay.
	pub genesis_hash: Hash,
	/// GRANDPA authority set signing this timeout.
	pub set_id: SetId,
	/// Finalized parent for which no candidate was finalized in time.
	pub parent_hash: Hash,
	/// Number of the finalized parent.
	pub parent_number: Number,
	/// View that timed out.
	pub timed_out_view: View,
	/// Commitment to the complete weighted GRANDPA authority set.
	pub authority_set_hash: AuthoritySetHash,
}

impl<Hash, Number> TimeoutStatement<Hash, Number> {
	/// Build the canonical statement for `context` and `authorities`.
	pub fn new(
		context: TimeoutContext<Hash, Number>,
		authorities: &AuthorityList,
	) -> Result<Self, TimeoutValidationError> {
		if context.timed_out_view.checked_add(1).is_none() {
			return Err(TimeoutValidationError::ViewOverflow);
		}
		Ok(Self {
			domain: TIMEOUT_DOMAIN,
			genesis_hash: context.genesis_hash,
			set_id: context.set_id,
			parent_hash: context.parent_hash,
			parent_number: context.parent_number,
			timed_out_view: context.timed_out_view,
			authority_set_hash: authority_set_commitment(authorities)?,
		})
	}

	/// Return the view unlocked by a certificate for this statement.
	///
	/// `None` denotes an invalid statement whose view cannot advance without overflowing.
	pub fn certified_view(&self) -> Option<View> {
		self.timed_out_view.checked_add(1)
	}
}

impl<Hash: Encode, Number: Encode> TimeoutStatement<Hash, Number> {
	/// Return the exact bytes signed by a timeout voter.
	pub fn signing_payload(&self) -> Vec<u8> {
		self.encode()
	}
}

/// An authority signature detached from the common timeout statement in a certificate.
#[derive(Clone, Debug, Decode, DecodeWithMemTracking, Encode, PartialEq, Eq)]
pub struct SignedTimeout {
	/// GRANDPA authority that signed the timeout statement.
	pub authority: AuthorityId,
	/// Authority signature over [`TimeoutStatement::signing_payload`].
	pub signature: AuthoritySignature,
}

/// A single signed timeout vote broadcast by an authority.
#[derive(Clone, Debug, Decode, DecodeWithMemTracking, Encode, PartialEq, Eq)]
pub struct SignedTimeoutVote<Hash, Number> {
	/// Timeout statement shared by all votes in one certificate.
	pub statement: TimeoutStatement<Hash, Number>,
	/// Signer and signature.
	pub signed: SignedTimeout,
}

/// A weighted GRANDPA supermajority proving that one SDF view timed out.
#[derive(Clone, Debug, Decode, DecodeWithMemTracking, Encode, PartialEq, Eq)]
pub struct TimeoutCertificate<Hash, Number> {
	/// Statement certified by the authority set.
	pub statement: TimeoutStatement<Hash, Number>,
	/// Unique signatures in strictly increasing authority-id order.
	pub signatures: Vec<SignedTimeout>,
}

impl<Hash, Number> TimeoutCertificate<Hash, Number> {
	/// Return the view unlocked by this certificate.
	pub fn certified_view(&self) -> Option<View> {
		self.statement.certified_view()
	}
}

/// Wire messages exchanged by the SDF timeout protocol.
#[derive(Clone, Debug, Decode, DecodeWithMemTracking, Encode, PartialEq, Eq)]
pub enum TimeoutMessage<Hash, Number> {
	/// One authority's timeout vote.
	Vote(SignedTimeoutVote<Hash, Number>),
	/// A complete timeout certificate.
	Certificate(TimeoutCertificate<Hash, Number>),
}

/// Weight information returned after a certificate has been verified.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CertificateWeight {
	/// Weight represented by the certificate's unique signatures.
	pub signed: u64,
	/// Minimum weight required by GRANDPA's strict-supermajority rule.
	pub threshold: u64,
	/// Total weight of the authority set.
	pub total: u64,
}

/// Failure while checking a timeout statement, vote, or certificate.
#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum TimeoutValidationError {
	/// The supplied GRANDPA authority distribution is empty or overflows its weight type.
	#[error("invalid GRANDPA authority set")]
	InvalidAuthoritySet,
	/// The statement belongs to another version or protocol.
	#[error("invalid timeout statement domain")]
	InvalidDomain,
	/// The statement does not describe the expected chain, parent, set, or view.
	#[error("timeout statement does not match the expected context")]
	ContextMismatch,
	/// The statement does not commit to the supplied authority set.
	#[error("timeout statement has the wrong authority-set commitment")]
	AuthoritySetMismatch,
	/// The timed-out view cannot be advanced without overflowing.
	#[error("timed-out view cannot be advanced")]
	ViewOverflow,
	/// A certificate contained a vote for a different statement.
	#[error("timeout vote does not match the certificate statement")]
	VoteStatementMismatch,
	/// A signature was produced by an identity outside the authority set.
	#[error("timeout signature is from an unknown authority: {0}")]
	UnknownAuthority(AuthorityId),
	/// The same authority appeared more than once in a certificate.
	#[error("duplicate timeout signature from authority: {0}")]
	DuplicateSigner(AuthorityId),
	/// Certificate signatures were not in their canonical order.
	#[error("timeout certificate signatures are not sorted by authority id")]
	SignaturesNotSorted,
	/// A certificate carried more signatures than the authority set can contain.
	#[error("timeout certificate has {signatures} signatures for only {authorities} authorities")]
	TooManySignatures {
		/// Number of signatures encoded in the certificate.
		signatures: usize,
		/// Number of unique authorities in the canonical voter set.
		authorities: usize,
	},
	/// An authority's signature did not verify against the statement.
	#[error("invalid timeout signature from authority: {0}")]
	BadSignature(AuthorityId),
	/// The certificate did not reach GRANDPA's strict-supermajority threshold.
	#[error("insufficient timeout weight: signed {signed}, required {threshold}")]
	InsufficientWeight {
		/// Weight represented by the certificate.
		signed: u64,
		/// Weight required for a strict supermajority.
		threshold: u64,
	},
}

/// Failure while signing a local timeout vote.
#[derive(Debug, thiserror::Error)]
pub enum TimeoutSigningError {
	/// The keystore failed to perform the signing operation.
	#[error("failed to sign timeout vote: {0}")]
	Keystore(String),
	/// The selected authority key was not available locally.
	#[error("GRANDPA authority key is not present in the keystore: {0}")]
	MissingKey(AuthorityId),
	/// The keystore returned bytes that were not a GRANDPA signature.
	#[error("keystore returned a malformed GRANDPA signature")]
	MalformedSignature,
}

/// Compute a canonical commitment to the semantic GRANDPA voter set.
///
/// Authorities are sorted, duplicate entries are combined, and zero weights are ignored in the
/// same way as [`VoterSet::new`]. Consequently, equivalent authority distributions have the same
/// commitment regardless of their input ordering.
pub fn authority_set_commitment(
	authorities: &AuthorityList,
) -> Result<AuthoritySetHash, TimeoutValidationError> {
	let voters = voter_set(authorities)?;
	let canonical = voters
		.iter()
		.map(|(authority, info)| (authority.clone(), info.weight().get()))
		.collect::<Vec<_>>();
	Ok(blake2_256(&(AUTHORITY_SET_DOMAIN, canonical).encode()))
}

/// Verify that a statement exactly describes `expected` under `authorities`.
pub fn verify_timeout_statement<Hash, Number>(
	statement: &TimeoutStatement<Hash, Number>,
	expected: &TimeoutContext<Hash, Number>,
	authorities: &AuthorityList,
) -> Result<(), TimeoutValidationError>
where
	Hash: PartialEq,
	Number: PartialEq,
{
	if statement.domain != TIMEOUT_DOMAIN {
		return Err(TimeoutValidationError::InvalidDomain);
	}
	if statement.genesis_hash != expected.genesis_hash
		|| statement.set_id != expected.set_id
		|| statement.parent_hash != expected.parent_hash
		|| statement.parent_number != expected.parent_number
		|| statement.timed_out_view != expected.timed_out_view
	{
		return Err(TimeoutValidationError::ContextMismatch);
	}
	if statement.certified_view().is_none() {
		return Err(TimeoutValidationError::ViewOverflow);
	}
	if statement.authority_set_hash != authority_set_commitment(authorities)? {
		return Err(TimeoutValidationError::AuthoritySetMismatch);
	}
	Ok(())
}

/// Sign a timeout statement using one GRANDPA key from the local keystore.
pub(crate) fn sign_timeout_vote<Hash, Number>(
	statement: TimeoutStatement<Hash, Number>,
	authority: &AuthorityId,
	keystore: &KeystorePtr,
) -> Result<SignedTimeoutVote<Hash, Number>, TimeoutSigningError>
where
	Hash: Encode,
	Number: Encode,
{
	let encoded = keystore
		.sign_with(
			KEY_TYPE,
			<AuthorityId as AppCrypto>::CRYPTO_ID,
			authority.as_slice(),
			&statement.signing_payload(),
		)
		.map_err(|error| TimeoutSigningError::Keystore(error.to_string()))?
		.ok_or_else(|| TimeoutSigningError::MissingKey(authority.clone()))?;
	let signature = AuthoritySignature::decode_all(&mut &encoded[..])
		.map_err(|_| TimeoutSigningError::MalformedSignature)?;

	Ok(SignedTimeoutVote {
		statement,
		signed: SignedTimeout { authority: authority.clone(), signature },
	})
}

/// Verify one timeout vote and return its authority weight.
pub fn verify_timeout_vote<Hash, Number>(
	vote: &SignedTimeoutVote<Hash, Number>,
	expected: &TimeoutContext<Hash, Number>,
	authorities: &AuthorityList,
) -> Result<u64, TimeoutValidationError>
where
	Hash: Encode + PartialEq,
	Number: Encode + PartialEq,
{
	verify_timeout_statement(&vote.statement, expected, authorities)?;
	let voters = voter_set(authorities)?;
	verify_signed_timeout(&vote.statement, &vote.signed, &voters)
}

/// Assemble a canonical certificate from individually signed votes and verify its threshold.
pub fn assemble_timeout_certificate<Hash, Number, Votes>(
	statement: TimeoutStatement<Hash, Number>,
	votes: Votes,
	expected: &TimeoutContext<Hash, Number>,
	authorities: &AuthorityList,
) -> Result<TimeoutCertificate<Hash, Number>, TimeoutValidationError>
where
	Hash: Clone + Encode + PartialEq,
	Number: Clone + Encode + PartialEq,
	Votes: IntoIterator<Item = SignedTimeoutVote<Hash, Number>>,
{
	let mut signatures = Vec::new();
	for vote in votes {
		if vote.statement != statement {
			return Err(TimeoutValidationError::VoteStatementMismatch);
		}
		signatures.push(vote.signed);
	}
	signatures.sort_unstable_by(|left, right| left.authority.cmp(&right.authority));
	let certificate = TimeoutCertificate { statement, signatures };
	verify_timeout_certificate(&certificate, expected, authorities)?;
	Ok(certificate)
}

/// Verify a timeout certificate, including signer uniqueness, ordering, signatures, and weight.
pub fn verify_timeout_certificate<Hash, Number>(
	certificate: &TimeoutCertificate<Hash, Number>,
	expected: &TimeoutContext<Hash, Number>,
	authorities: &AuthorityList,
) -> Result<CertificateWeight, TimeoutValidationError>
where
	Hash: Encode + PartialEq,
	Number: Encode + PartialEq,
{
	verify_timeout_statement(&certificate.statement, expected, authorities)?;
	let voters = voter_set(authorities)?;
	let authority_count = voters.len().get();
	if certificate.signatures.len() > authority_count {
		return Err(TimeoutValidationError::TooManySignatures {
			signatures: certificate.signatures.len(),
			authorities: authority_count,
		});
	}

	for pair in certificate.signatures.windows(2) {
		if pair[0].authority == pair[1].authority {
			return Err(TimeoutValidationError::DuplicateSigner(pair[0].authority.clone()));
		}
		if pair[0].authority > pair[1].authority {
			return Err(TimeoutValidationError::SignaturesNotSorted);
		}
	}

	let mut signed = 0u64;
	for signature in &certificate.signatures {
		let weight = verify_signed_timeout(&certificate.statement, signature, &voters)?;
		signed = signed
			.checked_add(weight)
			.expect("unique voters cannot exceed the voter set's valid total weight; qed");
	}
	let threshold = voters.threshold().get();
	if signed < threshold {
		return Err(TimeoutValidationError::InsufficientWeight { signed, threshold });
	}

	Ok(CertificateWeight { signed, threshold, total: voters.total_weight().get() })
}

fn voter_set(authorities: &AuthorityList) -> Result<VoterSet<AuthorityId>, TimeoutValidationError> {
	VoterSet::new(authorities.iter().cloned()).ok_or(TimeoutValidationError::InvalidAuthoritySet)
}

fn verify_signed_timeout<Hash: Encode, Number: Encode>(
	statement: &TimeoutStatement<Hash, Number>,
	signed: &SignedTimeout,
	voters: &VoterSet<AuthorityId>,
) -> Result<u64, TimeoutValidationError> {
	let voter = voters
		.get(&signed.authority)
		.ok_or_else(|| TimeoutValidationError::UnknownAuthority(signed.authority.clone()))?;
	if !AuthorityPair::verify(&signed.signature, &statement.signing_payload(), &signed.authority) {
		return Err(TimeoutValidationError::BadSignature(signed.authority.clone()));
	}
	Ok(voter.weight().get())
}

#[cfg(test)]
mod tests {
	use super::*;
	use sp_core::H256;
	use sp_keystore::{testing::MemoryKeystore, Keystore};

	type TestStatement = TimeoutStatement<H256, u64>;

	fn pairs(count: u8) -> Vec<AuthorityPair> {
		(1..=count).map(|seed| AuthorityPair::from_seed(&[seed; 32])).collect()
	}

	fn authorities(pairs: &[AuthorityPair]) -> AuthorityList {
		pairs.iter().map(|pair| (pair.public(), 1)).collect()
	}

	fn context(view: View) -> TimeoutContext<H256, u64> {
		TimeoutContext {
			genesis_hash: H256::repeat_byte(1),
			set_id: 7,
			parent_hash: H256::repeat_byte(2),
			parent_number: 42,
			timed_out_view: view,
		}
	}

	fn statement(
		context: &TimeoutContext<H256, u64>,
		authorities: &AuthorityList,
	) -> TestStatement {
		TimeoutStatement::new(context.clone(), authorities).unwrap()
	}

	fn vote(statement: &TestStatement, pair: &AuthorityPair) -> SignedTimeoutVote<H256, u64> {
		SignedTimeoutVote {
			statement: statement.clone(),
			signed: SignedTimeout {
				authority: pair.public(),
				signature: pair.sign(&statement.signing_payload()),
			},
		}
	}

	fn certificate(
		statement: &TestStatement,
		pairs: &[AuthorityPair],
	) -> TimeoutCertificate<H256, u64> {
		let mut signatures =
			pairs.iter().map(|pair| vote(statement, pair).signed).collect::<Vec<_>>();
		signatures.sort_unstable_by(|left, right| left.authority.cmp(&right.authority));
		TimeoutCertificate { statement: statement.clone(), signatures }
	}

	#[test]
	fn threshold_is_strictly_greater_than_two_thirds() {
		let pairs = pairs(4);
		let authorities = authorities(&pairs);
		let context = context(9);
		let statement = statement(&context, &authorities);

		let two = certificate(&statement, &pairs[..2]);
		assert_eq!(
			verify_timeout_certificate(&two, &context, &authorities),
			Err(TimeoutValidationError::InsufficientWeight { signed: 2, threshold: 3 })
		);

		let three = certificate(&statement, &pairs[..3]);
		assert_eq!(
			verify_timeout_certificate(&three, &context, &authorities),
			Ok(CertificateWeight { signed: 3, threshold: 3, total: 4 })
		);
	}

	#[test]
	fn two_and_three_equal_authorities_both_require_every_signature() {
		for count in [2u8, 3u8] {
			let pairs = pairs(count);
			let authorities = authorities(&pairs);
			let context = context(9);
			let statement = statement(&context, &authorities);
			let one_short = certificate(&statement, &pairs[..pairs.len() - 1]);
			assert!(matches!(
				verify_timeout_certificate(&one_short, &context, &authorities),
				Err(TimeoutValidationError::InsufficientWeight { .. }),
			));
			let all = certificate(&statement, &pairs);
			assert_eq!(
				verify_timeout_certificate(&all, &context, &authorities).unwrap().signed,
				count as u64,
			);
		}
	}

	#[test]
	fn threshold_uses_grandpa_authority_weights() {
		let pairs = pairs(3);
		let authorities =
			vec![(pairs[0].public(), 2), (pairs[1].public(), 1), (pairs[2].public(), 1)];
		let context = context(9);
		let statement = statement(&context, &authorities);

		let one = certificate(&statement, &pairs[..1]);
		assert_eq!(
			verify_timeout_certificate(&one, &context, &authorities),
			Err(TimeoutValidationError::InsufficientWeight { signed: 2, threshold: 3 })
		);

		let two = certificate(&statement, &pairs[..2]);
		assert_eq!(
			verify_timeout_certificate(&two, &context, &authorities),
			Ok(CertificateWeight { signed: 3, threshold: 3, total: 4 })
		);
	}

	#[test]
	fn duplicate_signer_is_rejected() {
		let pairs = pairs(4);
		let authorities = authorities(&pairs);
		let context = context(9);
		let statement = statement(&context, &authorities);
		let mut certificate = certificate(&statement, &pairs[..3]);
		certificate.signatures.push(vote(&statement, &pairs[0]).signed);
		certificate
			.signatures
			.sort_unstable_by(|left, right| left.authority.cmp(&right.authority));

		assert_eq!(
			verify_timeout_certificate(&certificate, &context, &authorities),
			Err(TimeoutValidationError::DuplicateSigner(pairs[0].public()))
		);
	}

	#[test]
	fn signature_count_is_bounded_by_the_authority_set() {
		let pairs = pairs(1);
		let authorities = authorities(&pairs);
		let context = context(9);
		let statement = statement(&context, &authorities);
		let mut certificate = certificate(&statement, &pairs);
		certificate.signatures.push(vote(&statement, &pairs[0]).signed);

		assert_eq!(
			verify_timeout_certificate(&certificate, &context, &authorities),
			Err(TimeoutValidationError::TooManySignatures { signatures: 2, authorities: 1 }),
		);
	}

	#[test]
	fn non_canonical_signature_order_is_rejected() {
		let pairs = pairs(4);
		let authorities = authorities(&pairs);
		let context = context(9);
		let statement = statement(&context, &authorities);
		let mut certificate = certificate(&statement, &pairs[..3]);
		certificate.signatures.reverse();

		assert_eq!(
			verify_timeout_certificate(&certificate, &context, &authorities),
			Err(TimeoutValidationError::SignaturesNotSorted)
		);
	}

	#[test]
	fn bad_signature_is_rejected() {
		let pairs = pairs(4);
		let authorities = authorities(&pairs);
		let context = context(9);
		let statement = statement(&context, &authorities);
		let mut certificate = certificate(&statement, &pairs[..3]);
		let alice = pairs[0].public();
		let bad_signature = pairs[3].sign(&statement.signing_payload());
		certificate
			.signatures
			.iter_mut()
			.find(|signed| signed.authority == alice)
			.unwrap()
			.signature = bad_signature;

		assert_eq!(
			verify_timeout_certificate(&certificate, &context, &authorities),
			Err(TimeoutValidationError::BadSignature(alice))
		);
	}

	#[test]
	fn wrong_statement_context_is_rejected() {
		let pairs = pairs(4);
		let authorities = authorities(&pairs);
		let signed_context = context(9);
		let expected_context = context(10);
		let statement = statement(&signed_context, &authorities);
		let certificate = certificate(&statement, &pairs[..3]);

		assert_eq!(
			verify_timeout_certificate(&certificate, &expected_context, &authorities),
			Err(TimeoutValidationError::ContextMismatch)
		);
	}

	#[test]
	fn authority_set_commitment_is_canonical() {
		let pairs = pairs(2);
		let first = vec![(pairs[0].public(), 1), (pairs[1].public(), 3), (pairs[0].public(), 2)];
		let second = vec![(pairs[1].public(), 3), (pairs[0].public(), 3)];
		assert_eq!(authority_set_commitment(&first), authority_set_commitment(&second));
	}

	#[test]
	fn maximum_view_cannot_be_certified() {
		let pairs = pairs(1);
		let authorities = authorities(&pairs);
		let context = context(View::MAX);
		assert_eq!(
			TimeoutStatement::new(context, &authorities),
			Err(TimeoutValidationError::ViewOverflow)
		);
	}

	#[test]
	fn keystore_signature_round_trip() {
		let keystore = MemoryKeystore::new();
		let public = keystore
			.ed25519_generate_new(KEY_TYPE, Some("//Alice"))
			.expect("test key can be generated");
		let authority: AuthorityId = public.into();
		let authorities = vec![(authority.clone(), 1)];
		let context = context(9);
		let statement = statement(&context, &authorities);
		let keystore: KeystorePtr = keystore.into();

		let vote = sign_timeout_vote(statement, &authority, &keystore).unwrap();
		assert_eq!(verify_timeout_vote(&vote, &context, &authorities), Ok(1));
	}
}
