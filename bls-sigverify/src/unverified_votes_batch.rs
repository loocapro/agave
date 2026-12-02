#[cfg(feature = "dev-context-only-utils")]
use qualifier_attr::qualifiers;
#[cfg(debug_assertions)]
use std::collections::HashSet;
use {
    crate::{
        bls_sigverifier::BAN_TIMEOUT, payload_hash_cache::PayloadHashCache,
        sig_verified_messages::VoteAggregate, stats::VoteVerificationStats,
        verified_batch::VerifiedBatch,
    },
    agave_votor_messages::{
        consensus_message::VoteMessage, stake::NonZeroStake,
        unverified_vote_message::UnverifiedVoteMessage, vote::Vote, wire::VotePayloadToSign,
    },
    agave_votor_transport::endpoint::BanSender,
    log::info,
    rayon::{
        ThreadPool, current_thread_index,
        iter::{
            Either, IndexedParallelIterator, IntoParallelIterator, IntoParallelRefIterator,
            ParallelIterator,
        },
    },
    solana_bls_signatures::{
        BlsError, PreparedHashedMessage, PubkeyProjective, SignatureProjective, VerifySignature,
        pubkey::{PopVerified, PubkeyAffine},
        signature::SignatureAffine,
    },
    solana_measure::{measure::Measure, measure_us},
    solana_pubkey::Pubkey,
    std::sync::Arc,
};

pub(crate) type FreshMessage = (VotePayloadToSign, Arc<PreparedHashedMessage>);

/// A batch of votes to verify.
///
/// Length of `batch` should be same length of `sender_vote_account_pubkeys`.
pub(crate) struct UnverifiedBatch {
    vote_payload_to_sign: VotePayloadToSign,
    batch: Vec<UnverifiedVotePayload>,
    sender_vote_account_pubkeys: Vec<Pubkey>,
    prepared_message: Option<Arc<PreparedHashedMessage>>,
}

impl UnverifiedBatch {
    pub(crate) fn new(
        vote_payload_to_sign: VotePayloadToSign,
        payload: UnverifiedVotePayload,
        sender_vote_account_pubkey: Pubkey,
    ) -> Self {
        Self {
            vote_payload_to_sign,
            batch: vec![payload],
            sender_vote_account_pubkeys: vec![sender_vote_account_pubkey],
            prepared_message: None,
        }
    }

    pub(crate) fn attach_cached_message(&mut self, cache: &PayloadHashCache) {
        self.prepared_message = cache.get(&self.vote_payload_to_sign);
    }

    pub(crate) fn len(&self) -> usize {
        self.batch.len()
    }

    pub(crate) fn push(
        &mut self,
        payload: UnverifiedVotePayload,
        sender_vote_account_pubkey: Pubkey,
    ) {
        self.batch.push(payload);
        self.sender_vote_account_pubkeys
            .push(sender_vote_account_pubkey);
    }

    pub(crate) fn verify(
        &mut self,
        max_validators: usize,
        ban_sender: &BanSender,
        thread_pool: &ThreadPool,
    ) -> (
        Option<VerifiedBatch>,
        Option<FreshMessage>,
        VoteVerificationStats,
    ) {
        let mut stats = VoteVerificationStats::default();

        // no need to do optimistic verification when batch size == 1.
        if let [unverified_vote] = self.batch.as_slice() {
            let ((verification_result, sender_identity_pubkey), time_us) = measure_us!({
                let serialized_vote = wincode::serialize(&self.vote_payload_to_sign).unwrap();
                let message = (self.prepared_message.as_deref())
                    .map_or_else(|| Either::Left(serialized_vote.as_slice()), Either::Right);
                let sender_identity_pubkey = unverified_vote.sender_identity_pubkey;
                (
                    unverified_vote.verify(max_validators, message),
                    sender_identity_pubkey,
                )
            });
            stats.fn_verify_individual_votes_stats.add_sample(time_us);
            return match verification_result {
                Ok(vote_aggregate) => {
                    stats.num_individual_verified += 1;
                    let pubkeys = std::mem::take(&mut self.sender_vote_account_pubkeys);
                    (
                        Some(VerifiedBatch::new(
                            Vote::from(self.vote_payload_to_sign),
                            vec![vote_aggregate],
                            pubkeys,
                        )),
                        None,
                        stats,
                    )
                }
                Err(error) => {
                    ban_invalid_vote_sender(ban_sender, &mut stats, sender_identity_pubkey, error);
                    (None, None, stats)
                }
            };
        }

        // Try optimistic verification - fast to verify, but cannot identify invalid votes
        let was_cached = self.prepared_message.is_some();
        let (prepared_message, res) = verify_votes_optimistic(
            &self.vote_payload_to_sign,
            self.prepared_message.take(),
            &self.batch,
            &mut stats,
            thread_pool,
        );

        let sender_vote_account_pubkeys = std::mem::take(&mut self.sender_vote_account_pubkeys);
        match res {
            Some(signature) => {
                stats.optimistic_verification_succeeded += 1;
                stats.optimistic_batch.add_sample(self.batch.len() as u64);
                let vote_aggregate = VoteAggregate::new_from_verified_votes(
                    max_validators,
                    self.vote_payload_to_sign,
                    self.batch.iter().map(|v| (v.rank, v.stake)),
                    signature,
                );
                // Only payloads with a valid signature are cached, so invalid votes cannot fill the cache.
                let fresh_message =
                    (!was_cached).then_some((self.vote_payload_to_sign, prepared_message));
                (
                    Some(VerifiedBatch::new(
                        Vote::from(self.vote_payload_to_sign),
                        vec![vote_aggregate],
                        sender_vote_account_pubkeys,
                    )),
                    fresh_message,
                    stats,
                )
            }
            None => {
                // Fallback to individual verification
                stats.optimistic_verification_failed += 1;
                let ((verified_batch, invalid_remote_pubkeys), time_us) =
                    measure_us!(verify_individual_votes(
                        Vote::from(self.vote_payload_to_sign),
                        max_validators,
                        &self.batch,
                        sender_vote_account_pubkeys,
                        &prepared_message,
                        thread_pool
                    ));
                if let Some(b) = &verified_batch {
                    stats.num_individual_verified += b.len();
                }
                for (sender_identity_pubkey, error) in invalid_remote_pubkeys {
                    ban_invalid_vote_sender(ban_sender, &mut stats, sender_identity_pubkey, error);
                }
                stats.fn_verify_individual_votes_stats.add_sample(time_us);
                let fresh_message = (!was_cached && verified_batch.is_some())
                    .then_some((self.vote_payload_to_sign, prepared_message));
                (verified_batch, fresh_message, stats)
            }
        }
    }
}

fn ban_invalid_vote_sender(
    ban_sender: &BanSender,
    stats: &mut VoteVerificationStats,
    sender_identity_pubkey: Pubkey,
    error: BlsError,
) {
    stats.banning_validator += 1;
    ban_sender.ban(sender_identity_pubkey, BAN_TIMEOUT);
    info!(
        "bls_vote_sigverify: banned sender={sender_identity_pubkey} due to failed verification \
         {error:?}"
    );
}

#[cfg_attr(feature = "dev-context-only-utils", qualifiers(pub))]
/// Attempts aggregate BLS verification across the full vote set.
///
/// This fast path aggregates all vote signatures and the public keys for each
/// distinct vote payload, minimizing the number of pairing operations needed
/// for verification. When aggregation or aggregate verification fails, the
/// caller falls back to individual vote verification so invalid votes can be
/// identified precisely.
///
/// Returns the optimistic verification outcome together with the distinct vote
/// messages and their prepared payloads, which can be reused by the fallback
/// path.
fn verify_votes_optimistic(
    vote_payload_to_sign: &VotePayloadToSign,
    cached_message: Option<Arc<PreparedHashedMessage>>,
    unverified_votes: &[UnverifiedVotePayload],
    stats: &mut VoteVerificationStats,
    thread_pool: &ThreadPool,
) -> (Arc<PreparedHashedMessage>, Option<SignatureProjective>) {
    #[cfg(debug_assertions)]
    {
        let deduped = unverified_votes
            .iter()
            .map(|v| &v.vote_message)
            .collect::<HashSet<_>>();
        assert_eq!(deduped.len(), unverified_votes.len());
    }

    let mut measure = Measure::start("verify_votes_optimistic");

    // For BLS verification, minimizing the expensive pairing operation is key.
    // Each BLS signature verification requires two pairings.
    //
    // However, the BLS verification formula allows us to:
    // 1. Aggregate all signatures into a single signature.
    // 2. Aggregate public keys for each unique message.
    //
    // By verifying the aggregated signature against the aggregated public keys,
    // the number of pairings required is reduced to (1 + number of distinct messages).
    let (signature_result, (pubkey_result, prepared_message)) = thread_pool.join(
        || aggregate_signatures(unverified_votes),
        || {
            thread_pool.join(
                || aggregate_pubkeys_by_payload(unverified_votes),
                || {
                    cached_message.unwrap_or_else(|| {
                        Arc::new(PreparedHashedMessage::from_hashed_message(
                            &vote_payload_to_sign.to_hashed_msg(),
                        ))
                    })
                },
            )
        },
    );

    let Ok(aggregate_signature) = signature_result else {
        return (prepared_message, None);
    };

    let Ok(aggregate_pubkey) = pubkey_result else {
        return (prepared_message, None);
    };

    let verified =
        aggregate_pubkey.verify_signature_prepared(&aggregate_signature, &prepared_message);

    measure.stop();
    stats
        .fn_verify_votes_optimistic_stats
        .add_sample(measure.as_us());
    (
        prepared_message,
        verified.is_ok().then_some(aggregate_signature),
    )
}

#[cfg_attr(feature = "dev-context-only-utils", qualifiers(pub))]
fn aggregate_signatures(votes: &[UnverifiedVotePayload]) -> Result<SignatureProjective, BlsError> {
    debug_assert!(current_thread_index().is_some());
    let signatures = votes.par_iter().map(|v| &v.vote_message.signature);
    // TODO(sam): Currently, `par_aggregate` performs full validation
    // (on-curve + subgroup check) for every signature. Since the subgroup
    // check is expensive, we can use an `unchecked` deserialization here
    // (performing only the cheap on-curve check) and rely on a single subgroup
    // check on the final aggregated signature. This should save more than 80%
    // of the time for signature aggregation.
    SignatureProjective::par_aggregate(signatures)
}

#[cfg_attr(feature = "dev-context-only-utils", qualifiers(pub))]
fn aggregate_pubkeys_by_payload(
    votes: &[UnverifiedVotePayload],
) -> Result<PopVerified<PubkeyProjective>, BlsError> {
    debug_assert!(current_thread_index().is_some());
    // converting aggregate pubkey to `PopVerified` is safe here
    // since the pubkeys are all PoP verified in the vote account
    PubkeyProjective::par_aggregate(votes.into_par_iter().map(|v| &v.sender_bls_pubkey))
        .map(|agg| unsafe { PopVerified::new_unchecked(*agg) })
}

/// Verifies votes individually on a thread pool.
///
/// Returns:
/// - `Vec<VotePayload>`: votes that passed verification.
/// - `Vec<Pubkey>`: senders' identity pubkeys for votes that failed verification.
#[cfg_attr(feature = "dev-context-only-utils", qualifiers(pub))]
fn verify_individual_votes(
    vote: Vote,
    max_validators: usize,
    unverified_votes: &[UnverifiedVotePayload],
    sender_vote_account_pubkeys: Vec<Pubkey>,
    prepared_msg: &PreparedHashedMessage,
    thread_pool: &ThreadPool,
) -> (Option<VerifiedBatch>, Vec<(Pubkey, BlsError)>) {
    let (aggregates, sender_vote_account_pubkeys, failed) = thread_pool.install(|| {
        unverified_votes
            .into_par_iter()
            .zip(sender_vote_account_pubkeys)
            .fold(
                || (vec![], vec![], vec![]),
                |(mut verified, mut sender_vote_account_pubkeys, mut failed),
                 (unverified_vote, sender_vote_account_pubkey)| {
                    let sender_identity_pubkey = unverified_vote.sender_identity_pubkey;
                    match unverified_vote.verify(max_validators, Either::Right(prepared_msg)) {
                        Ok(aggregate) => {
                            verified.push(aggregate);
                            sender_vote_account_pubkeys.push(sender_vote_account_pubkey);
                        }
                        Err(e) => failed.push((sender_identity_pubkey, e)),
                    }
                    (verified, sender_vote_account_pubkeys, failed)
                },
            )
            .reduce(
                || (vec![], vec![], vec![]),
                |mut left, mut right| {
                    left.0.append(&mut right.0);
                    left.1.append(&mut right.1);
                    left.2.append(&mut right.2);
                    left
                },
            )
    });
    (
        (!aggregates.is_empty())
            .then(|| VerifiedBatch::new(vote, aggregates, sender_vote_account_pubkeys)),
        failed,
    )
}

/// [`VoteMessage`] along with other information needed to sig verify it.
#[cfg_attr(feature = "dev-context-only-utils", qualifiers(pub))]
#[derive(Clone, Debug)]
pub(super) struct UnverifiedVotePayload {
    pub vote_message: UnverifiedVoteMessage,
    pub sender_bls_pubkey: PopVerified<PubkeyAffine>,
    pub sender_identity_pubkey: Pubkey,
    pub rank: u16,
    pub stake: NonZeroStake,
}

impl UnverifiedVotePayload {
    fn verify(
        &self,
        max_validators: usize,
        msg: Either<&[u8], &PreparedHashedMessage>,
    ) -> Result<VoteAggregate, BlsError> {
        let signature = SignatureAffine::try_from(self.vote_message.signature)?;
        match msg {
            Either::Left(bytes) => self.sender_bls_pubkey.verify_signature(&signature, bytes),
            Either::Right(prepared) => self
                .sender_bls_pubkey
                .verify_signature_prepared(&signature, prepared),
        }?;
        let vote_msg = VoteMessage {
            vote: self.vote_message.vote,
            signature,
            rank: self.rank,
            stake: self.stake,
        };
        Ok(VoteAggregate::new_from_verified_vote(
            max_validators,
            vote_msg,
        ))
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*, agave_votor_messages::wire::get_vote_payload_to_sign,
        agave_votor_transport::endpoint::stub_ban_channel_for_tests, rayon::ThreadPoolBuilder,
        solana_bls_signatures::Keypair as BlsKeypair, solana_keypair::Keypair,
        solana_signer::Signer,
    };

    const SHRED_VERSION: u16 = 7;
    const MAX_VALIDATORS: usize = 8;

    fn payload_of(vote: Vote) -> VotePayloadToSign {
        VotePayloadToSign::new_from_vote(vote, SHRED_VERSION)
    }

    fn verify_with_cache(
        vote: Vote,
        signed_messages: &[&[u8]],
        cache: &mut PayloadHashCache,
    ) -> Option<VerifiedBatch> {
        let mut payloads = signed_messages.iter().enumerate().map(|(rank, message)| {
            let keypair = BlsKeypair::new();
            let payload = UnverifiedVotePayload {
                vote_message: UnverifiedVoteMessage {
                    vote,
                    signature: keypair.sign(message).into(),
                    shred_version: SHRED_VERSION,
                },
                sender_bls_pubkey: keypair.public,
                sender_identity_pubkey: Keypair::new().pubkey(),
                rank: rank as u16,
                stake: NonZeroStake::new(1).unwrap(),
            };
            (payload, Pubkey::new_unique())
        });
        let (first, first_pubkey) = payloads.next().unwrap();
        let mut batch = UnverifiedBatch::new(payload_of(vote), first, first_pubkey);
        payloads.for_each(|(payload, pubkey)| batch.push(payload, pubkey));

        let (ban_sender, _receiver) = stub_ban_channel_for_tests(8);
        let thread_pool = ThreadPoolBuilder::new().num_threads(2).build().unwrap();
        batch.attach_cached_message(cache);
        let (verified, fresh_message, _stats) =
            batch.verify(MAX_VALIDATORS, &ban_sender, &thread_pool);
        if let Some((payload, message)) = fresh_message {
            cache.insert(payload, message);
        }
        verified
    }

    #[test]
    fn test_verified_batch_populates_cache_and_second_verify_reuses_it() {
        let vote = Vote::new_unique_notar(10);
        let signed = get_vote_payload_to_sign(vote, SHRED_VERSION);
        let mut cache = PayloadHashCache::default();

        assert!(verify_with_cache(vote, &[&signed, &signed], &mut cache).is_some());
        let cached = cache.get(&payload_of(vote)).unwrap();

        assert!(verify_with_cache(vote, &[&signed, &signed], &mut cache).is_some());
        assert!(Arc::ptr_eq(&cached, &cache.get(&payload_of(vote)).unwrap()));
    }

    #[test]
    fn test_fallback_with_a_valid_vote_is_cached() {
        let vote = Vote::new_unique_notar(10);
        let signed = get_vote_payload_to_sign(vote, SHRED_VERSION);
        let mut cache = PayloadHashCache::default();

        let verified = verify_with_cache(vote, &[&signed, b"wrong message"], &mut cache);
        assert_eq!(verified.unwrap().len(), 1);
        assert!(cache.get(&payload_of(vote)).is_some());
    }

    #[test]
    fn test_batch_without_valid_votes_is_not_cached() {
        let vote = Vote::new_unique_notar(10);
        let mut cache = PayloadHashCache::default();

        let wrong: [&[u8]; 2] = [b"wrong message", b"other wrong message"];
        assert!(verify_with_cache(vote, &wrong, &mut cache).is_none());
        assert!(cache.get(&payload_of(vote)).is_none());
    }
}
