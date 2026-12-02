use {
    crate::{
        bls_sigverifier::SigVerifierChannels,
        errors::SigVerifyVoteError,
        payload_hash_cache::PayloadHashCache,
        stats::{VoteSenderStats, VoteVerificationStats},
        unverified_votes_batch::{FreshMessage, UnverifiedBatch, UnverifiedVotePayload},
        verified_batch::VerifiedBatch,
    },
    agave_votor_messages::wire::VotePayloadToSign,
    agave_votor_transport::endpoint::BanSender,
    rayon::ThreadPool,
    solana_ledger::leader_schedule_cache::LeaderScheduleCache,
    solana_pubkey::Pubkey,
    solana_runtime::{bank::Bank, epoch_stakes::BLSPubkeyToRankMap},
    std::sync::Arc,
};

pub(crate) struct Batch {
    batch_state: BatchState,
    rank_map: Arc<BLSPubkeyToRankMap>,
}

impl Batch {
    pub(crate) fn new(
        vote_payload_to_sign: VotePayloadToSign,
        payload: UnverifiedVotePayload,
        sender_vote_account_pubkey: Pubkey,
        rank_map: Arc<BLSPubkeyToRankMap>,
    ) -> Self {
        let unverified_batch =
            UnverifiedBatch::new(vote_payload_to_sign, payload, sender_vote_account_pubkey);
        let batch_state = BatchState::Unverified(unverified_batch);
        Self {
            batch_state,
            rank_map,
        }
    }

    pub(crate) fn rank_map(&self) -> &BLSPubkeyToRankMap {
        &self.rank_map
    }

    pub(crate) fn push(
        &mut self,
        payload: UnverifiedVotePayload,
        sender_vote_account_pubkey: Pubkey,
    ) {
        self.batch_state.push(payload, sender_vote_account_pubkey)
    }

    pub(super) fn attach_cached_message(&mut self, cache: &PayloadHashCache) {
        self.batch_state.attach_cached_message(cache);
    }

    pub(super) fn cache_fresh_message(&mut self, cache: &mut PayloadHashCache) {
        self.batch_state.cache_fresh_message(cache);
    }

    #[must_use]
    pub(super) fn verify(
        &mut self,
        ban_sender: &BanSender,
        thread_pool: &ThreadPool,
    ) -> (usize, VoteVerificationStats) {
        self.batch_state
            .verify(self.rank_map.len(), ban_sender, thread_pool)
    }

    pub(super) fn process(
        self,
        root_bank: &Bank,
        leader_schedule: &LeaderScheduleCache,
        my_pubkey: &Pubkey,
        channels: &SigVerifierChannels,
        sender_stats: &mut VoteSenderStats,
    ) -> Result<(), SigVerifyVoteError> {
        self.batch_state.process(
            root_bank,
            leader_schedule,
            my_pubkey,
            channels,
            sender_stats,
        )
    }
}

/// To avoid having to allocate memory for `VerifiedBatch`, this enum exists to reuse the memory
/// for the `UnverifiedBatch` when it is verified and a `VerifiedBatch` is produced.
enum BatchState {
    Unverified(UnverifiedBatch),
    Verified {
        batch: Option<VerifiedBatch>,
        fresh_message: Option<FreshMessage>,
    },
}

impl BatchState {
    fn attach_cached_message(&mut self, cache: &PayloadHashCache) {
        if let Self::Unverified(batch) = self {
            batch.attach_cached_message(cache);
        }
    }

    fn cache_fresh_message(&mut self, cache: &mut PayloadHashCache) {
        if let Self::Verified { fresh_message, .. } = self
            && let Some((payload, message)) = fresh_message.take()
        {
            cache.insert(payload, message);
        }
    }

    fn push(&mut self, payload: UnverifiedVotePayload, sender_vote_account_pubkey: Pubkey) {
        match self {
            Self::Unverified(b) => b.push(payload, sender_vote_account_pubkey),
            Self::Verified { .. } => unreachable!("Invalid state"),
        }
    }

    #[must_use]
    fn verify(
        &mut self,
        max_validators: usize,
        ban_sender: &BanSender,
        thread_pool: &ThreadPool,
    ) -> (usize, VoteVerificationStats) {
        match self {
            Self::Unverified(unverified_batch) => {
                let num_votes_to_sigverify = unverified_batch.len();
                let (batch, fresh_message, stats) =
                    unverified_batch.verify(max_validators, ban_sender, thread_pool);
                *self = Self::Verified {
                    batch,
                    fresh_message,
                };
                (num_votes_to_sigverify, stats)
            }
            Self::Verified { .. } => unreachable!("Invalid state"),
        }
    }

    fn process(
        self,
        root_bank: &Bank,
        leader_schedule: &LeaderScheduleCache,
        my_pubkey: &Pubkey,
        channels: &SigVerifierChannels,
        sender_stats: &mut VoteSenderStats,
    ) -> Result<(), SigVerifyVoteError> {
        match self {
            Self::Verified { batch, .. } => {
                if let Some(batch) = batch {
                    batch.process_and_send(
                        root_bank,
                        leader_schedule,
                        my_pubkey,
                        channels,
                        sender_stats,
                    )?;
                }
                Ok(())
            }
            Self::Unverified(_) => unreachable!("Invalid state"),
        }
    }
}
