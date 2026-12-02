use {
    agave_votor_messages::wire::VotePayloadToSign,
    solana_bls_signatures::PreparedHashedMessage,
    solana_clock::Slot,
    std::{collections::HashMap, sync::Arc},
};

// Each entry holds a ~20 KB pairing table; past the cap inserts are skipped and the hash is recomputed.
const MAX_ENTRIES: usize = 128;

#[derive(Default)]
pub(crate) struct PayloadHashCache {
    messages: HashMap<VotePayloadToSign, Arc<PreparedHashedMessage>>,
}

impl PayloadHashCache {
    pub(crate) fn get(&self, payload: &VotePayloadToSign) -> Option<Arc<PreparedHashedMessage>> {
        self.messages.get(payload).cloned()
    }

    pub(crate) fn insert(
        &mut self,
        payload: VotePayloadToSign,
        message: Arc<PreparedHashedMessage>,
    ) {
        if self.messages.len() < MAX_ENTRIES {
            self.messages.insert(payload, message);
        }
    }

    pub(crate) fn prune(&mut self, root: Slot) {
        self.messages.retain(|payload, _| payload.slot() >= root);
    }
}

#[cfg(test)]
mod tests {
    use {super::*, agave_votor_messages::vote::Vote};

    fn payload_at(slot: Slot) -> VotePayloadToSign {
        VotePayloadToSign::new_from_vote(Vote::new_skip_vote(slot), 1)
    }

    fn message() -> Arc<PreparedHashedMessage> {
        Arc::new(PreparedHashedMessage::new(b"message"))
    }

    #[test]
    fn test_get_hits_after_insert_and_misses_otherwise() {
        let mut cache = PayloadHashCache::default();
        assert!(cache.get(&payload_at(5)).is_none());
        cache.insert(payload_at(5), message());
        assert!(cache.get(&payload_at(5)).is_some());
        assert!(cache.get(&payload_at(6)).is_none());
    }

    #[test]
    fn test_insert_is_noop_at_cap() {
        let mut cache = PayloadHashCache::default();
        let shared = message();
        let cap = MAX_ENTRIES as Slot;
        for slot in 0..cap {
            cache.insert(payload_at(slot), shared.clone());
        }
        cache.insert(payload_at(cap), shared);
        assert!(cache.get(&payload_at(cap)).is_none());
        assert!(cache.get(&payload_at(0)).is_some());
    }

    #[test]
    fn test_prune_drops_slots_below_root() {
        let mut cache = PayloadHashCache::default();
        let shared = message();
        for slot in [4, 5, 6] {
            cache.insert(payload_at(slot), shared.clone());
        }
        cache.prune(5);
        assert!(cache.get(&payload_at(4)).is_none());
        assert!(cache.get(&payload_at(5)).is_some());
        assert!(cache.get(&payload_at(6)).is_some());
    }
}
