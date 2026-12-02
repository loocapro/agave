use {
    crate::{
        chunks::AccountChunks,
        event::{ACCOUNT_UPDATE_STREAM, AccountHeader, AccountUpdate},
    },
    agave_event_system::{
        CreateStreamError, EventSystem, PublisherFactory, StreamConfig,
        event_metadata::monotonic_timestamp_ns,
        publisher::{PublishError, Publisher},
    },
    log::warn,
    solana_account::{AccountSharedData, ReadableAccount},
    solana_accounts_db::{
        accounts_update_notifier_interface::{AccountForGeyser, AccountsUpdateNotifierInterface},
        bank_id::BankId,
    },
    solana_clock::Slot,
    solana_metrics::datapoint_info,
    solana_pubkey::Pubkey,
    solana_transaction::sanitized::SanitizedTransaction,
    std::{
        cell::RefCell,
        sync::{
            OnceLock,
            atomic::{AtomicU64, Ordering},
        },
        thread,
    },
};

fn header_at_commit(
    slot: Slot,
    bank_id: BankId,
    pubkey: &Pubkey,
    account: &AccountSharedData,
    txn: &Option<&SanitizedTransaction>,
    write_version: u64,
) -> AccountHeader {
    AccountHeader {
        published_at_ns: monotonic_timestamp_ns(),
        slot,
        bank_id: bank_id.into(),
        write_version,
        pubkey: *pubkey,
        owner: *account.owner(),
        lamports: account.lamports(),
        executable: account.executable(),
        txn_signature: txn.map(|txn| *txn.signature()),
    }
}

const STREAM_CONFIG: StreamConfig = StreamConfig {
    // A 10 MiB account is ~2,700 chunks and must fit in one lane as a single batch.
    capacity: 4096,
    // One lane per committing thread: replay handlers, banking workers and reward pools.
    publisher_slots: 64,
    // Every subscriber gates every publisher, so allow a consumer and a debug tap only.
    subscriber_slots: 2,
};

static NEXT_NOTIFIER_ID: AtomicU64 = AtomicU64::new(0);

thread_local! {
    static LANE: RefCell<Lane> = const { RefCell::new(Lane::Unbound) };
}

/// Created before the ledger loads and attached once the event system exists,
/// so snapshot restore is never published.
#[derive(Debug)]
pub struct AccountUpdateStreamNotifier {
    id: u64,
    stream: OnceLock<PublisherFactory<AccountUpdate>>,
    drops: DropCounters,
}

impl Default for AccountUpdateStreamNotifier {
    fn default() -> Self {
        Self {
            id: NEXT_NOTIFIER_ID.fetch_add(1, Ordering::Relaxed),
            stream: OnceLock::new(),
            drops: DropCounters::default(),
        }
    }
}

impl AccountUpdateStreamNotifier {
    pub fn attach(&self, event_system: &EventSystem) -> Result<(), CreateStreamError> {
        let stream = event_system.create_stream(ACCOUNT_UPDATE_STREAM, STREAM_CONFIG)?;
        if self.stream.set(stream).is_err() {
            warn!("account update stream is already attached");
        }
        Ok(())
    }

    fn publish(&self, header: &AccountHeader, data: &[u8]) -> Result<(), DroppedUpdate> {
        self.with_lane(|publisher, chunks| publisher.publish_batch(chunks.split(header, data)))?
            .map_err(DroppedUpdate::from)
    }

    fn with_lane<R>(
        &self,
        use_lane: impl FnOnce(&mut Publisher<AccountUpdate>, &mut AccountChunks) -> R,
    ) -> Result<R, LaneUnavailable> {
        let stream = self.stream.get().ok_or(LaneUnavailable::Detached)?;
        LANE.with_borrow_mut(|lane| {
            if !lane.belongs_to(self.id) {
                *lane = Lane::bind(self.id, stream);
            }
            match lane {
                Lane::Bound {
                    publisher, chunks, ..
                } => Ok(use_lane(publisher, chunks)),
                Lane::Unbound | Lane::Exhausted { .. } => Err(LaneUnavailable::Exhausted),
            }
        })
    }
}

impl AccountsUpdateNotifierInterface for AccountUpdateStreamNotifier {
    fn account_notifications_enabled(&self) -> bool {
        match self.with_lane(|publisher, _| publisher.is_enabled()) {
            Ok(enabled) => enabled,
            Err(LaneUnavailable::Detached) => false,
            // Keep notifications flowing so the lost updates are counted, not silently skipped.
            Err(LaneUnavailable::Exhausted) => true,
        }
    }

    fn notify_bank_creation(&self, slot: Slot, _parent: Option<Slot>, _bank_id: BankId) {
        if self.stream.get().is_some() {
            self.drops.report(slot);
        }
    }

    fn snapshot_notifications_enabled(&self) -> bool {
        false
    }

    fn notify_account_update(
        &self,
        slot: Slot,
        bank_id: BankId,
        account: &AccountSharedData,
        txn: &Option<&SanitizedTransaction>,
        pubkey: &Pubkey,
        write_version: u64,
    ) {
        let header = header_at_commit(slot, bank_id, pubkey, account, txn, write_version);
        if let Err(dropped) = self.publish(&header, account.data()) {
            self.drops.count(dropped);
        }
    }

    fn notify_account_restore_from_snapshot(&self, _: Slot, _: u64, _: &AccountForGeyser<'_>) {}

    fn notify_end_of_restore_from_snapshot(&self) {}
}

enum Lane {
    Unbound,
    Bound {
        notifier_id: u64,
        publisher: Publisher<AccountUpdate>,
        chunks: AccountChunks,
    },
    Exhausted {
        notifier_id: u64,
    },
}

impl Lane {
    fn bind(notifier_id: u64, stream: &PublisherFactory<AccountUpdate>) -> Self {
        match stream.try_create_publisher() {
            Some(publisher) => Self::Bound {
                notifier_id,
                publisher,
                chunks: AccountChunks::default(),
            },
            None => {
                warn!(
                    "account update stream has no free lane for thread {:?}; its updates are \
                     dropped",
                    thread::current().name()
                );
                Self::Exhausted { notifier_id }
            }
        }
    }

    fn belongs_to(&self, id: u64) -> bool {
        match self {
            Self::Unbound => false,
            Self::Bound { notifier_id, .. } | Self::Exhausted { notifier_id } => *notifier_id == id,
        }
    }
}

enum LaneUnavailable {
    Detached,
    Exhausted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DroppedUpdate {
    RingFull,
    Oversized,
    NoLane,
    Detached,
}

impl From<PublishError> for DroppedUpdate {
    fn from(error: PublishError) -> Self {
        match error {
            PublishError::FailedToSend => Self::RingFull,
            PublishError::Serialization(_) => Self::Oversized,
        }
    }
}

impl From<LaneUnavailable> for DroppedUpdate {
    fn from(unavailable: LaneUnavailable) -> Self {
        match unavailable {
            LaneUnavailable::Detached => Self::Detached,
            LaneUnavailable::Exhausted => Self::NoLane,
        }
    }
}

#[derive(Debug, Default)]
struct DropCounters {
    ring_full: AtomicU64,
    oversized: AtomicU64,
    no_lane: AtomicU64,
    detached: AtomicU64,
}

impl DropCounters {
    fn count(&self, dropped: DroppedUpdate) {
        let counter = match dropped {
            DroppedUpdate::RingFull => &self.ring_full,
            DroppedUpdate::Oversized => &self.oversized,
            DroppedUpdate::NoLane => &self.no_lane,
            DroppedUpdate::Detached => &self.detached,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    fn report(&self, slot: Slot) {
        datapoint_info!(
            "account_update_stream",
            ("slot", slot, i64),
            ("ring_full", self.ring_full.swap(0, Ordering::Relaxed), i64),
            ("oversized", self.oversized.swap(0, Ordering::Relaxed), i64),
            ("no_lane", self.no_lane.swap(0, Ordering::Relaxed), i64),
            ("detached", self.detached.swap(0, Ordering::Relaxed), i64),
        );
    }
}

#[cfg(test)]
mod tests {
    use {super::*, solana_account::Account};

    fn notify(notifier: &AccountUpdateStreamNotifier, data: Vec<u8>) {
        let account = AccountSharedData::from(Account {
            lamports: 1,
            data,
            ..Account::default()
        });
        notifier.notify_account_update(
            7,
            BankId::new(1),
            &account,
            &None,
            &Pubkey::new_unique(),
            100,
        );
    }

    #[test]
    fn detached_notifier_asks_for_no_updates() {
        let notifier = AccountUpdateStreamNotifier::default();
        assert!(!notifier.account_notifications_enabled());
        assert!(!notifier.snapshot_notifications_enabled());
    }

    #[test]
    fn stub_event_system_keeps_the_stream_off() {
        let notifier = AccountUpdateStreamNotifier::default();
        notifier.attach(&EventSystem::stub()).unwrap();
        assert!(!notifier.account_notifications_enabled());
        notify(&notifier, vec![1; 10]);
        assert_eq!(notifier.drops.ring_full.load(Ordering::Relaxed), 0);
    }

    #[cfg(target_os = "linux")]
    mod linux {
        use {
            super::*,
            crate::{
                chunks::{CHUNK_CAPACITY, ChunkAssembler},
                reader::{AccountStreamReader, ChunkOutcome, ConnectError, IdlePolicy},
            },
            agave_event_system::{
                stream_policy::StreamPolicy,
                subscriber::{StreamExplorer, Subscriber, Typed},
            },
            std::time::{Duration, Instant},
            tempfile::TempDir,
        };

        struct Fixture {
            directory: TempDir,
            event_system: EventSystem,
            notifier: AccountUpdateStreamNotifier,
        }

        impl Fixture {
            fn enabled() -> Self {
                let directory = TempDir::new().unwrap();
                let event_system = EventSystem::new(directory.path().join("events")).unwrap();
                event_system.set_stream_policy("accounts.=on".parse::<StreamPolicy>().unwrap());
                let notifier = AccountUpdateStreamNotifier::default();
                notifier.attach(&event_system).unwrap();
                Self {
                    directory,
                    event_system,
                    notifier,
                }
            }

            fn events_dir(&self) -> std::path::PathBuf {
                self.directory.path().join("events")
            }

            fn set_policy(&self, policy: &str) {
                self.event_system
                    .set_stream_policy(policy.parse::<StreamPolicy>().unwrap());
            }

            fn read_published(&self, reader: &mut AccountStreamReader, data: &[u8]) -> Vec<u8> {
                let start = Instant::now();
                while start.elapsed() < Duration::from_secs(5) {
                    notify(&self.notifier, data.to_vec());
                    let window_start = Instant::now();
                    while window_start.elapsed() < Duration::from_millis(20) {
                        if let Some(ChunkOutcome::Account(account)) =
                            reader.poll().map(|received| received.outcome)
                        {
                            return account.data;
                        }
                    }
                }
                panic!("the reader received no account within 5 s");
            }

            fn subscribe(&self) -> Subscriber<Typed<AccountUpdate>> {
                StreamExplorer::new(self.directory.path().join("events"))
                    .available_streams()
                    .find(|stream| *stream.stream_name() == ACCOUNT_UPDATE_STREAM)
                    .unwrap()
                    .try_connect_typed::<AccountUpdate>()
                    .unwrap()
            }
        }

        fn receive_account(subscriber: &mut Subscriber<Typed<AccountUpdate>>) -> Vec<u8> {
            let mut assembler = ChunkAssembler::default();
            loop {
                let message = subscriber.recv_timeout(Duration::from_secs(1)).unwrap();
                let chunk = message.decode().unwrap();
                if let Some(account) = assembler.push(chunk).unwrap() {
                    return account.data;
                }
            }
        }

        #[test]
        fn enabled_stream_delivers_small_and_chunked_accounts() {
            let fixture = Fixture::enabled();
            let mut subscriber = fixture.subscribe();
            assert!(fixture.notifier.account_notifications_enabled());

            let large = vec![7; 3 * CHUNK_CAPACITY + 5];
            notify(&fixture.notifier, b"small".to_vec());
            notify(&fixture.notifier, large.clone());

            assert_eq!(receive_account(&mut subscriber), b"small");
            assert_eq!(receive_account(&mut subscriber), large);
        }

        #[test]
        fn reader_delivers_chunked_accounts() {
            let fixture = Fixture::enabled();
            let mut reader =
                AccountStreamReader::connect(fixture.events_dir(), IdlePolicy::default()).unwrap();

            let large = vec![3; 2 * CHUNK_CAPACITY + 1];
            assert_eq!(fixture.read_published(&mut reader, &large), large);
            assert_eq!(reader.reconnects(), 0);
        }

        #[test]
        fn reader_reconnects_after_the_queue_is_recreated() {
            let fixture = Fixture::enabled();
            let mut reader =
                AccountStreamReader::connect(fixture.events_dir(), IdlePolicy::busy_poll())
                    .unwrap();
            assert_eq!(fixture.read_published(&mut reader, b"before"), b"before");

            fixture.set_policy("accounts.=off");
            fixture.set_policy("accounts.=on");

            assert_eq!(fixture.read_published(&mut reader, b"after"), b"after");
            assert_eq!(reader.reconnects(), 1);
        }

        #[test]
        fn third_reader_gets_a_typed_slot_error_until_one_exits() {
            let fixture = Fixture::enabled();
            let first =
                AccountStreamReader::connect(fixture.events_dir(), IdlePolicy::default()).unwrap();
            let _second =
                AccountStreamReader::connect(fixture.events_dir(), IdlePolicy::default()).unwrap();

            let third = AccountStreamReader::connect(fixture.events_dir(), IdlePolicy::default());
            assert!(matches!(third, Err(ConnectError::SubscriberSlotsExhausted)));

            drop(first);
            AccountStreamReader::connect(fixture.events_dir(), IdlePolicy::default()).unwrap();
        }

        #[test]
        fn full_ring_drops_and_counts_without_blocking() {
            let fixture = Fixture::enabled();
            let _stalled_subscriber = fixture.subscribe();
            for _ in 0..2 * STREAM_CONFIG.capacity {
                notify(&fixture.notifier, Vec::new());
            }

            assert!(fixture.notifier.drops.ring_full.load(Ordering::Relaxed) > 0);
        }
    }
}
