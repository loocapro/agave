use {
    crate::{
        account_event::{ACCOUNT_STREAM_CONFIG, AccountHeader, AccountUpdate},
        bench_probe::PublishLog,
    },
    agave_event_system::{CreateStreamError, EventSystem, publisher::PublishError},
    hydrant::ring::{Lane, Stream},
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
        fmt,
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
        // The lane stamps every cell itself; the header's stamp is never written.
        published_at_ns: 0,
        slot,
        bank_id: bank_id.into(),
        write_version,
        pubkey: *pubkey,
        owner: *account.owner(),
        lamports: account.lamports(),
        executable: account.executable(),
        rent_epoch: account.rent_epoch(),
        txn_signature: txn.map(|txn| *txn.signature()),
    }
}

static NEXT_NOTIFIER_ID: AtomicU64 = AtomicU64::new(0);

thread_local! {
    static BINDING: RefCell<Binding> = const { RefCell::new(Binding::Unbound) };
}

/// Created before the ledger loads and attached once the event system exists,
/// so snapshot restore is never published.
pub struct AccountUpdateStreamNotifier {
    id: u64,
    stream: OnceLock<Stream<AccountUpdate>>,
    drops: DropCounters,
    publish_log: Option<PublishLog>,
}

impl fmt::Debug for AccountUpdateStreamNotifier {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("AccountUpdateStreamNotifier")
            .field("id", &self.id)
            .field("attached", &self.stream.get().is_some())
            .field("drops", &self.drops)
            .finish()
    }
}

impl Default for AccountUpdateStreamNotifier {
    fn default() -> Self {
        Self {
            id: NEXT_NOTIFIER_ID.fetch_add(1, Ordering::Relaxed),
            stream: OnceLock::new(),
            drops: DropCounters::default(),
            publish_log: PublishLog::from_env(),
        }
    }
}

impl AccountUpdateStreamNotifier {
    pub fn attach(&self, event_system: &EventSystem) -> Result<(), CreateStreamError> {
        let stream = Stream::create(event_system, ACCOUNT_STREAM_CONFIG)?;
        if self.stream.set(stream).is_err() {
            warn!("account update stream is already attached");
        }
        Ok(())
    }

    fn publish(&self, header: &AccountHeader, data: &[u8]) -> Result<(), DroppedUpdate> {
        self.with_lane(|lane| lane.publish(header, data))?
            .map_err(DroppedUpdate::from)
    }

    fn with_lane<R>(
        &self,
        use_lane: impl FnOnce(&mut Lane<AccountUpdate>) -> R,
    ) -> Result<R, LaneUnavailable> {
        let stream = self.stream.get().ok_or(LaneUnavailable::Detached)?;
        BINDING.with_borrow_mut(|binding| {
            if !binding.belongs_to(self.id) {
                *binding = Binding::bind(self.id, stream);
            }
            match binding {
                Binding::Bound { lane, .. } => Ok(use_lane(lane)),
                Binding::Unbound | Binding::Exhausted { .. } => Err(LaneUnavailable::Exhausted),
            }
        })
    }
}

impl AccountsUpdateNotifierInterface for AccountUpdateStreamNotifier {
    fn account_notifications_enabled(&self) -> bool {
        match self.with_lane(|lane| lane.is_enabled()) {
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
        if let Some(log) = &self.publish_log {
            log.flush();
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
        let stamp = self.publish_log.as_ref().and_then(|log| log.stamp(write_version, account.data().len()));
        let published = self.publish(&header, account.data());
        if let (Some(log), Some(at_ns)) = (&self.publish_log, stamp) {
            log.record(write_version, slot, at_ns, account.data().len(), published.is_ok());
        }
        if let Err(dropped) = published {
            self.drops.count(dropped);
        }
    }

    fn notify_account_restore_from_snapshot(&self, _: Slot, _: u64, _: &AccountForGeyser<'_>) {}

    fn notify_end_of_restore_from_snapshot(&self) {}
}

enum Binding {
    Unbound,
    Bound {
        notifier_id: u64,
        lane: Lane<AccountUpdate>,
    },
    Exhausted {
        notifier_id: u64,
    },
}

impl Binding {
    fn bind(notifier_id: u64, stream: &Stream<AccountUpdate>) -> Self {
        match stream.try_lane() {
            Some(lane) => Self::Bound { notifier_id, lane },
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
            crate::account_event::{ACCOUNT_UPDATE_STREAM, CHUNK_CAPACITY},
            agave_event_system::{
                stream_policy::StreamPolicy,
                subscriber::{StreamExplorer, Subscriber, Typed},
            },
            std::time::Duration,
            tempfile::TempDir,
        };

        struct Fixture {
            directory: TempDir,
            _event_system: EventSystem,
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
                    _event_system: event_system,
                    notifier,
                }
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

        fn receive_cells(
            subscriber: &mut Subscriber<Typed<AccountUpdate>>,
        ) -> Vec<AccountUpdate> {
            let mut cells = Vec::new();
            loop {
                let message = subscriber.recv_timeout(Duration::from_secs(1)).unwrap();
                let cell: AccountUpdate = message.decode().unwrap();
                let last = cell.chunk_index + 1 == cell.chunk_count;
                cells.push(cell);
                if last {
                    return cells;
                }
            }
        }

        #[test]
        fn lane_publishes_stamped_and_sequenced_cells() {
            let fixture = Fixture::enabled();
            let mut subscriber = fixture.subscribe();
            assert!(fixture.notifier.account_notifications_enabled());

            let large = vec![7; 3 * CHUNK_CAPACITY + 5];
            notify(&fixture.notifier, b"small".to_vec());
            notify(&fixture.notifier, large.clone());

            let small = receive_cells(&mut subscriber);
            assert_eq!(small.len(), 1);
            assert_eq!(small[0].data, b"small");
            assert_ne!(small[0].published_at_ns, 0);

            let chunks = receive_cells(&mut subscriber);
            assert_eq!(chunks.len(), 4);
            assert!(chunks.iter().all(|cell| cell.lane_seq == small[0].lane_seq + 1
                && cell.lane_nonce == small[0].lane_nonce
                && cell.write_version == 100));
            assert_eq!(chunks.concat_data(), large);
        }

        #[test]
        fn full_ring_drops_and_counts_without_blocking() {
            let fixture = Fixture::enabled();
            let _stalled_subscriber = fixture.subscribe();
            for _ in 0..2 * ACCOUNT_STREAM_CONFIG.capacity {
                notify(&fixture.notifier, Vec::new());
            }

            assert!(fixture.notifier.drops.ring_full.load(Ordering::Relaxed) > 0);
        }

        trait ConcatData {
            fn concat_data(&self) -> Vec<u8>;
        }

        impl ConcatData for Vec<AccountUpdate> {
            fn concat_data(&self) -> Vec<u8> {
                self.iter().flat_map(|cell| cell.data.iter().copied()).collect()
            }
        }
    }
}
