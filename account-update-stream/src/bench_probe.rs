//! Benchmark probes, off unless their environment variable is set.
//!
//! `ACCOUNT_UPDATE_TIMING=1` wraps each accounts notifier and reports the time
//! the commit path spent in it per slot (`account_update_timing` datapoint).
//! `ACCOUNT_UPDATE_STREAM_PUBLOG=<file>` logs `write_version slot realtime_ns
//! data_len published` for every write_version divisible by
//! `ACCOUNT_UPDATE_STREAM_PUBLOG_EVERY` (default 16) and every account of at
//! least 1 MiB, stamped on the committing
//! thread just before the lane publishes, the same point where yellowstone
//! stamps `created_at`.

use {
    solana_account::AccountSharedData,
    solana_accounts_db::{
        accounts_update_notifier_interface::{
            AccountForGeyser, AccountsUpdateNotifier, AccountsUpdateNotifierInterface,
        },
        bank_id::BankId,
    },
    solana_clock::Slot,
    solana_metrics::datapoint_info,
    solana_pubkey::Pubkey,
    solana_transaction::sanitized::SanitizedTransaction,
    std::{
        env,
        fs::File,
        io::{BufWriter, Write},
        sync::{
            Arc, Mutex,
            atomic::{AtomicU64, Ordering},
        },
        time::{Instant, SystemTime, UNIX_EPOCH},
    },
};

#[derive(Debug)]
pub struct TimedNotifier {
    name: &'static str,
    inner: AccountsUpdateNotifier,
    calls: AtomicU64,
    nanos: AtomicU64,
}

impl TimedNotifier {
    pub fn wrap(name: &'static str, inner: AccountsUpdateNotifier) -> AccountsUpdateNotifier {
        if env::var_os("ACCOUNT_UPDATE_TIMING").is_none() {
            return inner;
        }
        Arc::new(Self {
            name,
            inner,
            calls: AtomicU64::new(0),
            nanos: AtomicU64::new(0),
        })
    }
}

impl AccountsUpdateNotifierInterface for TimedNotifier {
    fn account_notifications_enabled(&self) -> bool {
        self.inner.account_notifications_enabled()
    }

    fn notify_bank_creation(&self, slot: Slot, parent: Option<Slot>, bank_id: BankId) {
        self.inner.notify_bank_creation(slot, parent, bank_id);
        datapoint_info!(
            "account_update_timing",
            ("notifier", self.name, String),
            ("slot", slot, i64),
            ("calls", self.calls.swap(0, Ordering::Relaxed), i64),
            ("nanos", self.nanos.swap(0, Ordering::Relaxed), i64),
        );
    }

    fn snapshot_notifications_enabled(&self) -> bool {
        self.inner.snapshot_notifications_enabled()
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
        let start = Instant::now();
        self.inner
            .notify_account_update(slot, bank_id, account, txn, pubkey, write_version);
        let nanos = start.elapsed().as_nanos() as u64;
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.nanos.fetch_add(nanos, Ordering::Relaxed);
    }

    fn notify_account_restore_from_snapshot(
        &self,
        slot: Slot,
        write_version: u64,
        account: &AccountForGeyser<'_>,
    ) {
        self.inner
            .notify_account_restore_from_snapshot(slot, write_version, account);
    }

    fn notify_end_of_restore_from_snapshot(&self) {
        self.inner.notify_end_of_restore_from_snapshot();
    }
}

const LARGE: usize = 1 << 20;

#[derive(Debug)]
pub(crate) struct PublishLog {
    every: u64,
    out: Mutex<BufWriter<File>>,
}

impl PublishLog {
    pub(crate) fn from_env() -> Option<Self> {
        let path = env::var_os("ACCOUNT_UPDATE_STREAM_PUBLOG")?;
        let every = env::var("ACCOUNT_UPDATE_STREAM_PUBLOG_EVERY")
            .ok()
            .and_then(|every| every.parse().ok())
            .filter(|every| *every > 0)
            .unwrap_or(16);
        let file = File::create(&path).ok()?;
        Some(Self {
            every,
            out: Mutex::new(BufWriter::with_capacity(1 << 20, file)),
        })
    }

    pub(crate) fn stamp(&self, write_version: u64, len: usize) -> Option<u64> {
        (write_version % self.every == 0 || len >= LARGE).then(realtime_ns)
    }

    pub(crate) fn record(&self, write_version: u64, slot: Slot, at_ns: u64, len: usize, ok: bool) {
        let mut out = self.out.lock().unwrap();
        let _ = writeln!(out, "{write_version}\t{slot}\t{at_ns}\t{len}\t{}", ok as u8);
    }

    pub(crate) fn flush(&self) {
        let _ = self.out.lock().unwrap().flush();
    }
}

fn realtime_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}
