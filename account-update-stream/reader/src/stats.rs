use {
    agave_account_update_stream::{AssembledAccount, CHUNK_CAPACITY, ChunkOutcome, Received},
    solana_pubkey::Pubkey,
    std::{collections::HashMap, fmt, time::Duration},
};

#[derive(Debug, Default)]
pub struct StreamStats {
    latest_write_versions: HashMap<Pubkey, u64>,
    window: Counts,
    total: Counts,
    window_latencies_ns: Vec<u64>,
}

impl StreamStats {
    pub fn observe(&mut self, received: Received) {
        self.window.chunks = self.window.chunks.saturating_add(1);
        match received.outcome {
            ChunkOutcome::Account(account) => {
                self.observe_account(&account, received.received_at_ns)
            }
            ChunkOutcome::Partial => {}
            ChunkOutcome::AssemblyError(_) => {
                self.window.assembly_errors = self.window.assembly_errors.saturating_add(1)
            }
            ChunkOutcome::DecodeError => {
                self.window.decode_errors = self.window.decode_errors.saturating_add(1)
            }
        }
    }

    pub fn observe_reconnects(&mut self, reconnects_since_start: u64) {
        self.window.reconnects = reconnects_since_start.saturating_sub(self.total.reconnects);
    }

    pub fn observe_slot_wait_retries(&mut self, retries_since_start: u64) {
        self.window.slot_wait_retries =
            retries_since_start.saturating_sub(self.total.slot_wait_retries);
    }

    pub fn observe_ring_rejections(&mut self, rejected_since_start: u64) {
        self.window.ring_rejected = rejected_since_start.saturating_sub(self.total.ring_rejected);
    }

    pub fn close_window(&mut self, elapsed: Duration) -> WindowReport {
        let latencies = Latencies::of(&mut self.window_latencies_ns);
        self.window_latencies_ns.clear();
        let window = std::mem::take(&mut self.window);
        self.total.add(&window);
        WindowReport {
            counts: window,
            elapsed,
            latencies,
        }
    }

    pub fn total(&self) -> &Counts {
        &self.total
    }

    fn observe_account(&mut self, account: &AssembledAccount, received_at_ns: u64) {
        let header = &account.header;
        self.window.accounts = self.window.accounts.saturating_add(1);
        let size = account.data.len() as u64;
        self.window.bytes = self.window.bytes.saturating_add(size);
        self.window.max_account_bytes = self.window.max_account_bytes.max(size);
        if account.data.len() > CHUNK_CAPACITY {
            self.window.multi_chunk_accounts = self.window.multi_chunk_accounts.saturating_add(1);
        }
        self.window_latencies_ns
            .push(received_at_ns.saturating_sub(header.published_at_ns));

        let latest = self
            .latest_write_versions
            .entry(header.pubkey)
            .or_insert(header.write_version);
        if header.write_version > *latest {
            *latest = header.write_version;
        } else if header.write_version < *latest {
            self.window.out_of_order = self.window.out_of_order.saturating_add(1);
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct Counts {
    pub chunks: u64,
    pub accounts: u64,
    pub bytes: u64,
    pub multi_chunk_accounts: u64,
    pub max_account_bytes: u64,
    /// Accounts seen with a lower write version than one already seen for the same pubkey.
    pub out_of_order: u64,
    pub assembly_errors: u64,
    pub decode_errors: u64,
    pub ring_rejected: u64,
    pub reconnects: u64,
    pub slot_wait_retries: u64,
}

impl Counts {
    fn add(&mut self, other: &Self) {
        self.chunks = self.chunks.saturating_add(other.chunks);
        self.accounts = self.accounts.saturating_add(other.accounts);
        self.bytes = self.bytes.saturating_add(other.bytes);
        self.multi_chunk_accounts = self
            .multi_chunk_accounts
            .saturating_add(other.multi_chunk_accounts);
        self.max_account_bytes = self.max_account_bytes.max(other.max_account_bytes);
        self.out_of_order = self.out_of_order.saturating_add(other.out_of_order);
        self.assembly_errors = self.assembly_errors.saturating_add(other.assembly_errors);
        self.decode_errors = self.decode_errors.saturating_add(other.decode_errors);
        self.ring_rejected = self.ring_rejected.saturating_add(other.ring_rejected);
        self.reconnects = self.reconnects.saturating_add(other.reconnects);
        self.slot_wait_retries = self
            .slot_wait_retries
            .saturating_add(other.slot_wait_retries);
    }
}

impl fmt::Display for Counts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "chunks={} accounts={} bytes={} multi_chunk_accounts={} max_account_bytes={} \
             out_of_order={} assembly_errors={} decode_errors={} ring_rejected={} reconnects={} \
             slot_wait_retries={}",
            self.chunks,
            self.accounts,
            self.bytes,
            self.multi_chunk_accounts,
            self.max_account_bytes,
            self.out_of_order,
            self.assembly_errors,
            self.decode_errors,
            self.ring_rejected,
            self.reconnects,
            self.slot_wait_retries,
        )
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct Latencies {
    p50_ns: u64,
    p99_ns: u64,
    max_ns: u64,
}

impl Latencies {
    fn of(samples_ns: &mut [u64]) -> Self {
        samples_ns.sort_unstable();
        let at = |per_mille: usize| {
            let index = samples_ns.len().saturating_mul(per_mille) / 1000;
            samples_ns.get(index).copied().unwrap_or_default()
        };
        Self {
            p50_ns: at(500),
            p99_ns: at(990),
            max_ns: samples_ns.last().copied().unwrap_or_default(),
        }
    }
}

pub struct WindowReport {
    counts: Counts,
    elapsed: Duration,
    latencies: Latencies,
}

impl fmt::Display for WindowReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let seconds = self.elapsed.as_secs_f64().max(f64::EPSILON);
        let per_second = |count: u64| count as f64 / seconds;
        write!(
            f,
            "chunks/s={:.0} accounts/s={:.0} MB/s={:.2} out_of_order={} assembly_errors={} \
             decode_errors={} ring_rejected={} reconnects={} slot_wait_retries={} latency_us \
             p50={:.1} p99={:.1} max={:.1}",
            per_second(self.counts.chunks),
            per_second(self.counts.accounts),
            per_second(self.counts.bytes) / 1e6,
            self.counts.out_of_order,
            self.counts.assembly_errors,
            self.counts.decode_errors,
            self.counts.ring_rejected,
            self.counts.reconnects,
            self.counts.slot_wait_retries,
            self.latencies.p50_ns as f64 / 1e3,
            self.latencies.p99_ns as f64 / 1e3,
            self.latencies.max_ns as f64 / 1e3,
        )
    }
}
