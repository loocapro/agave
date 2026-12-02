use {
    crate::{
        ACCOUNT_UPDATE_STREAM, AccountUpdate, AssembledAccount, AssemblyError, CELL_SIZE,
        ChunkAssembler,
    },
    agave_event_system::{
        event_metadata::monotonic_timestamp_ns,
        subscriber::{StreamExplorer, Subscriber, TryConnectError, TryConnectTypedError, Typed},
        wincode,
    },
    log::warn,
    std::{
        ffi::OsString,
        path::{Path, PathBuf},
        thread,
        time::{Duration, Instant},
    },
    thiserror::Error,
};

const STREAMS_DIRECTORY_NAME: &str = "event-streams";
const QUEUE_FILE_NAME_PREFIX: &str = "queue-";
const QUEUE_CHECK_INTERVAL: Duration = Duration::from_millis(100);

type AccountSubscriber = Subscriber<Typed<AccountUpdate>>;

#[derive(Debug, Error)]
pub enum ConnectError {
    #[error("the account update stream is not published")]
    NotPublished,
    #[error("all subscriber slots of the account update stream are taken")]
    SubscriberSlotsExhausted,
    #[error("the account update stream has a different schema than this reader")]
    SchemaMismatch,
}

impl From<TryConnectTypedError> for ConnectError {
    fn from(error: TryConnectTypedError) -> Self {
        match error {
            TryConnectTypedError::Connection(TryConnectError::SubscriberSlotsExhausted) => {
                Self::SubscriberSlotsExhausted
            }
            TryConnectTypedError::SchemaMismatch(_) => Self::SchemaMismatch,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleStep {
    Spin,
    Sleep(Duration),
}

/// What the reader does while the stream is empty: spin for `spin`, then sleep
/// `sleep` per step. It never blocks on the stream's futex, so publishers never
/// pay a wake syscall for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdlePolicy {
    pub spin: Duration,
    pub sleep: Duration,
}

impl Default for IdlePolicy {
    fn default() -> Self {
        Self {
            spin: Duration::from_micros(200),
            sleep: Duration::from_micros(50),
        }
    }
}

impl IdlePolicy {
    pub fn busy_poll() -> Self {
        Self {
            spin: Duration::MAX,
            sleep: Duration::ZERO,
        }
    }

    pub fn step(&self, idle_for: Duration) -> IdleStep {
        if idle_for < self.spin || self.sleep.is_zero() {
            IdleStep::Spin
        } else {
            IdleStep::Sleep(self.sleep)
        }
    }

    fn queue_check_after(&self) -> Duration {
        self.spin.min(QUEUE_CHECK_INTERVAL)
    }
}

#[derive(Debug)]
struct Throttle {
    interval: Duration,
    last: Option<Instant>,
}

impl Throttle {
    fn new(interval: Duration) -> Self {
        Self {
            interval,
            last: None,
        }
    }

    fn due(&mut self, now: Instant) -> bool {
        let due = self
            .last
            .is_none_or(|last| now.saturating_duration_since(last) >= self.interval);
        if due {
            self.last = Some(now);
        }
        due
    }
}

/// Every queue creation publishes a directory holding `queue-<random id>`, so a
/// different file name means the queue this reader attached to was replaced.
#[derive(Debug)]
struct QueueWatch {
    directory: PathBuf,
    attached: Option<OsString>,
    throttle: Throttle,
}

impl QueueWatch {
    fn new(events_dir: &Path) -> Self {
        Self {
            directory: events_dir
                .join(STREAMS_DIRECTORY_NAME)
                .join(ACCOUNT_UPDATE_STREAM.as_str()),
            attached: None,
            throttle: Throttle::new(QUEUE_CHECK_INTERVAL),
        }
    }

    fn published_queue(&self) -> Option<OsString> {
        std::fs::read_dir(&self.directory)
            .ok()?
            .filter_map(Result::ok)
            .map(|entry| entry.file_name())
            .find(|name| {
                name.to_str()
                    .is_some_and(|name| name.starts_with(QUEUE_FILE_NAME_PREFIX))
            })
    }

    fn remember_published(&mut self) {
        self.attached = self.published_queue();
    }

    fn was_replaced(&mut self, now: Instant) -> bool {
        if !self.throttle.due(now) {
            return false;
        }
        self.published_queue()
            .is_some_and(|published| self.attached.as_ref() != Some(&published))
    }
}

/// One [`ChunkAssembler`] per lane, for chunks read live or from a capture.
#[derive(Debug, Default)]
pub struct LaneAssemblers(Vec<ChunkAssembler>);

impl LaneAssemblers {
    pub fn push(&mut self, lane: usize, chunk: AccountUpdate) -> ChunkOutcome {
        if self.0.len() <= lane {
            self.0
                .resize_with(lane.saturating_add(1), ChunkAssembler::default);
        }
        match self.0[lane].push(chunk) {
            Ok(Some(account)) => ChunkOutcome::Account(account),
            Ok(None) => ChunkOutcome::Partial,
            Err(error) => ChunkOutcome::AssemblyError(error),
        }
    }

    fn reset(&mut self) {
        self.0.clear();
    }
}

#[derive(Debug)]
pub enum ChunkOutcome {
    Partial,
    Account(AssembledAccount),
    AssemblyError(AssemblyError),
    DecodeError,
}

/// One chunk read from the stream and what it did to the lane's assembly.
#[derive(Debug)]
pub struct Received {
    pub lane: usize,
    pub received_at_ns: u64,
    pub outcome: ChunkOutcome,
}

/// Subscriber of the account update stream that reassembles chunked accounts,
/// idles without registering as a futex waiter and re-attaches when the
/// validator re-creates the stream's queue (for example `set-event-filter`
/// off, then on).
#[derive(Debug)]
pub struct AccountStreamReader {
    events_dir: PathBuf,
    subscriber: AccountSubscriber,
    assemblers: LaneAssemblers,
    policy: IdlePolicy,
    queue_watch: QueueWatch,
    idle_since: Option<Instant>,
    reconnects: u64,
    rejected_on_replaced_queues: u64,
    encoded: Vec<u8>,
}

impl AccountStreamReader {
    pub fn connect(
        events_dir: impl Into<PathBuf>,
        policy: IdlePolicy,
    ) -> Result<Self, ConnectError> {
        let events_dir = events_dir.into();
        let mut queue_watch = QueueWatch::new(&events_dir);
        queue_watch.remember_published();
        let subscriber = attach(&events_dir)?;
        Ok(Self {
            events_dir,
            subscriber,
            assemblers: LaneAssemblers::default(),
            policy,
            queue_watch,
            idle_since: None,
            reconnects: 0,
            rejected_on_replaced_queues: 0,
            encoded: Vec::with_capacity(CELL_SIZE),
        })
    }

    /// Returns the next chunk, or `None` after one idle step. Call it in a loop.
    pub fn poll(&mut self) -> Option<Received> {
        self.poll_with(false)
    }

    /// Like [`Self::poll`], plus the chunk's wincode encoding: the bytes the
    /// validator wrote into the cell, without the cell's padding. Empty when
    /// the chunk did not decode.
    pub fn poll_encoded(&mut self) -> Option<(Received, &[u8])> {
        let received = self.poll_with(true)?;
        Some((received, &self.encoded))
    }

    pub fn reconnects(&self) -> u64 {
        self.reconnects
    }

    /// Chunks the validator could not publish because this reader lagged, summed across reconnects.
    pub fn rejected_items(&self) -> u64 {
        self.rejected_on_replaced_queues
            .saturating_add(self.rejected_on_current_queue())
    }

    fn poll_with(&mut self, encode: bool) -> Option<Received> {
        match self.try_receive(encode) {
            Some(received) => {
                self.idle_since = None;
                Some(received)
            }
            None => {
                self.idle();
                None
            }
        }
    }

    fn try_receive(&mut self, encode: bool) -> Option<Received> {
        let message = self.subscriber.try_recv().ok()?;
        let received_at_ns = monotonic_timestamp_ns();
        let lane = message.lane_metadata().lane();
        self.encoded.clear();
        let outcome = match message.decode() {
            Ok(chunk) => {
                if encode {
                    encode_into(&chunk, &mut self.encoded);
                }
                self.assemblers.push(lane, chunk)
            }
            Err(_) => ChunkOutcome::DecodeError,
        };
        Some(Received {
            lane,
            received_at_ns,
            outcome,
        })
    }

    fn idle(&mut self) {
        let now = Instant::now();
        let idle_for = now.saturating_duration_since(*self.idle_since.get_or_insert(now));
        match self.policy.step(idle_for) {
            IdleStep::Spin => std::hint::spin_loop(),
            IdleStep::Sleep(duration) => thread::sleep(duration),
        }
        if idle_for >= self.policy.queue_check_after() && self.queue_watch.was_replaced(now) {
            self.reconnect();
        }
    }

    fn reconnect(&mut self) {
        let mut queue_watch = QueueWatch::new(&self.events_dir);
        queue_watch.remember_published();
        match attach(&self.events_dir) {
            Ok(subscriber) => {
                self.rejected_on_replaced_queues = self.rejected_items();
                self.subscriber = subscriber;
                self.assemblers.reset();
                self.queue_watch = queue_watch;
                self.reconnects = self.reconnects.saturating_add(1);
            }
            Err(error) => warn!("account update stream was re-created, reconnect failed: {error}"),
        }
    }

    fn rejected_on_current_queue(&self) -> u64 {
        self.subscriber
            .lanes_metadata()
            .iter()
            .map(|lane| lane.rejected_items())
            .fold(0, u64::saturating_add)
    }
}

fn encode_into(chunk: &AccountUpdate, encoded: &mut Vec<u8>) {
    encoded.resize(CELL_SIZE, 0);
    let mut unwritten = encoded.as_mut_slice();
    wincode::serialize_into(&mut unwritten, chunk).expect("a decoded chunk fits its cell");
    let written = CELL_SIZE.saturating_sub(unwritten.len());
    encoded.truncate(written);
}

fn attach(events_dir: &Path) -> Result<AccountSubscriber, ConnectError> {
    StreamExplorer::new(events_dir.to_path_buf())
        .available_streams()
        .find(|stream| *stream.stream_name() == ACCOUNT_UPDATE_STREAM)
        .ok_or(ConnectError::NotPublished)?
        .try_connect_typed::<AccountUpdate>()
        .map_err(ConnectError::from)
}

#[cfg(test)]
mod tests {
    use {super::*, tempfile::TempDir};

    const SPIN: Duration = Duration::from_micros(200);
    const SLEEP: Duration = Duration::from_micros(50);

    #[test]
    fn default_policy_spins_then_sleeps() {
        let policy = IdlePolicy::default();
        assert_eq!(policy.step(Duration::ZERO), IdleStep::Spin);
        assert_eq!(policy.step(SPIN - Duration::from_nanos(1)), IdleStep::Spin);
        assert_eq!(policy.step(SPIN), IdleStep::Sleep(SLEEP));
        assert_eq!(policy.step(Duration::from_secs(5)), IdleStep::Sleep(SLEEP));
    }

    #[test]
    fn busy_poll_never_sleeps() {
        let policy = IdlePolicy::busy_poll();
        assert_eq!(policy.step(Duration::from_secs(3600)), IdleStep::Spin);
        assert_eq!(policy.queue_check_after(), QUEUE_CHECK_INTERVAL);
    }

    #[test]
    fn zero_sleep_policy_spins_past_the_budget() {
        let policy = IdlePolicy {
            spin: SPIN,
            sleep: Duration::ZERO,
        };
        assert_eq!(policy.step(Duration::from_secs(1)), IdleStep::Spin);
    }

    #[test]
    fn queue_checks_wait_for_the_spin_budget_when_it_is_short() {
        assert_eq!(IdlePolicy::default().queue_check_after(), SPIN);
    }

    #[test]
    fn throttle_allows_one_check_per_interval() {
        let start = Instant::now();
        let mut throttle = Throttle::new(QUEUE_CHECK_INTERVAL);
        assert!(throttle.due(start));
        assert!(!throttle.due(start + QUEUE_CHECK_INTERVAL / 2));
        assert!(throttle.due(start + QUEUE_CHECK_INTERVAL));
        assert!(!throttle.due(start + QUEUE_CHECK_INTERVAL));
    }

    struct WatchedDirectory {
        _events: TempDir,
        watch: QueueWatch,
    }

    impl WatchedDirectory {
        fn new() -> Self {
            let events = TempDir::new().unwrap();
            let watch = QueueWatch::new(events.path());
            Self {
                _events: events,
                watch,
            }
        }

        fn publish_queue(&self, name: &str) {
            let directory = self.watch.directory.clone();
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join("schema"), b"").unwrap();
            std::fs::write(directory.join(name), b"").unwrap();
        }

        fn remove_stream(&self) {
            std::fs::remove_dir_all(&self.watch.directory).unwrap();
        }

        fn check(&mut self) -> bool {
            self.watch.throttle.last = None;
            self.watch.was_replaced(Instant::now())
        }
    }

    #[test]
    fn queue_watch_ignores_an_unchanged_queue() {
        let mut watched = WatchedDirectory::new();
        watched.publish_queue("queue-1");
        watched.watch.remember_published();
        assert!(!watched.check());
    }

    #[test]
    fn queue_watch_detects_a_new_queue_after_the_stream_was_dropped() {
        let mut watched = WatchedDirectory::new();
        watched.publish_queue("queue-1");
        watched.watch.remember_published();

        watched.remove_stream();
        assert!(!watched.check());

        watched.publish_queue("queue-2");
        assert!(watched.check());
    }

    #[test]
    fn queue_watch_without_an_initial_queue_sees_the_first_one() {
        let mut watched = WatchedDirectory::new();
        watched.watch.remember_published();
        assert!(!watched.check());
        watched.publish_queue("queue-9");
        assert!(watched.check());
    }

    #[test]
    fn queue_watch_is_throttled() {
        let mut watched = WatchedDirectory::new();
        watched.publish_queue("queue-1");
        watched.watch.remember_published();
        let now = Instant::now();
        assert!(!watched.watch.was_replaced(now));
        watched.remove_stream();
        watched.publish_queue("queue-2");
        assert!(!watched.watch.was_replaced(now + QUEUE_CHECK_INTERVAL / 2));
        assert!(watched.watch.was_replaced(now + QUEUE_CHECK_INTERVAL));
    }

    #[test]
    fn lane_assemblers_reset_drops_partial_accounts() {
        let mut assemblers = LaneAssemblers::default();
        let chunk = AccountUpdate::empty();
        assert!(matches!(
            assemblers.push(3, chunk),
            ChunkOutcome::Account(_)
        ));
        assemblers.reset();
        assert!(assemblers.0.is_empty());
    }

    #[test]
    fn encoding_matches_what_the_publisher_writes_into_the_cell() {
        let mut chunk = AccountUpdate::empty();
        chunk.data = vec![9; 100];
        let mut cell = [0xAA; CELL_SIZE];
        wincode::serialize_into(cell.as_mut_slice(), &chunk).unwrap();

        let mut encoded = Vec::new();
        encode_into(&chunk, &mut encoded);

        assert_eq!(encoded, wincode::serialize(&chunk).unwrap());
        assert_eq!(encoded, cell[..encoded.len()]);
    }

    #[test]
    fn unpublished_stream_is_reported() {
        let events = TempDir::new().unwrap();
        let error = AccountStreamReader::connect(events.path(), IdlePolicy::default());
        assert!(matches!(error, Err(ConnectError::NotPublished)));
    }
}
