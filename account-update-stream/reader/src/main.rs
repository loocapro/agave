//! Attaches to `<ledger>/events/accounts.update`, reassembles chunked
//! accounts and prints rates, write-version ordering and publish-to-read
//! latency every second and on exit.

mod stats;

use {
    agave_account_update_stream::{ACCOUNT_UPDATE_STREAM, AccountUpdate},
    agave_event_system::{
        event_metadata::monotonic_timestamp_ns,
        subscriber::{StreamExplorer, Subscriber, Typed},
    },
    clap::{App, Arg, crate_description, crate_name, value_t},
    stats::StreamStats,
    std::{
        path::{Path, PathBuf},
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        thread,
        time::{Duration, Instant},
    },
};

const REPORT_INTERVAL: Duration = Duration::from_secs(1);
const POLL_TIMEOUT: Duration = Duration::from_millis(100);

type AccountSubscriber = Subscriber<Typed<AccountUpdate>>;

fn main() {
    let matches = App::new(crate_name!())
        .about(crate_description!())
        .version(solana_version::version!())
        .arg(
            Arg::with_name("ledger")
                .long("ledger")
                .value_name("DIR")
                .takes_value(true)
                .required(true)
                .help("Ledger directory of the validator; the stream lives under <DIR>/events"),
        )
        .arg(
            Arg::with_name("seconds")
                .long("seconds")
                .value_name("N")
                .takes_value(true)
                .help("Exit after N seconds of reading [default: until Ctrl-C]"),
        )
        .get_matches();

    if !cfg!(target_os = "linux") {
        eprintln!("event streams exist only on Linux");
        std::process::exit(1);
    }

    let events_dir = PathBuf::from(matches.value_of("ledger").unwrap()).join("events");
    let deadline = value_t!(matches, "seconds", u64).ok().map(|seconds| {
        Instant::now()
            .checked_add(Duration::from_secs(seconds))
            .expect("--seconds is within the clock's range")
    });
    let stop = Arc::new(AtomicBool::new(false));
    let stop_on_interrupt = stop.clone();
    ctrlc::set_handler(move || stop_on_interrupt.store(true, Ordering::Relaxed))
        .expect("install Ctrl-C handler");
    let keep_running = || {
        !stop.load(Ordering::Relaxed) && deadline.is_none_or(|deadline| Instant::now() < deadline)
    };

    let Some(mut subscriber) = connect(&events_dir, keep_running) else {
        return;
    };
    let mut stats = StreamStats::default();
    read(&mut subscriber, &mut stats, keep_running);
    println!("total {}", stats.total());
}

fn connect(events_dir: &Path, keep_running: impl Fn() -> bool) -> Option<AccountSubscriber> {
    let explorer = StreamExplorer::new(events_dir.to_path_buf());
    eprintln!(
        "waiting for {} under {}; enable it with AGAVE_EVENTS=accounts.update or `agave-validator \
         set-event-filter accounts.update`",
        ACCOUNT_UPDATE_STREAM.as_str(),
        events_dir.display()
    );
    while keep_running() {
        let stream = explorer
            .available_streams()
            .find(|stream| *stream.stream_name() == ACCOUNT_UPDATE_STREAM);
        if let Some(stream) = stream {
            return Some(
                stream
                    .try_connect_typed::<AccountUpdate>()
                    .expect("connect to the account update stream"),
            );
        }
        thread::sleep(REPORT_INTERVAL);
    }
    None
}

fn read(
    subscriber: &mut AccountSubscriber,
    stats: &mut StreamStats,
    keep_running: impl Fn() -> bool,
) {
    let mut window_start = Instant::now();
    while keep_running() {
        if let Ok(message) = subscriber.recv_timeout(POLL_TIMEOUT) {
            let received_at_ns = monotonic_timestamp_ns();
            let lane = message.lane_metadata().lane();
            match message.decode() {
                Ok(chunk) => stats.observe(lane, chunk, received_at_ns),
                Err(_) => stats.observe_decode_error(),
            }
        }
        if window_start.elapsed() >= REPORT_INTERVAL {
            stats.observe_ring_rejections(rejected_since_start(subscriber));
            println!("{}", stats.close_window(window_start.elapsed()));
            window_start = Instant::now();
        }
    }
    stats.observe_ring_rejections(rejected_since_start(subscriber));
    println!("{}", stats.close_window(window_start.elapsed()));
}

fn rejected_since_start(subscriber: &AccountSubscriber) -> u64 {
    subscriber
        .lanes_metadata()
        .iter()
        .map(|lane| lane.rejected_items())
        .fold(0, u64::saturating_add)
}
