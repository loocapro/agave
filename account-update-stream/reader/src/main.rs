//! Attaches to `<ledger>/events/accounts.update`, reassembles chunked
//! accounts and prints rates, write-version ordering and publish-to-read
//! latency every second and on exit.

mod stats;

use {
    agave_account_update_stream::{
        ACCOUNT_UPDATE_STREAM, AccountStreamReader, ConnectError, IdlePolicy,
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
const RETRY_INTERVAL: Duration = Duration::from_secs(1);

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
        .arg(
            Arg::with_name("no_retry")
                .long("no-retry")
                .help("Exit with an error when all subscriber slots are taken instead of retrying"),
        )
        .get_matches();
    let no_retry = matches.is_present("no_retry");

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

    let mut stats = StreamStats::default();
    let Some(mut reader) = connect(&events_dir, no_retry, &mut stats, keep_running) else {
        std::process::exit(if keep_running() { 1 } else { 0 });
    };
    read(&mut reader, &mut stats, keep_running);
    println!("total {}", stats.total());
}

fn connect(
    events_dir: &Path,
    no_retry: bool,
    stats: &mut StreamStats,
    keep_running: impl Fn() -> bool,
) -> Option<AccountStreamReader> {
    eprintln!(
        "waiting for {} under {}; enable it with AGAVE_EVENTS=accounts.update or `agave-validator \
         set-event-filter accounts.update`",
        ACCOUNT_UPDATE_STREAM.as_str(),
        events_dir.display()
    );
    let mut slot_wait_retries = 0u64;
    while keep_running() {
        match AccountStreamReader::connect(events_dir, IdlePolicy::default()) {
            Ok(reader) => return Some(reader),
            Err(ConnectError::NotPublished) => {}
            Err(error) if no_retry => {
                eprintln!("error: {error}");
                return None;
            }
            Err(error @ ConnectError::SubscriberSlotsExhausted) => {
                slot_wait_retries = u64::saturating_add(slot_wait_retries, 1);
                stats.observe_slot_wait_retries(slot_wait_retries);
                eprintln!("{error}; retrying in 1 s");
            }
            Err(error) => {
                eprintln!("error: {error}");
                return None;
            }
        }
        thread::sleep(RETRY_INTERVAL);
    }
    None
}

fn read(
    reader: &mut AccountStreamReader,
    stats: &mut StreamStats,
    keep_running: impl Fn() -> bool,
) {
    let mut window_start = Instant::now();
    while keep_running() {
        if let Some(received) = reader.poll() {
            stats.observe(received);
        }
        if window_start.elapsed() >= REPORT_INTERVAL {
            report(reader, stats, &mut window_start);
        }
    }
    report(reader, stats, &mut window_start);
}

fn report(reader: &AccountStreamReader, stats: &mut StreamStats, window_start: &mut Instant) {
    stats.observe_ring_rejections(reader.rejected_items());
    stats.observe_reconnects(reader.reconnects());
    println!("{}", stats.close_window(window_start.elapsed()));
    *window_start = Instant::now();
}
