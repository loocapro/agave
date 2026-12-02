//! Attaches to `<ledger>/events/accounts.update`, reassembles chunked
//! accounts and prints rates, write-version ordering and publish-to-read
//! latency every second and on exit. Can record the chunks to a capture file
//! and replay one offline.

mod capture;
mod replay;
mod stats;

use {
    agave_account_update_stream::{
        ACCOUNT_UPDATE_STREAM, AccountStreamReader, ConnectError, IdlePolicy,
    },
    capture::Capture,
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
                .required_unless("replay")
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
        .arg(
            Arg::with_name("capture")
                .long("capture")
                .value_name("PATH")
                .takes_value(true)
                .help("Append every received chunk to a capture file"),
        )
        .arg(
            Arg::with_name("capture_max_bytes")
                .long("capture-max-bytes")
                .value_name("BYTES")
                .takes_value(true)
                .requires("capture")
                .help("Stop reading before the capture file would exceed BYTES"),
        )
        .arg(
            Arg::with_name("replay")
                .long("replay")
                .value_name("PATH")
                .takes_value(true)
                .conflicts_with_all(&["ledger", "capture"])
                .help("Replay a capture file through the chunk assemblers and print its totals"),
        )
        .get_matches();
    let no_retry = matches.is_present("no_retry");

    if let Some(path) = matches.value_of("replay") {
        let mut stats = StreamStats::default();
        match replay::replay(Path::new(path), &mut stats) {
            Ok(summary) => println!("{summary} total {}", stats.total()),
            Err(error) => {
                eprintln!("error: replay {path}: {error}");
                std::process::exit(1);
            }
        }
        return;
    }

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

    let mut capture = matches.value_of("capture").map(|path| {
        let max_bytes = value_t!(matches, "capture_max_bytes", u64).unwrap_or(u64::MAX);
        Capture::create(Path::new(path), max_bytes).unwrap_or_else(|error| {
            eprintln!("error: create capture {path}: {error}");
            std::process::exit(1);
        })
    });

    let mut stats = StreamStats::default();
    let Some(mut reader) = connect(&events_dir, no_retry, &mut stats, keep_running) else {
        std::process::exit(if keep_running() { 1 } else { 0 });
    };
    read(&mut reader, &mut stats, capture.as_mut(), keep_running);
    println!("total {}", stats.total());
    if let Some(capture) = capture {
        println!("{}", capture.finish().expect("flush the capture"));
    }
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
    mut capture: Option<&mut Capture>,
    keep_running: impl Fn() -> bool,
) {
    let mut window_start = Instant::now();
    while keep_running() && !capture.as_ref().is_some_and(|capture| capture.is_full()) {
        let received = match capture.as_deref_mut() {
            None => reader.poll(),
            Some(capture) => reader.poll_encoded().map(|(received, encoded)| {
                capture
                    .record(&received, encoded)
                    .expect("append to the capture");
                received
            }),
        };
        if let Some(received) = received {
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
