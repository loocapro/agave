use {
    crate::stats::StreamStats,
    agave_account_update_stream::{CaptureReader, ChunkOutcome, LaneAssemblers, Received},
    std::{
        fs::File,
        io::{self, BufReader},
        path::Path,
        time::Duration,
    },
};

/// Feeds every record of a capture through the lane assemblers into `stats`.
pub fn replay(path: &Path, stats: &mut StreamStats) -> io::Result<String> {
    let capture = CaptureReader::new(BufReader::new(File::open(path)?))?;
    let cell_capacity = capture.cell_capacity();
    let mut assemblers = LaneAssemblers::default();
    let mut records = 0u64;
    for record in capture {
        let record = record?;
        let lane = record.lane as usize;
        let outcome = match record.decode() {
            Ok(chunk) => assemblers.push(lane, chunk),
            Err(_) => ChunkOutcome::DecodeError,
        };
        stats.observe(Received {
            lane,
            received_at_ns: record.received_at_ns,
            outcome,
        });
        records = records.saturating_add(1);
    }
    stats.close_window(Duration::ZERO);
    Ok(format!(
        "capture cell_capacity={cell_capacity} records={records}"
    ))
}
