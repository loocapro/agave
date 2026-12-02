use {
    agave_account_update_stream::{CELL_SIZE, CaptureWriter, Received},
    std::{
        fs::File,
        io::{self, BufWriter},
        path::Path,
    },
};

const WRITE_BUFFER_SIZE: usize = 1 << 20;

/// Appends received chunks to a capture file until it reaches `max_bytes`.
pub struct Capture {
    writer: CaptureWriter<BufWriter<File>>,
    max_bytes: u64,
    records: u64,
    full: bool,
}

impl Capture {
    pub fn create(path: &Path, max_bytes: u64) -> io::Result<Self> {
        let file = BufWriter::with_capacity(WRITE_BUFFER_SIZE, File::create(path)?);
        let cell_capacity = u32::try_from(CELL_SIZE).expect("a cell is one page");
        Ok(Self {
            writer: CaptureWriter::new(file, cell_capacity)?,
            max_bytes,
            records: 0,
            full: false,
        })
    }

    /// Skips chunks that did not decode: the reader has no bytes for them.
    pub fn record(&mut self, received: &Received, encoded: &[u8]) -> io::Result<()> {
        if encoded.is_empty() || self.full {
            return Ok(());
        }
        if self.writer.bytes_after(encoded) > self.max_bytes {
            self.full = true;
            return Ok(());
        }
        self.records = self.records.saturating_add(1);
        self.writer
            .append(received.received_at_ns, received.lane, encoded)
    }

    pub fn is_full(&self) -> bool {
        self.full
    }

    pub fn finish(self) -> io::Result<String> {
        let bytes = self.writer.bytes_written();
        self.writer.finish()?;
        Ok(format!("capture records={} bytes={bytes}", self.records))
    }
}
