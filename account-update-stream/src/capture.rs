//! A capture file records the chunks a reader received, for offline replay.
//!
//! Layout, integers little-endian:
//! - file header: magic `AUSCAP1\0`, u32 cell payload capacity, u32 reserved (0);
//! - per chunk: u64 `received_at_ns`, u32 lane, u32 `len`, then `len` bytes of
//!   the chunk's wincode encoding, which is what the validator wrote into the
//!   cell (the rest of the cell is padding).

use {
    crate::AccountUpdate,
    agave_event_system::wincode::{self, ReadError},
    std::io::{self, Read, Write},
};

pub const CAPTURE_MAGIC: [u8; 8] = *b"AUSCAP1\0";

const FILE_HEADER_SIZE: usize = 16;
const RECORD_HEADER_SIZE: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptureRecord {
    pub received_at_ns: u64,
    pub lane: u32,
    pub encoded: Vec<u8>,
}

impl CaptureRecord {
    pub fn decode(&self) -> Result<AccountUpdate, ReadError> {
        wincode::deserialize(&self.encoded)
    }
}

#[derive(Debug)]
pub struct CaptureWriter<W: Write> {
    writer: W,
    bytes_written: u64,
}

impl<W: Write> CaptureWriter<W> {
    pub fn new(mut writer: W, cell_capacity: u32) -> io::Result<Self> {
        writer.write_all(&CAPTURE_MAGIC)?;
        writer.write_all(&cell_capacity.to_le_bytes())?;
        writer.write_all(&0u32.to_le_bytes())?;
        Ok(Self {
            writer,
            bytes_written: FILE_HEADER_SIZE as u64,
        })
    }

    pub fn append(&mut self, received_at_ns: u64, lane: usize, encoded: &[u8]) -> io::Result<()> {
        let lane = u32::try_from(lane).map_err(|_| invalid_input("lane exceeds u32"))?;
        let len = u32::try_from(encoded.len()).map_err(|_| invalid_input("chunk exceeds u32"))?;
        self.writer.write_all(&received_at_ns.to_le_bytes())?;
        self.writer.write_all(&lane.to_le_bytes())?;
        self.writer.write_all(&len.to_le_bytes())?;
        self.writer.write_all(encoded)?;
        self.bytes_written = self.bytes_after(encoded);
        Ok(())
    }

    /// File size once `encoded` is appended.
    pub fn bytes_after(&self, encoded: &[u8]) -> u64 {
        let record_size = RECORD_HEADER_SIZE.saturating_add(encoded.len()) as u64;
        self.bytes_written.saturating_add(record_size)
    }

    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    pub fn finish(mut self) -> io::Result<W> {
        self.writer.flush()?;
        Ok(self.writer)
    }
}

/// Iterates over the records of a capture file.
#[derive(Debug)]
pub struct CaptureReader<R: Read> {
    reader: R,
    cell_capacity: u32,
}

impl<R: Read> CaptureReader<R> {
    pub fn new(mut reader: R) -> io::Result<Self> {
        let mut header = [0; FILE_HEADER_SIZE];
        reader.read_exact(&mut header)?;
        let (magic, rest) = header.split_at(CAPTURE_MAGIC.len());
        if magic != CAPTURE_MAGIC {
            return Err(invalid_data("not an account update capture"));
        }
        Ok(Self {
            reader,
            cell_capacity: u32::from_le_bytes(rest[..4].try_into().unwrap()),
        })
    }

    pub fn cell_capacity(&self) -> u32 {
        self.cell_capacity
    }

    fn read_record(&mut self) -> io::Result<Option<CaptureRecord>> {
        let mut header = [0; RECORD_HEADER_SIZE];
        if !read_exact_or_eof(&mut self.reader, &mut header)? {
            return Ok(None);
        }
        let len = u32::from_le_bytes(header[12..16].try_into().unwrap());
        if len > self.cell_capacity {
            return Err(invalid_data("record is larger than a cell"));
        }
        let mut encoded = vec![0; len as usize];
        self.reader.read_exact(&mut encoded)?;
        Ok(Some(CaptureRecord {
            received_at_ns: u64::from_le_bytes(header[..8].try_into().unwrap()),
            lane: u32::from_le_bytes(header[8..12].try_into().unwrap()),
            encoded,
        }))
    }
}

impl<R: Read> Iterator for CaptureReader<R> {
    type Item = io::Result<CaptureRecord>;

    fn next(&mut self) -> Option<Self::Item> {
        self.read_record().transpose()
    }
}

/// Fills `buffer`, or returns `false` when the reader is already at its end.
fn read_exact_or_eof(reader: &mut impl Read, buffer: &mut [u8]) -> io::Result<bool> {
    let mut filled = 0;
    while filled < buffer.len() {
        match reader.read(&mut buffer[filled..]) {
            Ok(0) if filled == 0 => return Ok(false),
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => filled = filled.saturating_add(read),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}

fn invalid_input(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn invalid_data(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            CELL_SIZE,
            chunks::{AccountChunks, CHUNK_CAPACITY, ChunkAssembler},
            event::tests::header_with_signature,
        },
        std::io::Cursor,
    };

    const CELL_CAPACITY: u32 = CELL_SIZE as u32;

    fn capture(records: &[CaptureRecord]) -> Vec<u8> {
        let mut writer = CaptureWriter::new(Vec::new(), CELL_CAPACITY).unwrap();
        for record in records {
            writer
                .append(record.received_at_ns, record.lane as usize, &record.encoded)
                .unwrap();
        }
        assert_eq!(writer.bytes_written(), writer.writer.len() as u64);
        writer.finish().unwrap()
    }

    fn read_all(bytes: &[u8]) -> io::Result<Vec<CaptureRecord>> {
        CaptureReader::new(Cursor::new(bytes))?.collect()
    }

    fn record(received_at_ns: u64, lane: u32, encoded: &[u8]) -> CaptureRecord {
        CaptureRecord {
            received_at_ns,
            lane,
            encoded: encoded.to_vec(),
        }
    }

    #[test]
    fn records_round_trip() {
        let records = [
            record(1, 0, b""),
            record(2, 3, b"chunk"),
            record(u64::MAX, u32::MAX, &[7; CELL_SIZE]),
        ];
        let bytes = capture(&records);

        let reader = CaptureReader::new(Cursor::new(&bytes)).unwrap();
        assert_eq!(reader.cell_capacity(), CELL_CAPACITY);
        assert_eq!(
            reader.collect::<io::Result<Vec<_>>>().unwrap(),
            records.to_vec()
        );
    }

    #[test]
    fn file_header_is_magic_capacity_and_reserved() {
        let bytes = capture(&[]);
        assert_eq!(&bytes[..8], b"AUSCAP1\0");
        assert_eq!(&bytes[8..12], &CELL_CAPACITY.to_le_bytes());
        assert_eq!(&bytes[12..16], &[0; 4]);
        assert!(read_all(&bytes).unwrap().is_empty());
    }

    #[test]
    fn captured_chunks_reassemble_into_the_account() {
        let header = header_with_signature(None);
        let data: Vec<u8> = (0..3 * CHUNK_CAPACITY + 11).map(|i| i as u8).collect();
        let records: Vec<_> = AccountChunks::default()
            .split(&header, &data)
            .iter()
            .map(|chunk| record(5, 2, &wincode::serialize(chunk).unwrap()))
            .collect();

        let mut assembler = ChunkAssembler::default();
        let assembled: Vec<_> = read_all(&capture(&records))
            .unwrap()
            .iter()
            .filter_map(|record| assembler.push(record.decode().unwrap()).unwrap())
            .collect();

        assert_eq!(assembled.len(), 1);
        assert_eq!(assembled[0].header, header);
        assert_eq!(assembled[0].data, data);
    }

    #[test]
    fn truncated_record_is_an_error() {
        let bytes = capture(&[record(1, 0, b"chunk")]);
        let error = read_all(&bytes[..bytes.len() - 1]).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn foreign_file_is_rejected() {
        let error = CaptureReader::new(Cursor::new([0u8; 16])).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn record_longer_than_a_cell_is_rejected() {
        let mut writer = CaptureWriter::new(Vec::new(), 4).unwrap();
        writer.append(1, 0, b"too long").unwrap();
        let bytes = writer.finish().unwrap();
        let error = read_all(&bytes).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }
}
