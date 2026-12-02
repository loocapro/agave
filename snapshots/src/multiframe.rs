//! Multi-frame zstd writer.
//!
//! The payload is split into independently compressed zstd frames, written
//! back to back, so that readers can decompress frames in parallel.
use {
    agave_worker_pool::{WorkerPool, WorkerPoolConfig},
    crossbeam_channel::{Receiver, Sender, bounded},
    std::{
        collections::VecDeque,
        io::{self, Write},
        mem,
        num::NonZeroUsize,
    },
};

const MAX_ZSTD_FRAME_SIZE: u32 = 1 << 30;

// Uncompressed bytes per zstd frame. 32 MiB keeps compression loss below ~0.02
// while giving parallel decompressors enough chunk size.
pub(crate) const ZSTD_FRAME_SIZE: u32 = 32 * 1024 * 1024;

/// Compresses a byte stream into independent zstd frames of `frame_size`
/// uncompressed bytes each, written back to back.
///
/// With several threads, frames compress concurrently but are written in
/// order, so the output equals that of a single thread. At most one frame per
/// thread is in flight.
pub struct MultiFrameZstdWriter<W: Write> {
    inner: W,
    encoder: FrameEncoder,
    frame_size: usize,
    buf: Vec<u8>,
}

impl<W: Write> MultiFrameZstdWriter<W> {
    pub fn new(
        inner: W,
        compression_level: i32,
        frame_size: u32,
        num_threads: NonZeroUsize,
    ) -> io::Result<Self> {
        if frame_size == 0 || frame_size > MAX_ZSTD_FRAME_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid zstd frame size: {frame_size}"),
            ));
        }
        let frame_size = frame_size as usize;
        Ok(Self {
            inner,
            encoder: FrameEncoder::new(compression_level, num_threads)?,
            frame_size,
            buf: Vec::with_capacity(frame_size),
        })
    }

    fn emit_frame(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let frame = mem::take(&mut self.buf);
        self.buf = self.encoder.submit(frame, &mut self.inner)?;
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<W> {
        self.emit_frame()?;
        self.encoder.write_pending(&mut self.inner)?;
        Ok(self.inner)
    }
}

impl<W: Write> Write for MultiFrameZstdWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if self.buf.len() == self.frame_size {
            self.emit_frame()?;
        }

        let take = self
            .frame_size
            .saturating_sub(self.buf.len())
            .min(data.len());
        self.buf.extend_from_slice(&data[..take]);
        Ok(take)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.emit_frame()?;
        self.encoder.write_pending(&mut self.inner)?;
        self.inner.flush()
    }
}

/// A frame and its compressed form, both returned for buffer reuse.
struct EncodedFrame {
    frame: Vec<u8>,
    compressed: Vec<u8>,
}

struct FrameCompressor(zstd::bulk::Compressor<'static>);

impl FrameCompressor {
    fn new(compression_level: i32) -> io::Result<Self> {
        zstd::bulk::Compressor::new(compression_level).map(Self)
    }

    fn compress(&mut self, frame: Vec<u8>, mut compressed: Vec<u8>) -> io::Result<EncodedFrame> {
        compressed.clear();
        compressed.reserve(zstd::zstd_safe::compress_bound(frame.len()));
        self.0.compress_to_buffer(&frame, &mut compressed)?;
        Ok(EncodedFrame { frame, compressed })
    }
}

struct CompressJob {
    frame: Vec<u8>,
    compressed: Vec<u8>,
    result_sender: Sender<io::Result<EncodedFrame>>,
}

enum FrameEncoder {
    Inline(InlineEncoder),
    Pooled(PooledEncoder),
}

impl FrameEncoder {
    fn new(compression_level: i32, num_threads: NonZeroUsize) -> io::Result<Self> {
        if num_threads == NonZeroUsize::MIN {
            return Ok(Self::Inline(InlineEncoder {
                compressor: FrameCompressor::new(compression_level)?,
                compressed: Vec::new(),
            }));
        }
        PooledEncoder::new(compression_level, num_threads).map(Self::Pooled)
    }

    /// Takes the frame to compress, writes the frames that completed to `output` in order,
    /// and returns an empty buffer for the next frame.
    fn submit(&mut self, frame: Vec<u8>, output: &mut impl Write) -> io::Result<Vec<u8>> {
        match self {
            Self::Inline(encoder) => encoder.submit(frame, output),
            Self::Pooled(encoder) => encoder.submit(frame, output),
        }
    }

    fn write_pending(&mut self, output: &mut impl Write) -> io::Result<()> {
        match self {
            Self::Inline(_) => Ok(()),
            Self::Pooled(encoder) => encoder.write_pending(output),
        }
    }
}

struct InlineEncoder {
    compressor: FrameCompressor,
    compressed: Vec<u8>,
}

impl InlineEncoder {
    fn submit(&mut self, frame: Vec<u8>, output: &mut impl Write) -> io::Result<Vec<u8>> {
        let encoded = self
            .compressor
            .compress(frame, mem::take(&mut self.compressed))?;
        output.write_all(&encoded.compressed)?;
        self.compressed = encoded.compressed;
        let mut frame = encoded.frame;
        frame.clear();
        Ok(frame)
    }
}

struct PooledEncoder {
    compressors: WorkerPool<CompressJob>,
    in_flight: VecDeque<Receiver<io::Result<EncodedFrame>>>,
    spare_compressed: Vec<Vec<u8>>,
}

impl PooledEncoder {
    fn new(compression_level: i32, num_threads: NonZeroUsize) -> io::Result<Self> {
        let compressors = WorkerPool::spawn(
            WorkerPoolConfig::new("solZstdEnc", num_threads),
            move |_worker_id| {
                let mut compressor = FrameCompressor::new(compression_level)
                    .expect("the zstd compression context should be created");
                move |job: CompressJob| {
                    let result = compressor.compress(job.frame, job.compressed);
                    // The writer may be dropped before it takes the result.
                    let _ = job.result_sender.send(result);
                }
            },
        )?;
        Ok(Self {
            compressors,
            in_flight: VecDeque::new(),
            spare_compressed: Vec::new(),
        })
    }

    fn submit(&mut self, frame: Vec<u8>, output: &mut impl Write) -> io::Result<Vec<u8>> {
        let frame_capacity = frame.capacity();
        let recycled_frame = if self.in_flight.len() == self.compressors.num_workers() {
            self.write_oldest(output)?
        } else {
            None
        };
        let (result_sender, result_receiver) = bounded(1);
        self.compressors.send(CompressJob {
            frame,
            compressed: self.spare_compressed.pop().unwrap_or_default(),
            result_sender,
        });
        self.in_flight.push_back(result_receiver);
        Ok(recycled_frame.unwrap_or_else(|| Vec::with_capacity(frame_capacity)))
    }

    fn write_pending(&mut self, output: &mut impl Write) -> io::Result<()> {
        while self.write_oldest(output)?.is_some() {}
        Ok(())
    }

    /// Writes the oldest in-flight frame and returns its emptied input buffer, or `None` if no frame is in flight.
    fn write_oldest(&mut self, output: &mut impl Write) -> io::Result<Option<Vec<u8>>> {
        let Some(result_receiver) = self.in_flight.pop_front() else {
            return Ok(None);
        };
        let EncodedFrame {
            mut frame,
            compressed,
        } = result_receiver
            .recv()
            .map_err(|_| io::Error::other("zstd compressor thread exited"))??;
        output.write_all(&compressed)?;
        self.spare_compressed.push(compressed);
        frame.clear();
        Ok(Some(frame))
    }
}

#[cfg(test)]
#[allow(clippy::arithmetic_side_effects)]
mod tests {
    use {
        super::*,
        crate::{ArchiveFormat, ArchiveFormatDecompressor, ZstdConfig},
        std::io::{BufReader, Cursor, Read},
    };

    const TEST_FRAME_SIZE: u32 = 64 * 1024;

    fn test_data(len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| {
                if (i / 256) % 2 == 0 {
                    (i / 64) as u8
                } else {
                    (i as u32).wrapping_mul(2654435761) as u8
                }
            })
            .collect()
    }

    fn compress_with_threads(data: &[u8], frame_size: u32, num_threads: usize) -> Vec<u8> {
        let num_threads = NonZeroUsize::new(num_threads).unwrap();
        let mut writer = MultiFrameZstdWriter::new(Vec::new(), 1, frame_size, num_threads).unwrap();
        writer.write_all(data).unwrap();
        writer.finish().unwrap()
    }

    fn compress(data: &[u8], frame_size: u32) -> Vec<u8> {
        compress_with_threads(data, frame_size, 1)
    }

    fn walk_frames(archive: &[u8]) -> Vec<(usize, usize)> {
        let mut frames = Vec::new();
        let mut offset = 0;
        while offset < archive.len() {
            let rest = &archive[offset..];
            let compressed_size = zstd::zstd_safe::find_frame_compressed_size(rest).unwrap();
            let decompressed_size = zstd::zstd_safe::get_frame_content_size(rest)
                .unwrap()
                .expect("frame header carries decompressed size")
                as usize;
            frames.push((compressed_size, decompressed_size));
            offset += compressed_size;
        }
        frames
    }

    #[test]
    fn test_roundtrip_byte_identity() {
        let data = test_data(10 * TEST_FRAME_SIZE as usize + 12345);
        let archive = compress(&data, TEST_FRAME_SIZE);
        assert_eq!(zstd::decode_all(&archive[..]).unwrap(), data);
    }

    #[test]
    fn test_frame_boundaries_walkable() {
        let data = test_data(10 * TEST_FRAME_SIZE as usize + 12345);
        let archive = compress(&data, TEST_FRAME_SIZE);
        let frames = walk_frames(&archive);
        assert_eq!(frames.len(), 11);
        for &(_, decompressed_size) in &frames[..10] {
            assert_eq!(decompressed_size, TEST_FRAME_SIZE as usize);
        }
        assert_eq!(frames[10].1, 12345);
        let total: usize = frames.iter().map(|&(_, d)| d).sum();
        assert_eq!(total, data.len());
    }

    #[test]
    fn test_frames_independently_decompressible() {
        let data = test_data(4 * TEST_FRAME_SIZE as usize + 999);
        let archive = compress(&data, TEST_FRAME_SIZE);
        let mut offset = 0usize;
        let mut decompressed_offset = 0usize;
        for (compressed_size, decompressed_size) in walk_frames(&archive) {
            let frame = &archive[offset..offset + compressed_size];
            assert_eq!(
                zstd::bulk::decompress(frame, decompressed_size).unwrap(),
                data[decompressed_offset..decompressed_offset + decompressed_size]
            );
            offset += compressed_size;
            decompressed_offset += decompressed_size;
        }
    }

    #[test]
    fn test_archive_read_path_decodes_multiframe() {
        let data = test_data(3 * TEST_FRAME_SIZE as usize + 777);
        let archive = compress(&data, TEST_FRAME_SIZE);
        let mut decompressor = ArchiveFormatDecompressor::new(
            ArchiveFormat::TarZstd {
                config: ZstdConfig::default(),
            },
            BufReader::new(Cursor::new(archive)),
        )
        .unwrap();
        let mut decompressed = Vec::new();
        decompressor.read_to_end(&mut decompressed).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn test_empty_input() {
        let archive = compress(&[], TEST_FRAME_SIZE);
        assert!(archive.is_empty());
    }

    #[test]
    fn test_exact_frame_multiple() {
        let data = test_data(4 * TEST_FRAME_SIZE as usize);
        let archive = compress(&data, TEST_FRAME_SIZE);
        let frames = walk_frames(&archive);
        assert_eq!(frames.len(), 4);
        assert!(frames.iter().all(|&(_, d)| d == TEST_FRAME_SIZE as usize));
        assert_eq!(zstd::decode_all(&archive[..]).unwrap(), data);
    }

    #[test]
    fn test_input_smaller_than_frame() {
        let data = test_data(1000);
        let archive = compress(&data, TEST_FRAME_SIZE);
        let frames = walk_frames(&archive);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].1, 1000);
        assert_eq!(zstd::decode_all(&archive[..]).unwrap(), data);
    }

    #[test]
    fn test_flush_cuts_frame() {
        let data = test_data(1000);
        let mut writer =
            MultiFrameZstdWriter::new(Vec::new(), 1, TEST_FRAME_SIZE, NonZeroUsize::MIN).unwrap();
        writer.write_all(&data[..400]).unwrap();
        writer.flush().unwrap();
        writer.write_all(&data[400..]).unwrap();
        let archive = writer.finish().unwrap();
        let frames = walk_frames(&archive);
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].1, 400);
        assert_eq!(frames[1].1, 600);
        assert_eq!(zstd::decode_all(&archive[..]).unwrap(), data);
    }

    #[test]
    fn test_invalid_frame_size_rejected() {
        assert!(MultiFrameZstdWriter::new(Vec::new(), 1, 0, NonZeroUsize::MIN).is_err());
        assert!(
            MultiFrameZstdWriter::new(Vec::new(), 1, MAX_ZSTD_FRAME_SIZE + 1, NonZeroUsize::MIN)
                .is_err()
        );
    }

    #[test]
    fn test_parallel_output_identical_to_sequential() {
        let data = test_data(10 * TEST_FRAME_SIZE as usize + 12345);
        let sequential = compress_with_threads(&data, TEST_FRAME_SIZE, 1);
        for num_threads in [2, 4, 16] {
            let parallel = compress_with_threads(&data, TEST_FRAME_SIZE, num_threads);
            assert_eq!(parallel, sequential, "{num_threads} threads");
        }
        let mut decompressor = ArchiveFormatDecompressor::new(
            ArchiveFormat::TarZstd {
                config: ZstdConfig::default(),
            },
            BufReader::new(Cursor::new(sequential)),
        )
        .unwrap();
        let mut decompressed = Vec::new();
        decompressor.read_to_end(&mut decompressed).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn test_parallel_flush_cuts_frame_like_sequential() {
        let data = test_data(5 * TEST_FRAME_SIZE as usize);
        let archive = |num_threads| {
            let mut writer = MultiFrameZstdWriter::new(
                Vec::new(),
                1,
                TEST_FRAME_SIZE,
                NonZeroUsize::new(num_threads).unwrap(),
            )
            .unwrap();
            writer.write_all(&data[..100_000]).unwrap();
            writer.flush().unwrap();
            writer.write_all(&data[100_000..]).unwrap();
            writer.finish().unwrap()
        };
        assert_eq!(archive(4), archive(1));
    }

    #[test]
    fn test_parallel_input_smaller_than_threads_and_empty() {
        assert!(compress_with_threads(&[], TEST_FRAME_SIZE, 4).is_empty());
        let data = test_data(1000);
        assert_eq!(
            compress_with_threads(&data, TEST_FRAME_SIZE, 4),
            compress(&data, TEST_FRAME_SIZE)
        );
    }
}
