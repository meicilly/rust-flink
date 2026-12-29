use super::{
    BlockCompressionFactory, BlockCompressor, CompressionCodec, CompressionConfig,
    CompressionStats, Lz4BlockCompressionFactory, ZstdBlockCompressionFactory, BLOCK_HEADER,
    CODEC_AND_CRC,
};
use crate::buffer::is_data;
use crate::codec::{crc32, owned_buffer};
use crate::pipeline::network_error;
use bytes::BufMut;
use flink_core::Buffer;
use rh_common_error::Result;
use std::sync::Mutex;

/// An uncompressed input is consumed so a skip can return the original view
/// and recycler, even for a shared or sliced segment.
#[derive(Debug)]
pub struct BufferCompressor {
    config: CompressionConfig,
    stats: Mutex<CompressionStats>,
}

pub(crate) struct CompressedBlock {
    codec: CompressionCodec,
    block: Vec<u8>,
}

impl CompressedBlock {
    pub(crate) fn encoded_len(&self) -> usize {
        self.block.len() + CODEC_AND_CRC
    }

    // For a TCP response the checksum also covers its tag and routing fields.
    pub(crate) fn append_to(&self, out: &mut Vec<u8>, checksum_start: usize) {
        out.push(self.codec as u8);
        out.extend_from_slice(&self.block);
        out.put_u32(crc32(&out[checksum_start..]));
    }
}

impl BufferCompressor {
    pub fn new(config: CompressionConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            stats: Mutex::default(),
        })
    }

    pub fn compression_stats(&self) -> CompressionStats {
        *self.stats.lock().unwrap()
    }

    /// Compress only readable data. Events do not enter the data counters.
    pub fn compress(&self, buffer: Buffer) -> Result<Buffer> {
        if buffer.compressed {
            return Err(network_error("buffer already compressed"));
        }
        if !is_data(buffer.data_type) {
            return Ok(buffer);
        }
        let original = buffer.readable_bytes();
        let output = if let Some(block) = self.try_compress(buffer.as_slice())? {
            let mut bytes = Vec::with_capacity(block.encoded_len());
            block.append_to(&mut bytes, 0);
            let mut output = owned_buffer(bytes, buffer.data_type);
            output.compressed = true;
            output
        } else {
            buffer
        };
        self.record(original, output.readable_bytes(), true);
        Ok(output)
    }

    // TCP writes directly into the frame and accounts for completed writes
    // only. Both paths use the same threshold and metadata overhead.
    pub(crate) fn try_compress(&self, input: &[u8]) -> Result<Option<CompressedBlock>> {
        if input.len() <= BLOCK_HEADER + CODEC_AND_CRC
            || input.len() > self.config.max_decompressed_size
        {
            return Ok(None);
        }
        let codec = self.config.codec;
        let block = match codec {
            CompressionCodec::None => return Ok(None),
            CompressionCodec::Lz4 => Lz4BlockCompressionFactory
                .get_compressor()
                .compress(input)?,
            CompressionCodec::Zstd => ZstdBlockCompressionFactory::new(self.config.zstd_level)
                .get_compressor()
                .compress(input)?,
        };
        let block = CompressedBlock { codec, block };
        let size = block.encoded_len();
        if size >= input.len()
            || (input.len() - size) as f64 / (input.len() as f64)
                < self.config.min_compression_ratio
        {
            return Ok(None);
        }
        Ok(Some(block))
    }

    pub(crate) fn record(&self, original: usize, sent: usize, data: bool) {
        let mut stats = self.stats.lock().unwrap();
        stats.original_bytes = stats.original_bytes.saturating_add(original as u64);
        stats.compressed_bytes = stats.compressed_bytes.saturating_add(sent as u64);
        if data {
            if sent < original {
                stats.compressed_buffers = stats.compressed_buffers.saturating_add(1);
            } else {
                stats.skipped_buffers = stats.skipped_buffers.saturating_add(1);
            }
        }
    }
}
