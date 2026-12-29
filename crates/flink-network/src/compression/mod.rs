//! Independent network blocks. The inner block has Flink's two little-endian
//! lengths. Network buffers add a codec byte and an IEEE CRC32 so even a
//! changed literal in a valid LZ4 block is detected before decompression.
mod buffer_compressor;
mod buffer_decompressor;
mod lz4_block_compression_factory;
mod zstd_block_compression_factory;

pub use buffer_compressor::BufferCompressor;
pub use buffer_decompressor::BufferDecompressor;
pub use lz4_block_compression_factory::*;
pub use zstd_block_compression_factory::*;

use crate::pipeline::network_error;
use crate::tcp::MAX_FRAME_SIZE;
use bytes::Buf;
use rh_common_error::{ErrorCode, Result, RhError};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CompressionCodec {
    #[default]
    None = 0,
    Lz4 = 1,
    Zstd = 2,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CompressionConfig {
    /// Outgoing codec. Incoming buffers identify their own codec.
    pub codec: CompressionCodec,
    /// Minimum fraction of bytes saved, including compression metadata.
    /// Zero still requires a strict reduction in size.
    pub min_compression_ratio: f64,
    pub zstd_level: i32,
    /// Upper bound on a single decoded block, also capped by the transport
    /// and, for an input gate, its memory segment size.
    pub max_decompressed_size: usize,
}

impl Default for CompressionConfig {
    fn default() -> Self {
        Self {
            codec: CompressionCodec::None,
            min_compression_ratio: 0.0,
            zstd_level: zstd::DEFAULT_COMPRESSION_LEVEL,
            max_decompressed_size: MAX_FRAME_SIZE,
        }
    }
}

impl CompressionConfig {
    pub fn new(codec: CompressionCodec) -> Self {
        Self {
            codec,
            ..Self::default()
        }
    }

    pub fn validate(&self) -> Result<()> {
        if !(0.0..=1.0).contains(&self.min_compression_ratio) || self.max_decompressed_size == 0 {
            return Err(RhError::new(
                ErrorCode::Config,
                "invalid compression ratio or size limit",
            ));
        }
        if self.codec == CompressionCodec::Zstd
            && !zstd::compression_level_range().contains(&self.zstd_level)
        {
            return Err(RhError::new(ErrorCode::Config, "invalid Zstd level"));
        }
        Ok(())
    }
}

/// Totals include skipped data at its original size. For TCP, both byte
/// counts include the full response headers and unchanged event frames.
/// The buffer counts only refer to data buffers.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CompressionStats {
    pub original_bytes: u64,
    pub compressed_bytes: u64,
    pub compressed_buffers: u64,
    pub skipped_buffers: u64,
}

impl CompressionStats {
    /// Fraction of original bytes saved, weighted by buffer size.
    pub fn savings_ratio(&self) -> f64 {
        if self.original_bytes == 0 {
            return 0.0;
        }
        self.original_bytes.saturating_sub(self.compressed_bytes) as f64
            / self.original_bytes as f64
    }
}

pub trait BlockCompressionFactory: Send + Sync {
    type Compressor: BlockCompressor;
    type Decompressor: BlockDecompressor;

    fn get_compressor(&self) -> Self::Compressor;
    fn get_decompressor(&self) -> Self::Decompressor;
}

pub trait BlockCompressor: Send + Sync {
    /// Allocation bound including the length header.
    fn max_compressed_size(&self, input_size: usize) -> Result<usize>;

    /// Encode a single Flink block, including its eight-byte length header.
    fn compress(&self, input: &[u8]) -> Result<Vec<u8>>;
}

pub trait BlockDecompressor: Send + Sync {
    /// Decode exactly one Flink block within the caller's allocation limit.
    fn decompress(&self, block: &[u8], max_decompressed_size: usize) -> Result<Vec<u8>>;
}

const BLOCK_HEADER: usize = 8;
const CODEC_AND_CRC: usize = 1 + 4;

fn check_input_size(size: usize) -> Result<()> {
    if size > MAX_FRAME_SIZE {
        return Err(network_error("oversized compression input"));
    }
    Ok(())
}

fn encode_block(input: &[u8], encode: impl FnOnce(&[u8]) -> Result<Vec<u8>>) -> Result<Vec<u8>> {
    check_input_size(input.len())?;
    if input.is_empty() {
        return Ok(vec![0; BLOCK_HEADER]);
    }
    let mut block = encode(input)?;
    let len = block.len();
    // Both codecs reserve their compression bound. Reuse that allocation.
    block.resize(len + BLOCK_HEADER, 0);
    block.copy_within(..len, BLOCK_HEADER);
    block[..4].copy_from_slice(&(len as u32).to_le_bytes());
    block[4..BLOCK_HEADER].copy_from_slice(&(input.len() as u32).to_le_bytes());
    Ok(block)
}

fn decode_block(
    mut block: &[u8],
    limit: usize,
    decode: impl FnOnce(&[u8], usize) -> Result<Vec<u8>>,
) -> Result<Vec<u8>> {
    if block.len() < BLOCK_HEADER {
        return Err(network_error("truncated compression header"));
    }
    let compressed = block.get_u32_le() as usize;
    let original = block.get_u32_le() as usize;
    if original > limit.min(MAX_FRAME_SIZE) {
        return Err(network_error("decompressed block exceeds size limit"));
    }
    if compressed != block.len() || (original == 0) != (compressed == 0) {
        return Err(network_error("invalid compressed block lengths"));
    }
    if original == 0 {
        return Ok(Vec::new());
    }
    let data = decode(block, original)?;
    if data.len() != original {
        return Err(network_error("decompressed block length mismatch"));
    }
    Ok(data)
}

#[cfg(test)]
mod tests;
