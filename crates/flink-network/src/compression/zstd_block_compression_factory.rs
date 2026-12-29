use super::{
    check_input_size, decode_block, encode_block, BlockCompressionFactory, BlockCompressor,
    BlockDecompressor, BLOCK_HEADER,
};
use crate::pipeline::network_error;
use rh_common_error::Result;
use zstd::{bulk, zstd_safe};

#[derive(Debug, Clone, Copy)]
pub struct ZstdBlockCompressionFactory {
    level: i32,
}

impl ZstdBlockCompressionFactory {
    pub fn new(level: i32) -> Self {
        Self { level }
    }
}

impl Default for ZstdBlockCompressionFactory {
    fn default() -> Self {
        Self::new(zstd::DEFAULT_COMPRESSION_LEVEL)
    }
}

impl BlockCompressionFactory for ZstdBlockCompressionFactory {
    type Compressor = ZstdBlockCompressor;
    type Decompressor = ZstdBlockDecompressor;

    fn get_compressor(&self) -> Self::Compressor {
        ZstdBlockCompressor::new(self.level)
    }

    fn get_decompressor(&self) -> Self::Decompressor {
        ZstdBlockDecompressor
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ZstdBlockCompressor {
    level: i32,
}

impl ZstdBlockCompressor {
    pub fn new(level: i32) -> Self {
        Self { level }
    }
}

impl BlockCompressor for ZstdBlockCompressor {
    fn max_compressed_size(&self, input_size: usize) -> Result<usize> {
        check_input_size(input_size)?;
        Ok(BLOCK_HEADER + zstd_safe::compress_bound(input_size))
    }

    fn compress(&self, input: &[u8]) -> Result<Vec<u8>> {
        encode_block(input, |data| {
            bulk::compress(data, self.level).map_err(|_| network_error("Zstd compression failed"))
        })
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct ZstdBlockDecompressor;

impl BlockDecompressor for ZstdBlockDecompressor {
    fn decompress(&self, input: &[u8], limit: usize) -> Result<Vec<u8>> {
        decode_block(input, limit, |data, original| {
            // Bulk decompression also accepts concatenated frames.
            if zstd_safe::find_frame_compressed_size(data) != Ok(data.len()) {
                return Err(network_error("expected one complete Zstd frame"));
            }
            let size = zstd_safe::get_frame_content_size(data)
                .map_err(|_| network_error("invalid Zstd frame header"))?;
            if size.is_some_and(|len| len != original as u64) {
                return Err(network_error("Zstd content size mismatch"));
            }
            bulk::decompress(data, original).map_err(|_| network_error("invalid Zstd block"))
        })
    }
}
