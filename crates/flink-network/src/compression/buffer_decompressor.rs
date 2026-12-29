use super::{
    BlockDecompressor, CompressionCodec, CompressionConfig, Lz4BlockDecompressor,
    ZstdBlockDecompressor, BLOCK_HEADER, CODEC_AND_CRC,
};
use crate::buffer::is_data;
use crate::codec::{crc32, owned_buffer};
use crate::pipeline::network_error;
use flink_core::Buffer;
use rh_common_error::Result;

/// The codec comes from each buffer, so peers can choose independent send
/// settings. The receiver always enforces its own allocation limit.
#[derive(Debug, Clone, Copy)]
pub struct BufferDecompressor {
    limit: usize,
}

impl BufferDecompressor {
    pub fn new(config: CompressionConfig) -> Self {
        Self {
            limit: config.max_decompressed_size,
        }
    }

    pub fn decompress(&self, buffer: Buffer) -> Result<Buffer> {
        if !buffer.compressed {
            return Ok(buffer);
        }
        if !is_data(buffer.data_type) {
            return Err(network_error("compressed event buffer"));
        }
        let data = Self::decode_payload(buffer.as_slice(), 0, self.limit)?;
        Ok(owned_buffer(data, buffer.data_type))
    }

    pub(crate) fn decode_payload(frame: &[u8], offset: usize, limit: usize) -> Result<Vec<u8>> {
        let (body, checksum) = frame
            .split_last_chunk()
            .ok_or_else(|| network_error("missing compressed buffer checksum"))?;
        let (codec, block) = body
            .get(offset..)
            .and_then(<[u8]>::split_first)
            .ok_or_else(|| network_error("truncated compressed buffer"))?;
        if block.len() < BLOCK_HEADER || crc32(body) != u32::from_be_bytes(*checksum) {
            return Err(network_error("corrupt compressed buffer"));
        }
        let data = match *codec {
            tag if tag == CompressionCodec::Lz4 as u8 => {
                Lz4BlockDecompressor.decompress(block, limit)?
            }
            tag if tag == CompressionCodec::Zstd as u8 => {
                ZstdBlockDecompressor.decompress(block, limit)?
            }
            _ => return Err(network_error("unknown compression codec")),
        };
        if block.len() + CODEC_AND_CRC >= data.len() {
            return Err(network_error("non-shrinking compressed buffer"));
        }
        Ok(data)
    }
}
