use super::{
    check_input_size, decode_block, encode_block, BlockCompressionFactory, BlockCompressor,
    BlockDecompressor, BLOCK_HEADER,
};
use crate::pipeline::network_error;
use lz4_flex::block;
use rh_common_error::Result;

#[derive(Debug, Default, Clone, Copy)]
pub struct Lz4BlockCompressionFactory;

impl BlockCompressionFactory for Lz4BlockCompressionFactory {
    type Compressor = Lz4BlockCompressor;
    type Decompressor = Lz4BlockDecompressor;

    fn get_compressor(&self) -> Self::Compressor {
        Lz4BlockCompressor
    }

    fn get_decompressor(&self) -> Self::Decompressor {
        Lz4BlockDecompressor
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct Lz4BlockCompressor;

impl BlockCompressor for Lz4BlockCompressor {
    fn max_compressed_size(&self, input_size: usize) -> Result<usize> {
        check_input_size(input_size)?;
        Ok(BLOCK_HEADER + block::get_maximum_output_size(input_size))
    }

    fn compress(&self, input: &[u8]) -> Result<Vec<u8>> {
        encode_block(input, |data| Ok(block::compress(data)))
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct Lz4BlockDecompressor;

impl BlockDecompressor for Lz4BlockDecompressor {
    fn decompress(&self, input: &[u8], limit: usize) -> Result<Vec<u8>> {
        decode_block(input, limit, |data, original| {
            if input.len() > Lz4BlockCompressor.max_compressed_size(original)? {
                return Err(network_error("oversized LZ4 block"));
            }
            block::decompress(data, original).map_err(|_| network_error("invalid LZ4 block"))
        })
    }
}
