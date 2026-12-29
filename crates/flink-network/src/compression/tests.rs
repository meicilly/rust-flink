use super::*;
use crate::codec::{crc32, owned_buffer};
use crate::{BarrierOptions, CheckpointBarrier, EventSerializer, NetworkEvent};
use bytes::Bytes;
use flink_core::{Buffer, DataType};

const CODECS: [CompressionCodec; 2] = [CompressionCodec::Lz4, CompressionCodec::Zstd];

fn reject<T>(result: Result<T>) {
    assert_eq!(
        result.err().expect("accepted invalid input").code,
        ErrorCode::Network
    );
}

fn round_trip(factory: impl BlockCompressionFactory) -> Result<()> {
    let compressor = factory.get_compressor();
    let decompressor = factory.get_decompressor();
    for size in [
        0,
        1,
        12,
        13,
        14,
        255,
        256,
        4095,
        4096,
        65535,
        65536,
        65537,
        MAX_FRAME_SIZE,
    ] {
        let input = vec![0xAB; size];
        let block = compressor.compress(&input)?;
        assert!(block.len() <= compressor.max_compressed_size(size)?);
        assert_eq!(&block[..4], &((block.len() - 8) as u32).to_le_bytes());
        assert_eq!(&block[4..8], &(size as u32).to_le_bytes());
        assert_eq!(decompressor.decompress(&block, size)?, input);
        if size != 0 {
            reject(decompressor.decompress(&block, size - 1));
        }
        reject(decompressor.decompress(&block[..block.len() - 1], size));
        let mut extra = block;
        extra.push(0);
        reject(decompressor.decompress(&extra, size));
    }
    reject(compressor.compress(&vec![0; MAX_FRAME_SIZE + 1]));
    reject(compressor.max_compressed_size(usize::MAX));
    Ok(())
}

#[test]
fn flink_block_headers_and_boundaries() -> Result<()> {
    round_trip(Lz4BlockCompressionFactory)?;
    round_trip(ZstdBlockCompressionFactory::default())?;
    let literal = [4, 0, 0, 0, 3, 0, 0, 0, 0x30, b'a', b'b', b'c'];
    assert_eq!(Lz4BlockCompressor.compress(b"abc")?, literal);
    assert_eq!(Lz4BlockDecompressor.decompress(&literal, 3)?, b"abc");
    Ok(())
}

#[test]
fn zstd_honors_level_and_rejects_concatenated_frames() -> Result<()> {
    let data = b"streaming network buffer".repeat(100);
    for level in [-2, 1, 7] {
        let encoder = ZstdBlockCompressionFactory::new(level).get_compressor();
        let mut block = encoder.compress(&data)?;
        assert_eq!(&block[8..], zstd::bulk::compress(&data, level)?);
        block.extend_from_slice(&zstd::bulk::compress(&[], level)?);
        let compressed = (block.len() - 8) as u32;
        block[..4].copy_from_slice(&compressed.to_le_bytes());
        reject(ZstdBlockDecompressor.decompress(&block, data.len()));
    }
    Ok(())
}

fn random_bytes(size: usize) -> Vec<u8> {
    let mut state = 0xade1_73b4_u32;
    (0..size)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        })
        .collect()
}

#[test]
fn redundant_sliced_data_preserves_type_and_meets_minimum_savings() -> Result<()> {
    let row = br#"{"user":42,"region":"west","metric":"temperature","value":23}"#;
    let data = row.repeat(1024);
    let len = data.len();
    for codec in CODECS {
        let config = CompressionConfig::new(codec);
        let compressor = BufferCompressor::new(config)?;
        let source = owned_buffer(
            [&[1, 2][..], &data, &[3]].concat(),
            DataType::DataBufferWithClearEnd,
        );
        let compressed = compressor.compress(source.slice(2..len + 2)?)?;
        assert!(compressed.compressed);
        assert_eq!(compressed.data_type, source.data_type);
        assert_eq!(compressed.as_slice()[0], codec as u8);
        assert_eq!(&compressed.as_slice()[5..9], &(len as u32).to_le_bytes());
        let stats = compressor.compression_stats();
        assert_eq!(stats.original_bytes, len as u64);
        assert_eq!(stats.compressed_bytes, compressed.readable_bytes() as u64);
        assert_eq!((stats.compressed_buffers, stats.skipped_buffers), (1, 0));
        assert!(stats.savings_ratio() >= 0.40, "{codec:?} {stats:?}");
        reject(compressor.compress(compressed.clone()));
        let decoded = BufferDecompressor::new(config).decompress(compressed)?;
        assert!(!decoded.compressed);
        assert_eq!(decoded.data_type, source.data_type);
        assert_eq!(decoded.as_slice(), data);
        assert_eq!(&source.as_slice()[2..len + 2], data);

        // Accept an exact match and skip the same compressible data when
        // the requested fraction is higher than the actual measured saving.
        for min in [stats.savings_ratio(), 1.0] {
            let compressor = BufferCompressor::new(CompressionConfig {
                min_compression_ratio: min,
                ..config
            })?;
            let output = compressor.compress(source.slice(2..len + 2)?)?;
            assert_eq!(output.compressed, min < 1.0);
            if min == 1.0 {
                assert_eq!(output.as_slice().as_ptr(), source.as_slice()[2..].as_ptr());
                assert_eq!(compressor.compression_stats().skipped_buffers, 1);
            }
        }
    }
    Ok(())
}

#[test]
fn empty_tiny_entropy_and_disabled_buffers_keep_their_lease() -> Result<()> {
    for codec in [
        CompressionCodec::None,
        CompressionCodec::Lz4,
        CompressionCodec::Zstd,
    ] {
        let config = CompressionConfig::new(codec);
        let compressor = BufferCompressor::new(config)?;
        let decoder = BufferDecompressor::new(config);
        assert_eq!(compressor.compression_stats().savings_ratio(), 0.0);
        let mut total = 0;
        for data in [vec![], vec![0; 13], vec![42; 20], random_bytes(65536)] {
            total += data.len() as u64;
            let input = owned_buffer(data.clone(), DataType::DataBuffer);
            let ptr = input.as_slice().as_ptr();
            let unchanged = compressor.compress(input)?;
            assert!(!unchanged.compressed);
            let output = decoder.decompress(unchanged)?;
            assert_eq!(output.as_slice().as_ptr(), ptr);
            assert_eq!(output.as_slice(), data);
        }
        assert_eq!(
            compressor.compression_stats(),
            CompressionStats {
                original_bytes: total,
                compressed_bytes: total,
                compressed_buffers: 0,
                skipped_buffers: 4,
            }
        );
    }
    Ok(())
}

#[test]
fn events_and_checkpoint_barriers_are_never_compressed() -> Result<()> {
    for codec in CODECS {
        let config = CompressionConfig::new(codec);
        let compressor = BufferCompressor::new(config)?;
        let decoder = BufferDecompressor::new(config);
        let barrier = CheckpointBarrier {
            id: 7,
            timestamp: 0,
            options: BarrierOptions::Aligned,
        };
        for (event, priority) in [
            (NetworkEvent::Task(Bytes::from(vec![0; 16384])), false),
            (NetworkEvent::Barrier(barrier), false),
            (NetworkEvent::Barrier(barrier.as_unaligned()), true),
            (NetworkEvent::EndOfPartition, false),
        ] {
            let input = EventSerializer::to_buffer(&event, priority);
            let ptr = input.as_slice().as_ptr();
            let mut output = decoder.decompress(compressor.compress(input)?)?;
            assert_eq!(output.as_slice().as_ptr(), ptr);
            assert_eq!(EventSerializer::from_buffer(&output)?, event);
            output.compressed = true;
            reject(decoder.decompress(output));
        }
        assert_eq!(compressor.compression_stats(), CompressionStats::default());
    }
    Ok(())
}

fn marked(bytes: &[u8]) -> Buffer {
    let mut buffer = owned_buffer(bytes.to_vec(), DataType::DataBuffer);
    buffer.compressed = true;
    buffer
}

#[test]
fn corrupt_truncated_and_forged_buffers_fail_even_with_a_valid_checksum() -> Result<()> {
    for codec in CODECS {
        let config = CompressionConfig::new(codec);
        let compressor = BufferCompressor::new(config)?;
        let decoder = BufferDecompressor::new(config);
        let block = compressor.compress(owned_buffer(vec![8; 4096], DataType::DataBuffer))?;
        let bytes = block.as_slice();
        assert!(block.compressed);
        for i in 0..bytes.len() {
            reject(decoder.decompress(marked(&bytes[..i])));
            for bit in 0..8 {
                let mut corrupt = bytes.to_vec();
                corrupt[i] ^= 1 << bit;
                reject(decoder.decompress(marked(&corrupt)));
            }
        }
        let limited = BufferDecompressor::new(CompressionConfig {
            max_decompressed_size: 4095,
            ..config
        });
        reject(limited.decompress(block.clone()));
        let forged = |offset: usize, value: &[u8]| {
            let mut body = bytes[..bytes.len() - 4].to_vec();
            body[offset..offset + value.len()].copy_from_slice(value);
            body.extend_from_slice(&crc32(&body).to_be_bytes());
            reject(decoder.decompress(marked(&body)));
        };
        for size in [0, 1, 4095, 4097, u32::MAX] {
            forged(5, &size.to_le_bytes());
        }
        forged(1, &u32::MAX.to_le_bytes());
        forged(0, &[0]);
        forged(0, &[255]);
        forged(9, &[0, 0, 0, 0]);
    }
    Ok(())
}

#[test]
fn invalid_configuration_fails_before_use() {
    for ratio in [-0.1, 1.1, f64::NAN, f64::INFINITY] {
        let config = CompressionConfig {
            min_compression_ratio: ratio,
            ..CompressionConfig::default()
        };
        assert_eq!(config.validate().unwrap_err().code, ErrorCode::Config);
    }
    for config in [
        CompressionConfig {
            zstd_level: i32::MAX,
            ..CompressionConfig::new(CompressionCodec::Zstd)
        },
        CompressionConfig {
            max_decompressed_size: 0,
            ..CompressionConfig::default()
        },
    ] {
        assert_eq!(
            BufferCompressor::new(config).unwrap_err().code,
            ErrorCode::Config
        );
    }
}
