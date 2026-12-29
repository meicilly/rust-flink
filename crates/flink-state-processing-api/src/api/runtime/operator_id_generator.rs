use flink_core::OperatorID;

/// Generates the runtime ID used by Flink's stream graph for a user UID.
pub struct OperatorIDGenerator;

impl OperatorIDGenerator {
    /// MurmurHash3 x64 128 over the UTF-8 bytes, with seed zero. Guava's
    /// HashCode.asBytes() emits the two result words in little-endian order.
    pub fn from_uid(uid: &str) -> OperatorID {
        let mut h1 = 0u64;
        let mut h2 = 0u64;
        let mut blocks = uid.as_bytes().chunks_exact(16);
        for block in &mut blocks {
            let (k1, k2) = mix_block(block);
            h1 ^= k1;
            h1 = h1
                .rotate_left(27)
                .wrapping_add(h2)
                .wrapping_mul(5)
                .wrapping_add(0x52dce729);
            h2 ^= k2;
            h2 = h2
                .rotate_left(31)
                .wrapping_add(h1)
                .wrapping_mul(5)
                .wrapping_add(0x38495ab5);
        }

        // The tail mixes only the input words. A missing word mixes to zero.
        let mut tail = [0; 16];
        tail[..blocks.remainder().len()].copy_from_slice(blocks.remainder());
        let (k1, k2) = mix_block(&tail);
        h1 ^= k1 ^ uid.len() as u64;
        h2 ^= k2 ^ uid.len() as u64;
        h1 = h1.wrapping_add(h2);
        h2 = h2.wrapping_add(h1);
        h1 = fmix(h1);
        h2 = fmix(h2);
        h1 = h1.wrapping_add(h2);
        h2 = h2.wrapping_add(h1);

        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&h1.to_le_bytes());
        bytes[8..].copy_from_slice(&h2.to_le_bytes());
        OperatorID::from_bytes(bytes)
    }
}

fn mix_block(block: &[u8]) -> (u64, u64) {
    const C1: u64 = 0x87c37b91114253d5;
    const C2: u64 = 0x4cf5ad432745937f;
    let k1 = u64::from_le_bytes(block[..8].try_into().unwrap());
    let k2 = u64::from_le_bytes(block[8..].try_into().unwrap());
    (
        k1.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2),
        k2.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1),
    )
}

fn fmix(mut word: u64) -> u64 {
    word = (word ^ (word >> 33)).wrapping_mul(0xff51afd7ed558ccd);
    word = (word ^ (word >> 33)).wrapping_mul(0xc4ceb9fe1a85ec53);
    word ^ (word >> 33)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn murmur3_x64_128_seed_zero_vectors() {
        for (uid, hex) in [
            ("", "00000000000000000000000000000000"),
            ("foo", "6145f501578671e2877dba2be487af7e"),
            ("flink-状态🌊", "2adb4d6cdce1d7979c2bfe6ad5c11a8f"),
            ("1234567890abcdef", "0179e13b7af6573d8008000f774ae404"),
            (
                "The quick brown fox jumps over the lazy dog",
                "6c1b07bc7bbc4be347939ac4a93c437a",
            ),
        ] {
            assert_eq!(OperatorIDGenerator::from_uid(uid).to_string(), hex);
        }
    }
}
