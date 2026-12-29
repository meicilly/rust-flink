use crate::{BlobService, PermanentBlobKey};
use async_trait::async_trait;
use bytes::Bytes;
use flink_core::JobID;
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::HashMap;
use std::sync::Mutex;

type Blobs = HashMap<(JobID, PermanentBlobKey), Bytes>;

/// Permanent keys are job-scoped and remain readable until close.
pub struct InMemoryBlobService {
    blobs: Mutex<Option<Blobs>>,
}

impl InMemoryBlobService {
    pub fn new() -> Self {
        Self {
            blobs: Mutex::new(Some(HashMap::new())),
        }
    }
}

impl Default for InMemoryBlobService {
    fn default() -> Self {
        Self::new()
    }
}

fn closed() -> RhError {
    RhError::new(ErrorCode::Cancelled, "blob service closed")
}

#[async_trait]
impl BlobService for InMemoryBlobService {
    fn port(&self) -> u16 {
        0
    }

    async fn put_permanent(&self, job: JobID, data: Bytes) -> Result<PermanentBlobKey> {
        let key = PermanentBlobKey {
            hash: blob_digest(&data),
            random: *JobID::new().as_bytes(),
        };
        self.blobs
            .lock()
            .unwrap()
            .as_mut()
            .ok_or_else(closed)?
            .insert((job, key), data);
        Ok(key)
    }

    async fn get_permanent(&self, job: JobID, key: PermanentBlobKey) -> Result<Bytes> {
        self.blobs
            .lock()
            .unwrap()
            .as_ref()
            .ok_or_else(closed)?
            .get(&(job, key))
            .cloned()
            .ok_or_else(|| RhError::new(ErrorCode::Io, "permanent blob not found"))
    }

    async fn close(&self) -> Result<()> {
        self.blobs.lock().unwrap().take();
        Ok(())
    }
}

// Flink BlobUtils uses the 20-byte SHA-1 of the content as part of the key.
// This is a wire-format checksum only. Process full blocks without copying
// the blob into a second allocation.
fn blob_digest(bytes: &[u8]) -> [u8; 20] {
    let mut state = [
        0x67452301u32,
        0xefcdab89,
        0x98badcfe,
        0x10325476,
        0xc3d2e1f0,
    ];
    let blocks = bytes.chunks_exact(64);
    let tail = blocks.remainder();
    let mut padding = [0u8; 128];
    let end = if tail.len() < 56 { 64 } else { 128 };
    padding[..tail.len()].copy_from_slice(tail);
    padding[tail.len()] = 0x80;
    padding[end - 8..end].copy_from_slice(&(bytes.len() as u64).wrapping_mul(8).to_be_bytes());

    for block in blocks.chain(padding[..end].chunks_exact(64)) {
        let mut words = [0u32; 80];
        for (word, chunk) in words.iter_mut().zip(block.chunks_exact(4)) {
            *word = u32::from_be_bytes(chunk.try_into().unwrap());
        }
        for i in 16..80 {
            words[i] = (words[i - 3] ^ words[i - 8] ^ words[i - 14] ^ words[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = state;
        for (i, word) in words.into_iter().enumerate() {
            let (f, k) = match i {
                0..20 => ((b & c) | (!b & d), 0x5a827999),
                20..40 => (b ^ c ^ d, 0x6ed9eba1),
                40..60 => ((b & c) | (b & d) | (c & d), 0x8f1bbcdc),
                _ => (b ^ c ^ d, 0xca62c1d6),
            };
            let next = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(word);
            [a, b, c, d, e] = [next, a, b.rotate_left(30), c, d];
        }
        for (sum, word) in state.iter_mut().zip([a, b, c, d, e]) {
            *sum = sum.wrapping_add(word);
        }
    }
    let mut digest = [0; 20];
    for (out, word) in digest.chunks_exact_mut(4).zip(state) {
        out.copy_from_slice(&word.to_be_bytes());
    }
    digest
}
