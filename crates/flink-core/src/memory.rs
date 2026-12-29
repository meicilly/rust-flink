use rh_common_error::{ErrorCode, Result, RhError};
use std::{ops::Range, sync::Arc};

/// Exclusive storage until a buffer leases the segment.
#[derive(Debug, Default)]
pub struct MemorySegment(Vec<u8>);

impl MemorySegment {
    pub fn allocate(size: usize) -> Self {
        Self(vec![0; size])
    }
    pub fn from_vec(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }
    pub fn size(&self) -> usize {
        self.0.len()
    }
    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.0
    }
}

pub trait BufferRecycler: Send + Sync {
    fn recycle(&self, segment: MemorySegment);
}

impl<F: Fn(MemorySegment) + Send + Sync> BufferRecycler for F {
    fn recycle(&self, segment: MemorySegment) {
        self(segment);
    }
}

struct Lease {
    segment: MemorySegment,
    recycler: Arc<dyn BufferRecycler>,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.recycler.recycle(std::mem::take(&mut self.segment));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataType {
    DataBuffer,
    EventBuffer,
    PrioritizedEventBuffer,
    AlignedCheckpointBarrier,
    TimeoutableAlignedCheckpointBarrier,
    RecoveryCompletion,
    EndOfSegment,
    DataBufferWithClearEnd,
    EndOfData,
    EndOfPartition,
    RecoveryMetadata,
    AlignedWatermarkEvent,
    UnalignedWatermarkEvent,
}

/// Each view owns one reference. Only the final drop returns the full segment.
#[derive(Clone)]
pub struct Buffer {
    lease: Arc<Lease>,
    range: Range<usize>,
    pub data_type: DataType,
    pub compressed: bool,
}

impl Buffer {
    pub fn new(segment: MemorySegment, recycler: Arc<dyn BufferRecycler>) -> Self {
        Self {
            range: 0..segment.size(),
            lease: Arc::new(Lease { segment, recycler }),
            data_type: DataType::DataBuffer,
            compressed: false,
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.lease.segment.as_slice()[self.range.clone()]
    }
    pub fn readable_bytes(&self) -> usize {
        self.range.len()
    }
    pub fn ref_count(&self) -> usize {
        Arc::strong_count(&self.lease)
    }

    pub fn try_as_mut_slice(&mut self) -> Option<&mut [u8]> {
        Some(&mut Arc::get_mut(&mut self.lease)?.segment.as_mut_slice()[self.range.clone()])
    }

    pub fn slice(&self, range: Range<usize>) -> Result<Self> {
        if range.start > range.end || range.end > self.readable_bytes() {
            return Err(RhError::new(
                ErrorCode::Network,
                "buffer view out of bounds",
            ));
        }
        Ok(Self {
            range: self.range.start + range.start..self.range.start + range.end,
            ..self.clone()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn last_nested_view_returns_original_allocation_once() -> Result<()> {
        let (tx, rx) = mpsc::channel();
        let segment = MemorySegment::from_vec(vec![1, 2, 3, 4, 5]);
        let ptr = segment.as_slice().as_ptr();
        let mut buffer = Buffer::new(segment, Arc::new(move |s| tx.send(s).unwrap()));
        let clone = buffer.clone();
        let slice = buffer.slice(1..5)?.slice(1..3)?;
        assert_eq!(buffer.ref_count(), 3);
        assert_eq!(slice.as_slice().as_ptr(), ptr.wrapping_add(2));
        assert_eq!(slice.as_slice(), &[3, 4]);
        assert!(buffer.try_as_mut_slice().is_none());
        assert!(slice.slice(0..3).is_err());
        drop(buffer);
        drop(clone);
        assert!(rx.try_recv().is_err());
        std::thread::spawn(move || drop(slice)).join().unwrap();
        let returned = rx.try_recv().unwrap();
        assert_eq!(returned.as_slice().as_ptr(), ptr);
        assert_eq!(returned.size(), 5);
        assert!(rx.try_recv().is_err());
        Ok(())
    }

    #[test]
    fn mutation_requires_exclusive_ownership() {
        let mut buf = Buffer::new(MemorySegment::allocate(1), Arc::new(drop));
        let other = buf.clone();
        assert!(buf.try_as_mut_slice().is_none());
        drop(other);
        buf.try_as_mut_slice().unwrap()[0] = 10;
        assert_eq!(buf.as_slice(), &[10]);
    }
}
