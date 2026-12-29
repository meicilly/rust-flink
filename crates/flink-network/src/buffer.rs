use async_trait::async_trait;
use flink_core::{Buffer, BufferRecycler, DataType, MemorySegment};
use rh_common_error::Result;
use std::sync::Arc;

// Compression, credit accounting and checkpoint FIFOs must agree on which
// buffers carry data. Every other type is an uncompressed, credit-free event.
pub(crate) fn is_data(kind: DataType) -> bool {
    matches!(
        kind,
        DataType::DataBuffer | DataType::DataBufferWithClearEnd
    )
}

pub trait BufferListener: Send + Sync {
    /// Return false if the buffer could not be accepted.
    fn notify_buffer_available(&self, buffer: Buffer) -> bool;
    fn notify_buffer_destroyed(&self);
}

#[async_trait]
pub trait BufferProvider: Send + Sync {
    /// None signals temporary buffer exhaustion.
    fn request_buffer(&self) -> Result<Option<Buffer>>;
    fn request_memory_segment(&self) -> Result<Option<MemorySegment>>;
    async fn available(&self) -> Result<()>;
    fn add_buffer_listener(&self, listener: Arc<dyn BufferListener>) -> bool;
    fn is_destroyed(&self) -> bool;
}

pub trait BufferPool: BufferProvider + BufferRecycler {
    fn reserve_segments(&self, count: usize) -> Result<()>;
    fn required_segments(&self) -> usize;
    fn max_segments(&self) -> usize;
    fn available_segments(&self) -> usize;
    fn num_buffers(&self) -> usize;
    fn set_num_buffers(&self, count: usize) -> Result<()>;
    fn lazy_destroy(&self);
}

pub trait NetworkBufferPool: Send + Sync {
    fn segment_size(&self) -> usize;
    fn total_segments(&self) -> usize;
    fn available_segments(&self) -> usize;
    fn request_pooled_memory_segment(&self) -> Option<MemorySegment>;
    fn recycle_pooled_memory_segment(&self, segment: MemorySegment);
    fn create_buffer_pool(&self, required: usize, max: usize) -> Result<Arc<dyn BufferPool>>;
    fn destroy_all_buffer_pools(&self);
    fn destroy(&self);
}
