use super::*;
use flink_core::{Buffer, BufferRecycler, MemorySegment};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
};

#[derive(Default)]
struct Listener {
    reject: bool,
    calls: AtomicUsize,
    destroyed: AtomicUsize,
    buffer: Mutex<Option<Buffer>>,
}

impl BufferListener for Listener {
    fn notify_buffer_available(&self, buffer: Buffer) -> bool {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.reject {
            return false;
        }
        *self.buffer.lock().unwrap() = Some(buffer);
        true
    }

    fn notify_buffer_destroyed(&self) {
        self.destroyed.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn validates_limits_and_reservations_are_atomic() -> Result<()> {
    for (count, size) in [(0, 4), (1, 0), (usize::MAX, 2)] {
        assert_eq!(
            error_code(DefaultNetworkBufferPool::new(count, size)),
            ErrorCode::Config
        );
    }
    let global = DefaultNetworkBufferPool::new(3, 16)?;
    assert_eq!((global.total_segments(), global.segment_size()), (3, 16));
    for (required, max) in [(0, 1), (2, 1)] {
        assert_eq!(
            error_code(global.create_buffer_pool(required, max)),
            ErrorCode::Config
        );
    }
    let local = global.create_buffer_pool(2, 3)?;
    assert_eq!(
        error_code(global.create_buffer_pool(2, 2)),
        ErrorCode::Backpressure
    );
    assert_eq!(error_code(local.reserve_segments(3)), ErrorCode::Config);
    assert_eq!(error_code(local.set_num_buffers(1)), ErrorCode::Config);
    let direct = global.request_pooled_memory_segment().unwrap();
    let other = global.request_pooled_memory_segment().unwrap();
    assert!(global.request_pooled_memory_segment().is_none());
    assert_eq!(
        error_code(local.reserve_segments(2)),
        ErrorCode::Backpressure
    );
    assert_eq!(local.available_segments(), 1);
    global.recycle_pooled_memory_segment(direct);
    local.reserve_segments(2)?;
    local.reserve_segments(2)?;
    assert_eq!(local.available_segments(), 2);
    global.recycle_pooled_memory_segment(other);
    global.recycle_pooled_memory_segment(MemorySegment::allocate(16));
    drop(local);
    assert_eq!(global.available_segments(), 3);
    Ok(())
}

#[test]
fn exclusive_credits_redistribute_floating_segments_and_reclaim_excess() -> Result<()> {
    let global = DefaultNetworkBufferPool::new(8, 8)?;
    let a = global.create_buffer_pool(2, 6)?;
    let b = global.create_buffer_pool(2, 6)?;
    assert_eq!(
        (a.required_segments(), a.max_segments(), a.num_buffers()),
        (2, 6, 4)
    );
    assert_eq!(b.num_buffers(), 4);
    let exclusive = global.request_unpooled_memory_segments(2)?;
    assert_eq!((a.num_buffers(), b.num_buffers()), (3, 3));
    assert_eq!(
        error_code(global.request_unpooled_memory_segments(3)),
        ErrorCode::Backpressure
    );
    let held = (0..3)
        .map(|_| a.request_buffer().unwrap().unwrap())
        .collect::<Vec<_>>();
    assert!(a.request_buffer()?.is_none());
    global.recycle_unpooled_memory_segments(exclusive);
    assert_eq!((a.num_buffers(), b.num_buffers()), (4, 4));
    drop(held);
    assert_eq!(a.available_segments(), 4);
    let all_floating = global.request_unpooled_memory_segments(4)?;
    assert_eq!(
        (a.num_buffers(), b.num_buffers(), a.available_segments()),
        (2, 2, 2)
    );
    global.recycle_unpooled_memory_segments(all_floating);
    b.lazy_destroy();
    assert_eq!(a.num_buffers(), 6);
    a.lazy_destroy();
    assert_eq!(global.available_segments(), 8);
    Ok(())
}

#[test]
fn resize_with_outstanding_leases_returns_excess_and_wakes_on_growth() -> Result<()> {
    let global = DefaultNetworkBufferPool::new(4, 8)?;
    let pool = global.create_buffer_pool(1, 3)?;
    let lease = pool.request_memory_segment()?.unwrap();
    let another = pool.request_buffer()?.unwrap();
    pool.set_num_buffers(1)?;
    assert_eq!(pool.available_segments(), 0);
    pool.recycle(lease);
    assert_eq!(global.available_segments(), 3);
    let probe = Probe::new();
    let mut ready = pool.available();
    probe.pending(&mut ready);
    pool.set_num_buffers(100)?;
    probe.wait();
    run(ready)?;
    assert_eq!(pool.num_buffers(), 3);
    drop(another);
    assert_eq!(pool.available_segments(), 2);
    Ok(())
}

#[test]
fn final_slice_returns_full_segment_and_wakes_all_live_waiters() -> Result<()> {
    let global = DefaultNetworkBufferPool::new(1, 16)?;
    let pool = LocalBufferPool::new(&global, 1, 1)?;
    let buffer = pool.request_buffer()?.unwrap();
    let last = buffer.slice(2..5)?;
    drop(buffer);
    let (a, b, cancelled) = (Probe::new(), Probe::new(), Probe::new());
    let (mut first, mut second, mut abandoned) =
        (pool.available(), pool.available(), pool.available());
    a.pending(&mut first);
    a.pending(&mut first);
    b.pending(&mut second);
    cancelled.pending(&mut abandoned);
    drop(abandoned);
    pool.recycle(MemorySegment::allocate(16));
    assert!(pool.request_buffer()?.is_none());
    std::thread::spawn(move || drop(last)).join().unwrap();
    a.wait();
    b.wait();
    assert!(a.signal.try_recv().is_err());
    assert!(cancelled.signal.try_recv().is_err());
    run(first)?;
    run(second)?;
    assert_eq!(pool.request_buffer()?.unwrap().readable_bytes(), 16);
    Ok(())
}

#[test]
fn listeners_have_fifo_precedence_and_can_reject_without_deadlock() -> Result<()> {
    let global = DefaultNetworkBufferPool::new(1, 8)?;
    let pool = global.create_buffer_pool(1, 1)?;
    let reject = Arc::new(Listener {
        reject: true,
        ..Listener::default()
    });
    let accept = Arc::new(Listener::default());
    assert!(!pool.add_buffer_listener(accept.clone()));
    let buffer = pool.request_buffer()?.unwrap();
    assert!(pool.add_buffer_listener(reject.clone()));
    assert!(pool.add_buffer_listener(accept.clone()));
    let probe = Probe::new();
    let mut available = pool.available();
    probe.pending(&mut available);
    drop(buffer);
    assert_eq!(reject.calls.load(Ordering::SeqCst), 1);
    assert_eq!(accept.calls.load(Ordering::SeqCst), 1);
    assert!(probe.signal.try_recv().is_err());
    assert!(pool.request_buffer()?.is_none());
    drop(accept.buffer.lock().unwrap().take());
    probe.wait();
    run(available)
}

#[test]
fn lazy_destroy_notifies_once_and_late_returns_go_to_the_network() -> Result<()> {
    let global = DefaultNetworkBufferPool::new(1, 8)?;
    let pool = global.create_buffer_pool(1, 1)?;
    let lease = pool.request_buffer()?.unwrap();
    let listener = Arc::new(Listener::default());
    assert!(pool.add_buffer_listener(listener.clone()));
    let mut ready = pool.available();
    let probe = Probe::new();
    probe.pending(&mut ready);
    pool.lazy_destroy();
    pool.lazy_destroy();
    probe.wait();
    assert_eq!(error_code(run(ready)), ErrorCode::Cancelled);
    assert!(pool.is_destroyed());
    assert_eq!(error_code(pool.request_buffer()), ErrorCode::Cancelled);
    assert!(!pool.add_buffer_listener(listener.clone()));
    assert_eq!(listener.destroyed.load(Ordering::SeqCst), 1);
    pool.recycle(MemorySegment::allocate(8));
    assert_eq!(global.available_segments(), 0);
    let replacement = global.create_buffer_pool(1, 1)?;
    assert!(replacement.request_buffer()?.is_none());
    drop(lease);
    assert_eq!(replacement.available_segments(), 1);
    global.destroy_all_buffer_pools();
    assert!(replacement.is_destroyed());
    assert!(!global.is_destroyed());
    assert_eq!(global.available_segments(), 1);
    let late = global.request_pooled_memory_segment().unwrap();
    global.destroy();
    global.destroy();
    global.recycle_pooled_memory_segment(late);
    assert!(global.is_destroyed());
    assert_eq!(global.available_segments(), 0);
    assert_eq!(
        error_code(global.create_buffer_pool(1, 1)),
        ErrorCode::Cancelled
    );
    assert_eq!(
        error_code(global.request_unpooled_memory_segments(1)),
        ErrorCode::Cancelled
    );
    Ok(())
}
