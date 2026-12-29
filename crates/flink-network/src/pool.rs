//! All accounting changes are made under one lock. Callbacks and task wakes
//! run outside it, including when a listener immediately drops its buffer.
use crate::wait::{wake_all, Waiter, Waiters};
use crate::{BufferListener, BufferPool, BufferProvider, NetworkBufferPool};
use async_trait::async_trait;
use flink_core::{Buffer, BufferRecycler, MemorySegment};
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::poll_fn;
use std::sync::{Arc, Mutex};
use std::task::Poll;

fn destroyed() -> RhError {
    RhError::new(ErrorCode::Cancelled, "buffer pool destroyed")
}

fn exhausted() -> RhError {
    RhError::new(ErrorCode::Backpressure, "insufficient network buffers")
}

#[derive(Clone)]
pub struct DefaultNetworkBufferPool {
    total: usize,
    size: usize,
    state: Arc<Mutex<Global>>,
}

#[derive(Default)]
struct Global {
    free: Vec<MemorySegment>,
    exclusive: HashSet<usize>,
    direct: HashSet<usize>,
    // Keep ownership even after lazy_destroy so that late returns cannot
    // credit a foreign segment to the global pool.
    leases: HashMap<usize, usize>,
    pools: BTreeMap<usize, Local>,
    next_id: usize,
    destroyed: bool,
    dispatching: bool,
}

#[derive(Default)]
struct Local {
    required: usize,
    max: usize,
    limit: usize,
    free: Vec<MemorySegment>,
    leased: usize,
    listeners: VecDeque<Arc<dyn BufferListener>>,
    waiters: Waiters,
}

impl Local {
    fn owned(&self) -> usize {
        self.leased + self.free.len()
    }

    fn ready(&self) -> bool {
        !self.free.is_empty() && self.listeners.is_empty()
    }
}

impl Global {
    fn required(&self) -> usize {
        self.exclusive.len() + self.pools.values().map(|p| p.required).sum::<usize>()
    }

    // As in NetworkBufferPool.redistributeBuffers, round cumulative shares
    // so that no segment is lost to integer division.
    fn redistribute(&mut self, total: usize) {
        let floating = total - self.required();
        let capacity = |p: &Local| (p.max - p.required).min(floating) as u128;
        let sum = self.pools.values().map(capacity).sum::<u128>();
        let distributable = sum.min(floating as u128);
        let (mut parts, mut assigned) = (0, 0);
        for pool in self.pools.values_mut() {
            parts += capacity(pool);
            let cumulative = (parts * distributable / sum.max(1)) as usize;
            pool.limit = pool.required + (cumulative - assigned);
            assigned = cumulative;
        }
        self.reclaim_excess();
    }

    fn reclaim_excess(&mut self) {
        for pool in self.pools.values_mut() {
            let keep = pool.limit.saturating_sub(pool.leased);
            if pool.free.len() > keep {
                self.free.extend(pool.free.drain(keep..));
            }
        }
    }

    // A local pool keeps one ready segment while it can still grow.
    fn refill(&mut self) {
        for pool in self.pools.values_mut() {
            if self.free.is_empty() {
                break;
            }
            if pool.free.is_empty() && pool.leased < pool.limit {
                pool.free.push(self.free.pop().unwrap());
            }
        }
    }

    fn local(&mut self, id: usize) -> Result<&mut Local> {
        self.pools.get_mut(&id).ok_or_else(destroyed)
    }
}

/// A local pool's required capacity is guaranteed. Remaining capacity is
/// shared between pools, and can shrink while buffers are still in flight.
pub struct LocalBufferPool {
    network: DefaultNetworkBufferPool,
    id: usize,
    required: usize,
    max: usize,
}

impl DefaultNetworkBufferPool {
    pub fn new(total_segments: usize, segment_size: usize) -> Result<Self> {
        if total_segments == 0
            || segment_size == 0
            || total_segments
                .checked_mul(segment_size)
                .is_none_or(|n| n > isize::MAX as usize)
        {
            return Err(RhError::new(ErrorCode::Config, "invalid network pool size"));
        }
        let free = (0..total_segments)
            .map(|_| MemorySegment::allocate(segment_size))
            .collect();
        Ok(Self {
            total: total_segments,
            size: segment_size,
            state: Arc::new(Mutex::new(Global {
                free,
                ..Global::default()
            })),
        })
    }

    pub fn is_destroyed(&self) -> bool {
        self.state.lock().unwrap().destroyed
    }

    /// Exclusive input credits are charged against the global minimum until
    /// explicitly returned. This non-blocking request succeeds atomically.
    pub fn request_unpooled_memory_segments(&self, count: usize) -> Result<Vec<MemorySegment>> {
        let mut state = self.state.lock().unwrap();
        if state.destroyed {
            return Err(destroyed());
        }
        let reclaimable: usize = state
            .pools
            .values()
            .map(|p| p.free.len().min(p.owned().saturating_sub(p.required)))
            .sum();
        if count > self.total - state.required() || count > state.free.len() + reclaimable {
            return Err(exhausted());
        }
        let mut needed = count.saturating_sub(state.free.len());
        let mut reclaimed = Vec::with_capacity(needed);
        for pool in state.pools.values_mut() {
            let n = needed
                .min(pool.free.len())
                .min(pool.owned().saturating_sub(pool.required));
            reclaimed.extend(pool.free.drain(pool.free.len() - n..));
            needed -= n;
        }
        state.free.extend(reclaimed);
        let at = state.free.len() - count;
        let segments = state.free.split_off(at);
        state.exclusive.extend(segments.iter().map(segment_id));
        state.redistribute(self.total);
        drop(state);
        self.dispatch();
        Ok(segments)
    }

    pub fn recycle_unpooled_memory_segments(&self, segments: Vec<MemorySegment>) {
        let mut state = self.state.lock().unwrap();
        for segment in segments {
            if state.exclusive.remove(&segment_id(&segment)) && !state.destroyed {
                state.free.push(segment);
            }
        }
        state.redistribute(self.total);
        drop(state);
        self.dispatch();
    }

    fn buffer(&self, id: usize, segment: MemorySegment) -> Buffer {
        let network = self.clone();
        Buffer::new(segment, Arc::new(move |s| network.recycle(id, s)))
    }

    fn recycle(&self, id: usize, segment: MemorySegment) {
        let mut state = self.state.lock().unwrap();
        let key = segment_id(&segment);
        if state.destroyed || state.leases.get(&key) != Some(&id) {
            return;
        }
        state.leases.remove(&key);
        if let Some(pool) = state.pools.get_mut(&id) {
            pool.leased -= 1;
            if pool.owned() < pool.limit {
                pool.free.push(segment);
            } else {
                state.free.push(segment);
            }
        } else {
            // A buffer may outlive its local pool.
            state.free.push(segment);
        }
        drop(state);
        self.dispatch();
    }

    fn dispatch(&self) {
        let mut state = self.state.lock().unwrap();
        if state.dispatching {
            return;
        }
        state.dispatching = true;
        loop {
            state.refill();
            let delivery = state.pools.iter_mut().find_map(|(&id, pool)| {
                if pool.free.is_empty() {
                    return None;
                }
                let listener = pool.listeners.pop_front()?;
                pool.leased += 1;
                Some((listener, id, pool.free.pop().unwrap()))
            });
            if let Some((listener, id, segment)) = delivery {
                state.leases.insert(segment_id(&segment), id);
                drop(state);
                // The listener owns the lease. Rejection drops it here and
                // re-enters recycle; the outer loop handles the next listener.
                listener.notify_buffer_available(self.buffer(id, segment));
                state = self.state.lock().unwrap();
            } else {
                let wakers = state
                    .pools
                    .values_mut()
                    .filter(|p| p.ready())
                    .flat_map(|p| p.waiters.take())
                    .collect();
                state.dispatching = false;
                drop(state);
                wake_all(wakers);
                return;
            }
        }
    }

    fn remove(&self, id: Option<usize>, shutdown: bool) {
        let mut state = self.state.lock().unwrap();
        let mut removed = match id {
            Some(id) => match state.pools.remove(&id) {
                Some(pool) => vec![pool],
                None => return,
            },
            None => std::mem::take(&mut state.pools).into_values().collect(),
        };
        state.destroyed |= shutdown;
        if state.destroyed {
            state.free.clear();
            state.leases.clear();
            state.exclusive.clear();
            state.direct.clear();
        } else {
            for pool in &mut removed {
                state.free.append(&mut pool.free);
            }
            state.redistribute(self.total);
        }
        drop(state);
        for mut pool in removed {
            for listener in pool.listeners {
                listener.notify_buffer_destroyed();
            }
            wake_all(pool.waiters.take());
        }
        self.dispatch();
    }
}

fn segment_id(segment: &MemorySegment) -> usize {
    segment.as_slice().as_ptr() as usize
}

impl NetworkBufferPool for DefaultNetworkBufferPool {
    fn segment_size(&self) -> usize {
        self.size
    }
    fn total_segments(&self) -> usize {
        self.total
    }
    fn available_segments(&self) -> usize {
        self.state.lock().unwrap().free.len()
    }

    fn request_pooled_memory_segment(&self) -> Option<MemorySegment> {
        let mut state = self.state.lock().unwrap();
        let segment = state.free.pop()?;
        state.direct.insert(segment_id(&segment));
        Some(segment)
    }

    fn recycle_pooled_memory_segment(&self, segment: MemorySegment) {
        let mut state = self.state.lock().unwrap();
        if !state.destroyed && state.direct.remove(&segment_id(&segment)) {
            state.free.push(segment);
        }
        drop(state);
        self.dispatch();
    }

    fn create_buffer_pool(&self, required: usize, max: usize) -> Result<Arc<dyn BufferPool>> {
        Ok(Arc::new(LocalBufferPool::new(self, required, max)?))
    }

    fn destroy_all_buffer_pools(&self) {
        self.remove(None, false);
    }
    fn destroy(&self) {
        self.remove(None, true);
    }
}

impl LocalBufferPool {
    pub fn new(network: &DefaultNetworkBufferPool, required: usize, max: usize) -> Result<Self> {
        if required == 0 || required > max {
            return Err(RhError::new(ErrorCode::Config, "invalid local pool limits"));
        }
        let mut state = network.state.lock().unwrap();
        if state.destroyed {
            return Err(destroyed());
        }
        if required > network.total - state.required() {
            return Err(exhausted());
        }
        let id = state.next_id;
        state.next_id += 1;
        state.pools.insert(
            id,
            Local {
                required,
                max,
                ..Local::default()
            },
        );
        state.redistribute(network.total);
        drop(state);
        network.dispatch();
        Ok(Self {
            network: network.clone(),
            id,
            required,
            max,
        })
    }
}

impl Drop for LocalBufferPool {
    fn drop(&mut self) {
        self.lazy_destroy();
    }
}

impl BufferRecycler for LocalBufferPool {
    fn recycle(&self, segment: MemorySegment) {
        self.network.recycle(self.id, segment);
    }
}

#[async_trait]
impl BufferProvider for LocalBufferPool {
    fn request_buffer(&self) -> Result<Option<Buffer>> {
        Ok(self
            .request_memory_segment()?
            .map(|s| self.network.buffer(self.id, s)))
    }

    fn request_memory_segment(&self) -> Result<Option<MemorySegment>> {
        let mut state = self.network.state.lock().unwrap();
        let pool = state.local(self.id)?;
        if !pool.ready() {
            return Ok(None);
        }
        let segment = pool.free.pop().unwrap();
        pool.leased += 1;
        state.leases.insert(segment_id(&segment), self.id);
        state.refill();
        Ok(Some(segment))
    }

    async fn available(&self) -> Result<()> {
        let waiter = Waiter::default();
        poll_fn(|cx| {
            waiter.arm(cx.waker());
            let mut state = self.network.state.lock().unwrap();
            let pool = state.local(self.id)?;
            if pool.ready() {
                Poll::Ready(Ok(()))
            } else {
                pool.waiters.register(&waiter);
                Poll::Pending
            }
        })
        .await
    }

    fn add_buffer_listener(&self, listener: Arc<dyn BufferListener>) -> bool {
        let mut state = self.network.state.lock().unwrap();
        let Ok(pool) = state.local(self.id) else {
            return false;
        };
        if pool.ready() {
            return false;
        }
        pool.listeners.push_back(listener);
        true
    }

    fn is_destroyed(&self) -> bool {
        !self
            .network
            .state
            .lock()
            .unwrap()
            .pools
            .contains_key(&self.id)
    }
}

impl BufferPool for LocalBufferPool {
    fn reserve_segments(&self, count: usize) -> Result<()> {
        if count > self.required {
            return Err(RhError::new(
                ErrorCode::Config,
                "reservation exceeds required segments",
            ));
        }
        let mut state = self.network.state.lock().unwrap();
        let needed = count.saturating_sub(state.local(self.id)?.owned());
        if needed > state.free.len() {
            return Err(exhausted());
        }
        let at = state.free.len() - needed;
        let reserved = state.free.split_off(at);
        state.local(self.id)?.free.extend(reserved);
        drop(state);
        self.network.dispatch();
        Ok(())
    }

    fn required_segments(&self) -> usize {
        self.required
    }
    fn max_segments(&self) -> usize {
        self.max
    }
    fn available_segments(&self) -> usize {
        self.network
            .state
            .lock()
            .unwrap()
            .pools
            .get(&self.id)
            .map_or(0, |p| p.free.len())
    }
    fn num_buffers(&self) -> usize {
        self.network
            .state
            .lock()
            .unwrap()
            .pools
            .get(&self.id)
            .map_or(0, |p| p.limit)
    }
    fn set_num_buffers(&self, count: usize) -> Result<()> {
        if count < self.required {
            return Err(RhError::new(ErrorCode::Config, "below required segments"));
        }
        let mut state = self.network.state.lock().unwrap();
        state.local(self.id)?.limit = count.min(self.max);
        state.reclaim_excess();
        drop(state);
        self.network.dispatch();
        Ok(())
    }

    fn lazy_destroy(&self) {
        self.network.remove(Some(self.id), false);
    }
}
