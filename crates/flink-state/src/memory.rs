//! Managed memory is reserved once per shared resource and returned on last drop.
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    any::Any,
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Weak,
    },
};

type Shared = dyn Any + Send + Sync;

pub struct MemoryManager {
    total: u64,
    available: Arc<AtomicU64>,
    shared: Mutex<HashMap<String, Weak<Shared>>>,
}

pub struct MemoryReservation {
    available: Arc<AtomicU64>,
    size: u64,
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.available.fetch_add(self.size, Ordering::AcqRel);
    }
}

/// The handle drops before its reservation, including on initialization errors.
pub struct OpaqueMemoryResource<T> {
    handle: T,
    reservation: MemoryReservation,
}

impl<T> OpaqueMemoryResource<T> {
    pub fn resource_handle(&self) -> &T {
        &self.handle
    }
    pub fn size(&self) -> u64 {
        self.reservation.size
    }
}

impl MemoryManager {
    pub fn new(total: u64) -> Self {
        Self {
            total,
            available: Arc::new(AtomicU64::new(total)),
            shared: Mutex::default(),
        }
    }
    pub fn memory_size(&self) -> u64 {
        self.total
    }
    pub fn available_memory(&self) -> u64 {
        self.available.load(Ordering::Acquire)
    }
    pub fn reserve_memory(&self, size: u64) -> Result<MemoryReservation> {
        self.available
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |free| {
                free.checked_sub(size)
            })
            .map_err(|_| RhError::new(ErrorCode::Backpressure, "managed memory exhausted"))?;
        Ok(MemoryReservation {
            available: self.available.clone(),
            size,
        })
    }

    /// Initializers are serialized and must not recursively acquire a shared resource.
    pub fn shared_resource<T: Any + Send + Sync>(
        &self,
        name: &str,
        size: u64,
        init: impl FnOnce(u64) -> Result<T>,
    ) -> Result<Arc<OpaqueMemoryResource<T>>> {
        let mut shared = self.shared.lock();
        if let Some(resource) = shared.get(name).and_then(Weak::upgrade) {
            return resource
                .downcast::<OpaqueMemoryResource<T>>()
                .ok()
                .filter(|r| r.size() == size)
                .ok_or_else(|| {
                    RhError::new(ErrorCode::Config, "incompatible shared memory resource")
                });
        }
        let reservation = self.reserve_memory(size)?;
        let resource = Arc::new(OpaqueMemoryResource {
            handle: init(size)?,
            reservation,
        });
        let erased: Arc<Shared> = resource.clone();
        shared.insert(name.into(), Arc::downgrade(&erased));
        Ok(resource)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_memory_is_reserved_once_and_restored() -> Result<()> {
        let manager = MemoryManager::new(1024);
        let first = manager.shared_resource("cache", 768, Ok)?;
        let second = manager.shared_resource::<u64>("cache", 768, |_| unreachable!())?;
        assert!(Arc::ptr_eq(&first, &second));
        drop(first);
        assert_eq!(manager.available_memory(), 256);
        assert!(manager.reserve_memory(257).is_err());
        drop(second);
        assert!(manager
            .shared_resource::<()>("cache", 1024, |_| Err(RhError::new(
                ErrorCode::State,
                "init failed"
            )))
            .is_err());
        assert_eq!(manager.available_memory(), 1024);
        Ok(())
    }
}
