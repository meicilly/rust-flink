//! Loopback TCP ports shared by tests in this process.
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::HashSet,
    net::TcpListener,
    sync::{LazyLock, Mutex, MutexGuard},
};

static LEASED: LazyLock<Mutex<HashSet<u16>>> = LazyLock::new(Mutex::default);

fn leased_ports() -> MutexGuard<'static, HashSet<u16>> {
    LEASED.lock().unwrap_or_else(|error| error.into_inner())
}

#[cfg(test)]
pub(crate) fn is_leased(port: u16) -> bool {
    leased_ports().contains(&port)
}

pub struct PortAllocator;

impl PortAllocator {
    /// Leave the port bindable by the service while excluding other leases.
    /// For an atomic handoff of the socket, use [Self::reserve_listener].
    pub fn allocate_one() -> Result<PortLease> {
        let (lease, _) = Self::reserve_listener()?;
        Ok(lease)
    }

    /// A failed allocation drops all earlier leases in this batch.
    pub fn allocate_many(count: usize) -> Result<Vec<PortLease>> {
        (0..count).map(|_| Self::allocate_one()).collect()
    }

    /// Keep both the process-wide lease and the OS reservation alive.
    pub fn reserve_listener() -> Result<(PortLease, TcpListener)> {
        // The kernel may suggest a number that is leased but not yet bound.
        for _ in 0..128 {
            let listener = TcpListener::bind("127.0.0.1:0")?;
            let port = listener.local_addr()?.port();
            if leased_ports().insert(port) {
                return Ok((PortLease { port }, listener));
            }
        }
        Err(RhError::new(
            ErrorCode::Network,
            "could not find an unleased loopback port",
        ))
    }
}

/// A process-local reservation. Keep this guard until the service is done.
#[derive(Debug)]
#[must_use = "dropping the lease makes this port available to other tests"]
pub struct PortLease {
    port: u16,
}

impl PortLease {
    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn release(self) {
        drop(self);
    }

    /// Return the number without retaining its reservation.
    pub fn into_port(self) -> u16 {
        self.port
    }
}

impl Drop for PortLease {
    fn drop(&mut self) {
        leased_ports().remove(&self.port);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::Barrier, thread};

    #[test]
    fn concurrent_leases_are_distinct() -> Result<()> {
        const WORKERS: usize = 64;
        let start = Barrier::new(WORKERS);
        let leases = thread::scope(|scope| {
            let workers: Vec<_> = (0..WORKERS)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        PortAllocator::allocate_one()
                    })
                })
                .collect();
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect::<Result<Vec<_>>>()
        })?;
        let ports: HashSet<_> = leases.iter().map(PortLease::port).collect();
        assert_eq!(ports.len(), WORKERS);
        assert!(!ports.contains(&0));
        assert!(ports.is_subset(&leased_ports()));
        Ok(())
    }

    #[test]
    fn batch_ports_can_be_bound_and_drop_returns_them() -> Result<()> {
        assert!(PortAllocator::allocate_many(0)?.is_empty());
        let leases = PortAllocator::allocate_many(4)?;
        let listeners = leases
            .iter()
            .map(|lease| TcpListener::bind(("127.0.0.1", lease.port())))
            .collect::<std::io::Result<Vec<_>>>()?;
        drop(leases);
        // Retaining the sockets keeps another test from re-leasing these numbers.
        for listener in listeners {
            assert!(!leased_ports().contains(&listener.local_addr()?.port()));
        }
        Ok(())
    }

    #[test]
    fn listener_and_lease_have_independent_lifetimes() -> Result<()> {
        let (lease, listener) = PortAllocator::reserve_listener()?;
        let address = listener.local_addr()?;
        assert_eq!(lease.port(), address.port());
        assert!(TcpListener::bind(address).is_err());
        lease.release();
        assert!(!leased_ports().contains(&address.port()));
        assert!(TcpListener::bind(address).is_err());

        let (lease, listener) = PortAllocator::reserve_listener()?;
        let port = lease.into_port();
        assert_eq!(port, listener.local_addr()?.port());
        assert!(!leased_ports().contains(&port));
        Ok(())
    }
}
