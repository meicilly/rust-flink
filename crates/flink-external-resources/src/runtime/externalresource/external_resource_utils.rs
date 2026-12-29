use super::SlotResourceProvider;
use crate::{ExternalResourceDriver, ResourceHandle};
use flink_core::{AllocationID, ResourceID};
use flink_runtime_control::SlotAssignment;
use parking_lot::RwLock;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    sync::Arc,
};

type SlotResources = BTreeMap<String, Vec<ResourceHandle>>;

#[derive(Debug)]
struct Allocation {
    id: AllocationID,
    resources: SlotResources,
}

#[derive(Debug, Default)]
pub(super) struct RegistryState {
    available: BTreeMap<String, VecDeque<ResourceHandle>>,
    slots: BTreeMap<u32, Allocation>,
}

impl RegistryState {
    pub(super) fn resources(&self, index: u32, id: AllocationID) -> Result<&SlotResources> {
        let allocation = self.slots.get(&index).ok_or_else(|| {
            RhError::new(ErrorCode::State, format!("slot {index} is not allocated"))
        })?;
        if allocation.id != id {
            return Err(RhError::new(
                ErrorCode::Fencing,
                format!("allocation {id} does not own slot {index}"),
            ));
        }
        Ok(&allocation.resources)
    }
}

/// One TaskManager's discovered devices and their current slot reservations.
#[derive(Debug)]
pub struct ExternalResourceRegistry {
    resource_id: ResourceID,
    num_slots: u32,
    state: Arc<RwLock<RegistryState>>,
}

impl ExternalResourceRegistry {
    pub fn new(resource_id: ResourceID, num_slots: u32) -> Result<Self> {
        if resource_id.resource_id.trim().is_empty() || num_slots == 0 {
            return Err(RhError::new(
                ErrorCode::Config,
                "expected a TaskManager ID and a positive slot count",
            ));
        }
        Ok(Self {
            resource_id,
            num_slots,
            state: Arc::default(),
        })
    }

    /// Discover once per type at startup. A failed or duplicate registration
    /// cannot replace a pool or make a reserved device available again.
    pub fn register_driver(
        &mut self,
        name: &str,
        driver: &dyn ExternalResourceDriver,
        amount: i64,
    ) -> Result<usize> {
        if name.trim().is_empty() || amount <= 0 {
            return Err(RhError::new(
                ErrorCode::Config,
                "expected a resource name and a positive discovery amount",
            ));
        }
        if self.state.read().available.contains_key(name) {
            return Err(RhError::new(
                ErrorCode::State,
                format!("resource {name} is already registered"),
            ));
        }

        let handles = driver.retrieve_resource_info(amount)?;
        let count = handles.len();
        if count as i64 > amount {
            return Err(RhError::new(
                ErrorCode::State,
                format!("{name} driver returned {count} devices for a request of {amount}"),
            ));
        }
        let mut indexes = HashSet::new();
        for handle in &handles {
            let index = handle.index();
            if index.trim().is_empty() || !indexes.insert(index.trim()) {
                return Err(RhError::new(
                    ErrorCode::State,
                    format!("empty or duplicate {name} device index {index:?}"),
                ));
            }
        }
        self.state
            .write()
            .available
            .insert(name.into(), handles.into());
        Ok(count)
    }

    /// An unknown type is distinct from a registered pool with no free devices.
    pub fn available_count(&self, name: &str) -> Option<usize> {
        self.state.read().available.get(name).map(VecDeque::len)
    }

    fn check_slot(&self, slot: &SlotAssignment) -> Result<()> {
        if slot.resource_id != self.resource_id {
            return Err(RhError::new(
                ErrorCode::Fencing,
                format!(
                    "slot belongs to TaskManager {}, expected {}",
                    slot.resource_id, self.resource_id
                ),
            ));
        }
        if slot.slot_index >= self.num_slots {
            return Err(RhError::new(
                ErrorCode::State,
                format!(
                    "slot {} out of range for {} slots",
                    slot.slot_index, self.num_slots
                ),
            ));
        }
        Ok(())
    }

    /// Reserve all requested types as one operation, in discovery order.
    pub fn allocate_slot(
        &self,
        slot: &SlotAssignment,
        quotas: &BTreeMap<String, usize>,
    ) -> Result<()> {
        self.check_slot(slot)?;
        let mut state = self.state.write();
        let index = slot.slot_index;
        if state.slots.contains_key(&index) {
            return Err(RhError::new(
                ErrorCode::State,
                format!("slot {index} is already allocated"),
            ));
        }
        if state.slots.values().any(|a| a.id == slot.allocation_id) {
            return Err(RhError::new(
                ErrorCode::Fencing,
                format!(
                    "allocation {} already owns another slot",
                    slot.allocation_id
                ),
            ));
        }

        // Validate the entire request under the same lock as the subsequent drains.
        for (name, &amount) in quotas {
            if amount == 0 {
                return Err(RhError::new(
                    ErrorCode::Config,
                    format!("{name} quota must be positive"),
                ));
            }
            let available = state
                .available
                .get(name)
                .ok_or_else(|| {
                    RhError::new(ErrorCode::State, format!("unregistered resource {name}"))
                })?
                .len();
            if amount > available {
                return Err(RhError::new(
                    ErrorCode::State,
                    format!(
                        "slot {index} needs {amount} {name} devices, only {available} available"
                    ),
                ));
            }
        }
        let mut resources = SlotResources::new();
        for (name, &amount) in quotas {
            let pool = state
                .available
                .get_mut(name)
                .expect("validated resource pool");
            resources.insert(name.clone(), pool.drain(..amount).collect());
        }
        state.slots.insert(
            index,
            Allocation {
                id: slot.allocation_id,
                resources,
            },
        );
        Ok(())
    }

    /// Check the ResourceManager assignment both here and on every operator lookup.
    pub fn provider_for_slot(&self, slot: &SlotAssignment) -> Result<SlotResourceProvider> {
        self.check_slot(slot)?;
        self.state
            .read()
            .resources(slot.slot_index, slot.allocation_id)?;
        Ok(SlotResourceProvider {
            state: Arc::downgrade(&self.state),
            slot_index: slot.slot_index,
            allocation_id: slot.allocation_id,
        })
    }

    pub fn release_slot(&self, slot: &SlotAssignment) -> Result<()> {
        self.check_slot(slot)?;
        let mut state = self.state.write();
        state.resources(slot.slot_index, slot.allocation_id)?;
        let allocation = state
            .slots
            .remove(&slot.slot_index)
            .expect("validated slot");
        for (name, handles) in allocation.resources {
            state
                .available
                .get_mut(&name)
                .expect("registered resource pool")
                .extend(handles);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ExternalResourceInfo, ExternalResourceInfoProvider, GpuDriver};
    use std::{sync::Barrier, thread};

    #[derive(Debug)]
    struct FpgaInfo(BTreeMap<String, String>);

    impl ExternalResourceInfo for FpgaInfo {
        fn index(&self) -> &str {
            &self.0["index"]
        }

        fn properties(&self) -> &BTreeMap<String, String> {
            &self.0
        }
    }

    struct FpgaDriver(&'static [&'static str]);

    impl ExternalResourceDriver for FpgaDriver {
        fn retrieve_resource_info(&self, amount: i64) -> Result<Vec<ResourceHandle>> {
            Ok(self
                .0
                .iter()
                .take(amount as usize)
                .map(|&index| {
                    Arc::new(FpgaInfo(BTreeMap::from([
                        ("index".into(), index.into()),
                        ("board".into(), "simulated".into()),
                    ]))) as ResourceHandle
                })
                .collect())
        }
    }

    fn slot(slot_index: u32) -> SlotAssignment {
        SlotAssignment {
            allocation_id: AllocationID::new(),
            resource_id: ResourceID::new("tm-1"),
            rpc_address: "local".into(),
            slot_index,
        }
    }

    fn registry() -> Result<ExternalResourceRegistry> {
        let mut registry = ExternalResourceRegistry::new(ResourceID::new("tm-1"), 2)?;
        let gpu = GpuDriver::from_discovery_output("0,1");
        assert_eq!(registry.register_driver("gpu", &gpu, 4)?, 2);
        assert_eq!(
            registry.register_driver("fpga", &FpgaDriver(&["0", "1"]), 1)?,
            1
        );
        Ok(registry)
    }

    #[test]
    fn operators_see_only_their_own_gpu_and_fpga_handles() -> Result<()> {
        let registry = registry()?;
        let first = slot(0);
        let second = slot(1);
        registry.allocate_slot(
            &first,
            &BTreeMap::from([("gpu".into(), 1), ("fpga".into(), 1)]),
        )?;
        registry.allocate_slot(&second, &BTreeMap::from([("gpu".into(), 1)]))?;
        let a = registry.provider_for_slot(&first)?;
        let b = registry.provider_for_slot(&second)?;
        let fpga = a.get_external_resource_infos("fpga")?;
        assert_eq!(fpga.len(), 1);
        assert_eq!(fpga[0].index(), "0");
        assert_eq!(fpga[0].get_property("board"), Some("simulated"));
        assert!(b.get_external_resource_infos("fpga")?.is_empty());
        let gpu_a = a.get_external_resource_infos("gpu")?;
        let gpu_b = b.get_external_resource_infos("gpu")?;
        assert_eq!((gpu_a.len(), gpu_b.len()), (1, 1));
        assert_eq!(gpu_a[0].index(), "0");
        assert_eq!(gpu_b[0].index(), "1");
        assert_eq!(registry.available_count("gpu"), Some(0));
        Ok(())
    }

    #[test]
    fn insufficient_quota_leaves_all_pools_and_existing_allocations_unchanged() -> Result<()> {
        let registry = registry()?;
        let first = slot(0);
        let second = slot(1);
        registry.allocate_slot(&first, &BTreeMap::from([("gpu".into(), 1)]))?;
        let operator = registry.provider_for_slot(&first)?;
        let before = operator.get_external_resource_infos("gpu")?;
        // The first type in map order has sufficient capacity, the second does not.
        let quotas = BTreeMap::from([("fpga".into(), 1), ("gpu".into(), 2)]);
        let error = registry.allocate_slot(&second, &quotas).unwrap_err();
        assert_eq!(error.code(), ErrorCode::State);
        assert!(error.message.contains("2 gpu devices, only 1 available"));
        assert!(registry.provider_for_slot(&second).is_err());
        assert_eq!(registry.available_count("gpu"), Some(1));
        assert_eq!(registry.available_count("fpga"), Some(1));
        assert!(Arc::ptr_eq(
            &before[0],
            &operator.get_external_resource_infos("gpu")?[0]
        ));
        Ok(())
    }

    #[test]
    fn release_recycles_all_handles_and_fences_stale_operators() -> Result<()> {
        let registry = registry()?;
        let first = slot(0);
        let quotas = BTreeMap::from([("gpu".into(), 2), ("fpga".into(), 1)]);
        registry.allocate_slot(&first, &quotas)?;
        let old = registry.provider_for_slot(&first)?;
        registry.release_slot(&first)?;
        assert_eq!(registry.available_count("gpu"), Some(2));
        assert_eq!(registry.available_count("fpga"), Some(1));
        assert!(old.get_external_resource_infos("gpu").is_err());
        assert!(registry.release_slot(&first).is_err());

        let next = slot(0);
        registry.allocate_slot(&next, &quotas)?;
        assert_eq!(
            old.get_external_resource_infos("gpu").unwrap_err().code(),
            ErrorCode::Fencing
        );
        assert_eq!(
            registry.release_slot(&first).unwrap_err().code(),
            ErrorCode::Fencing
        );
        let operator = registry.provider_for_slot(&next)?;
        let gpu = operator.get_external_resource_infos("gpu")?;
        assert_eq!(gpu.len(), 2);
        assert_eq!((gpu[0].index(), gpu[1].index()), ("0", "1"));
        assert_eq!(
            operator.get_external_resource_infos("fpga")?[0].index(),
            "0"
        );
        Ok(())
    }

    #[test]
    fn wrong_worker_slot_or_allocation_cannot_read_or_release() -> Result<()> {
        let registry = registry()?;
        let assigned = slot(0);
        assert!(registry.provider_for_slot(&assigned).is_err());
        let quotas = BTreeMap::from([("gpu".into(), 1)]);
        registry.allocate_slot(&assigned, &quotas)?;
        for wrong in [
            slot(0),
            SlotAssignment {
                resource_id: ResourceID::new("tm-2"),
                ..assigned.clone()
            },
            SlotAssignment {
                slot_index: 1,
                ..assigned.clone()
            },
            slot(2),
        ] {
            assert!(registry.provider_for_slot(&wrong).is_err());
            assert!(registry.release_slot(&wrong).is_err());
            assert!(registry.allocate_slot(&wrong, &quotas).is_err());
        }
        assert_eq!(registry.available_count("gpu"), Some(1));
        assert_eq!(
            registry
                .provider_for_slot(&assigned)?
                .get_external_resource_infos("gpu")?[0]
                .index(),
            "0"
        );
        Ok(())
    }

    #[test]
    fn failed_registration_does_not_publish_a_partial_pool() -> Result<()> {
        let mut registry = ExternalResourceRegistry::new(ResourceID::new("tm-1"), 1)?;
        let bad = GpuDriver::from_discovery_output("0,bad output");
        assert!(registry.register_driver("gpu", &bad, 2).is_err());
        assert_eq!(registry.available_count("gpu"), None);
        assert!(registry
            .register_driver("fpga", &FpgaDriver(&["a", "a"]), 2)
            .is_err());
        assert_eq!(registry.available_count("fpga"), None);
        let driver = FpgaDriver(&["a"]);
        registry.register_driver("fpga", &driver, 1)?;
        registry.allocate_slot(&slot(0), &BTreeMap::from([("fpga".into(), 1)]))?;
        assert!(registry.register_driver("fpga", &driver, 1).is_err());
        assert_eq!(registry.available_count("fpga"), Some(0));
        Ok(())
    }

    #[test]
    fn invalid_quota_and_unknown_resource_do_not_consume_a_slot() -> Result<()> {
        let registry = registry()?;
        let assigned = slot(0);
        for quotas in [
            BTreeMap::from([("gpu".into(), 0)]),
            BTreeMap::from([("gpu".into(), 1), ("unknown".into(), 1)]),
        ] {
            assert!(registry.allocate_slot(&assigned, &quotas).is_err());
            assert_eq!(registry.available_count("gpu"), Some(2));
            assert!(registry.provider_for_slot(&assigned).is_err());
        }
        Ok(())
    }

    #[test]
    fn concurrent_slots_cannot_reserve_the_same_device() -> Result<()> {
        let registry = registry()?;
        let barrier = Barrier::new(2);
        let compete = |index| {
            let slot = slot(index);
            barrier.wait();
            registry.allocate_slot(&slot, &BTreeMap::from([("fpga".into(), 1)]))
        };
        thread::scope(|scope| {
            let a = scope.spawn(|| compete(0));
            let b = scope.spawn(|| compete(1));
            assert_ne!(a.join().unwrap().is_ok(), b.join().unwrap().is_ok());
        });
        assert_eq!(registry.available_count("fpga"), Some(0));
        Ok(())
    }
}
