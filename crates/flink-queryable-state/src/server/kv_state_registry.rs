use super::{KvStateError, KvStateID, KvStateReadResponse};
use bytes::Bytes;
use flink_core::JobID;
use parking_lot::RwLock;
use std::collections::{BTreeMap, HashMap};

/// Keep serialized components separate so even an empty namespace differs from none.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct KvStateKey {
    pub key: Bytes,
    pub namespace: Option<Bytes>,
}

impl KvStateKey {
    pub fn new(key: impl Into<Bytes>) -> Self {
        Self {
            key: key.into(),
            namespace: None,
        }
    }

    pub fn with_namespace(mut self, namespace: impl Into<Bytes>) -> Self {
        self.namespace = Some(namespace.into());
        self
    }
}

enum KvStateEntry {
    Value(RwLock<HashMap<KvStateKey, Bytes>>),
    Map(RwLock<HashMap<KvStateKey, BTreeMap<Bytes, Bytes>>>),
}

impl KvStateEntry {
    fn read(
        &self,
        key: &KvStateKey,
        map_key: Option<&[u8]>,
    ) -> Result<KvStateReadResponse, KvStateError> {
        match self {
            Self::Value(_) if map_key.is_some() => Err(KvStateError::StateTypeMismatch),
            Self::Value(values) => values
                .read()
                .get(key)
                .cloned()
                .map(KvStateReadResponse::Value)
                .ok_or(KvStateError::UnknownKeyOrNamespace),
            Self::Map(maps) => {
                let maps = maps.read();
                let entries = maps.get(key).ok_or(KvStateError::UnknownKeyOrNamespace)?;
                match map_key {
                    None => Ok(KvStateReadResponse::Map(entries.clone())),
                    Some(k) => entries
                        .get(k)
                        .cloned()
                        .map(KvStateReadResponse::Value)
                        .ok_or(KvStateError::UnknownMapKey),
                }
            }
        }
    }
}

#[derive(Default)]
struct Registrations {
    names: HashMap<JobID, HashMap<String, KvStateID>>,
    entries: HashMap<KvStateID, KvStateEntry>,
}

impl Registrations {
    fn id(&self, job_id: JobID, name: &str) -> Result<KvStateID, KvStateError> {
        self.names
            .get(&job_id)
            .and_then(|job| job.get(name))
            .copied()
            .ok_or_else(|| KvStateError::UnknownRegistration(job_id, name.to_owned()))
    }

    fn entry(&self, id: KvStateID) -> Result<&KvStateEntry, KvStateError> {
        self.entries
            .get(&id)
            .ok_or(KvStateError::UnknownKvStateId(id))
    }
}

/// Names and IDs change atomically. Each registration has its own data lock so
/// copying a map snapshot permits updates to other states.
#[derive(Default)]
pub struct KvStateRegistry {
    registrations: RwLock<Registrations>,
}

impl KvStateRegistry {
    pub fn register_value_state(
        &self,
        job_id: JobID,
        name: &str,
    ) -> Result<KvStateID, KvStateError> {
        self.register(job_id, name, KvStateEntry::Value(RwLock::default()))
    }

    pub fn register_map_state(&self, job_id: JobID, name: &str) -> Result<KvStateID, KvStateError> {
        self.register(job_id, name, KvStateEntry::Map(RwLock::default()))
    }

    fn register(
        &self,
        job_id: JobID,
        name: &str,
        state: KvStateEntry,
    ) -> Result<KvStateID, KvStateError> {
        let mut registrations = self.registrations.write();
        let Registrations { names, entries } = &mut *registrations;
        let job = names.entry(job_id).or_default();
        // Flink's KvStateRegistry assigns IDs with putIfAbsent. This local registry
        // has one owner per (job, name), so we also reject duplicate names.
        if job.contains_key(name) {
            return Err(KvStateError::DuplicateRegistration(job_id, name.to_owned()));
        }
        let mut id = KvStateID::new();
        while entries.contains_key(&id) {
            id = KvStateID::new();
        }
        job.insert(name.to_owned(), id);
        entries.insert(id, state);
        Ok(id)
    }

    pub fn unregister(&self, job_id: JobID, name: &str) -> Option<KvStateID> {
        let mut registrations = self.registrations.write();
        let job = registrations.names.get_mut(&job_id)?;
        let id = job.remove(name)?;
        if job.is_empty() {
            registrations.names.remove(&job_id);
        }
        registrations.entries.remove(&id);
        Some(id)
    }

    pub fn kv_state_id(&self, job_id: JobID, name: &str) -> Result<KvStateID, KvStateError> {
        self.registrations.read().id(job_id, name)
    }

    pub fn put_value(
        &self,
        id: KvStateID,
        key: KvStateKey,
        value: impl Into<Bytes>,
    ) -> Result<(), KvStateError> {
        let value = value.into();
        let registrations = self.registrations.read();
        let KvStateEntry::Value(values) = registrations.entry(id)? else {
            return Err(KvStateError::StateTypeMismatch);
        };
        values.write().insert(key, value);
        Ok(())
    }

    pub fn put_map_entry(
        &self,
        id: KvStateID,
        key: KvStateKey,
        map_key: impl Into<Bytes>,
        value: impl Into<Bytes>,
    ) -> Result<(), KvStateError> {
        let (map_key, value) = (map_key.into(), value.into());
        let registrations = self.registrations.read();
        let KvStateEntry::Map(maps) = registrations.entry(id)? else {
            return Err(KvStateError::StateTypeMismatch);
        };
        maps.write().entry(key).or_default().insert(map_key, value);
        Ok(())
    }

    /// Read by the public registration name. A map key selects just one entry.
    pub fn query(
        &self,
        job_id: JobID,
        name: &str,
        key: &KvStateKey,
        map_key: Option<&[u8]>,
    ) -> Result<KvStateReadResponse, KvStateError> {
        let registrations = self.registrations.read();
        let id = registrations.id(job_id, name)?;
        registrations.entry(id)?.read(key, map_key)
    }

    pub(super) fn query_by_id(
        &self,
        id: KvStateID,
        key: &KvStateKey,
        map_key: Option<&[u8]>,
    ) -> Result<KvStateReadResponse, KvStateError> {
        self.registrations.read().entry(id)?.read(key, map_key)
    }
}
