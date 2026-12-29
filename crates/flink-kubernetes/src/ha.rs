//! Lease or ConfigMap leader election and versioned HA metadata.

use crate::{
    config_error, fenced,
    manifest::{cluster_selector, metadata, JOBMANAGER},
    state_error, ConfigMap, KubernetesClient, KubernetesConfigOptions, KubernetesLeaderElector,
    LeaderElectionMode,
};
use flink_core::JobID;
use rh_common_error::{ErrorCode, Result};
use std::sync::Arc;

pub const LEADER_ANNOTATION: &str = "flink.apache.org/leader";
pub const LEASE_EXPIRY_KEY: &str = "lease-expiry-ms";

/// One HA contender and its independent, versioned metadata view. All
/// contenders for a cluster must use the same election mode and clock.
/// With an HTTP client, run these synchronous operations on a blocking thread.
pub struct KubernetesHaServices {
    elector: KubernetesLeaderElector,
    mode: LeaderElectionMode,
    client: Arc<dyn KubernetesClient>,
    namespace: String,
    metadata: KubernetesHaMetadataStore,
}

impl KubernetesHaServices {
    pub fn new(
        options: &KubernetesConfigOptions,
        client: Arc<dyn KubernetesClient>,
        identity: impl Into<String>,
        mode: LeaderElectionMode,
    ) -> Result<Self> {
        let elector = KubernetesLeaderElector::new(options, client.clone(), identity, mode)?;
        Ok(Self {
            elector,
            mode,
            metadata: KubernetesHaMetadataStore::new(options, client.clone())?,
            client,
            namespace: options.namespace.clone(),
        })
    }

    /// A lost create or update race returns false. Only a later election
    /// tick may attempt to acquire a new version.
    pub fn try_acquire_leadership(&mut self, now_ms: u64) -> Result<bool> {
        self.elector.try_acquire(now_ms)
    }

    pub fn renew_leadership(&mut self, now_ms: u64) -> Result<bool> {
        self.elector.renew(now_ms)
    }

    pub fn release_leadership(&mut self) -> Result<bool> {
        self.elector.release()
    }

    pub fn has_leadership(&mut self, now_ms: u64) -> Result<bool> {
        self.elector.has_leadership(now_ms)
    }

    /// Read the published holder, which can remain set after expiry until
    /// takeover. Use [Self::has_leadership] to verify this contender's authority.
    pub fn current_leader(&self) -> Result<Option<String>> {
        let name = self.elector.resource_name();
        let holder = match self.mode {
            LeaderElectionMode::Lease => self
                .client
                .get_lease(&self.namespace, name)?
                .and_then(|lease| lease.spec.holder_identity),
            LeaderElectionMode::ConfigMap => self
                .client
                .get_config_map(&self.namespace, name)?
                .and_then(|map| map.metadata.annotations.get(LEADER_ANNOTATION).cloned()),
        };
        Ok(holder.filter(|id| !id.is_empty()))
    }

    /// Refresh this snapshot to observe metadata written by a previous leader.
    pub fn metadata_store(&mut self) -> &mut KubernetesHaMetadataStore {
        &mut self.metadata
    }
}

/// HA maps outlive individual Deployment incarnations. Their labels allow
/// cluster teardown to remove them without guessing the configured prefix.
pub(crate) fn ha_map(options: &KubernetesConfigOptions, suffix: &str) -> Result<ConfigMap> {
    options.validate()?;
    let name = format!(
        "{}-{}-{suffix}",
        options.ha_configmap_prefix, options.cluster_id
    );
    let mut meta = metadata(options, name, JOBMANAGER);
    meta.annotations.remove(LEADER_ANNOTATION);
    Ok(ConfigMap::new(meta))
}

fn read_map(client: &dyn KubernetesClient, template: &ConfigMap) -> Result<Option<ConfigMap>> {
    let meta = &template.metadata;
    let map = client.get_config_map(&meta.namespace, &meta.name)?;
    if let Some(map) = &map {
        let id = meta
            .labels
            .get("app")
            .ok_or_else(|| fenced("missing HA cluster label"))?;
        if !map.metadata.matches(&cluster_selector(id)) {
            return Err(fenced(format!("foreign HA ConfigMap {}", meta.name)));
        }
        if map.metadata.resource_version.is_none() {
            return Err(fenced("HA ConfigMap has no resource version"));
        }
    }
    Ok(map)
}

fn open_map(client: &dyn KubernetesClient, template: &ConfigMap) -> Result<ConfigMap> {
    if let Some(map) = read_map(client, template)? {
        return Ok(map);
    }
    match client.create_config_map(template.clone()) {
        Ok(map) => Ok(map),
        // Another contender may have won the create race. Only proceed with
        // the persisted version, never with the original unversioned object.
        Err(error) => read_map(client, template)?.ok_or(error),
    }
}

struct HeldLease {
    map: ConfigMap,
    renewed_at_ms: u64,
}

/// A contender must renew by its local deadline. Other contenders use the
/// published expiry, allowing a safety interval after the old leader steps down.
/// Timestamps are absolute milliseconds from a common clock.
pub struct KubernetesHaConfigMapLeaderElection {
    client: Arc<dyn KubernetesClient>,
    template: ConfigMap,
    identity: String,
    lease_duration_ms: u64,
    renew_deadline_ms: u64,
    held: Option<HeldLease>,
}

impl KubernetesHaConfigMapLeaderElection {
    pub fn new(
        options: &KubernetesConfigOptions,
        client: Arc<dyn KubernetesClient>,
        identity: impl Into<String>,
    ) -> Result<Self> {
        let identity = identity.into();
        if identity.trim().is_empty() {
            return Err(config_error("leader identity must be nonempty"));
        }
        Ok(Self {
            client,
            template: ha_map(options, "leader")?,
            identity,
            lease_duration_ms: options.lease_duration_ms,
            renew_deadline_ms: options.renew_deadline_ms,
            held: None,
        })
    }

    pub fn config_map_name(&self) -> &str {
        &self.template.metadata.name
    }

    pub fn try_acquire(&mut self, now_ms: u64) -> Result<bool> {
        if self.has_leadership(now_ms)? {
            return Ok(true);
        }
        let map = open_map(self.client.as_ref(), &self.template)?;
        self.claim(map, now_ms)
    }

    /// Protocol elections publish the first holder in the create itself.
    /// A losing POST must not re-read the winner and attempt another write.
    pub(crate) fn try_acquire_once(&mut self, now_ms: u64) -> Result<bool> {
        if self.has_leadership(now_ms)? {
            return Ok(true);
        }
        match read_map(self.client.as_ref(), &self.template)? {
            Some(map) => self.claim(map, now_ms),
            None => {
                self.publish(None, now_ms)?;
                Ok(true)
            }
        }
    }

    fn claim(&mut self, map: ConfigMap, now_ms: u64) -> Result<bool> {
        match (
            map.metadata.annotations.get(LEADER_ANNOTATION),
            map.spec.data.get(LEASE_EXPIRY_KEY),
        ) {
            (None, None) => {}
            (Some(holder), Some(expiry)) if !holder.is_empty() => {
                let expiry = expiry
                    .parse::<u64>()
                    .map_err(|_| state_error("invalid lease expiry"))?;
                // Reusing an identity does not grant a new process the existing lease.
                if now_ms < expiry {
                    return Ok(false);
                }
            }
            _ => return Err(state_error("incomplete leader lease")),
        }
        self.publish(Some(map), now_ms)?;
        Ok(true)
    }

    fn publish(&mut self, observed: Option<ConfigMap>, now_ms: u64) -> Result<()> {
        let create = observed.is_none();
        let mut map = observed.unwrap_or_else(|| self.template.clone());
        let expiry = now_ms
            .checked_add(self.lease_duration_ms)
            .ok_or_else(|| state_error("lease expiry overflow"))?;
        map.metadata
            .annotations
            .insert(LEADER_ANNOTATION.into(), self.identity.clone());
        map.spec
            .data
            .insert(LEASE_EXPIRY_KEY.into(), expiry.to_string());
        let outcome = if create {
            match self.client.create_config_map(map) {
                // Legacy clients use State for a duplicate create. Confirm
                // that a competing writer actually created the map.
                Err(error)
                    if error.code == ErrorCode::State
                        && read_map(self.client.as_ref(), &self.template)?.is_some() =>
                {
                    return Err(fenced("ConfigMap was concurrently created"));
                }
                result => result,
            }
        } else {
            self.client.update_config_map(map)
        };
        match outcome {
            Ok(map) => {
                let meta = &map.metadata;
                if create
                    && (meta.resource_version.as_deref().is_none_or(str::is_empty)
                        || meta.annotations.get(LEADER_ANNOTATION) != Some(&self.identity))
                {
                    return Err(state_error("invalid ConfigMap election acknowledgement"));
                }
                self.held = Some(HeldLease {
                    map,
                    renewed_at_ms: now_ms,
                });
                Ok(())
            }
            Err(error) => {
                if error.code == ErrorCode::Fencing {
                    self.held = None;
                }
                Err(error)
            }
        }
    }

    fn expire_local_lease(&mut self, now_ms: u64) {
        if self.held.as_ref().is_some_and(|lease| {
            now_ms
                .checked_sub(lease.renewed_at_ms)
                .is_none_or(|age| age >= self.renew_deadline_ms)
        }) {
            self.held = None;
        }
    }

    /// Renewal must CAS the version that this contender actually acquired.
    /// Re-reading and adopting a newer version would defeat fencing.
    pub fn renew(&mut self, now_ms: u64) -> Result<bool> {
        self.expire_local_lease(now_ms);
        let Some(lease) = &self.held else {
            return Ok(false);
        };
        self.publish(Some(lease.map.clone()), now_ms)?;
        Ok(true)
    }

    pub fn has_leadership(&mut self, now_ms: u64) -> Result<bool> {
        self.expire_local_lease(now_ms);
        let Some(lease) = &self.held else {
            return Ok(false);
        };
        let current = read_map(self.client.as_ref(), &self.template)?;
        let valid = current.is_some_and(|map| {
            map.metadata.uid == lease.map.metadata.uid
                && map.metadata.resource_version == lease.map.metadata.resource_version
                && map.metadata.annotations.get(LEADER_ANNOTATION) == Some(&self.identity)
        });
        if !valid {
            self.held = None;
        }
        Ok(valid)
    }

    /// Clear the lease atomically, leaving the ConfigMap and unrelated data intact.
    pub fn release(&mut self) -> Result<bool> {
        let Some(mut lease) = self.held.take() else {
            return Ok(false);
        };
        lease.map.metadata.annotations.remove(LEADER_ANNOTATION);
        lease.map.spec.data.remove(LEASE_EXPIRY_KEY);
        self.client.update_config_map(lease.map)?;
        Ok(true)
    }
}

/// A versioned view of a cluster's job graph handles and checkpoint pointers.
/// Reads use the same snapshot as the next mutation. Open a new view or call
/// [Self::refresh] to observe another writer's changes. A failed CAS leaves
/// the local snapshot unmodified, so callers can re-evaluate their operation.
pub struct KubernetesHaMetadataStore {
    client: Arc<dyn KubernetesClient>,
    map: ConfigMap,
}

impl KubernetesHaMetadataStore {
    pub fn new(
        options: &KubernetesConfigOptions,
        client: Arc<dyn KubernetesClient>,
    ) -> Result<Self> {
        let map = open_map(client.as_ref(), &ha_map(options, "metadata")?)?;
        Ok(Self { client, map })
    }

    pub fn config_map_name(&self) -> &str {
        &self.map.metadata.name
    }

    pub fn resource_version(&self) -> Option<&str> {
        self.map.metadata.resource_version.as_deref()
    }

    pub fn refresh(&mut self) -> Result<()> {
        self.map = read_map(self.client.as_ref(), &self.map)?
            .ok_or_else(|| fenced("HA metadata ConfigMap was deleted"))?;
        Ok(())
    }

    fn write(&mut self, key: String, value: Option<String>) -> Result<()> {
        let mut next = self.map.clone();
        if let Some(value) = value {
            if value.trim().is_empty() {
                return Err(config_error("empty HA metadata handle"));
            }
            next.spec.data.insert(key, value);
        } else {
            next.spec.data.remove(&key);
        }
        self.map = self.client.update_config_map(next)?;
        Ok(())
    }

    pub fn put_job_graph(&mut self, job: JobID, metadata: impl Into<String>) -> Result<()> {
        self.write(graph_key(job), Some(metadata.into()))
    }

    pub fn get_job_graph(&self, job: JobID) -> Option<&str> {
        self.map.spec.data.get(&graph_key(job)).map(String::as_str)
    }

    pub fn delete_job_graph(&mut self, job: JobID) -> Result<()> {
        self.write(graph_key(job), None)
    }

    pub fn put_completed_checkpoint(
        &mut self,
        job: JobID,
        checkpoint: u64,
        pointer: impl Into<String>,
    ) -> Result<()> {
        self.write(checkpoint_key(job, checkpoint), Some(pointer.into()))
    }

    /// Persist the runtime's external pointer without copying checkpoint state
    /// or operator data into Kubernetes.
    #[cfg(feature = "runtime-control")]
    pub fn put_runtime_checkpoint(
        &mut self,
        checkpoint: &flink_runtime_control::CompletedCheckpoint,
    ) -> Result<()> {
        self.put_completed_checkpoint(
            checkpoint.job_id,
            checkpoint.checkpoint_id,
            &checkpoint.external_pointer,
        )
    }

    pub fn get_completed_checkpoint(&self, job: JobID, checkpoint: u64) -> Option<&str> {
        self.map
            .spec
            .data
            .get(&checkpoint_key(job, checkpoint))
            .map(String::as_str)
    }

    pub fn delete_completed_checkpoint(&mut self, job: JobID, checkpoint: u64) -> Result<()> {
        self.write(checkpoint_key(job, checkpoint), None)
    }
}

fn graph_key(job: JobID) -> String {
    format!("executionPlan-{job}")
}

fn checkpoint_key(job: JobID, checkpoint: u64) -> String {
    format!("checkpointID-{job}-{checkpoint}")
}
