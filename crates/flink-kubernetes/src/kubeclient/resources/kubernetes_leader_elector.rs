//! A contender is driven by an explicit Unix millisecond clock. A failed
//! compare-and-swap ends this attempt and never adopts another writer's token.

use crate::{
    config_error, ha::ha_map, state_error, KubernetesClient, KubernetesConfigOptions,
    KubernetesHaConfigMapLeaderElection, Lease, LeaseSpec, ObjectMeta,
};
use rh_common_error::{ErrorCode, Result};
use std::sync::Arc;

#[path = "micro_time.rs"]
mod micro_time;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaderElectionMode {
    Lease,
    ConfigMap,
}

pub struct KubernetesLeaderElector {
    backend: Backend,
}

enum Backend {
    Lease(LeaseElection),
    ConfigMap(KubernetesHaConfigMapLeaderElection),
}

impl KubernetesLeaderElector {
    /// All contenders for a cluster must use the same mode. Lease duration
    /// rounds up to whole seconds on the wire. Local deadlines stay in ms.
    pub fn new(
        options: &KubernetesConfigOptions,
        client: Arc<dyn KubernetesClient>,
        identity: impl Into<String>,
        mode: LeaderElectionMode,
    ) -> Result<Self> {
        let identity = identity.into();
        if identity.trim().is_empty() {
            return Err(config_error("leader identity must be nonempty"));
        }
        let backend = match mode {
            LeaderElectionMode::ConfigMap => Backend::ConfigMap(
                KubernetesHaConfigMapLeaderElection::new(options, client, identity)?,
            ),
            LeaderElectionMode::Lease => {
                let metadata = ha_map(options, "leader")?.metadata;
                let seconds = i32::try_from(options.lease_duration_ms.div_ceil(1000))
                    .map_err(|_| config_error("leaseDurationSeconds exceeds Kubernetes int32"))?;
                Backend::Lease(LeaseElection {
                    client,
                    metadata,
                    identity,
                    seconds: seconds as u32,
                    deadline_ms: options.renew_deadline_ms,
                    held: None,
                })
            }
        };
        Ok(Self { backend })
    }

    pub fn resource_name(&self) -> &str {
        match &self.backend {
            Backend::ConfigMap(election) => election.config_map_name(),
            Backend::Lease(election) => &election.metadata.name,
        }
    }

    /// A conflict is an election loss. Retry on the caller's next election tick.
    pub fn try_acquire(&mut self, now_ms: u64) -> Result<bool> {
        cede_on_conflict(match &mut self.backend {
            Backend::ConfigMap(election) => election.try_acquire_once(now_ms),
            Backend::Lease(election) => election.try_acquire(now_ms),
        })
    }

    pub fn renew(&mut self, now_ms: u64) -> Result<bool> {
        cede_on_conflict(match &mut self.backend {
            Backend::ConfigMap(election) => election.renew(now_ms),
            Backend::Lease(election) => election.renew(now_ms),
        })
    }

    pub fn has_leadership(&mut self, now_ms: u64) -> Result<bool> {
        match &mut self.backend {
            Backend::ConfigMap(election) => election.has_leadership(now_ms),
            Backend::Lease(election) => election.has_leadership(now_ms),
        }
    }

    pub fn release(&mut self) -> Result<bool> {
        cede_on_conflict(match &mut self.backend {
            Backend::ConfigMap(election) => election.release(),
            Backend::Lease(election) => election.release(),
        })
    }
}

fn cede_on_conflict(outcome: Result<bool>) -> Result<bool> {
    match outcome {
        Err(error) if error.code == ErrorCode::Fencing => Ok(false),
        other => other,
    }
}

struct LeaseElection {
    client: Arc<dyn KubernetesClient>,
    metadata: ObjectMeta,
    identity: String,
    seconds: u32,
    deadline_ms: u64,
    held: Option<(Lease, u64)>,
}

impl LeaseElection {
    fn read(&self) -> Result<Option<Lease>> {
        self.client
            .get_lease(&self.metadata.namespace, &self.metadata.name)
    }

    fn try_acquire(&mut self, now: u64) -> Result<bool> {
        if self.has_leadership(now)? {
            return Ok(true);
        }
        let current = self.read()?;
        let create = current.is_none();
        let mut lease = current.unwrap_or_else(|| Lease {
            metadata: self.metadata.clone(),
            spec: LeaseSpec::default(),
        });
        let spec = &mut lease.spec;
        if spec
            .holder_identity
            .as_deref()
            .is_some_and(|id| !id.is_empty())
        {
            // Even a matching name may be a different incarnation.
            let start = spec
                .renew_time
                .as_ref()
                .or(spec.acquire_time.as_ref())
                .and_then(|s| micro_time::parse(s))
                .ok_or_else(|| state_error("invalid Lease renewTime"))?;
            let duration = spec
                .lease_duration_seconds
                .filter(|s| *s > 0)
                .ok_or_else(|| state_error("invalid leaseDurationSeconds"))?;
            if now < start + u64::from(duration) * 1000 {
                return Ok(false);
            }
        }
        let transitions = if create {
            0
        } else {
            spec.lease_transitions
                .unwrap_or(0)
                .checked_add(1)
                .filter(|&n| n <= i32::MAX as u32)
                .ok_or_else(|| state_error("leaseTransitions overflow"))?
        };
        let time = micro_time::format(now)?;
        *spec = LeaseSpec {
            holder_identity: Some(self.identity.clone()),
            lease_duration_seconds: Some(self.seconds),
            acquire_time: Some(time.clone()),
            renew_time: Some(time),
            lease_transitions: Some(transitions),
        };
        let persisted = if create {
            self.client.create_lease(lease)
        } else {
            self.client.update_lease(lease)
        };
        self.record(persisted, now)
    }

    fn record(&mut self, outcome: Result<Lease>, now: u64) -> Result<bool> {
        self.held = None;
        let persisted = outcome?;
        if persisted
            .metadata
            .resource_version
            .as_deref()
            .is_none_or(str::is_empty)
            || persisted.spec.holder_identity.as_ref() != Some(&self.identity)
        {
            return Err(state_error("invalid Lease write acknowledgement"));
        }
        self.held = Some((persisted, now));
        Ok(true)
    }

    fn expire(&mut self, now: u64) {
        if self.held.as_ref().is_some_and(|(_, since)| {
            now.checked_sub(*since)
                .is_none_or(|age| age >= self.deadline_ms)
        }) {
            self.held = None;
        }
    }

    fn renew(&mut self, now: u64) -> Result<bool> {
        self.expire(now);
        let Some((mut lease, _)) = self.held.clone() else {
            return Ok(false);
        };
        lease.spec.renew_time = Some(micro_time::format(now)?);
        self.record(self.client.update_lease(lease), now)
    }

    fn has_leadership(&mut self, now: u64) -> Result<bool> {
        self.expire(now);
        let Some((held, _)) = &self.held else {
            return Ok(false);
        };
        let valid = self.read()?.is_some_and(|current| {
            current.metadata.uid == held.metadata.uid
                && current.metadata.resource_version == held.metadata.resource_version
                && current.spec.holder_identity.as_ref() == Some(&self.identity)
        });
        if !valid {
            self.held = None;
        }
        Ok(valid)
    }

    fn release(&mut self) -> Result<bool> {
        let Some((mut lease, _)) = self.held.take() else {
            return Ok(false);
        };
        lease.spec.holder_identity = None;
        lease.spec.renew_time = None;
        self.client.update_lease(lease)?;
        Ok(true)
    }
}
