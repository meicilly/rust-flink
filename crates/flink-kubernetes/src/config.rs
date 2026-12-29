//! Flink configuration keys and the subset used by the native deployment adapter.

use crate::config_error;
use flink_core::JobID;
use rh_common_config::Configuration;
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, str::FromStr};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ImagePullPolicy {
    Always,
    IfNotPresent,
    Never,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ServiceExposedType {
    ClusterIP,
    NodePort,
    LoadBalancer,
    HeadlessClusterIP,
}

#[derive(Clone, Debug, PartialEq)]
pub struct KubernetesConfigOptions {
    pub cluster_id: String,
    pub namespace: String,
    pub container_image: String,
    pub container_image_pull_policy: ImagePullPolicy,
    pub rest_service_exposed_type: ServiceExposedType,
    pub jobmanager_cpu: f64,
    pub jobmanager_memory_mb: u32,
    pub jobmanager_replicas: u32,
    pub taskmanager_cpu: f64,
    pub taskmanager_memory_mb: u32,
    pub taskmanager_slots: u32,
    pub service_account: String,
    pub labels: BTreeMap<String, String>,
    pub annotations: BTreeMap<String, String>,
    pub high_availability_enabled: bool,
    pub ha_configmap_prefix: String,
    pub lease_duration_ms: u64,
    pub renew_deadline_ms: u64,
    pub retry_period_ms: u64,
}

impl Default for KubernetesConfigOptions {
    fn default() -> Self {
        // Flink generates a fresh deployment identity if none is specified.
        Self::new(format!("flink-{}", JobID::new()))
    }
}

impl KubernetesConfigOptions {
    pub const CLUSTER_ID: &'static str = "kubernetes.cluster-id";
    pub const NAMESPACE: &'static str = "kubernetes.namespace";
    pub const CONTAINER_IMAGE: &'static str = "kubernetes.container.image.ref";
    pub const CONTAINER_IMAGE_PULL_POLICY: &'static str = "kubernetes.container.image.pull-policy";
    pub const REST_SERVICE_EXPOSED_TYPE: &'static str = "kubernetes.rest-service.exposed.type";
    pub const JOBMANAGER_CPU: &'static str = "kubernetes.jobmanager.cpu.amount";
    pub const JOBMANAGER_MEMORY_MB: &'static str = "jobmanager.memory.process.size";
    pub const JOBMANAGER_REPLICAS: &'static str = "kubernetes.jobmanager.replicas";
    pub const TASKMANAGER_CPU: &'static str = "kubernetes.taskmanager.cpu.amount";
    pub const TASKMANAGER_MEMORY_MB: &'static str = "taskmanager.memory.process.size";
    pub const TASKMANAGER_SLOTS: &'static str = "taskmanager.numberOfTaskSlots";
    pub const SERVICE_ACCOUNT: &'static str = "kubernetes.service-account";
    pub const LABELS: &'static str = "kubernetes.labels";
    pub const ANNOTATIONS: &'static str = "kubernetes.annotations";
    pub const HIGH_AVAILABILITY_ENABLED: &'static str = "kubernetes.high-availability.enabled";
    pub const HA_CONFIGMAP_PREFIX: &'static str = "kubernetes.ha.configmap-prefix";
    pub const LEASE_DURATION_MS: &'static str =
        "high-availability.kubernetes.leader-election.lease-duration";
    pub const RENEW_DEADLINE_MS: &'static str =
        "high-availability.kubernetes.leader-election.renew-deadline";
    pub const RETRY_PERIOD_MS: &'static str =
        "high-availability.kubernetes.leader-election.retry-period";

    /// Options can also be filled in programmatically and checked with [Self::validate].
    pub fn new(cluster_id: impl Into<String>) -> Self {
        Self {
            cluster_id: cluster_id.into(),
            namespace: "default".into(),
            container_image: "flink:2.0.0".into(),
            container_image_pull_policy: ImagePullPolicy::IfNotPresent,
            rest_service_exposed_type: ServiceExposedType::ClusterIP,
            jobmanager_cpu: 1.0,
            jobmanager_memory_mb: 1600,
            jobmanager_replicas: 1,
            taskmanager_cpu: 1.0,
            taskmanager_memory_mb: 1728,
            taskmanager_slots: 1,
            service_account: "default".into(),
            labels: BTreeMap::new(),
            annotations: BTreeMap::new(),
            high_availability_enabled: false,
            ha_configmap_prefix: "flink-ha".into(),
            lease_duration_ms: 15_000,
            renew_deadline_ms: 15_000,
            retry_period_ms: 5_000,
        }
    }

    pub fn from_configuration(config: &Configuration) -> Result<Self> {
        Self::load(|key| config.get_string(key))
    }

    pub fn from_map(values: &BTreeMap<String, String>) -> Result<Self> {
        Self::load(|key| values.get(key).map(String::as_str))
    }

    fn load<'a>(get: impl Fn(&str) -> Option<&'a str>) -> Result<Self> {
        let mut options = get(Self::CLUSTER_ID).map(Self::new).unwrap_or_default();
        if let Some(value) = get(Self::NAMESPACE) {
            options.namespace = value.into();
        }
        if let Some(value) =
            get(Self::CONTAINER_IMAGE).or_else(|| get("kubernetes.container.image"))
        {
            options.container_image = value.into();
        }
        if let Some(value) = get(Self::CONTAINER_IMAGE_PULL_POLICY) {
            options.container_image_pull_policy = match value {
                "Always" => ImagePullPolicy::Always,
                "IfNotPresent" => ImagePullPolicy::IfNotPresent,
                "Never" => ImagePullPolicy::Never,
                _ => return Err(invalid(Self::CONTAINER_IMAGE_PULL_POLICY)),
            };
        }
        if let Some(value) = get(Self::REST_SERVICE_EXPOSED_TYPE) {
            options.rest_service_exposed_type = match value {
                "ClusterIP" => ServiceExposedType::ClusterIP,
                "NodePort" => ServiceExposedType::NodePort,
                "LoadBalancer" => ServiceExposedType::LoadBalancer,
                "HeadlessClusterIP" => ServiceExposedType::HeadlessClusterIP,
                _ => return Err(invalid(Self::REST_SERVICE_EXPOSED_TYPE)),
            };
        }
        options.jobmanager_cpu = parse(
            Self::JOBMANAGER_CPU,
            get(Self::JOBMANAGER_CPU),
            options.jobmanager_cpu,
        )?;
        options.jobmanager_replicas = parse(
            Self::JOBMANAGER_REPLICAS,
            get(Self::JOBMANAGER_REPLICAS),
            options.jobmanager_replicas,
        )?;
        options.taskmanager_slots = parse(
            Self::TASKMANAGER_SLOTS,
            get(Self::TASKMANAGER_SLOTS),
            options.taskmanager_slots,
        )?;
        // In native mode an unspecified TaskManager CPU request follows the slot count.
        options.taskmanager_cpu = parse(
            Self::TASKMANAGER_CPU,
            get(Self::TASKMANAGER_CPU),
            options.taskmanager_slots.into(),
        )?;
        if let Some(value) = get(Self::JOBMANAGER_MEMORY_MB) {
            options.jobmanager_memory_mb = memory_mb(Self::JOBMANAGER_MEMORY_MB, value)?;
        }
        if let Some(value) = get(Self::TASKMANAGER_MEMORY_MB) {
            options.taskmanager_memory_mb = memory_mb(Self::TASKMANAGER_MEMORY_MB, value)?;
        }
        if let Some(value) = get(Self::SERVICE_ACCOUNT) {
            options.service_account = value.into();
        }
        options.labels = pairs(Self::LABELS, get(Self::LABELS))?;
        options.annotations = pairs(Self::ANNOTATIONS, get(Self::ANNOTATIONS))?;
        options.high_availability_enabled = match get(Self::HIGH_AVAILABILITY_ENABLED) {
            Some(value) => value
                .parse()
                .map_err(|_| invalid(Self::HIGH_AVAILABILITY_ENABLED))?,
            None => match get("high-availability.type") {
                None | Some("none" | "NONE") => false,
                Some("kubernetes") => true,
                _ => return Err(invalid("high-availability.type")),
            },
        };
        if let Some(value) = get(Self::HA_CONFIGMAP_PREFIX) {
            options.ha_configmap_prefix = value.into();
        }
        for (key, ms) in [
            (Self::LEASE_DURATION_MS, &mut options.lease_duration_ms),
            (Self::RENEW_DEADLINE_MS, &mut options.renew_deadline_ms),
            (Self::RETRY_PERIOD_MS, &mut options.retry_period_ms),
        ] {
            if let Some(value) = get(key) {
                *ms = scaled(key, value, &[("ms", 1), ("s", 1000), ("min", 60_000)])?;
            }
        }
        options.validate()?;
        Ok(options)
    }

    pub fn validate(&self) -> Result<()> {
        validate_cluster_id(&self.cluster_id)?;
        if !dns_label(&self.namespace) {
            return Err(invalid(Self::NAMESPACE));
        }
        if !dns_label(&self.ha_configmap_prefix) {
            return Err(invalid(Self::HA_CONFIGMAP_PREFIX));
        }
        if self.service_account.len() > 253 || !self.service_account.split('.').all(dns_label) {
            return Err(invalid(Self::SERVICE_ACCOUNT));
        }
        if self.container_image.is_empty() || self.container_image.contains(char::is_whitespace) {
            return Err(invalid(Self::CONTAINER_IMAGE));
        }
        validate_resources(
            self.jobmanager_cpu,
            self.jobmanager_memory_mb,
            self.jobmanager_replicas,
            "JobManager",
        )?;
        validate_resources(
            self.taskmanager_cpu,
            self.taskmanager_memory_mb,
            self.taskmanager_slots,
            "TaskManager",
        )?;
        if self.jobmanager_replicas > 1 && !self.high_availability_enabled {
            return Err(config_error(
                "multiple JobManagers require high availability",
            ));
        }
        if self.retry_period_ms == 0
            || self.retry_period_ms >= self.renew_deadline_ms
            || self.renew_deadline_ms > self.lease_duration_ms
        {
            return Err(config_error(
                "expected 0 < retry period < renew deadline <= lease duration",
            ));
        }
        for key in self.labels.keys().chain(self.annotations.keys()) {
            let name = match key.split_once('/') {
                Some((prefix, name)) if prefix.len() <= 253 && prefix.split('.').all(dns_label) => {
                    name
                }
                Some(_) => return Err(config_error(format!("invalid metadata key {key}"))),
                None => key,
            };
            if !label_part(name) {
                return Err(config_error(format!("invalid metadata key {key}")));
            }
        }
        if self
            .labels
            .values()
            .any(|v| !v.is_empty() && !label_part(v))
        {
            return Err(invalid(Self::LABELS));
        }
        Ok(())
    }
}

pub(crate) fn validate_cluster_id(id: &str) -> Result<()> {
    // Flink reserves space for suffixes and uses the ID as a Service name.
    if !dns_label(id) || id.len() > 45 || !id.as_bytes()[0].is_ascii_lowercase() {
        return Err(invalid(KubernetesConfigOptions::CLUSTER_ID));
    }
    Ok(())
}

pub(crate) fn validate_resources(
    cpu: f64,
    memory_mb: u32,
    count: u32,
    component: &str,
) -> Result<()> {
    if !cpu.is_finite() || cpu <= 0.0 || memory_mb == 0 || count == 0 || count > i32::MAX as u32 {
        return Err(config_error(format!(
            "invalid {component} CPU, memory, or instance/slot count"
        )));
    }
    Ok(())
}

fn dns_label(s: &str) -> bool {
    (1..=63).contains(&s.len())
        && !s.starts_with('-')
        && !s.ends_with('-')
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn label_part(s: &str) -> bool {
    (1..=63).contains(&s.len())
        && s.as_bytes()[0].is_ascii_alphanumeric()
        && s.as_bytes()[s.len() - 1].is_ascii_alphanumeric()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn invalid(key: &str) -> rh_common_error::RhError {
    config_error(format!("invalid value for {key}"))
}

fn parse<T: FromStr>(key: &str, raw: Option<&str>, default: T) -> Result<T> {
    raw.map_or(Ok(default), |s| s.parse().map_err(|_| invalid(key)))
}

fn memory_mb(key: &str, value: &str) -> Result<u32> {
    scaled(
        key,
        value,
        &[
            ("m", 1),
            ("mb", 1),
            ("mib", 1),
            ("g", 1024),
            ("gb", 1024),
            ("gib", 1024),
        ],
    )?
    .try_into()
    .map_err(|_| invalid(key))
}

fn scaled(key: &str, value: &str, units: &[(&str, u64)]) -> Result<u64> {
    let value = value.trim();
    let (number, unit) = value.split_at(
        value
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(value.len()),
    );
    let factor = if unit.is_empty() {
        1
    } else {
        units
            .iter()
            .find(|(suffix, _)| unit.trim().eq_ignore_ascii_case(suffix))
            .ok_or_else(|| invalid(key))?
            .1
    };
    number
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(factor))
        .ok_or_else(|| invalid(key))
}

/// Flink map options are comma-separated key:value pairs. Split only once
/// so annotation values such as URLs retain their colons.
fn pairs(key: &str, raw: Option<&str>) -> Result<BTreeMap<String, String>> {
    let Some(raw) = raw.filter(|s| !s.is_empty()) else {
        return Ok(BTreeMap::new());
    };
    raw.split(',')
        .map(|pair| {
            let (name, value) = pair.split_once([':', '=']).ok_or_else(|| invalid(key))?;
            Ok((name.trim().into(), value.trim().into()))
        })
        .collect()
}
