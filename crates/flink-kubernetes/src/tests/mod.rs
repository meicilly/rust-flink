use crate::*;
use flink_core::JobID;
use rh_common_error::{ErrorCode, Result};
use std::{collections::BTreeMap, sync::Arc};

mod client;
mod cluster;
mod configuration;
mod driver;
mod ha;
mod manifests;

fn options() -> KubernetesConfigOptions {
    KubernetesConfigOptions {
        namespace: "analytics".into(),
        service_account: "flink-runner".into(),
        labels: Labels::from([("team".into(), "data".into())]),
        annotations: BTreeMap::from([("example.org/owner".into(), "ops".into())]),
        ..KubernetesConfigOptions::new("stream-42")
    }
}

fn ha_options() -> KubernetesConfigOptions {
    KubernetesConfigOptions {
        high_availability_enabled: true,
        ha_configmap_prefix: "my-ha".into(),
        lease_duration_ms: 100,
        renew_deadline_ms: 80,
        retry_period_ms: 20,
        ..options()
    }
}

fn deploy(
    options: &KubernetesConfigOptions,
    client: &Arc<InMemoryKubernetesClient>,
) -> Result<ClusterClientInfo> {
    KubernetesClusterDescriptor::new(options.clone(), client.clone())
        .deploy_session_cluster(ClusterSpecification::default())
}

mod kubeclient;
