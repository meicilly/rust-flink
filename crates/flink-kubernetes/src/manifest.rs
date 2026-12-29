//! JobManager Deployment, accompanying resources and TaskManager Pod factories.

use crate::{
    config::validate_resources, config_error, model::*, KubernetesConfigOptions, ServiceExposedType,
};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::Serialize;
use std::collections::BTreeMap;

pub const JOBMANAGER_RPC_PORT: u16 = 6123;
pub const BLOB_SERVER_PORT: u16 = 6124;
pub const REST_PORT: u16 = 8081;
pub const TASKMANAGER_RPC_PORT: u16 = 6122;
pub const FLINK_CONFIG_FILE: &str = "config.yaml";
const CONFIG_VOLUME: &str = "flink-config-volume";
const INTERNAL_PORTS: &[(&str, u16)] = &[
    ("jobmanager-rpc", JOBMANAGER_RPC_PORT),
    ("blobserver", BLOB_SERVER_PORT),
];
const REST_PORTS: &[(&str, u16)] = &[("rest", REST_PORT)];
pub(crate) const JOBMANAGER: &str = "jobmanager";
pub(crate) const TASKMANAGER: &str = "taskmanager";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApplicationConfiguration {
    pub main_class: String,
    pub args: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct WorkerSpec {
    pub cpu: f64,
    pub memory_mb: u32,
    pub slots: u32,
}

impl From<&KubernetesConfigOptions> for WorkerSpec {
    fn from(options: &KubernetesConfigOptions) -> Self {
        Self {
            cpu: options.taskmanager_cpu,
            memory_mb: options.taskmanager_memory_mb,
            slots: options.taskmanager_slots,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobManagerManifest {
    pub deployment: Deployment,
    pub internal_service: Service,
    pub rest_service: Service,
    pub config_map: ConfigMap,
}

pub(crate) fn cluster_selector(id: &str) -> Labels {
    Labels::from([
        ("app".into(), id.into()),
        ("type".into(), "flink-native-kubernetes".into()),
    ])
}

pub(crate) fn selector(id: &str, component: &str) -> Labels {
    let mut labels = cluster_selector(id);
    labels.insert("component".into(), component.into());
    labels
}

pub(crate) fn metadata(
    options: &KubernetesConfigOptions,
    name: String,
    component: &str,
) -> ObjectMeta {
    let mut labels = options.labels.clone();
    // User labels must never change the cluster identity or the selectors.
    labels.extend(selector(&options.cluster_id, component));
    ObjectMeta {
        name,
        namespace: options.namespace.clone(),
        labels,
        annotations: options.annotations.clone(),
        ..ObjectMeta::default()
    }
}

pub(crate) fn flink_config_name(id: &str) -> String {
    format!("flink-config-{id}")
}

fn jm_address(options: &KubernetesConfigOptions) -> String {
    format!("{}.{}", options.cluster_id, options.namespace)
}

fn env(name: &str, value: impl Into<String>) -> EnvVar {
    EnvVar {
        name: name.into(),
        value: value.into(),
    }
}

fn container_port(&(name, port): &(&str, u16)) -> ContainerPort {
    ContainerPort {
        name: name.into(),
        container_port: port,
    }
}

fn container(options: &KubernetesConfigOptions, cpu: f64, memory_mb: u32) -> ContainerSpec {
    let requests = BTreeMap::from([
        ("cpu".into(), cpu.to_string()),
        ("memory".into(), format!("{memory_mb}Mi")),
    ]);
    ContainerSpec {
        name: "flink-main-container".into(),
        image: options.container_image.clone(),
        image_pull_policy: options.container_image_pull_policy,
        command: vec!["/docker-entrypoint.sh".into()],
        args: Vec::new(),
        env: vec![
            env("FLINK_CLUSTER_ID", &options.cluster_id),
            env("FLINK_NAMESPACE", &options.namespace),
            env("FLINK_CONF_DIR", "/opt/flink/conf"),
            env("JOB_MANAGER_RPC_ADDRESS", jm_address(options)),
            env("JOB_MANAGER_RPC_PORT", JOBMANAGER_RPC_PORT.to_string()),
        ],
        ports: Vec::new(),
        resources: ResourceRequirements {
            limits: requests.clone(),
            requests,
        },
        volume_mounts: vec![VolumeMount {
            name: CONFIG_VOLUME.into(),
            mount_path: format!("/opt/flink/conf/{FLINK_CONFIG_FILE}"),
            sub_path: FLINK_CONFIG_FILE.into(),
            read_only: true,
        }],
        liveness_probe: None,
        readiness_probe: None,
    }
}

fn pod_spec(options: &KubernetesConfigOptions, container: ContainerSpec, restart: &str) -> PodSpec {
    PodSpec {
        service_account_name: options.service_account.clone(),
        restart_policy: restart.into(),
        containers: vec![container],
        volumes: vec![Volume {
            name: CONFIG_VOLUME.into(),
            config_map: ConfigMapVolumeSource {
                name: flink_config_name(&options.cluster_id),
            },
        }],
    }
}

fn probe(initial_delay_seconds: u32, period_seconds: u32) -> Probe {
    Probe {
        http_get: HttpGetAction {
            path: "/overview".into(),
            port: REST_PORT,
        },
        initial_delay_seconds,
        period_seconds,
        failure_threshold: 3,
    }
}

fn service(
    options: &KubernetesConfigOptions,
    name: String,
    exposure: ServiceExposedType,
    ports: &[(&str, u16)],
) -> Service {
    let service_type = match exposure {
        ServiceExposedType::ClusterIP | ServiceExposedType::HeadlessClusterIP => {
            ServiceType::ClusterIP
        }
        ServiceExposedType::NodePort => ServiceType::NodePort,
        ServiceExposedType::LoadBalancer => ServiceType::LoadBalancer,
    };
    Service {
        api_version: "v1".into(),
        kind: "Service".into(),
        metadata: metadata(options, name, JOBMANAGER),
        spec: ServiceSpec {
            service_type,
            cluster_ip: (exposure == ServiceExposedType::HeadlessClusterIP).then(|| "None".into()),
            selector: selector(&options.cluster_id, JOBMANAGER),
            ports: ports
                .iter()
                .map(|&(name, port)| ServicePort {
                    name: name.into(),
                    port,
                    target_port: port,
                })
                .collect(),
        },
    }
}

// JSON strings and collections are also YAML flow values. This preserves
// quoting and argument boundaries, even when a value contains line breaks.
fn yaml_value(value: &impl Serialize) -> Result<String> {
    serde_json::to_string(value).map_err(|e| RhError::new(ErrorCode::Serialization, e.to_string()))
}

fn flink_config(
    options: &KubernetesConfigOptions,
    target: &str,
    app: Option<&ApplicationConfiguration>,
) -> Result<ConfigMap> {
    let id = &options.cluster_id;
    let mut config_map = ConfigMap::new(metadata(options, flink_config_name(id), JOBMANAGER));
    let mut yaml = format!(
        "kubernetes.cluster-id: \"{id}\"\n\
         kubernetes.namespace: \"{}\"\n\
         kubernetes.container.image.ref: {}\n\
         kubernetes.container.image.pull-policy: {}\n\
         kubernetes.service-account: \"{}\"\n\
         kubernetes.taskmanager.cpu.amount: {}\n\
         execution.target: {target}\n\
         jobmanager.rpc.address: {}\n\
         jobmanager.rpc.port: {JOBMANAGER_RPC_PORT}\n\
         blob.server.port: {BLOB_SERVER_PORT}\n\
         rest.port: {REST_PORT}\n\
         taskmanager.rpc.port: {TASKMANAGER_RPC_PORT}\n\
         jobmanager.memory.process.size: {}m\n\
         taskmanager.memory.process.size: {}m\n\
         taskmanager.numberOfTaskSlots: {}\n",
        options.namespace,
        yaml_value(&options.container_image)?,
        yaml_value(&options.container_image_pull_policy)?,
        options.service_account,
        options.taskmanager_cpu,
        jm_address(options),
        options.jobmanager_memory_mb,
        options.taskmanager_memory_mb,
        options.taskmanager_slots
    );
    if !options.labels.is_empty() {
        yaml.push_str(&format!(
            "kubernetes.taskmanager.labels: {}\n",
            yaml_value(&options.labels)?
        ));
    }
    if !options.annotations.is_empty() {
        yaml.push_str(&format!(
            "kubernetes.taskmanager.annotations: {}\n",
            yaml_value(&options.annotations)?
        ));
    }
    if options.high_availability_enabled {
        yaml.push_str(&format!(
            "high-availability.type: kubernetes\nhigh-availability.cluster-id: \"{id}\"\n{}: \"{}\"\n",
            KubernetesConfigOptions::HA_CONFIGMAP_PREFIX, options.ha_configmap_prefix,
        ));
        for (key, value) in [
            (
                KubernetesConfigOptions::LEASE_DURATION_MS,
                options.lease_duration_ms,
            ),
            (
                KubernetesConfigOptions::RENEW_DEADLINE_MS,
                options.renew_deadline_ms,
            ),
            (
                KubernetesConfigOptions::RETRY_PERIOD_MS,
                options.retry_period_ms,
            ),
        ] {
            yaml.push_str(&format!("{key}: {value} ms\n"));
        }
    }
    if let Some(app) = app {
        if app.main_class.trim().is_empty() {
            return Err(config_error("application main class must be nonempty"));
        }
        let main = yaml_value(&app.main_class)?;
        let args = yaml_value(&app.args)?;
        yaml.push_str(&format!(
            "$internal.application.main: {main}\n$internal.application.program-args: {args}\n"
        ));
    }
    config_map.spec.data.insert(FLINK_CONFIG_FILE.into(), yaml);
    Ok(config_map)
}

/// Build a native session cluster, or an application cluster when `app` is supplied.
/// The descriptor attaches owner references once the Deployment UID is known.
pub fn build_jobmanager_manifest(
    options: &KubernetesConfigOptions,
    app: Option<&ApplicationConfiguration>,
) -> Result<JobManagerManifest> {
    options.validate()?;
    let target = if app.is_some() {
        "kubernetes-application"
    } else {
        "kubernetes-session"
    };
    let id = &options.cluster_id;
    let mut jm = container(
        options,
        options.jobmanager_cpu,
        options.jobmanager_memory_mb,
    );
    jm.args = vec![
        "/opt/flink/bin/kubernetes-jobmanager.sh".into(),
        target.into(),
    ];
    jm.ports = INTERNAL_PORTS
        .iter()
        .chain(REST_PORTS)
        .map(container_port)
        .collect();
    jm.liveness_probe = Some(probe(30, 10));
    jm.readiness_probe = Some(probe(5, 5));
    let deployment_meta = metadata(options, id.clone(), JOBMANAGER);
    let template_meta = ObjectMeta {
        labels: deployment_meta.labels.clone(),
        annotations: deployment_meta.annotations.clone(),
        ..ObjectMeta::default()
    };
    let deployment = Deployment {
        api_version: "apps/v1".into(),
        kind: "Deployment".into(),
        metadata: deployment_meta,
        spec: DeploymentSpec {
            replicas: options.jobmanager_replicas,
            selector: LabelSelector {
                match_labels: selector(id, JOBMANAGER),
            },
            template: PodTemplateSpec {
                metadata: template_meta,
                spec: pod_spec(options, jm, "Always"),
            },
        },
    };
    Ok(JobManagerManifest {
        deployment,
        internal_service: service(
            options,
            id.clone(),
            ServiceExposedType::HeadlessClusterIP,
            INTERNAL_PORTS,
        ),
        rest_service: service(
            options,
            format!("{id}-rest"),
            options.rest_service_exposed_type,
            REST_PORTS,
        ),
        config_map: flink_config(options, target, app)?,
    })
}

/// The owner must be the persisted JobManager Deployment for this cluster.
pub fn build_taskmanager_pod(
    options: &KubernetesConfigOptions,
    owner: &Deployment,
    attempt: u64,
    index: u64,
    worker: WorkerSpec,
) -> Result<Pod> {
    options.validate()?;
    validate_resources(worker.cpu, worker.memory_mb, worker.slots, "TaskManager")?;
    if owner.metadata.namespace != options.namespace
        || owner.metadata.name != options.cluster_id
        || !owner
            .metadata
            .matches(&selector(&options.cluster_id, JOBMANAGER))
    {
        return Err(config_error("TaskManager owner is from another cluster"));
    }
    let name = format!("{}-taskmanager-{attempt}-{index}", options.cluster_id);
    let mut meta = metadata(options, name, TASKMANAGER);
    meta.owner_references.push(owner.owner_reference()?);
    let mut tm = container(options, worker.cpu, worker.memory_mb);
    tm.args = vec![
        "/opt/flink/bin/kubernetes-taskmanager.sh".into(),
        format!("-Dtaskmanager.numberOfTaskSlots={}", worker.slots),
        format!("-Dtaskmanager.memory.process.size={}m", worker.memory_mb),
        format!("-Dtaskmanager.cpu.cores={}", worker.cpu),
        format!("-Dtaskmanager.resource-id={}", meta.name),
    ];
    tm.env.push(env(
        "TASK_MANAGER_NUMBER_OF_TASK_SLOTS",
        worker.slots.to_string(),
    ));
    tm.ports
        .push(container_port(&("taskmanager-rpc", TASKMANAGER_RPC_PORT)));
    Ok(Pod {
        api_version: "v1".into(),
        kind: "Pod".into(),
        metadata: meta,
        spec: pod_spec(options, tm, "Never"),
        status: None,
    })
}
