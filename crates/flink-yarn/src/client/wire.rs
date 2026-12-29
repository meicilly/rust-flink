//! Wire conversions kept separate from the public scheduler and launch records.
use super::{
    http::{decode, Transport},
    rpc, AllocateResponse, ApplicationReport, Container, ContainerStatus, QueueInfo,
    YarnApplicationState as State,
};
use crate::{
    config_error, ApplicationId, ApplicationSubmissionContext, ContainerId, ContainerLaunchContext,
    ResourceSpec,
};
use flink_filesystems::crypto::base64;
use rh_common_error::Result;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub(super) fn resource(spec: ResourceSpec) -> Value {
    json!({"memory":spec.memory_mb, "vCores":spec.vcores})
}

fn entries(values: &BTreeMap<String, String>) -> Value {
    let pairs: Vec<_> = values
        .iter()
        .map(|(k, v)| json!({"key":k, "value":v}))
        .collect();
    json!({"entry":pairs})
}

pub(super) fn launch(context: &ContainerLaunchContext) -> Value {
    let resources: Vec<_> = context
        .local_resources
        .iter()
        .map(|(name, r)| {
            json!({
                "key": name,
                "value": {
                    "resource": r.remote_path,
                    "size": r.size,
                    "timestamp": r.timestamp,
                    "type": r.resource_type,
                    "visibility": r.visibility,
                }
            })
        })
        .collect();
    let commands = match context.commands.as_slice() {
        [command] => json!(command),
        commands => json!(commands),
    };
    let mut spec = json!({
        "commands":{"command":commands},
        "environment":entries(&context.environment),
        "local-resources":{"entry":resources},
        "application-acls":entries(&context.application_acls),
    });
    if !context.tokens.0.is_empty() {
        // The launch buffer is opaque. Preserve it as a binary Hadoop secret
        // independently of credentials authenticating the HTTP request.
        spec["credentials"] = json!({"secrets":{"entry":[{
            "key":"flink.tokens", "value":base64(&context.tokens.0)
        }]}});
    }
    spec
}

pub(super) fn submission(context: &ApplicationSubmissionContext) -> Value {
    let mut body = json!({
        "application-id":context.application_id.to_string(),
        "application-name":context.application_name,
        "queue":context.queue,
        "application-type":context.application_type,
        "max-app-attempts":context.max_attempts,
        "attempt-failures-validity-interval":context.attempt_failures_validity_interval_ms,
        "unmanaged-AM":context.unmanaged_am,
        "resource":resource(context.resource),
        "am-container-spec":launch(&context.am_container),
    });
    if let Some(priority) = context.priority {
        body["priority"] = json!(priority);
    }
    if let Some(label) = &context.node_label {
        body["am-container-node-label-expression"] = json!(label);
    }
    if !context.tags.is_empty() {
        body["application-tags"] = json!({"tag":context.tags});
    }
    body
}

pub(super) fn app_id(value: &Value) -> Result<ApplicationId> {
    value
        .as_str()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| rpc("invalid RM application ID"))
}

fn string<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .ok_or_else(|| rpc(format!("missing or invalid YARN {key}")))
}

pub(super) fn report(app: &Value) -> Result<ApplicationReport> {
    let application_id = app_id(&app["id"])?;
    let state = match string(app, "state")? {
        "NEW" | "NEW_SAVING" | "SUBMITTED" | "ACCEPTED" => State::Accepted,
        "RUNNING" => State::Running,
        "FINISHED" => match app["finalStatus"].as_str() {
            Some("FAILED") => State::Failed,
            Some("KILLED") => State::Killed,
            _ => State::Finished,
        },
        "FAILED" => State::Failed,
        "KILLED" => State::Killed,
        _ => return Err(rpc("unknown RM application state")),
    };
    let attempt = if let Some(attempt) = app["attempt"].as_u64() {
        u32::try_from(attempt).map_err(|_| rpc("invalid application attempt"))?
    } else if let Some(id) = app["currentAppAttemptId"].as_str() {
        id.rsplit('_')
            .next()
            .and_then(|n| n.parse().ok())
            .ok_or_else(|| rpc("invalid RM application attempt ID"))?
    } else if let Some(id) = app["amContainerId"].as_str() {
        parse_container_id(id, application_id)?.attempt
    } else {
        1
    };
    Ok(ApplicationReport {
        application_id,
        name: string(app, "name")?.into(),
        queue: string(app, "queue")?.into(),
        state,
        attempt,
        tracking_url: app["trackingUrl"]
            .as_str()
            .filter(|url| !matches!(*url, "" | "N/A" | "UNASSIGNED"))
            .map(str::to_owned),
        diagnostics: app["diagnostics"].as_str().unwrap_or_default().into(),
    })
}

// Hadoop packs a failover epoch into the upper 24 bits of the sequence.
const SEQUENCE_LIMIT: u64 = 1 << 40;

pub(super) fn container_id(id: ContainerId) -> String {
    let epoch = id.sequence >> 40;
    if epoch == 0 {
        return id.to_string();
    }
    format!(
        "container_e{epoch:02}_{}_{:04}_{:02}_{:06}",
        id.application_id.cluster_timestamp,
        id.application_id.id,
        id.attempt,
        id.sequence % SEQUENCE_LIMIT
    )
}

fn parse_container_id(value: &str, app: ApplicationId) -> Result<ContainerId> {
    let invalid = || rpc("invalid or foreign YARN container ID");
    let rest = value.strip_prefix("container_").ok_or_else(invalid)?;
    let (epoch, rest) = if let Some(s) = rest.strip_prefix('e') {
        let (epoch, rest) = s.split_once('_').ok_or_else(invalid)?;
        (epoch.parse::<u64>().map_err(|_| invalid())?, rest)
    } else {
        (0, rest)
    };
    let mut parts = rest.split('_');
    let mut number = || {
        parts
            .next()
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(invalid)
    };
    if number()? != app.cluster_timestamp || number()? != u64::from(app.id) {
        return Err(invalid());
    }
    let attempt = u32::try_from(number()?).map_err(|_| invalid())?;
    let seq = number()?;
    if parts.next().is_some() || attempt == 0 || epoch >= 1 << 24 || seq >= SEQUENCE_LIMIT {
        return Err(invalid());
    }
    Ok(ContainerId {
        application_id: app,
        attempt,
        sequence: (epoch << 40) | seq,
    })
}

#[derive(Deserialize)]
struct Resources {
    #[serde(alias = "memoryMB", alias = "memoryMb")]
    memory: u32,
    #[serde(rename = "vCores", alias = "vcores")]
    cores: u32,
}

impl From<Resources> for ResourceSpec {
    fn from(value: Resources) -> Self {
        Self::new(value.memory, value.cores)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Grant {
    #[serde(alias = "id")]
    container_id: String,
    #[serde(alias = "allocationRequestId")]
    request_id: u64,
    node_id: String,
    resource: Resources,
    node_label: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Completion {
    #[serde(alias = "id")]
    container_id: String,
    exit_status: i32,
    #[serde(default)]
    diagnostics: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Delta {
    #[serde(default)]
    allocated_containers: Vec<Grant>,
    #[serde(default, alias = "completedContainersStatuses")]
    completed_containers: Vec<Completion>,
}

pub(super) fn allocation(bytes: &[u8], app: ApplicationId) -> Result<AllocateResponse> {
    let delta: Delta = decode(bytes)?;
    let mut response = AllocateResponse::default();
    for grant in delta.allocated_containers {
        let resource = ResourceSpec::from(grant.resource);
        resource
            .validate()
            .map_err(|_| rpc("invalid resource grant"))?;
        if grant.node_id.is_empty() || grant.node_id.contains(char::is_control) {
            return Err(rpc("invalid allocation node ID"));
        }
        response.allocated_containers.push(Container {
            id: parse_container_id(&grant.container_id, app)?,
            request_id: grant.request_id,
            node_id: grant.node_id,
            node_label: grant.node_label,
            resource,
        });
    }
    for status in delta.completed_containers {
        response.completed_containers.push(ContainerStatus {
            container_id: parse_container_id(&status.container_id, app)?,
            exit_status: status.exit_status.into(),
            diagnostics: status.diagnostics,
        });
    }
    Ok(response)
}

fn find_queue<'a>(node: &'a Value, name: &str) -> Option<&'a Value> {
    if let Some(nodes) = node.as_array() {
        return nodes.iter().find_map(|child| find_queue(child, name));
    }
    let obj = node.as_object()?;
    if obj
        .get("queueName")
        .or_else(|| obj.get("name"))
        .and_then(Value::as_str)
        .is_some_and(|q| q == name || q.strip_prefix("root.") == Some(name))
        || node["queuePath"].as_str() == Some(name)
    {
        return Some(node);
    }
    ["rootQueue", "queues", "childQueues", "queue"]
        .iter()
        .filter_map(|key| obj.get(*key))
        .find_map(|child| find_queue(child, name))
}

fn resources(node: &Value, keys: &[&str]) -> Result<Option<ResourceSpec>> {
    keys.iter()
        .map(|key| &node[*key])
        .find(|v| v.is_object())
        .map(|v| {
            serde_json::from_value::<Resources>(v.clone())
                .map(ResourceSpec::from)
                .map_err(|_| rpc("invalid scheduler resources"))
        })
        .transpose()
}

pub(super) async fn queue_info(
    response: &Value,
    name: &str,
    transport: &Transport,
) -> Result<QueueInfo> {
    let info = &response["scheduler"]["schedulerInfo"];
    let queue =
        find_queue(info, name).ok_or_else(|| config_error(format!("unknown YARN queue {name}")))?;
    let capacity = if let Some(spec) = resources(
        queue,
        &[
            "capacity",
            "effectiveMinResource",
            "steadyFairResources",
            "maxResources",
            "effectiveMaxResource",
        ],
    )? {
        spec
    } else {
        // Older CapacityScheduler versions only expose absolute percentages.
        // A percentage by itself is not a memory or core count.
        let percent = queue["absoluteCapacity"]
            .as_f64()
            .filter(|p| (0.0..=100.0).contains(p))
            .ok_or_else(|| rpc("missing scheduler capacity"))?;
        let total = if let Some(spec) = resources(info, &["clusterResources"])? {
            spec
        } else {
            #[derive(Deserialize)]
            struct Metrics {
                #[serde(rename = "totalMB")]
                memory: u32,
                #[serde(rename = "totalVirtualCores")]
                cores: u32,
            }
            #[derive(Deserialize)]
            struct Cluster {
                #[serde(rename = "clusterMetrics")]
                metrics: Metrics,
            }
            let bytes = transport
                .request("GET", "/ws/v1/cluster/metrics", None)
                .await?;
            let cluster: Cluster = decode(&bytes)?;
            ResourceSpec::new(cluster.metrics.memory, cluster.metrics.cores)
        };
        let share = |n| (f64::from(n) * percent / 100.0) as u32;
        ResourceSpec::new(share(total.memory_mb), share(total.vcores))
    };
    let available = match resources(
        queue,
        &["available", "availableResources", "resourcesAvailable"],
    )? {
        Some(spec) => spec,
        None => capacity
            .remaining(resources(queue, &["resourcesUsed", "usedResources"])?.unwrap_or_default()),
    };
    Ok(QueueInfo {
        name: name.into(),
        capacity,
        available,
    })
}
