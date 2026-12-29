//! TCP fixtures record the actual HTTP messages, including redirects and retries.
use super::*;
use crate::{
    ApplicationSubmissionContextBuilder, ContainerLaunchContextBuilder, DelegationTokens,
    LocalResource, MockYarnClient, ResourceType, StaticDelegationTokenProvider, Visibility,
    YarnSecurityConfig,
};
use rh_common_error::ErrorCode;
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    task::JoinHandle,
    time::timeout,
};

const ID: ApplicationId = ApplicationId::new(123, 7);
const CONTAINER: &str = "container_e03_123_0007_02_000009";

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Recorded {
    pub(crate) line: String,
    pub(crate) headers: BTreeMap<String, String>,
    pub(crate) body: Value,
}

pub(crate) struct Server {
    pub(crate) url: String,
    task: JoinHandle<Vec<Recorded>>,
}

pub(crate) fn response(status: u16, headers: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status} Test\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

pub(crate) fn ok(body: Value) -> String {
    response(200, "Content-Type: application/json\r\n", &body.to_string())
}

fn redirect(status: u16, url: &str) -> String {
    response(status, &format!("lOcAtIoN: {url}\r\n"), "")
}

fn accepted() -> String {
    response(202, "", "")
}

impl Server {
    pub(crate) async fn new(responses: impl IntoIterator<Item = String>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let responses: Vec<_> = responses.into_iter().collect();
        let task = tokio::spawn(async move {
            let mut records = Vec::new();
            for response in responses {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                let mut headers = BTreeMap::new();
                loop {
                    let mut header = String::new();
                    stream.read_line(&mut header).await.unwrap();
                    if header == "\r\n" {
                        break;
                    }
                    let (k, v) = header.split_once(':').unwrap();
                    assert!(headers
                        .insert(k.to_ascii_lowercase(), v.trim().to_owned())
                        .is_none());
                }
                let mut body = vec![
                    0;
                    headers
                        .get("content-length")
                        .map_or(0, |s| s.parse().unwrap())
                ];
                stream.read_exact(&mut body).await.unwrap();
                records.push(Recorded {
                    line: line
                        .trim_end()
                        .strip_suffix(" HTTP/1.1")
                        .unwrap()
                        .to_owned(),
                    headers,
                    body: if body.is_empty() {
                        Value::Null
                    } else {
                        serde_json::from_slice(&body).unwrap()
                    },
                });
                stream.write_all(response.as_bytes()).await.unwrap();
            }
            records
        });
        Self { url, task }
    }

    pub(crate) fn config(&self) -> YarnClientTransportConfig {
        YarnClientTransportConfig {
            rm_endpoints: vec![self.url.clone()],
            connect_timeout_ms: 1000,
            read_timeout_ms: 2000,
            max_retries: 0,
            retry_backoff_ms: 1,
            ..Default::default()
        }
    }

    pub(crate) async fn requests(self) -> Vec<Recorded> {
        timeout(Duration::from_secs(4), self.task)
            .await
            .expect("expected requests did not arrive")
            .unwrap()
    }
}

fn launch_context() -> ContainerLaunchContext {
    ContainerLaunchContextBuilder::new("./bin/flink")
        .args(["角色", "two words"])
        .env("FLINK_HOME", "/opt/flink")
        .acls(Some("alice"), Some("ops"))
        .tokens(DelegationTokens(vec![0, 1, 2, 255]))
        .local_resource(LocalResource {
            resource_key: "bin/flink".into(),
            remote_path: "hdfs://namenode/bin/flink".into(),
            timestamp: 42,
            size: 123,
            checksum: 1000,
            resource_type: ResourceType::File,
            visibility: Visibility::Application,
        })
        .build()
        .unwrap()
}

fn submission(id: ApplicationId) -> ApplicationSubmissionContext {
    ApplicationSubmissionContextBuilder::new(id, ResourceSpec::new(1024, 1), launch_context())
        .name("Flink 会话")
        .queue("default")
        .priority(Some(3))
        .node_label(Some("ssd".into()))
        .max_attempts(2)
        .tags(["flink", "batch"])
        .build()
        .unwrap()
}

fn demand(request_id: u64) -> ContainerRequest {
    ContainerRequest {
        request_id,
        resource: ResourceSpec::new(2048, 2),
        node_label: Some("gpu".into()),
    }
}

#[tokio::test]
async fn cluster_info_decodes_rm_versions_and_rejects_a_missing_envelope() -> Result<()> {
    let info = json!({
        "id":1798469280096_u64, "startedOn":1798469280096_u64,
        "state":"STARTED", "haState":"ACTIVE", "resourceManagerVersion":"3.4.3",
        "hadoopVersion":"3.4.3", "rmStateStoreName":"NullRMStateStore"
    });
    let server = Server::new([ok(json!({"clusterInfo": info})), ok(info)]).await;
    let client = HttpYarnClient::new(server.config())?;
    let cluster = client.get_cluster_info().await?;
    assert_eq!(cluster.id, 1798469280096);
    assert_eq!(cluster.started_on, cluster.id);
    assert_eq!(cluster.state, "STARTED");
    assert_eq!(cluster.ha_state, "ACTIVE");
    assert_eq!(cluster.resource_manager_version, "3.4.3");
    assert_eq!(cluster.hadoop_version, "3.4.3");
    assert_eq!(
        client.get_cluster_info().await.unwrap_err().code(),
        ErrorCode::Serialization
    );
    for request in server.requests().await {
        assert_eq!(request.line, "GET /ws/v1/cluster/info");
    }
    Ok(())
}

#[tokio::test]
async fn rm_lifecycle_redirects_replay_the_submission_and_follow_active_rm() -> Result<()> {
    let application = json!({
        "id": ID.to_string(), "name":"Flink 会话", "queue":"default", "state":"RUNNING",
        "amContainerId": CONTAINER, "trackingUrl":"http://manager:8081", "diagnostics":""
    });
    let killed = json!({"app":{
        "id": ID.to_string(), "name":"Flink 会话", "queue":"default", "state":"KILLED",
        "diagnostics":"killed by client", "trackingUrl":"N/A"
    }});
    let active = Server::new([
        redirect(302, "/proxy/submission?user.name=alice"),
        accepted(),
        ok(json!({"app": application})),
        ok(json!({"apps":{"app":[application]}})),
        ok(
            json!({"scheduler":{"schedulerInfo":{"queueName":"root","queues":{"queue":[{
                "queueName":"production","queues":{"queue":[{
                    "queueName":"default","effectiveMinResource":{"memory":8192,"vCores":8},
                    "resourcesUsed":{"memory":2048,"vCores":2}
                }]}
            }]}}}}),
        ),
        accepted(),
        ok(killed),
        ok(json!({"apps":null})),
    ])
    .await;
    let standby = Server::new([
        ok(json!({"application-id":ID.to_string()})),
        redirect(307, &format!("{}/ws/v1/cluster/apps", active.url)),
    ])
    .await;
    let mut config = standby.config();
    config.rm_endpoints.push(active.url.clone());
    let client = DefaultYarnResourceManagerClientFactory::new(config)?.create_yarn_client();
    let id = client.create_application().await?;
    assert_eq!(id, ID);
    client.submit_application(submission(id)).await?;
    let report = client.get_application_report(id).await?;
    assert_eq!(report.state, YarnApplicationState::Running);
    assert_eq!(report.tracking_url.as_deref(), Some("http://manager:8081"));
    assert_eq!(report.attempt, 2);
    assert_eq!(client.list_applications().await?, [report]);
    let queue = client.get_queue_info("default").await?;
    assert_eq!(queue.capacity, ResourceSpec::new(8192, 8));
    assert_eq!(queue.available, ResourceSpec::new(6144, 6));
    client.kill_application(id).await?;
    let report = client.get_application_report(id).await?;
    assert_eq!(report.state, YarnApplicationState::Killed);
    assert_eq!(report.diagnostics, "killed by client");
    assert!(report.tracking_url.is_none());
    assert!(client.list_applications().await?.is_empty());
    let initial = standby.requests().await;
    let active = active.requests().await;
    assert_eq!(initial[0].line, "POST /ws/v1/cluster/apps/new-application");
    assert_eq!(initial[1].line, "POST /ws/v1/cluster/apps");
    assert_eq!(initial[1].body, active[0].body);
    assert_eq!(active[0].body, active[1].body);
    assert_eq!(active[0].line, initial[1].line);
    assert_eq!(active[1].line, "POST /proxy/submission?user.name=alice");
    let body = &active[1].body;
    assert_eq!(body["application-id"], id.to_string());
    assert_eq!(body["application-name"], "Flink 会话");
    assert_eq!(body["max-app-attempts"], 2);
    assert_eq!(body["application-tags"]["tag"], json!(["batch", "flink"]));
    assert_eq!(body["am-container-node-label-expression"], "ssd");
    assert_eq!(body["resource"], json!({"memory":1024,"vCores":1}));
    let am = &body["am-container-spec"];
    assert_eq!(
        am["environment"]["entry"][0],
        json!({"key":"FLINK_HOME","value":"/opt/flink"})
    );
    assert_eq!(
        am["local-resources"]["entry"][0]["value"],
        json!({
            "resource":"hdfs://namenode/bin/flink","size":123,"timestamp":42,"type":"FILE","visibility":"APPLICATION"
        })
    );
    assert_eq!(am["application-acls"]["entry"].as_array().unwrap().len(), 2);
    assert_eq!(am["commands"]["command"], "./bin/flink '角色' 'two words'");
    assert_eq!(
        am["credentials"]["secrets"]["entry"][0]["value"],
        "AAEC/w=="
    );
    assert_eq!(active[2].line, format!("GET /ws/v1/cluster/apps/{id}"));
    assert_eq!(active[3].line, "GET /ws/v1/cluster/apps");
    assert_eq!(active[4].line, "GET /ws/v1/cluster/scheduler");
    assert_eq!(
        active[5].line,
        format!("PUT /ws/v1/cluster/apps/{id}/state")
    );
    assert_eq!(active[5].body, json!({"state":"KILLED"}));
    Ok(())
}

#[tokio::test]
async fn failover_on_disconnect_and_503_then_stick_to_healthy_rm() -> Result<()> {
    let disconnected = Server::new([String::new()]).await;
    let unavailable = Server::new([response(503, "", "StandbyException")]).await;
    let chunked = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n8;test=yes\r\n{\"apps\":\r\n5\r\nnull}\r\n0\r\nX-Trailer: yes\r\n\r\n";
    let healthy = Server::new([
        ok(json!({"application-id": ID.to_string()})),
        chunked.into(),
    ])
    .await;
    let mut config = disconnected.config();
    config
        .rm_endpoints
        .extend([unavailable.url.clone(), healthy.url.clone()]);
    let client = HttpYarnClient::new(config)?;
    assert_eq!(client.create_application().await?, ID);
    assert!(client.list_applications().await?.is_empty());
    let first = disconnected.requests().await;
    let second = unavailable.requests().await;
    let third = healthy.requests().await;
    assert_eq!(first[0].line, second[0].line);
    assert_eq!(second[0].line, third[0].line);
    assert_eq!(third[1].line, "GET /ws/v1/cluster/apps");
    Ok(())
}

#[tokio::test]
async fn capacity_percentages_use_total_resources_and_unknown_queue_fails() -> Result<()> {
    let queue = ok(json!({"scheduler":{"schedulerInfo":{"queues":{"queue":[{
        "queueName":"default","absoluteCapacity":25.0,"resourcesUsed":{"memory":256,"vCores":1}
    }]}}}}));
    let server = Server::new([
        queue.clone(),
        ok(json!({"clusterMetrics":{"totalMB":8192,"totalVirtualCores":16}})),
        queue,
    ])
    .await;
    let client = HttpYarnClient::new(server.config())?;
    assert_eq!(
        client.get_queue_info("default").await?,
        QueueInfo {
            name: "default".into(),
            capacity: ResourceSpec::new(2048, 4),
            available: ResourceSpec::new(1792, 3),
        }
    );
    assert_eq!(
        client.get_queue_info("unknown").await.unwrap_err().code(),
        ErrorCode::Config
    );
    assert_eq!(
        server.requests().await[1].line,
        "GET /ws/v1/cluster/metrics"
    );
    Ok(())
}

#[tokio::test]
async fn amrm_and_node_manager_round_trip_allocations_retry_and_authenticate() -> Result<()> {
    let nm = Server::new([accepted(), response(204, "", "")]).await;
    let node = nm.url.strip_prefix("http://").unwrap().to_owned();
    let active = Server::new([
        accepted(),
        response(503, "", ""),
        accepted(),
        ok(json!({"allocatedContainers":[{
            "containerId":CONTAINER, "requestId":42, "nodeId":node,
            "resource":{"memory":2048,"vCores":2},"nodeLabel":"gpu"
        }],"completedContainers":[]})),
        accepted(),
        accepted(),
        accepted(),
        ok(json!({"completedContainers":[
            {"containerId":CONTAINER,"exitStatus":-105,"diagnostics":"released"},
            {"containerId":"container_123_0007_01_000004","exitStatus":-104}
        ]})),
        accepted(),
    ])
    .await;
    let base = format!("/ws/v1/cluster/apps/{ID}/amrm");
    let standby = Server::new([redirect(
        307,
        &format!("{}{base}/register?ha=true&delegation=old", active.url),
    )])
    .await;
    let mut config = standby.config();
    config.rm_endpoints.push(active.url.clone());
    config.max_retries = 1;
    let provider = Arc::new(StaticDelegationTokenProvider::new(YarnSecurityConfig {
        spnego_token: Some("Negotiate ticket".into()),
        delegation_token: Some("d+/=%&".into()),
        ..Default::default()
    }));
    let am = DefaultYarnResourceManagerClientFactory::new(config.clone())?
        .with_token_provider(provider.clone())
        .create_resource_manager_client();
    let node_client = DefaultYarnNodeManagerClientFactory::new(config)?
        .with_token_provider(provider)
        .create_node_manager_client();
    am.register_application_master(ID, "http://manager:8081")
        .await?;
    am.request_container(ID, demand(42)).await?;
    let grants = am.allocate(ID).await?;
    assert!(grants.completed_containers.is_empty());
    let container = &grants.allocated_containers[0];
    assert_eq!(container.id.attempt, 2);
    assert_eq!(container.id.sequence, (3 << 40) + 9);
    assert_eq!(container.node_id, node);
    assert_eq!(container.node_label.as_deref(), Some("gpu"));
    assert_eq!(container.resource, ResourceSpec::new(2048, 2));
    node_client
        .start_container(container, launch_context())
        .await?;
    am.request_container(ID, demand(43)).await?;
    am.cancel_container_request(ID, 43).await?;
    node_client.stop_container(container.id, &node).await?;
    am.release_container(container.id).await?;
    let completed = am.allocate(ID).await?.completed_containers;
    assert_eq!(completed[0].container_id, container.id);
    assert_eq!(completed[0].exit_status, ContainerExitStatus::Released);
    assert_eq!(completed[0].diagnostics, "released");
    assert_eq!(completed[1].exit_status, ContainerExitStatus::OutOfMemory);
    assert!(am
        .unregister_application_master(ID, YarnApplicationState::Running, "")
        .await
        .is_err());
    am.unregister_application_master(ID, YarnApplicationState::Finished, "done")
        .await?;
    let initial = standby.requests().await;
    let active = active.requests().await;
    let node_requests = nm.requests().await;
    for req in initial.iter().chain(&active).chain(&node_requests) {
        assert_eq!(req.headers["authorization"], "Negotiate ticket");
        assert_eq!(req.headers["x-hadoop-delegation-token"], "d+/=%&");
        assert!(req.line.ends_with("delegation=d%2B%2F%3D%25%26"));
        assert_eq!(req.line.matches("delegation=").count(), 1);
    }
    assert_eq!(initial[0].body, active[0].body);
    assert!(active[0].line.contains("?ha=true&delegation="));
    let operations = [
        "register",
        "request",
        "request",
        "allocate",
        "request",
        "cancel",
        "release",
        "allocate",
        "unregister",
    ];
    for (req, operation) in active.iter().zip(operations) {
        assert_eq!(
            req.line.split('?').next().unwrap(),
            format!("POST {base}/{operation}")
        );
        assert_eq!(req.body["applicationId"], ID.to_string());
    }
    assert_eq!(active[0].body["trackingUrl"], "http://manager:8081");
    assert_eq!(active[1], active[2]);
    assert_eq!(active[1].body["requestId"], 42);
    assert_eq!(active[1].body["nodeLabel"], "gpu");
    assert_eq!(
        active[1].body["resource"],
        json!({"memory":2048,"vCores":2})
    );
    assert_eq!(active[5].body["requestId"], 43);
    assert_eq!(active[6].body["containerId"], CONTAINER);
    assert_eq!(active[8].body["state"], "FINISHED");
    assert_eq!(active[8].body["diagnostics"], "done");
    for (req, action) in node_requests.iter().zip(["start", "stop"]) {
        assert_eq!(
            req.line.split('?').next().unwrap(),
            format!("POST /ws/v1/node/containers/{CONTAINER}/{action}")
        );
        assert_eq!(req.body["nodeId"], node);
        assert_eq!(req.body["containerId"], CONTAINER);
    }
    assert_eq!(
        node_requests[0].body["launchContext"],
        wire::launch(&launch_context())
    );
    assert!(node_requests[1].body.get("launchContext").is_none());
    Ok(())
}

#[tokio::test]
async fn redirect_budget_permanent_errors_and_malformed_replies_are_bounded() -> Result<()> {
    let server = Server::new([
        redirect(307, "/loop"),
        redirect(302, "/loop"),
        response(403, "", "private diagnostic"),
        response(200, "", "not JSON"),
        response(200, "", "{\"apps\":{},\"secret\":true}"),
        "HTTP/1.1 200 OK\r\nContent-Length: 5000000000\r\n\r\n".into(),
        response(307, "", ""),
    ])
    .await;
    let mut config = server.config();
    config.max_redirects = 1;
    config.max_retries = 2;
    let client = HttpYarnClient::new(config)?;
    let err = client.list_applications().await.unwrap_err();
    assert!(err.message.contains("redirect limit"));
    let err = client.list_applications().await.unwrap_err();
    assert!(err.message.contains("403"));
    assert!(!err.message.contains("private"));
    assert_eq!(
        client.list_applications().await.unwrap_err().code(),
        ErrorCode::Serialization
    );
    assert!(client.list_applications().await?.is_empty());
    assert!(client
        .list_applications()
        .await
        .unwrap_err()
        .message
        .contains("oversized"));
    assert!(client
        .list_applications()
        .await
        .unwrap_err()
        .message
        .contains("location"));
    assert_eq!(server.requests().await[1].line, "GET /loop");
    Ok(())
}

#[tokio::test]
async fn transient_retry_limit_and_foreign_grant_rejection() -> Result<()> {
    let server = Server::new([
        response(503, "", ""),
        response(503, "", ""),
        ok(json!({"allocatedContainers":[{
            "containerId":"container_123_0008_01_000001","requestId":1,"nodeId":"nm:8042",
            "resource":{"memory":256,"vCores":1}
        }]})),
        ok(json!({})),
    ])
    .await;
    let mut config = server.config();
    config.max_retries = 1;
    let am = HttpAMRMClient::new(config)?;
    assert!(am.allocate(ID).await.unwrap_err().message.contains("503"));
    assert!(am
        .allocate(ID)
        .await
        .unwrap_err()
        .message
        .contains("foreign"));
    assert_eq!(am.allocate(ID).await?, AllocateResponse::default());
    assert_eq!(server.requests().await.len(), 4);
    Ok(())
}

#[tokio::test]
async fn mock_stop_is_fenced_restores_capacity_and_reports_once() -> Result<()> {
    let rm = MockYarnClient::new();
    let id = rm.create_application().await?;
    rm.submit_application(submission(id)).await?;
    let am = rm.amrm_client();
    am.register_application_master(id, "http://manager").await?;
    let before = rm.get_queue_info("default").await?;
    let nm = rm.node_manager_client();
    for request in 1..=2 {
        am.request_container(id, demand(request)).await?;
        let worker = am.allocate(id).await?.allocated_containers.remove(0);
        assert!(nm.stop_container(worker.id, &worker.node_id).await.is_err());
        nm.start_container(&worker, launch_context()).await?;
        assert_eq!(am.launch_context(worker.id)?, launch_context());
        assert!(nm.stop_container(worker.id, "wrong-node").await.is_err());
        assert_eq!(
            rm.amrm_client()
                .stop_container(worker.id, &worker.node_id)
                .await
                .unwrap_err()
                .code(),
            ErrorCode::Fencing
        );
        if request == 1 {
            nm.stop_container(worker.id, &worker.node_id).await?;
        } else {
            am.stop_container(worker.id, &worker.node_id).await?;
        }
        assert!(am.launch_context(worker.id).is_err());
        assert_eq!(rm.get_queue_info("default").await?, before);
        am.release_container(worker.id).await?;
        let statuses = am.allocate(id).await?.completed_containers;
        assert_eq!(statuses.len(), 1);
        assert_eq!(statuses[0].container_id, worker.id);
        assert_eq!(statuses[0].exit_status, ContainerExitStatus::Released);
        assert!(am.allocate(id).await?.completed_containers.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn read_deadline_fails_over_without_waiting_for_stalled_rm() -> Result<()> {
    let stalled = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let active = Server::new([ok(json!({"apps":null}))]).await;
    let mut config = active.config();
    config
        .rm_endpoints
        .insert(0, format!("http://{}", stalled.local_addr().unwrap()));
    config.read_timeout_ms = 150;
    let client = HttpYarnClient::new(config)?;
    // Leave the primary's connection open in its accept queue without replying.
    assert!(client.list_applications().await?.is_empty());
    let (mut socket, _) = timeout(Duration::from_secs(1), stalled.accept())
        .await
        .unwrap()
        .unwrap();
    let mut request = String::new();
    socket.read_to_string(&mut request).await.unwrap();
    assert!(request.starts_with("GET /ws/v1/cluster/apps HTTP/1.1"));
    assert_eq!(active.requests().await[0].line, "GET /ws/v1/cluster/apps");
    Ok(())
}

#[tokio::test]
async fn launch_credentials_are_protected_even_on_an_anonymous_connection() -> Result<()> {
    let standby = Server::new([redirect(307, "http://127.0.0.1:1/apps")]).await;
    let client = HttpYarnClient::new(standby.config())?;
    let err = client.submit_application(submission(ID)).await.unwrap_err();
    assert!(err.message.contains("unconfigured"));
    assert!(!err.message.contains("AAEC/w=="));
    assert!(!standby.requests().await[0]
        .headers
        .contains_key("authorization"));
    Ok(())
}
