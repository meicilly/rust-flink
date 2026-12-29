//! A standby and an active RM. The active socket also hosts the AMRM and
//! NodeManager HTTP gateways for one isolated application per test.
use super::{Reply, Request, Server};
use flink_yarn::*;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
};

pub const TOKEN: &str = "m8+/=";
pub const SPNEGO: &str = "bTg=";
const APP: &str = "application_42_0001";

#[derive(Default)]
pub struct State {
    pub submission: Value,
    pub starts: Vec<Value>,
    pub stopped: Vec<String>,
    pub released: Vec<String>,
    pub auth: Vec<(String, bool)>,
    report: Value,
    pending: BTreeMap<u64, Value>,
    granted: BTreeSet<String>,
    running: BTreeSet<String>,
    completed: Vec<Value>,
    sequence: u64,
}
impl State {
    fn authorized(&mut self, r: &Request) -> bool {
        let ok = r
            .headers
            .get("authorization")
            .is_some_and(|v| v == "Negotiate bTg=")
            && r.headers
                .get("x-hadoop-delegation-token")
                .is_some_and(|v| v == TOKEN)
            && r.query
                .get("delegation")
                .is_some_and(|v| v == "m8%2B%2F%3D");
        self.auth.push((r.path.clone(), ok));
        ok
    }
    fn route(&mut self, r: Request, addr: SocketAddr) -> Reply {
        if !self.authorized(&r) {
            return Reply::error(403);
        }
        let path = r
            .path
            .trim_start_matches("/ws/v1/")
            .split('/')
            .collect::<Vec<_>>();
        let body = r.body;
        let result = match (r.method.as_str(), path.as_slice()) {
            ("GET", ["cluster", "scheduler"]) => {
                json!({"scheduler":{"schedulerInfo":{"queueName":"default","capacity":{"memory":8192,"vCores":8}}}})
            }
            ("POST", ["cluster", "apps", "new-application"]) => json!({"application-id":APP}),
            ("POST", ["cluster", "apps"]) if body["application-id"] == APP => {
                self.report = json!({"id":APP,"state":"ACCEPTED","name":body["application-name"],"queue":body["queue"]});
                self.submission = body;
                return Reply::Json(202, json!({}));
            }
            ("GET", ["cluster", "apps"]) => json!({"apps":{"app":[self.report]}}),
            ("GET", ["cluster", "apps", APP]) => json!({"app":self.report}),
            ("GET", ["cluster", "apps", APP, "state"]) => json!({"state":self.report["state"]}),
            ("PUT", ["cluster", "apps", APP, "state"]) if body["state"] == "KILLED" => {
                self.report["state"] = json!("KILLED");
                body
            }
            ("POST", ["cluster", "apps", APP, "amrm", op]) if body["applicationId"] == APP => {
                return self.amrm(op, body, addr);
            }
            ("POST", ["node", "containers", id, op])
                if body["containerId"] == *id && body["nodeId"] == addr.to_string() =>
            {
                match *op {
                    "start"
                        if self.granted.contains(*id) && self.running.insert(id.to_string()) =>
                    {
                        self.starts.push(body)
                    }
                    "stop" if self.running.remove(*id) => self.stopped.push(id.to_string()),
                    _ => return Reply::error(409),
                }
                json!({})
            }
            _ => return Reply::error(404),
        };
        Reply::Json(200, result)
    }
    fn amrm(&mut self, op: &str, body: Value, addr: SocketAddr) -> Reply {
        match op {
            "register" => {
                self.report["state"] = json!("RUNNING");
                self.report["trackingUrl"] = body["trackingUrl"].clone();
            }
            "unregister" => self.report["state"] = body["state"].clone(),
            "request" => {
                self.pending
                    .insert(body["requestId"].as_u64().unwrap(), body);
            }
            "cancel" => {
                self.pending.remove(&body["requestId"].as_u64().unwrap());
            }
            "release" => {
                let id = body["containerId"].as_str().unwrap();
                if !self.granted.remove(id) {
                    return Reply::error(409);
                }
                self.released.push(id.into());
            }
            "allocate" => {
                let mut allocations = vec![];
                for (_, mut request) in std::mem::take(&mut self.pending) {
                    self.sequence += 1;
                    let id = format!("container_42_0001_01_{:06}", self.sequence);
                    request["containerId"] = json!(id);
                    request["nodeId"] = json!(addr.to_string());
                    self.granted.insert(id);
                    allocations.push(request);
                }
                return Reply::Json(
                    200,
                    json!({"allocatedContainers":allocations,"completedContainers":std::mem::take(&mut self.completed)}),
                );
            }
            _ => return Reply::error(404),
        }
        Reply::Json(200, json!({}))
    }
    pub fn crash(&mut self, id: ContainerId) {
        assert!(self.running.remove(&id.to_string()));
        assert!(self.granted.remove(&id.to_string()));
        self.completed.push(
            json!({"containerId":id.to_string(),"exitStatus":137,"diagnostics":"worker lost"}),
        );
    }
}

pub struct YarnServer {
    active: Server,
    standby: Server,
    pub state: Arc<Mutex<State>>,
}
impl YarnServer {
    pub async fn start() -> io::Result<Self> {
        let state = Arc::new(Mutex::new(State::default()));
        let rm = state.clone();
        let active = Server::start(move |r, addr| rm.lock().unwrap().route(r, addr)).await?;
        let addr = active.addr;
        let ha = state.clone();
        let standby = Server::start(move |r, _| {
            if !ha.lock().unwrap().authorized(&r) {
                return Reply::error(403);
            }
            Reply::Redirect(format!("http://{addr}{}?delegation=stale", r.path))
        })
        .await?;
        Ok(Self {
            active,
            standby,
            state,
        })
    }
    pub fn config(&self) -> YarnClientTransportConfig {
        YarnClientTransportConfig {
            rm_endpoints: vec![
                format!("http://{}", self.standby.addr),
                format!("http://{}", self.active.addr),
            ],
            max_retries: 0,
            ..Default::default()
        }
    }
    pub async fn shutdown(self) -> io::Result<()> {
        self.standby.shutdown().await?;
        self.active.shutdown().await
    }
}

// Preserve the typed AM handoff before the REST projection drops checksums.
// Each method forwards to the production HTTP client, including submission.
type Call<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = rh_common_error::Result<T>> + Send + 'a>>;
pub struct SubmissionTap(
    pub HttpYarnClient,
    pub Mutex<Option<ApplicationSubmissionContext>>,
);
impl YarnClient for SubmissionTap {
    fn create_application<'s: 'f, 'f>(&'s self) -> Call<'f, ApplicationId> {
        self.0.create_application()
    }
    fn submit_application<'s: 'f, 'f>(
        &'s self,
        context: ApplicationSubmissionContext,
    ) -> Call<'f, ()> {
        *self.1.lock().unwrap() = Some(context.clone());
        self.0.submit_application(context)
    }
    fn get_application_report<'s: 'f, 'f>(
        &'s self,
        id: ApplicationId,
    ) -> Call<'f, ApplicationReport> {
        self.0.get_application_report(id)
    }
    fn list_applications<'s: 'f, 'f>(&'s self) -> Call<'f, Vec<ApplicationReport>> {
        self.0.list_applications()
    }
    fn kill_application<'s: 'f, 'f>(&'s self, id: ApplicationId) -> Call<'f, ()> {
        self.0.kill_application(id)
    }
    fn get_queue_info<'s: 'f, 'q: 'f, 'f>(&'s self, queue: &'q str) -> Call<'f, QueueInfo> {
        self.0.get_queue_info(queue)
    }
}
