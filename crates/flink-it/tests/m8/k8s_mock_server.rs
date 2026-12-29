//! Versioned, namespace-scoped API store. List snapshots and watch registration
//! share the same lock so replay cannot miss a write during reconnection.
use super::{Reply, Request, Server};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, Mutex},
};
use tokio::sync::mpsc;

const PODS: &str = "/api/v1/namespaces/analytics/pods";
struct Watch {
    collection: String,
    selector: String,
    tx: mpsc::UnboundedSender<Value>,
}
fn matches_selector(item: &Value, selector: &str) -> bool {
    selector.split(',').filter(|s| !s.is_empty()).all(|pair| {
        pair.split_once('=')
            .is_some_and(|(k, v)| item["metadata"]["labels"][k] == v)
    })
}

#[derive(Default)]
struct Store {
    version: u64,
    items: BTreeMap<String, Value>,
    history: Vec<(String, Value)>,
    watchers: Vec<Watch>,
    gone: bool,
    watch_versions: Vec<u64>,
    lists: Vec<u64>,
}

impl Store {
    fn publish(&mut self, collection: &str, kind: &str, mut item: Value) -> Value {
        self.version += 1;
        let key = format!(
            "{collection}/{}",
            item["metadata"]["name"].as_str().unwrap()
        );
        item["metadata"]["resourceVersion"] = json!(self.version.to_string());
        if kind == "ADDED" {
            item["metadata"]["uid"] = json!(format!("uid-{}", self.version));
        }
        if kind == "DELETED" {
            self.items.remove(&key);
        } else {
            self.items.insert(key, item.clone());
        }
        let event = json!({"type":kind,"object":item});
        self.watchers.retain(|w| {
            w.collection != collection
                || !matches_selector(&item, &w.selector)
                || w.tx.send(event.clone()).is_ok()
        });
        self.history.push((collection.into(), event));
        item
    }

    fn route(&mut self, r: Request) -> Reply {
        if r.headers.get("authorization").map(String::as_str) != Some("Bearer m8-kube") {
            return Reply::error(403);
        }
        let Some((api, tail)) = r.path.split_once("/namespaces/") else {
            return Reply::error(404);
        };
        let Some((ns, rest)) = tail.split_once('/') else {
            return Reply::error(404);
        };
        let (plural, name) = rest.split_once('/').unwrap_or((rest, ""));
        let (kind, version) = match (api, plural) {
            ("/apis/apps/v1", "deployments") => ("Deployment", "apps/v1"),
            ("/api/v1", "services") => ("Service", "v1"),
            ("/api/v1", "pods") => ("Pod", "v1"),
            ("/api/v1", "configmaps") => ("ConfigMap", "v1"),
            ("/apis/coordination.k8s.io/v1", "leases") => ("Lease", "coordination.k8s.io/v1"),
            _ => return Reply::error(404),
        };
        let collection = format!("{api}/namespaces/{ns}/{plural}");
        let selector = r
            .query
            .get("labelSelector")
            .cloned()
            .unwrap_or_default()
            .replace("%3D", "=")
            .replace("%2C", ",")
            .replace("%2F", "/");
        let body = r.body;
        if matches!(r.method.as_str(), "POST" | "PUT")
            && (body["kind"] != kind
                || body["apiVersion"] != version
                || body["metadata"]["namespace"] != ns)
        {
            return Reply::error(400);
        }
        match (r.method.as_str(), name) {
            ("GET", "") if r.query.get("watch").is_some_and(|s| s == "true") => {
                let Some(rv) = r.query.get("resourceVersion").and_then(|s| {
                    if s.is_empty() {
                        Some(self.version)
                    } else {
                        s.parse::<u64>().ok()
                    }
                }) else {
                    return Reply::error(400);
                };
                self.watch_versions.push(rv);
                if std::mem::take(&mut self.gone) {
                    return Reply::error(410);
                }
                let (tx, rx) = mpsc::unbounded_channel();
                for (path, event) in self.history.iter().skip(rv as usize) {
                    if path == &collection && matches_selector(&event["object"], &selector) {
                        tx.send(event.clone()).unwrap();
                    }
                }
                self.watchers.push(Watch {
                    collection,
                    selector,
                    tx,
                });
                Reply::Watch(rx)
            }
            ("GET", "") => {
                self.lists.push(self.version);
                let prefix = format!("{collection}/");
                let items: Vec<_> = self
                    .items
                    .iter()
                    .filter(|(key, obj)| {
                        key.starts_with(&prefix) && matches_selector(obj, &selector)
                    })
                    .map(|(_, obj)| obj)
                    .collect();
                Reply::Json(
                    200,
                    json!({"kind":format!("{kind}List"),"apiVersion":version,"metadata":{"resourceVersion":self.version.to_string()},"items":items}),
                )
            }
            ("POST", "") => {
                let Some(key) = body["metadata"]["name"].as_str() else {
                    return Reply::error(400);
                };
                if self.items.contains_key(&format!("{collection}/{key}")) {
                    return Reply::error(409);
                }
                Reply::Json(201, self.publish(&collection, "ADDED", body))
            }
            _ => {
                let Some(old) = self.items.get(&r.path) else {
                    return Reply::error(404);
                };
                match r.method.as_str() {
                    "GET" => Reply::Json(200, old.clone()),
                    "PUT" if body["metadata"]["name"] == name => {
                        if ["resourceVersion", "uid"]
                            .iter()
                            .any(|k| body["metadata"][*k] != old["metadata"][*k])
                        {
                            return Reply::error(409);
                        }
                        Reply::Json(200, self.publish(&collection, "MODIFIED", body))
                    }
                    "DELETE" => Reply::Json(200, self.publish(&collection, "DELETED", old.clone())),
                    _ => Reply::error(400),
                }
            }
        }
    }
}

pub struct ApiServer {
    server: Server,
    store: Arc<Mutex<Store>>,
}
impl ApiServer {
    pub async fn start() -> io::Result<Self> {
        let store = Arc::new(Mutex::new(Store::default()));
        let shared = store.clone();
        let server = Server::start(move |r, _| shared.lock().unwrap().route(r)).await?;
        Ok(Self { server, store })
    }
    pub fn kubeconfig(&self) -> String {
        format!(
            "current-context: selected
clusters:
- name: local
  cluster: {{server: http://{}}}
contexts:
- name: selected
  context: {{cluster: local, user: flink, namespace: analytics}}
users:
- name: flink
  user: {{token: m8-kube}}
",
            self.server.addr
        )
    }
    // Close the stream and change the pod before the next request. The client
    // must handle HTTP 410 and discover this change through its list snapshot.
    pub fn expire_and_crash(&self, name: &str) {
        let mut s = self.store.lock().unwrap();
        assert!(!s.watchers.is_empty());
        s.watchers.clear();
        s.gone = true;
        let mut pod = s.items[&format!("{PODS}/{name}")].clone();
        pod["status"] = json!({"phase":"Failed"});
        s.publish(PODS, "MODIFIED", pod);
        // An unrelated write advances the list cursor past the failed pod.
        // A client resuming from the item's version would use the wrong cursor.
        s.publish(
            PODS,
            "ADDED",
            json!({
                "apiVersion":"v1", "kind":"Pod",
                "metadata":{"namespace":"analytics", "name":"other", "labels":{"app":"other"}}
            }),
        );
    }
    pub fn delete_pod(&self, name: &str) {
        let mut s = self.store.lock().unwrap();
        let pod = s.items[&format!("{PODS}/{name}")].clone();
        s.publish(PODS, "DELETED", pod);
    }
    pub fn cursors(&self) -> (Vec<u64>, Vec<u64>) {
        let s = self.store.lock().unwrap();
        (s.watch_versions.clone(), s.lists.clone())
    }
    pub async fn shutdown(self) -> io::Result<()> {
        self.server.shutdown().await
    }
}
