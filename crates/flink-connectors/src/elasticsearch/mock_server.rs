//! The mock decodes the wire format independently of the bulk encoder.
use super::{BulkAction, BulkItemResponse, ElasticsearchStore};
use rh_common_error::Result;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

#[derive(Clone, Copy)]
pub(super) enum Fault {
    None,
    Unavailable(usize),
    RejectFirstItem(usize),
}

#[derive(Clone)]
pub(super) struct Request {
    pub path: String,
    pub body: String,
    pub authorization: Option<String>,
}

pub(super) struct MockServer {
    pub host: String,
    pub store: ElasticsearchStore,
    requests: Arc<Mutex<Vec<Request>>>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl Drop for MockServer {
    fn drop(&mut self) {
        let _ = self.stop.take().unwrap().send(());
        let result = self.task.take().unwrap().join();
        if !thread::panicking() {
            result.unwrap();
        }
    }
}

impl MockServer {
    pub fn start(shards: usize, fault: Fault) -> Result<Self> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let listener = rt.block_on(TcpListener::bind("127.0.0.1:0"))?;
        let host = format!("http://{}", listener.local_addr()?);
        let (stop, mut shutdown) = oneshot::channel();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let store = ElasticsearchStore::new();
        let mut state = State {
            requests: requests.clone(),
            store: store.clone(),
            shards,
            fault,
            bulk_calls: 0,
            cursors: HashMap::new(),
        };
        // SinkWriter and SourceReader block. The listener needs an independent
        // runtime even when the test uses a single worker thread.
        let task = thread::spawn(move || {
            rt.block_on(async move {
                loop {
                    tokio::select! {
                        _ = &mut shutdown => break,
                        result = listener.accept() => {
                            let (stream,_) = result.unwrap();
                            state.serve(stream).await.unwrap();
                        }
                    }
                }
            })
        });
        Ok(Self {
            host,
            store,
            requests,
            stop: Some(stop),
            task: Some(task),
        })
    }

    pub fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }
}

struct State {
    requests: Arc<Mutex<Vec<Request>>>,
    store: ElasticsearchStore,
    shards: usize,
    fault: Fault,
    bulk_calls: usize,
    cursors: HashMap<String, (usize, VecDeque<Value>)>,
}

impl State {
    async fn serve(&mut self, stream: TcpStream) -> Result<()> {
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        stream.read_line(&mut line).await?;
        let path = line
            .strip_prefix("POST ")
            .unwrap()
            .strip_suffix(" HTTP/1.1\r\n")
            .unwrap()
            .to_owned();
        let mut headers = HashMap::new();
        loop {
            line.clear();
            stream.read_line(&mut line).await?;
            if line == "\r\n" {
                break;
            }
            let (k, v) = line.split_once(':').unwrap();
            headers.insert(k.to_ascii_lowercase(), v.trim().to_owned());
        }
        assert!(!headers["host"].is_empty());
        let mut body = vec![0; headers["content-length"].parse().unwrap()];
        stream.read_exact(&mut body).await?;
        let body = String::from_utf8(body).unwrap();
        self.requests.lock().unwrap().push(Request {
            path: path.clone(),
            body: body.clone(),
            authorization: headers.remove("authorization"),
        });
        let stream = stream.get_mut();
        if path.ends_with("/_bulk") {
            assert_eq!(headers["content-type"], "application/x-ndjson");
            self.bulk_calls += 1;
            if matches!(self.fault, Fault::Unavailable(n) if self.bulk_calls <= n) {
                stream
                    .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n")
                    .await?;
                return Ok(());
            }
            let reply = self.bulk(&path, &body).to_string();
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{reply}",reply.len()).as_bytes()).await?;
        } else {
            assert_eq!(headers["content-type"], "application/json");
            let reply = self
                .search(&path, serde_json::from_str(&body).unwrap())?
                .to_string();
            stream.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/json\r\n\r\n").await?;
            for chunk in reply.as_bytes().chunks(37) {
                stream
                    .write_all(format!("{:x}\r\n", chunk.len()).as_bytes())
                    .await?;
                stream.write_all(chunk).await?;
                stream.write_all(b"\r\n").await?;
            }
            stream.write_all(b"0\r\n\r\n").await?;
        }
        Ok(())
    }

    fn bulk(&self, path: &str, body: &str) -> Value {
        assert!(body.ends_with('\n'));
        let path_index = path.strip_suffix("/_bulk").unwrap().strip_prefix('/');
        let reject = matches!(self.fault, Fault::RejectFirstItem(n) if self.bulk_calls <= n);
        let mut lines = body
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap());
        let mut items = vec![];
        let mut errors = false;
        while let Some(metadata) = lines.next() {
            let metadata = metadata.as_object().unwrap();
            assert_eq!(metadata.len(), 1);
            let (verb, meta) = metadata.iter().next().unwrap();
            let index = path_index.or_else(|| meta["_index"].as_str()).unwrap();
            let id = meta["_id"].as_str();
            let action = match verb.as_str() {
                "index" => BulkAction::Index {
                    id: id.map(str::to_owned),
                    document: lines.next().unwrap(),
                },
                "update" => {
                    let payload = lines.next().unwrap();
                    assert!(payload["doc"].is_object());
                    if payload["doc_as_upsert"] == true {
                        BulkAction::upsert(id.unwrap(), payload["doc"].clone())
                    } else {
                        BulkAction::update(id.unwrap(), payload["doc"].clone())
                    }
                }
                "delete" => BulkAction::delete(id.unwrap()),
                other => panic!("unexpected bulk action {other}"),
            };
            let item = if reject && items.is_empty() {
                BulkItemResponse {
                    status: 429,
                    error: Some(json!({"type":"es_rejected_execution_exception"})),
                }
            } else {
                self.store.apply(index, &action)
            };
            let mut response = json!({"status":item.status,"_id":id,"_index":index});
            if let Some(error) = item.error {
                errors = true;
                response["error"] = error;
            }
            items.push(json!({(verb):response}));
        }
        json!({"errors":errors, "items":items})
    }

    fn search(&mut self, path: &str, body: Value) -> Result<Value> {
        if path == "/_search/scroll" {
            let id = body["scroll_id"].as_str().unwrap();
            let (size, hits) = self.cursors.get_mut(id).unwrap();
            let page: Vec<_> = hits.drain(..hits.len().min(*size)).collect();
            return Ok(json!({"_scroll_id":id,"hits":{"hits":page}}));
        }
        let (route, params) = path.split_once('?').unwrap_or((path, ""));
        let index = route
            .strip_prefix('/')
            .unwrap()
            .strip_suffix("/_search")
            .unwrap();
        let shard = params
            .strip_prefix("preference=_shards:")
            .map(|s| s.split('%').next().unwrap().parse().unwrap());
        let size = body["size"].as_u64().unwrap() as usize;
        let from = body["from"].as_u64().unwrap() as usize;
        assert_eq!(body["sort"], json!(["_doc"]));
        let scroll = params.contains("scroll=1m");
        let mut hits = self.store.search(
            index,
            shard.unwrap_or(0),
            shard.map_or(1, |_| self.shards),
            &body["query"],
            0,
            usize::MAX,
        )?;
        if scroll {
            assert_eq!(from, 0);
            let id = format!("cursor-{}", self.cursors.len());
            let rest = hits.split_off(hits.len().min(size));
            self.cursors.insert(id.clone(), (size, rest.into()));
            Ok(json!({"_scroll_id":id,"hits":{"hits":hits}}))
        } else {
            let total = hits.len();
            let page: Vec<_> = hits.into_iter().skip(from).take(size).collect();
            Ok(json!({"hits":{"total":{"value":total,"relation":"eq"},"hits":page}}))
        }
    }
}
