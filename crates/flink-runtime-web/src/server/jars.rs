//! Monitor-local JobGraphs and JVM archives. Upload only inspects the archive.
//! Plan and run invoke the program's main method, so require trusted submitters.
mod archive;
mod jvm;
mod upload;

use super::{query, Monitor, Request, Response, BAD_REQUEST, NOT_FOUND, OK};
use crate::{
    dto::now_ms,
    graph::{parse_submission, validate_submission, JobPlan},
    EmptyResponse, JobID, JobSubmissionOptions, WebMonitorBackend,
};
use flink_runtime_control::JobGraph;
use rh_common_error::Result;
use serde_json::{json, Map, Value};
use std::{
    process::{Child, ExitStatus},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, RwLock};

const MAX_FILES: usize = 64;
const MAX_BYTES: usize = 32 * 1024 * 1024;

fn wait_for(mut child: Child, action: &str, timeout: Duration) -> Result<ExitStatus> {
    let start = Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Ok(status),
            Ok(None) if start.elapsed() < timeout => thread::sleep(Duration::from_millis(20)),
            result => {
                let _ = child.kill();
                let _ = child.wait();
                result?;
                return Err(query::invalid(format!(
                    "{action} timed out after {timeout:?}"
                )));
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Repository(Mutex<Vec<Arc<Jar>>>);

struct Jar {
    id: String,
    name: String,
    uploaded: i64,
    size: usize,
    options: JobSubmissionOptions,
    package: Package,
    in_use: RwLock<()>,
}

enum Package {
    Graph(JobGraph),
    Jvm(archive::Archive),
}

impl Jar {
    fn info(&self) -> Value {
        let class = match &self.package {
            Package::Graph(graph) => Some(graph.job_name.as_str()),
            Package::Jvm(archive) => archive.entry.as_deref(),
        };
        let entry: Vec<_> = class
            .into_iter()
            .map(|name| json!({"name": name, "description": null}))
            .collect();
        json!({"id": self.id, "name": self.name, "uploaded": self.uploaded, "entry": entry})
    }

    async fn submission(
        &self,
        body: &[u8],
        query: &str,
    ) -> Result<(JobGraph, JobSubmissionOptions)> {
        // Overrides are request-local. Planning cannot change later submissions.
        let mut options = self.options.clone();
        let (entry, args) = apply_parameters(&mut options, body, query)?;
        let parallelism = options.parallelism;
        let mut graph = match &self.package {
            Package::Graph(graph) => graph.clone(),
            Package::Jvm(archive) => {
                if entry.is_none() && archive.entry.is_none() {
                    return Err(query::invalid(
                        "No Main-Class or program-class in MANIFEST.MF. Specify entry-class",
                    ));
                }
                // Flink has applied this default when constructing the graph.
                // Do not overwrite operator-specific widths during validation.
                jvm::graph(archive.path(), entry, args, options.parallelism.take()).await?
            }
        };
        validate_submission(&mut graph, &options)?;
        options.parallelism = parallelism;
        Ok((graph, options))
    }
}

impl Repository {
    async fn upload(&self, request: &Request, query: &str) -> Result<Response> {
        let (name, data) = upload::extract(request, query)?;
        let (package, options) = if data.starts_with(b"PK\x03\x04") {
            (
                Package::Jvm(archive::Archive::store(data).await?),
                JobSubmissionOptions::default(),
            )
        } else {
            let (graph, options) = parse_submission(data).map_err(|error| {
                if name.to_ascii_lowercase().ends_with(".jar") {
                    query::invalid(format!("Invalid JAR/ZIP or JobGraph: {}", error.message))
                } else {
                    error
                }
            })?;
            (Package::Graph(graph), options)
        };
        let mut files = self.0.lock().await;
        let used: usize = files.iter().map(|file| file.size).sum();
        if files.len() >= MAX_FILES || data.len() > MAX_BYTES - used {
            return Ok(Response::error(
                "413 Payload Too Large",
                "JAR repository is full",
            ));
        }
        // Keep display names separate from opaque, URL-safe repository keys.
        let id = JobID::new().to_string();
        files.push(Arc::new(Jar {
            id: id.clone(),
            name,
            uploaded: now_ms(),
            size: data.len(),
            options,
            package,
            in_use: RwLock::new(()),
        }));
        Ok(Response::json(
            OK,
            json!({"filename": id, "status": "success"}),
        ))
    }
}

// The Angular form sends empty strings or null for unset fields, and either
// strings or typed scalars for populated ones. Read a query fallback only
// when necessary: jar.service.ts may put programArgs in savepointPath.
fn apply_parameters(
    options: &mut JobSubmissionOptions,
    body: &[u8],
    query: &str,
) -> Result<(Option<String>, Option<String>)> {
    let fields: Map<String, Value> = if body.trim_ascii().is_empty() {
        Map::new()
    } else {
        serde_json::from_slice(body)
            .map_err(|e| query::invalid(format!("Invalid JAR request: {e}")))?
    };
    let parameter = |key: &str, query_key: &str| -> Result<Option<String>> {
        let value = match fields.get(key) {
            Some(Value::String(s)) if !s.trim().is_empty() => Some(s.clone()),
            Some(v @ (Value::Number(_) | Value::Bool(_))) => Some(v.to_string()),
            None | Some(Value::Null | Value::String(_)) => query::parameter(query, query_key)?,
            _ => return Err(query::invalid(format!("Invalid {key}"))),
        };
        Ok(value.filter(|s| !s.trim().is_empty()))
    };

    let entry = parameter("entryClass", "entry-class")?;
    let args = parameter("programArgs", "program-args")?;
    if let Some(p) = parameter("parallelism", "parallelism")? {
        options.parallelism = Some(
            p.parse()
                .map_err(|_| query::invalid("Invalid parallelism"))?,
        );
    }
    if let Some(path) = parameter("savepointPath", "savepointPath")? {
        options.from_savepoint = Some(path);
    }
    if let Some(allow) = parameter("allowNonRestoredState", "allowNonRestoredState")? {
        options.allow_non_restored_state = Some(
            allow
                .parse()
                .map_err(|_| query::invalid("Invalid allowNonRestoredState"))?,
        );
    }
    Ok((entry, args))
}

pub(super) async fn route(
    monitor: &Monitor<impl WebMonitorBackend>,
    request: &Request,
    resource: &[&str],
    query: &str,
) -> Result<Response> {
    let repository = &monitor.jars;
    let method = request.method.as_str();
    let raw_id = match resource {
        [] if method == "GET" => {
            let files = repository.0.lock().await.clone();
            let files: Vec<_> = files.iter().map(|jar| jar.info()).collect();
            return Ok(Response::json(
                OK,
                json!({
                    "address": format!("http://{}", monitor.address), "files": files
                }),
            ));
        }
        [] => return Ok(Response::method_not_allowed("GET")),
        ["upload"] if method == "POST" => return repository.upload(request, query).await,
        ["upload"] => return Ok(Response::method_not_allowed("POST")),
        [_, "plan"] if !matches!(method, "GET" | "POST") => {
            return Ok(Response::method_not_allowed("GET, POST"))
        }
        [_, "run"] if method != "POST" => return Ok(Response::method_not_allowed("POST")),
        [id] | [id, "plan" | "run"] if !id.is_empty() => id,
        _ => return Ok(Response::error(NOT_FOUND, "Unknown endpoint")),
    };
    let id =
        String::from_utf8(query::decode(raw_id)?).map_err(|_| query::invalid("Invalid JAR ID"))?;
    upload::validate_name(&id)?;
    let file = {
        let mut files = repository.0.lock().await;
        let Some(index) = files.iter().position(|f| f.id == id) else {
            return Ok(Response::error(NOT_FOUND, "Unknown JAR"));
        };
        if resource.len() == 1 {
            if method != "DELETE" {
                return Ok(Response::method_not_allowed("DELETE"));
            }
            let file = files.remove(index);
            drop(files);
            if let Package::Jvm(archive) = &file.package {
                // Let an in-flight submission finish using the path without
                // blocking unrelated uploads or plans on the repository lock.
                let _exclusive = file.in_use.write().await;
                archive.delete()?;
            }
            return Ok(Response::json(OK, EmptyResponse {}));
        }
        files[index].clone()
    };
    let _in_use = file.in_use.read().await;
    let (graph, options) = file.submission(&request.body, query).await?;
    if resource[1] == "plan" {
        return Ok(Response::json(OK, JobPlan::from_graph(&graph)?));
    }
    Ok(match monitor.backend.submit_job(graph, options).await? {
        Some(id) => Response::json(OK, json!({"jobid": id})),
        None => Response::error(
            BAD_REQUEST,
            "This monitor does not support JobGraph submission",
        ),
    })
}
