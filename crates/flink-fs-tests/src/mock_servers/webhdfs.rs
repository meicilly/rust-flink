//! The two peers share a directory tree. Only DataNodes accept file bytes.

use super::{Peer, Reply, Request, State, DELEGATION_TOKEN};
use flink_filesystems::{
    crypto::{encode_path, percent_encode},
    FileStatus, FileSystem, Path, WriteMode,
};
use rh_common_error::Result;
use serde_json::{json, Value};

fn path(name: &str) -> Result<Path> {
    Path::parse(&format!("mem://cluster{name}"))
}

fn status(entry: &FileStatus, suffix: &str) -> Value {
    json!({
        "pathSuffix": suffix,
        "type": if entry.is_dir { "DIRECTORY" } else { "FILE" },
        "length": entry.len,
        "modificationTime": entry.modified_time_ms,
    })
}

fn boolean(result: Result<()>) -> Reply {
    Reply::new(200, json!({"boolean": result.is_ok()}).to_string())
}

fn redirect(state: &State, req: &Request, op: &str) -> Reply {
    let mut location = format!("{}{}?op={op}", state.data_node, encode_path(&req.path));
    if let Some(overwrite) = req.param("overwrite") {
        location.push_str(&format!("&overwrite={}", percent_encode(overwrite)));
    }
    // Leave delegation absent unless the DataNode issues its own token.
    // This makes forwarding by the client independently observable.
    if let Some(token) = &state.data_token {
        location.push_str(&format!("&delegation={}", percent_encode(token)));
    }
    Reply::empty(307).header("Location", &location)
}

pub(super) fn handle(state: &State, req: &Request, body: &[u8]) -> Reply {
    let Some(name) = req.path.strip_prefix("/webhdfs/v1/") else {
        return Reply::empty(400);
    };
    let Ok(file) = path(&format!("/{name}")) else {
        return Reply::empty(400);
    };
    let op = req.param("op").unwrap_or_default();
    let method = req.method.as_str();
    let fs = &state.files;
    if req.peer == Peer::DataNode {
        let token = state.data_token.as_deref().or_else(|| {
            state
                .data_node
                .starts_with("https://")
                .then_some(DELEGATION_TOKEN)
        });
        if req.param("delegation") != token
            || req.header("x-hadoop-delegation-token").is_some()
            || req.header("authorization").is_some()
        {
            return Reply::empty(403);
        }
        return match (method, op) {
            ("PUT", "CREATE") => {
                let mode = match req.param("overwrite") {
                    Some("true") => WriteMode::Overwrite,
                    Some("false") => WriteMode::NoOverwrite,
                    _ => return Reply::empty(400),
                };
                match fs.write(&file, body, mode) {
                    Ok(()) => Reply::empty(201),
                    Err(_) => Reply::empty(409),
                }
            }
            ("GET", "OPEN") => match fs.read(&file) {
                Ok(bytes) => Reply::new(200, bytes),
                Err(_) => Reply::empty(404),
            },
            _ => Reply::empty(400),
        };
    }

    if req.param("delegation") != Some(DELEGATION_TOKEN)
        || req.header("x-hadoop-delegation-token") != Some(DELEGATION_TOKEN)
        || req.header("authorization") != Some("Negotiate ticket")
    {
        return Reply::empty(403);
    }
    match (method, op) {
        ("PUT", "CREATE") | ("GET", "OPEN") => redirect(state, req, op),
        ("GET", "GETFILESTATUS") => match fs.stat(&file) {
            Ok(entry) => Reply::new(200, json!({"FileStatus": status(&entry, "")}).to_string()),
            Err(_) => Reply::empty(404),
        },
        ("GET", "LISTSTATUS") => {
            let Ok(entries) = fs.list_status(&file) else {
                return Reply::empty(404);
            };
            // Deliberately send unsorted entries to exercise client-side ordering.
            let children: Vec<_> = entries
                .iter()
                .rev()
                .map(|entry| {
                    let suffix = if entry.path == file {
                        ""
                    } else {
                        entry.path.path().rsplit('/').next().unwrap()
                    };
                    status(entry, suffix)
                })
                .collect();
            Reply::new(
                200,
                json!({"FileStatuses": {"FileStatus": children}}).to_string(),
            )
        }
        ("PUT", "MKDIRS") => boolean(fs.mkdirs(&file)),
        ("PUT", "RENAME") => {
            let mode = match req.param("renameoptions") {
                Some("OVERWRITE") => WriteMode::Overwrite,
                Some("NONE") => WriteMode::NoOverwrite,
                _ => return Reply::empty(400),
            };
            let Some(dst) = req.param("destination").filter(|dst| dst.starts_with('/')) else {
                return Reply::empty(400);
            };
            boolean(path(dst).and_then(|dst| fs.rename_atomic(&file, &dst, mode)))
        }
        ("DELETE", "DELETE") => boolean(fs.delete(&file, req.param("recursive") == Some("true"))),
        _ => Reply::empty(400),
    }
}
