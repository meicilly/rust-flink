//! Run a trusted Flink program in the capture JVM and project its operator graph
//! onto the same v1 document that the session and application clients submit.
use super::{deployment::PARALLELISM, job_graph};
use crate::{deployment::invalid, JobGraphPackage};
use flink_core::{JobID, OperatorID};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    env,
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const EXTRACTOR: &str = "org.apache.flink.rustbridge.JarGraphExtractorMain";
const TIMEOUT: Duration = Duration::from_secs(30);
const STDERR_TAIL_BYTES: u64 = 64 * 1024;

/// Recognize a JAR even if it was downloaded without its original filename.
pub(super) fn is_jar(path: &str) -> bool {
    let path = job_graph::local_path(Path::new(path));
    if path.is_dir() {
        return false;
    }
    if path
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("jar"))
    {
        return true;
    }
    let mut magic = [0; 4];
    path.is_file()
        && File::open(path)
            .and_then(|mut f| f.read_exact(&mut magic))
            .is_ok()
        && magic == *b"PK\x03\x04"
}

fn setting(name: &str) -> Option<PathBuf> {
    env::var_os(name)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

fn extractor() -> Result<Command> {
    // Cargo runs tests from the crate directory. Resolve bundled tools from
    // the checkout even when the CLI is launched from a different directory.
    let tools = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tools");
    let java = [
        setting("FLINK_JAVA_HOME"),
        setting("JAVA_HOME"),
        Some(tools.join("jdk")),
    ]
    .into_iter()
    .flatten()
    .map(|home| home.join("bin/java"))
    .find(|java| java.is_file())
    .unwrap_or_else(|| "java".into());
    let bridge = setting("FLINK_JVM_BRIDGE_JAR")
        .unwrap_or_else(|| tools.join("flink-jvm-bridge/flink-jvm-bridge.jar"));
    if !bridge.is_file() {
        return Err(invalid(format!(
            "FLINK_JVM_BRIDGE_JAR not found: {}",
            bridge.display()
        )));
    }
    let lib = setting("FLINK_DIST_LIB_DIR").unwrap_or_else(|| tools.join("flink-2.0.0/lib"));
    if !lib.is_dir() {
        return Err(invalid(format!(
            "FLINK_DIST_LIB_DIR not found: {}",
            lib.display()
        )));
    }
    let classpath = env::join_paths([bridge, lib.join("*")])
        .map_err(|e| invalid(format!("invalid JAR extractor classpath: {e}")))?;
    let mut command = Command::new(java);
    command
        .args(["-Xms64m", "-Xmx192m", "-cp"])
        .arg(classpath)
        .arg(EXTRACTOR);
    Ok(command)
}

struct TempDir(PathBuf);

impl TempDir {
    fn create() -> Result<Self> {
        let path = env::temp_dir().join(format!("flink-jar-{}", JobID::new()));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn extract(mut command: Command, timeout: Duration) -> Result<ExtractedGraph> {
    let dir = TempDir::create()?;
    let output = dir.0.join("graph.json");
    let stderr = dir.0.join("stderr");
    // The bridge redirects user stdout to stderr. A file avoids pipe
    // backpressure while waiting for the JVM, even for a very chatty main().
    let mut child = command
        .arg("--out")
        .arg(&output)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(File::create(&stderr)?)
        .spawn()
        .map_err(|e| {
            let java = command.get_program().to_string_lossy();
            RhError::new(
                ErrorCode::Io,
                format!(
                    "start JAR extractor with '{java}' (check FLINK_JAVA_HOME or JAVA_HOME): {e}"
                ),
            )
        })?;
    let start = Instant::now();
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if start.elapsed() < timeout => thread::sleep(Duration::from_millis(20)),
            result => {
                let _ = child.kill();
                let _ = child.wait();
                result?;
                return Err(RhError::new(
                    ErrorCode::State,
                    format!("JAR extraction timed out after {timeout:?}"),
                ));
            }
        }
    };
    if !status.success() {
        let mut log = File::open(stderr)?;
        let offset = log.metadata()?.len().saturating_sub(STDERR_TAIL_BYTES);
        log.seek(SeekFrom::Start(offset))?;
        let mut tail = Vec::new();
        log.take(STDERR_TAIL_BYTES).read_to_end(&mut tail)?;
        return Err(invalid(format!(
            "JAR extractor failed ({status}): {}",
            String::from_utf8_lossy(&tail).trim()
        )));
    }
    let bytes = fs::read(output).map_err(|e| {
        RhError::new(
            ErrorCode::Io,
            format!("JAR extractor did not produce a graph: {e}"),
        )
    })?;
    serde_json::from_slice(&bytes).map_err(|e| {
        RhError::new(
            ErrorCode::Serialization,
            format!("invalid JAR extractor graph: {e}"),
        )
    })
}

#[derive(Deserialize)]
struct ExtractedGraph {
    job_name: String,
    main_class: String,
    parallelism: u32,
    vertices: Vec<Vertex>,
    edges: Vec<Edge>,
}

#[derive(Deserialize)]
struct Vertex {
    id: OperatorID,
    name: String,
    parallelism: u32,
    max_parallelism: u32,
    metadata: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct Edge {
    source_id: OperatorID,
    target_id: OperatorID,
    partitioner: String,
    output_tag: Option<String>,
}

impl Vertex {
    fn into_wire(self) -> Value {
        // The bridge expands chains to one vertex per operator. Keep that
        // operator's Flink ID for both graph references and savepoint identity.
        json!({
            "id": self.id,
            "operator_ids": [self.id],
            "name": self.name,
            "parallelism": self.parallelism,
            "max_parallelism": self.max_parallelism,
            "metadata": self.metadata,
        })
    }
}

impl Edge {
    fn into_wire(self) -> Value {
        let pointwise = matches!(
            self.partitioner.as_str(),
            "FORWARD" | "RESCALE" | "POINTWISE"
        );
        let mut edge = json!({
            "source": self.source_id,
            "target": self.target_id,
            "distribution_pattern": if pointwise { "POINTWISE" } else { "ALL_TO_ALL" },
            "is_forward": self.partitioner == "FORWARD",
            "is_broadcast": self.partitioner == "BROADCAST",
        });
        if let Some(tag) = self.output_tag {
            edge["output_tag"] = Value::String(tag);
        }
        edge
    }
}

impl ExtractedGraph {
    fn into_package(self, mut configuration: BTreeMap<String, String>) -> Result<JobGraphPackage> {
        configuration.insert("$internal.application.main".into(), self.main_class);
        let mut graph = json!({
            "schema_version": 1,
            "job_name": self.job_name,
            "parallelism": self.parallelism,
        });
        graph["vertices"] = self.vertices.into_iter().map(Vertex::into_wire).collect();
        graph["edges"] = self.edges.into_iter().map(Edge::into_wire).collect();
        JobGraphPackage::from_graph(graph, configuration)
    }
}

impl JobGraphPackage {
    /// Run a trusted JAR's entry point locally and capture a validated v1 JobGraph.
    ///
    /// The manifest supplies the entry class unless overridden. Each program
    /// argument is passed literally. Flink applies `parallelism.default` while
    /// constructing the graph, preserving explicitly configured operator widths.
    /// Extraction is limited to 30 seconds and never submits the job.
    ///
    /// Set `FLINK_JAVA_HOME` or `JAVA_HOME` to select a JDK. The bridge and
    /// Flink libraries default to the checkout's tools directory and can be
    /// overridden with `FLINK_JVM_BRIDGE_JAR` and `FLINK_DIST_LIB_DIR`.
    pub async fn from_jar(
        path: impl AsRef<Path>,
        entry_class: Option<&str>,
        program_args: &[String],
        mut configuration: BTreeMap<String, String>,
    ) -> Result<Self> {
        let path = job_graph::local_path(path.as_ref());
        let jar = path.canonicalize().map_err(|e| {
            RhError::new(ErrorCode::Io, format!("open JAR '{}': {e}", path.display()))
        })?;
        let mut command = extractor()?;
        command.arg("--jar").arg(jar);
        if let Some(class) = entry_class {
            command.arg("--class").arg(class);
        }
        // Do not apply the default again after the program has set its own.
        if let Some(p) = configuration.remove(PARALLELISM) {
            command
                .arg("--parallelism")
                .arg(job_graph::parallelism(&p)?.to_string());
        }
        for arg in program_args {
            command.arg("--arg").arg(arg);
        }
        tokio::task::spawn_blocking(move || extract(command, TIMEOUT)?.into_package(configuration))
            .await
            .map_err(|e| RhError::new(ErrorCode::Internal, format!("JAR extraction task: {e}")))?
    }
}

#[cfg(test)]
mod tests;
