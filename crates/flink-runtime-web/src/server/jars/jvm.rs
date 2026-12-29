//! Capture a trusted program in the same Flink client context as `flink run`.
//! Each invocation gets its own graph and log, independent of the stored JAR.
use super::{archive::TempDir, query::invalid, wait_for};
use flink_core::{IntermediateDataSetID, JobID, JobVertexID, KeyGroupRangeAssignment, OperatorID};
use flink_runtime_control::{
    DistributionPattern, IntermediateDataSet, JobEdge, JobGraph, JobVertex, ResultPartitionType,
};
use rh_common_error::Result;
use serde::Deserialize;
use std::{
    collections::{BTreeMap, HashMap},
    env,
    fs::{self, File},
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};

const EXTRACTOR: &str = "org.apache.flink.rustbridge.JarGraphExtractorMain";
const TIMEOUT: Duration = Duration::from_secs(30);
const STDERR_TAIL_BYTES: u64 = 64 * 1024;

fn setting(name: &str) -> Option<PathBuf> {
    env::var_os(name)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

fn extractor() -> Result<Command> {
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
        .map_err(|e| invalid(format!("Invalid JAR extractor classpath: {e}")))?;
    let mut command = Command::new(java);
    command
        .args(["-Xms64m", "-Xmx192m", "-cp"])
        .arg(classpath)
        .arg(EXTRACTOR);
    Ok(command)
}

// The dashboard supplies one command-line string. Preserve quoted spaces and
// empty arguments, but never ask a shell to expand an argument.
fn arguments(text: &str) -> Result<Vec<String>> {
    let mut args = Vec::new();
    let mut current = String::new();
    let mut quote = None;
    let mut started = false;
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if quote.is_none() && c.is_whitespace() {
            if started {
                args.push(std::mem::take(&mut current));
                started = false;
            }
            continue;
        }
        started = true;
        match c {
            '\0' => return Err(invalid("Invalid programArgs")),
            _ if quote == Some(c) => quote = None,
            '"' | '\'' if quote.is_none() => quote = Some(c),
            '\\' if quote != Some('\'') => {
                let escaped =
                    chars.next_if(|next| matches!(next, '\\' | '"' | '\'') || next.is_whitespace());
                current.push(escaped.unwrap_or(c));
            }
            _ => current.push(c),
        }
    }
    if quote.is_some() {
        return Err(invalid("Unclosed quote in programArgs"));
    }
    if started {
        args.push(current);
    }
    Ok(args)
}

pub(super) async fn graph(
    jar: PathBuf,
    entry: Option<String>,
    program_args: Option<String>,
    parallelism: Option<u32>,
) -> Result<JobGraph> {
    if let Some(p) = parallelism {
        KeyGroupRangeAssignment::check_parallelism_preconditions(p as i32)?;
    }
    let args = arguments(program_args.as_deref().unwrap_or_default())?;
    tokio::task::spawn_blocking(move || {
        let mut command = extractor()?;
        command.arg("--jar").arg(jar);
        if let Some(class) = entry {
            command.arg("--class").arg(class);
        }
        if let Some(p) = parallelism {
            command.arg("--parallelism").arg(p.to_string());
        }
        for arg in args {
            command.arg("--arg").arg(arg);
        }
        extract(command)?.into_graph()
    })
    .await
    .map_err(|e| invalid(format!("JAR extraction task: {e}")))?
}

fn extract(mut command: Command) -> Result<ExtractedGraph> {
    let dir = TempDir::create(&env::temp_dir())?;
    let output = dir.0.join("graph.json");
    let stderr = dir.0.join("stderr");
    // User stdout is redirected to stderr by the bridge. Avoid pipe
    // backpressure while waiting for a chatty or stuck main().
    let child = command
        .arg("--out")
        .arg(&output)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(File::create(&stderr)?)
        .spawn()
        .map_err(|e| {
            invalid(format!(
                "Cannot start JAR extractor with '{}' (check FLINK_JAVA_HOME or JAVA_HOME): {e}",
                command.get_program().to_string_lossy()
            ))
        })?;
    let status = wait_for(child, "JAR extraction", TIMEOUT)?;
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
    let bytes = fs::read(output)
        .map_err(|e| invalid(format!("JAR extractor did not produce a graph: {e}")))?;
    serde_json::from_slice(&bytes).map_err(|e| invalid(format!("Invalid JAR extractor graph: {e}")))
}

#[derive(Deserialize)]
struct ExtractedGraph {
    job_name: String,
    vertices: Vec<Vertex>,
    edges: Vec<Edge>,
}

#[derive(Deserialize)]
struct Vertex {
    id: JobVertexID,
    name: String,
    parallelism: u32,
    max_parallelism: u32,
    metadata: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct Edge {
    source_id: JobVertexID,
    target_id: JobVertexID,
    partitioner: String,
    output_tag: Option<String>,
}

impl ExtractedGraph {
    fn into_graph(self) -> Result<JobGraph> {
        let mut indices = HashMap::new();
        let mut vertices = Vec::with_capacity(self.vertices.len());
        for vertex in self.vertices {
            indices.insert(vertex.id, vertices.len());
            vertices.push(JobVertex {
                id: vertex.id,
                // The bridge expands chains to one vertex per Flink operator.
                operator_ids: vec![OperatorID::from_bytes(*vertex.id.as_bytes())],
                name: vertex.name,
                metadata: vertex.metadata,
                parallelism: vertex.parallelism,
                max_parallelism: Some(vertex.max_parallelism),
                inputs: Vec::new(),
                results: Vec::new(),
            });
        }
        let index = |id| {
            indices
                .get(&id)
                .copied()
                .ok_or_else(|| invalid(format!("Unknown JAR vertex {id}")))
        };
        for edge in self.edges {
            let source = index(edge.source_id)?;
            let target = index(edge.target_id)?;
            let id = IntermediateDataSetID::new();
            vertices[source].results.push(IntermediateDataSet {
                id,
                producer: edge.source_id,
                result_type: ResultPartitionType::Pipelined,
            });
            vertices[target].inputs.push(JobEdge {
                source: id,
                target: edge.target_id,
                distribution_pattern: match edge.partitioner.as_str() {
                    "FORWARD" | "RESCALE" | "POINTWISE" => DistributionPattern::Pointwise,
                    _ => DistributionPattern::AllToAll,
                },
                is_forward: edge.partitioner == "FORWARD",
                is_broadcast: edge.partitioner == "BROADCAST",
                type_number: 0,
                output_tag: edge.output_tag,
            });
        }
        Ok(JobGraph {
            job_id: JobID::new(),
            job_name: self.job_name,
            vertices,
        })
    }
}
