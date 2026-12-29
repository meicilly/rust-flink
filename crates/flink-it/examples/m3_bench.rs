//! Run one workload/backend per process so VmHWM is attributable to that run.
mod m3;

use flink_it::{bench, cluster_harness::ProcessClusterHarness};
use flink_state::{HashMapStateBackend, StateBackend};
use serde_json::json;
use std::{
    env,
    error::Error,
    fs::File,
    io::{self, BufReader, BufWriter},
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

struct Options {
    workload: String,
    backend: String,
    input: Option<String>,
    records: usize,
    keys: i32,
}

fn run(backend: &(impl StateBackend<String> + StateBackend<i32>), opts: &Options) -> Result<()> {
    let (m, counts) = match opts.workload.as_str() {
        "wordcount" => {
            let path = opts
                .input
                .as_ref()
                .ok_or("wordcount requires --input FILE")?;
            let (m, counts) = m3::word_count(backend, BufReader::new(File::open(path)?))?;
            (m, Some(counts))
        }
        "keyedstate" => {
            let m = m3::keyed_state(backend, opts.records, opts.keys)?;
            (m, None)
        }
        _ => return Err("expected --workload wordcount|keyedstate".into()),
    };
    let [p50, p95, p99] = m.latency_us;
    let mut row = json!({
        "workload": opts.workload, "backend": opts.backend, "records": m.records,
        "elapsed_ms": m.elapsed_ms, "throughput_rps": m.throughput_rps,
        "p50_us": p50, "p95_us": p95, "p99_us": p99,
        "peak_rss_mib": m.peak_rss_mib, "checksum": m.checksum,
    });
    if let Some(counts) = counts {
        row["batch_lines"] = json!(bench::BATCH_LINES);
        row["distinct_words"] = json!(counts.len());
        row["counts"] = json!(counts);
    } else {
        row["keys"] = json!(opts.keys);
    }
    println!("{row}");
    Ok(())
}

fn main() -> Result<()> {
    let mut opts = Options {
        workload: String::new(),
        backend: "hashmap".into(),
        input: None,
        records: 4096,
        keys: 128,
    };
    let mut args = env::args().skip(1);
    while let Some(flag) = args.next() {
        let arg = args
            .next()
            .ok_or_else(|| format!("missing value for {flag}"))?;
        match flag.as_str() {
            "--generate-lines" => {
                return Ok(bench::generate_wordcount(
                    BufWriter::new(io::stdout().lock()),
                    arg.parse()?,
                )?)
            }
            "--workload" => opts.workload = arg.to_ascii_lowercase(),
            "--backend" => opts.backend = arg.to_ascii_lowercase(),
            "--input" => opts.input = Some(arg),
            "--records" => opts.records = arg.parse()?,
            "--keys" => opts.keys = arg.parse()?,
            _ => return Err(format!("unknown option {flag}").into()),
        }
    }
    match opts.backend.as_str() {
        "hashmap" => run(&HashMapStateBackend::default(), &opts),
        "rocksdb" => {
            let tmp = ProcessClusterHarness::new()?;
            run(&m3::embedded(tmp.temp_dir()), &opts)
        }
        _ => Err("expected --backend hashmap|rocksdb".into()),
    }
}
