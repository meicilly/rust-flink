//! M14 Track D benchmark & oracle-parity runner for Rust-Flink (--release).
//!
//! Workloads:
//! 1. wordcount     : HashMapStateBackend keyed ValueState word frequency count
//! 2. keyed_window  : Tumbling 10s event-time window aggregation via WindowOperator + Watermark
//! 3. state_backend : HashMap / RocksDB / ForSt state read/write + FsCheckpointStorage checkpoints
//! 4. sql_agg       : flink-table-planner + flink-table-runtime SQL GROUP BY aggregation

use flink_core::{
    state::{v1, v2},
    IntSerializer, KeyGroupRange, LongSerializer, OperatorID, StreamRecord, StringSerializer,
    Watermark,
};
use flink_state::{
    AsyncKeyedStateBackend, CheckpointType, FsCheckpointStorage, HashMapStateBackend,
    KeyedBackendParameters, KeyedStateBackend, MemoryManager, StateBackend,
};
use flink_streaming_runtime::{
    AsyncExecutionController, EventTimeWindows, OneInputStreamOperator, Output, StreamElement,
    StreamOperator, TimeWindow, WindowOperator,
};
use flink_table_api::{
    FieldValue::{BigInt, VarChar},
    RowData, Schema, TableEnvironment,
};
use flink_table_planner::{
    AggregateFunction as PlanAggFn, BinaryOp as PlanBinOp, ExecNode, Expr as PlanExpr, Optimizer,
    Planner,
};
use flink_table_runtime::{
    AggregateCall, BinaryOp as CalcBinOp, CalcOperator, ChangelogSinkMaterializer,
    Expr as CalcExpr, GroupAggregateOperator,
};
use flink_tests::state_harness::{BackendKind, ManagedShard, StateMatrixHarness};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, HashMap},
    env,
    fs::{self, File},
    io::{BufRead, BufReader, BufWriter, Write},
    num::NonZeroUsize,
    path::PathBuf,
    sync::Arc,
    time::Instant,
};

const BATCH_SIZE: usize = 256;

struct Options {
    workload: String,
    input: Option<PathBuf>,
    output: Option<PathBuf>,
    backend: String,
    records: usize,
    keys: i32,
    checkpoints: usize,
}

fn parse_args() -> Result<Options> {
    let mut opts = Options {
        workload: String::new(),
        input: None,
        output: None,
        backend: "hashmap".into(),
        records: 50_000,
        keys: 1_024,
        checkpoints: 5,
    };
    let mut args = env::args().skip(1);
    while let Some(flag) = args.next() {
        let val = args
            .next()
            .ok_or_else(|| RhError::new(ErrorCode::Config, format!("missing value for {flag}")))?;
        match flag.as_str() {
            "--workload" => opts.workload = val.to_ascii_lowercase(),
            "--input" => opts.input = Some(PathBuf::from(val)),
            "--output" => opts.output = Some(PathBuf::from(val)),
            "--backend" => opts.backend = val.to_ascii_lowercase(),
            "--records" => {
                opts.records = val
                    .parse()
                    .map_err(|e| RhError::new(ErrorCode::Config, format!("bad --records: {e}")))?
            }
            "--keys" => {
                opts.keys = val
                    .parse()
                    .map_err(|e| RhError::new(ErrorCode::Config, format!("bad --keys: {e}")))?
            }
            "--checkpoints" => {
                opts.checkpoints = val.parse().map_err(|e| {
                    RhError::new(ErrorCode::Config, format!("bad --checkpoints: {e}"))
                })?
            }
            other => {
                return Err(RhError::new(
                    ErrorCode::Config,
                    format!("unknown option {other}"),
                ))
            }
        }
    }
    Ok(opts)
}

fn peak_rss_mib() -> f64 {
    let Ok(status) = fs::read_to_string("/proc/self/status") else {
        return 0.0;
    };
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            let kb: f64 = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0.0);
            return kb / 1024.0;
        }
    }
    0.0
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64) * p).ceil().max(1.0) as usize - 1;
    sorted[idx.min(sorted.len() - 1)]
}

fn quantiles(samples: &mut [f64]) -> (f64, f64, f64) {
    samples.sort_by(|a, b| a.total_cmp(b));
    (
        percentile(samples, 0.50),
        percentile(samples, 0.95),
        percentile(samples, 0.99),
    )
}

fn write_sorted_lines(path: &PathBuf, mut lines: Vec<String>) -> Result<()> {
    lines.sort();
    let file = File::create(path)
        .map_err(|e| RhError::new(ErrorCode::Io, format!("create output failed: {e}")))?;
    let mut writer = BufWriter::new(file);
    for line in &lines {
        writeln!(writer, "{line}")
            .map_err(|e| RhError::new(ErrorCode::Io, format!("write output failed: {e}")))?;
    }
    writer
        .flush()
        .map_err(|e| RhError::new(ErrorCode::Io, format!("flush output failed: {e}")))?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Workload 1: WordCount
// ---------------------------------------------------------------------------
fn run_wordcount(opts: &Options) -> Result<()> {
    let input_path = opts
        .input
        .as_ref()
        .ok_or_else(|| RhError::new(ErrorCode::Config, "wordcount requires --input"))?;
    let file = File::open(input_path)
        .map_err(|e| RhError::new(ErrorCode::Io, format!("open input failed: {e}")))?;
    let reader = BufReader::new(file);

    let backend = HashMapStateBackend::default();
    let params = KeyedBackendParameters {
        operator_id: OperatorID::new(),
        key_group_range: KeyGroupRange::new(0, 127)?,
        max_parallelism: 128,
        key_serializer: Arc::new(StringSerializer),
        memory_manager: Arc::new(MemoryManager::new(1 << 20)),
        restore_handles: vec![],
    };
    let mut db = backend.create_keyed_state_backend(params)?;
    let state = db.get_value_state(
        0,
        Arc::new(IntSerializer),
        &v1::ValueStateDescriptor::new("wordcount", Arc::new(LongSerializer)),
    )?;

    let mut distinct_keys: BTreeMap<String, ()> = BTreeMap::new();
    let mut total_tokens: u64 = 0;
    let mut total_lines: u64 = 0;
    let mut latencies_us: Vec<f64> = Vec::new();
    let mut batch_counts: HashMap<String, i64> = HashMap::new();

    let started = Instant::now();
    let mut batch_start = Instant::now();
    let mut in_batch = 0usize;

    for line_res in reader.lines() {
        let line =
            line_res.map_err(|e| RhError::new(ErrorCode::Io, format!("read line failed: {e}")))?;
        total_lines += 1;
        for token in line
            .to_ascii_lowercase()
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        {
            if token.is_empty() {
                continue;
            }
            *batch_counts.entry(token.to_owned()).or_insert(0) += 1;
            total_tokens += 1;
        }
        in_batch += 1;
        if in_batch >= BATCH_SIZE {
            for (word, delta) in batch_counts.drain() {
                distinct_keys.entry(word.clone()).or_insert(());
                db.set_current_key(word)?;
                let prev = state.value()?.unwrap_or(0);
                state.update(prev + delta)?;
            }
            latencies_us.push(batch_start.elapsed().as_secs_f64() * 1_000_000.0);
            batch_start = Instant::now();
            in_batch = 0;
        }
    }
    if in_batch > 0 {
        for (word, delta) in batch_counts.drain() {
            distinct_keys.entry(word.clone()).or_insert(());
            db.set_current_key(word)?;
            let prev = state.value()?.unwrap_or(0);
            state.update(prev + delta)?;
        }
        latencies_us.push(batch_start.elapsed().as_secs_f64() * 1_000_000.0);
    }
    let elapsed_secs = started.elapsed().as_secs_f64();

    let mut out_lines = Vec::with_capacity(distinct_keys.len());
    let mut checksum: i64 = 0;
    for word in distinct_keys.keys() {
        db.set_current_key(word.clone())?;
        let cnt = state.value()?.unwrap_or(0);
        checksum += cnt;
        out_lines.push(format!("{word}	{cnt}"));
    }
    if let Some(out) = &opts.output {
        write_sorted_lines(out, out_lines)?;
    }

    let (p50, p95, p99) = quantiles(&mut latencies_us);
    let report = json!({
        "workload": "wordcount",
        "backend": "hashmap",
        "lines": total_lines,
        "records": total_tokens,
        "distinct_words": distinct_keys.len(),
        "elapsed_ms": elapsed_secs * 1000.0,
        "throughput_rps": (total_tokens as f64) / elapsed_secs.max(1e-9),
        "p50_us": p50,
        "p95_us": p95,
        "p99_us": p99,
        "latency_samples": latencies_us.len(),
        "peak_rss_mib": peak_rss_mib(),
        "checksum": checksum,
    });
    println!("{report}");
    Ok(())
}

// ---------------------------------------------------------------------------
// Workload 2: Keyed Tumbling Event-Time Window Aggregation
// ---------------------------------------------------------------------------
#[derive(Clone, Serialize, Deserialize)]
struct WindowEvent {
    key: String,
    amount: i64,
}

#[derive(Clone)]
struct WindowResult {
    window_start: i64,
    window_end: i64,
    key: String,
    count: i64,
    sum_amount: i64,
}

struct VecOutput<T>(Vec<T>);

impl<T> Output<T> for VecOutput<T> {
    fn emit(&mut self, element: StreamElement<T>) -> Result<()> {
        if let StreamElement::Record(rec) = element {
            self.0.push(rec.value);
        }
        Ok(())
    }
}

fn run_keyed_window(opts: &Options) -> Result<()> {
    let input_path = opts
        .input
        .as_ref()
        .ok_or_else(|| RhError::new(ErrorCode::Config, "keyed_window requires --input"))?;
    let file = File::open(input_path)
        .map_err(|e| RhError::new(ErrorCode::Io, format!("open input failed: {e}")))?;
    let reader = BufReader::new(file);

    let mut parsed_events: Vec<(i64, WindowEvent)> = Vec::new();
    for (idx, line_res) in reader.lines().enumerate() {
        let line =
            line_res.map_err(|e| RhError::new(ErrorCode::Io, format!("read line failed: {e}")))?;
        if idx == 0 && line.starts_with("event_ts_ms,") {
            continue;
        }
        if line.trim().is_empty() {
            continue;
        }
        let mut parts = line.split(',');
        let ts: i64 = parts
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| RhError::new(ErrorCode::Config, format!("bad ts at line {idx}")))?;
        let key = parts
            .next()
            .ok_or_else(|| RhError::new(ErrorCode::Config, format!("bad key at line {idx}")))?
            .to_owned();
        let amount: i64 = parts
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| RhError::new(ErrorCode::Config, format!("bad amount at line {idx}")))?;
        parsed_events.push((ts, WindowEvent { key, amount }));
    }

    let window_size_ms = 10_000i64;
    let mut op = WindowOperator::new(
        OperatorID::new(),
        128,
        KeyGroupRange::new(0, 127)?,
        EventTimeWindows::tumbling(window_size_ms)?,
        |ev: &WindowEvent| ev.key.clone(),
        |key: &String, window: TimeWindow, items: &[WindowEvent]| {
            let count = items.len() as i64;
            let sum_amount: i64 = items.iter().map(|e| e.amount).sum();
            Ok(WindowResult {
                window_start: window.start,
                window_end: window.end,
                key: key.clone(),
                count,
                sum_amount,
            })
        },
    )?;
    op.initialize_state(None)?;
    op.open()?;

    let mut output = VecOutput(Vec::new());
    let mut latencies_us: Vec<f64> = Vec::new();
    let total_records = parsed_events.len();

    let started = Instant::now();
    let mut max_ts = i64::MIN;
    for chunk in parsed_events.chunks(BATCH_SIZE) {
        let batch_start = Instant::now();
        for (ts, ev) in chunk {
            max_ts = max_ts.max(*ts);
            op.process_element(StreamRecord::with_timestamp(ev.clone(), *ts), &mut output)?;
        }
        if max_ts > i64::MIN {
            op.process_watermark(Watermark(max_ts), &mut output)?;
        }
        latencies_us.push(batch_start.elapsed().as_secs_f64() * 1_000_000.0);
    }
    op.process_watermark(Watermark(i64::MAX / 2), &mut output)?;
    op.finish(&mut output)?;
    op.close()?;
    let elapsed_secs = started.elapsed().as_secs_f64();

    let mut out_lines = Vec::with_capacity(output.0.len());
    let mut checksum: i64 = 0;
    for r in &output.0 {
        checksum += r.sum_amount;
        out_lines.push(format!(
            "{}	{}	{}	{}	{}",
            r.window_start, r.window_end, r.key, r.count, r.sum_amount
        ));
    }
    if let Some(out) = &opts.output {
        write_sorted_lines(out, out_lines)?;
    }

    let (p50, p95, p99) = quantiles(&mut latencies_us);
    let report = json!({
        "workload": "keyed_window",
        "records": total_records,
        "windows_emitted": output.0.len(),
        "elapsed_ms": elapsed_secs * 1000.0,
        "throughput_rps": (total_records as f64) / elapsed_secs.max(1e-9),
        "p50_us": p50,
        "p95_us": p95,
        "p99_us": p99,
        "latency_samples": latencies_us.len(),
        "peak_rss_mib": peak_rss_mib(),
        "checksum": checksum,
    });
    println!("{report}");
    Ok(())
}

// ---------------------------------------------------------------------------
// Workload 3: State Backend (HashMap / RocksDB / ForSt) + Real Checkpoints
// ---------------------------------------------------------------------------
async fn run_state_backend(opts: &Options) -> Result<()> {
    let kind = match opts.backend.as_str() {
        "hashmap" => BackendKind::HashMap,
        "rocksdb" => BackendKind::RocksDb,
        "forst" => BackendKind::ForSt,
        other => {
            return Err(RhError::new(
                ErrorCode::Config,
                format!("unsupported --backend {other}"),
            ))
        }
    };

    let harness = StateMatrixHarness::new(&format!("m14_bench_{}", opts.backend), 128)?;
    let storage = harness.storage("chk_store")?;
    let records = opts.records.max(1);
    let keys = opts.keys.max(1);
    let checkpoints = opts.checkpoints.max(1);
    run_state_backend_chunked(kind, &harness, &storage, records, keys, checkpoints).await
}

async fn run_state_backend_chunked(
    kind: BackendKind,
    harness: &StateMatrixHarness,
    storage: &FsCheckpointStorage,
    records: usize,
    keys: i32,
    checkpoints: usize,
) -> Result<()> {
    let mut shards = harness.open_shards(kind, "work_run", 1, None)?;
    let cp_every = (records / checkpoints).max(1);
    let mut op_latencies_us: Vec<f64> = Vec::with_capacity(records);
    let mut cp_durations_ms: Vec<f64> = Vec::with_capacity(checkpoints);

    let mut processed = 0usize;
    let mut cp_id: u64 = 0;

    let started = Instant::now();
    while processed < records {
        let next_stop = (processed + cp_every).min(records);
        match &mut shards[0] {
            ManagedShard::HashMap(db) => {
                let state = db.get_value_state(
                    0,
                    Arc::new(IntSerializer),
                    &v1::ValueStateDescriptor::new("counter", Arc::new(LongSerializer)),
                )?;
                for i in processed..next_stop {
                    let k = (i as i32) % keys;
                    let t0 = Instant::now();
                    db.set_current_key(k)?;
                    let prev = state.value()?.unwrap_or(0);
                    state.update(prev + ((k as i64) + 1))?;
                    op_latencies_us.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
                }
            }
            ManagedShard::RocksDb(db) => {
                let state = db.get_value_state(
                    0,
                    Arc::new(IntSerializer),
                    &v1::ValueStateDescriptor::new("counter", Arc::new(LongSerializer)),
                )?;
                for i in processed..next_stop {
                    let k = (i as i32) % keys;
                    let t0 = Instant::now();
                    db.set_current_key(k)?;
                    let prev = state.value()?.unwrap_or(0);
                    state.update(prev + ((k as i64) + 1))?;
                    op_latencies_us.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
                }
            }
            ManagedShard::ForSt(db) => {
                let aec = Arc::new(AsyncExecutionController::new(
                    db.create_state_executor()?,
                    i32::from(harness.max_parallelism),
                    NonZeroUsize::new(8).unwrap(),
                )?);
                db.setup(aec.clone())?;
                let state = db.get_value_state(
                    0,
                    Arc::new(IntSerializer),
                    &v2::ValueStateDescriptor::new("counter", Arc::new(LongSerializer)),
                )?;
                for i in processed..next_stop {
                    let k = (i as i32) % keys;
                    let t0 = Instant::now();
                    let ctx = aec.build_context(Arc::new(k), k, 0)?;
                    db.switch_context(Some(ctx.clone()));
                    let prev = state.value()?.unwrap_or(0);
                    let fut = state.async_update(prev + ((k as i64) + 1));
                    tokio::pin!(fut);
                    loop {
                        while let Some(batch) = aec.trigger_if_needed(true)? {
                            batch.await?;
                        }
                        tokio::select! {
                            biased;
                            res = &mut fut => { res?; break; }
                            _ = tokio::task::yield_now() => {}
                        }
                    }
                    aec.dispose_context(&ctx)?;
                    op_latencies_us.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
                }
                db.switch_context(None);
            }
        }
        processed = next_stop;

        if (cp_id as usize) < checkpoints {
            cp_id += 1;
            let ct0 = Instant::now();
            let _ = harness
                .snapshot_to_disk(
                    &mut shards,
                    storage,
                    cp_id,
                    CheckpointType::Checkpoint,
                    None,
                )
                .await?;
            cp_durations_ms.push(ct0.elapsed().as_secs_f64() * 1000.0);
        }
    }
    let elapsed_secs = started.elapsed().as_secs_f64();

    // Deterministic read-back checksum across all keys
    let mut checksum: i64 = 0;
    match &mut shards[0] {
        ManagedShard::HashMap(db) => {
            let state = db.get_value_state(
                0,
                Arc::new(IntSerializer),
                &v1::ValueStateDescriptor::new("counter", Arc::new(LongSerializer)),
            )?;
            for k in 0..keys {
                db.set_current_key(k)?;
                checksum += state.value()?.unwrap_or(0);
            }
        }
        ManagedShard::RocksDb(db) => {
            let state = db.get_value_state(
                0,
                Arc::new(IntSerializer),
                &v1::ValueStateDescriptor::new("counter", Arc::new(LongSerializer)),
            )?;
            for k in 0..keys {
                db.set_current_key(k)?;
                checksum += state.value()?.unwrap_or(0);
            }
        }
        ManagedShard::ForSt(db) => {
            let aec = Arc::new(AsyncExecutionController::new(
                db.create_state_executor()?,
                i32::from(harness.max_parallelism),
                NonZeroUsize::new(8).unwrap(),
            )?);
            db.setup(aec.clone())?;
            let state = db.get_value_state(
                0,
                Arc::new(IntSerializer),
                &v2::ValueStateDescriptor::new("counter", Arc::new(LongSerializer)),
            )?;
            for k in 0..keys {
                let ctx = aec.build_context(Arc::new(k), k, 0)?;
                db.switch_context(Some(ctx.clone()));
                checksum += state.value()?.unwrap_or(0);
                aec.dispose_context(&ctx)?;
            }
            db.switch_context(None);
        }
    }

    for shard in &mut shards {
        shard.dispose()?;
    }

    let (p50, p95, p99) = quantiles(&mut op_latencies_us);
    let mut cp_sorted = cp_durations_ms.clone();
    let (cp_p50, cp_p95, cp_p99) = quantiles(&mut cp_sorted);
    let cp_avg = if cp_durations_ms.is_empty() {
        0.0
    } else {
        cp_durations_ms.iter().sum::<f64>() / (cp_durations_ms.len() as f64)
    };

    let report = json!({
        "workload": "state_backend",
        "backend": kind.label(),
        "records": records,
        "keys": keys,
        "checkpoints": cp_durations_ms.len(),
        "elapsed_ms": elapsed_secs * 1000.0,
        "throughput_rps": (records as f64) / elapsed_secs.max(1e-9),
        "p50_us": p50,
        "p95_us": p95,
        "p99_us": p99,
        "latency_samples": op_latencies_us.len(),
        "checkpoint_avg_ms": cp_avg,
        "checkpoint_p50_ms": cp_p50,
        "checkpoint_p95_ms": cp_p95,
        "checkpoint_p99_ms": cp_p99,
        "checkpoint_ms_samples": cp_durations_ms,
        "peak_rss_mib": peak_rss_mib(),
        "checksum": checksum,
    });
    println!("{report}");
    Ok(())
}

// ---------------------------------------------------------------------------
// Workload 4: SQL / Table Aggregation Query (flink-table-planner + runtime)
// ---------------------------------------------------------------------------
fn col_idx(schema: &Schema, expr: &PlanExpr) -> Result<usize> {
    let PlanExpr::Column(ident) = expr else {
        return Err(RhError::new(
            ErrorCode::Config,
            format!("expected column expr, got {expr}"),
        ));
    };
    schema
        .index_of(&ident.name)
        .ok_or_else(|| RhError::new(ErrorCode::Config, format!("unknown column {}", ident.name)))
}

fn to_calc_expr(schema: &Schema, expr: &PlanExpr) -> Result<CalcExpr> {
    match expr {
        PlanExpr::Column(_) => Ok(CalcExpr::Column(col_idx(schema, expr)?)),
        PlanExpr::Literal(v) => Ok(CalcExpr::Literal(v.clone())),
        PlanExpr::Binary { left, op, right } => {
            let l = to_calc_expr(schema, left)?;
            let r = to_calc_expr(schema, right)?;
            let cop = match op {
                PlanBinOp::Eq => CalcBinOp::Eq,
                PlanBinOp::NotEq => CalcBinOp::Ne,
                PlanBinOp::Lt => CalcBinOp::Lt,
                PlanBinOp::LtEq => CalcBinOp::Le,
                PlanBinOp::Gt => CalcBinOp::Gt,
                PlanBinOp::GtEq => CalcBinOp::Ge,
                PlanBinOp::And => CalcBinOp::And,
                PlanBinOp::Or => CalcBinOp::Or,
                PlanBinOp::Add => CalcBinOp::Add,
                PlanBinOp::Subtract => CalcBinOp::Sub,
                PlanBinOp::Multiply => CalcBinOp::Mul,
                PlanBinOp::Divide => CalcBinOp::Div,
            };
            Ok(l.binary(cop, r))
        }
        other => Err(RhError::new(
            ErrorCode::Config,
            format!("unsupported scalar expr {other}"),
        )),
    }
}

async fn run_sql_agg(opts: &Options) -> Result<()> {
    let input_path = opts
        .input
        .as_ref()
        .ok_or_else(|| RhError::new(ErrorCode::Config, "sql_agg requires --input"))?;
    let file = File::open(input_path)
        .map_err(|e| RhError::new(ErrorCode::Io, format!("open input failed: {e}")))?;
    let reader = BufReader::new(file);

    let mut rows: Vec<RowData> = Vec::new();
    for (idx, line_res) in reader.lines().enumerate() {
        let line =
            line_res.map_err(|e| RhError::new(ErrorCode::Io, format!("read line failed: {e}")))?;
        if idx == 0 && line.starts_with("order_id,") {
            continue;
        }
        if line.trim().is_empty() {
            continue;
        }
        let mut parts = line.split(',');
        let order_id: i64 = parts
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| RhError::new(ErrorCode::Config, "bad order_id"))?;
        let region = parts
            .next()
            .ok_or_else(|| RhError::new(ErrorCode::Config, "bad region"))?
            .to_owned();
        let category = parts
            .next()
            .ok_or_else(|| RhError::new(ErrorCode::Config, "bad category"))?
            .to_owned();
        let amount: i64 = parts
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| RhError::new(ErrorCode::Config, "bad amount"))?;
        let qty: i64 = parts
            .next()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| RhError::new(ErrorCode::Config, "bad qty"))?;
        rows.push(RowData::insert(vec![
            BigInt(order_id),
            VarChar(region),
            VarChar(category),
            BigInt(amount),
            BigInt(qty),
        ]));
    }

    let env = TableEnvironment::new();
    let catalog = env.catalog(&env.current_catalog())?;
    let planner = Planner::new(catalog.as_ref());
    for ddl in [
        "CREATE TABLE orders (order_id BIGINT NOT NULL, region STRING NOT NULL, category STRING NOT NULL, amount BIGINT NOT NULL, qty BIGINT NOT NULL)",
        "CREATE TABLE orders_agg (region STRING NOT NULL, category STRING NOT NULL, order_cnt BIGINT NOT NULL, total_amount BIGINT NOT NULL, total_qty BIGINT NOT NULL)",
    ] {
        let ExecNode::CreateTable { table, definition } = planner.plan_exec(ddl).await? else {
            return Err(RhError::new(ErrorCode::Config, "expected CreateTable DDL"));
        };
        env.create_table(&table.object, definition).await?;
    }

    let sql = "INSERT INTO orders_agg                SELECT region, category, COUNT(order_id) AS order_cnt,                SUM(amount) AS total_amount, SUM(qty) AS total_qty                FROM orders WHERE amount >= 100 GROUP BY region, category";

    let started = Instant::now();

    let logical = planner.plan_sql(sql).await?;
    let optimized = Optimizer::default().optimize(logical);
    let exec_plan = optimized.to_exec();

    let ExecNode::StreamExecSink { input, .. } = exec_plan else {
        return Err(RhError::new(ErrorCode::Config, "expected StreamExecSink"));
    };
    let (post_calc, agg_node) = match *input {
        ExecNode::StreamExecCalc {
            input: inner,
            predicate,
            expressions,
            ..
        } => (Some((predicate, expressions)), *inner),
        other => (None, other),
    };
    let ExecNode::StreamExecGroupAggregate {
        input: scan_box,
        group_keys,
        aggregates,
        output_schema: agg_schema,
    } = agg_node
    else {
        return Err(RhError::new(
            ErrorCode::Config,
            "expected StreamExecGroupAggregate",
        ));
    };
    let ExecNode::StreamExecTableSourceScan {
        schema: scan_schema,
        projected_columns,
        pushed_filters,
        ..
    } = *scan_box
    else {
        return Err(RhError::new(
            ErrorCode::Config,
            "expected StreamExecTableSourceScan",
        ));
    };

    let scan_pred = pushed_filters
        .iter()
        .map(|f| to_calc_expr(&scan_schema, f))
        .try_fold(None, |acc: Option<CalcExpr>, next| -> Result<_> {
            let e = next?;
            Ok(Some(match acc {
                Some(p) => p.binary(CalcBinOp::And, e),
                None => e,
            }))
        })?;
    let scan_calc = CalcOperator::new(
        scan_pred,
        projected_columns
            .iter()
            .copied()
            .map(CalcExpr::Column)
            .collect(),
    );
    let projected_schema = Schema::new(
        projected_columns
            .iter()
            .map(|&i| scan_schema.columns[i].clone())
            .collect(),
    );

    let key_indices = group_keys
        .iter()
        .map(|k| col_idx(&projected_schema, k))
        .collect::<Result<Vec<_>>>()?;
    let mut agg_calls = Vec::with_capacity(aggregates.len());
    for agg in &aggregates {
        let PlanExpr::Aggregate { function, argument } = agg else {
            return Err(RhError::new(ErrorCode::Config, "expected Aggregate expr"));
        };
        let call = match function {
            PlanAggFn::Count => {
                AggregateCall::Count(col_idx(&projected_schema, argument.as_ref())?)
            }
            PlanAggFn::Sum => AggregateCall::Sum(col_idx(&projected_schema, argument.as_ref())?),
            PlanAggFn::Min => AggregateCall::Min(col_idx(&projected_schema, argument.as_ref())?),
            PlanAggFn::Max => AggregateCall::Max(col_idx(&projected_schema, argument.as_ref())?),
            PlanAggFn::Avg => {
                return Err(RhError::new(
                    ErrorCode::Config,
                    "AVG not used in Track D sql_agg workload",
                ))
            }
        };
        agg_calls.push(call);
    }

    let mut group_op = GroupAggregateOperator::new(key_indices, agg_calls, true)?;
    let post_project = match post_calc {
        Some((pred, exprs)) => {
            let p = pred
                .as_ref()
                .map(|e| to_calc_expr(&agg_schema, e))
                .transpose()?;
            let cols = exprs
                .iter()
                .map(|e| to_calc_expr(&agg_schema, e))
                .collect::<Result<Vec<_>>>()?;
            Some(CalcOperator::new(p, cols))
        }
        None => None,
    };

    let mut materializer = ChangelogSinkMaterializer::new(vec![0, 1])?;
    let mut latencies_us: Vec<f64> = Vec::new();
    let total_records = rows.len();

    for chunk in rows.chunks(BATCH_SIZE) {
        let bt0 = Instant::now();
        for row in chunk {
            let Some(scanned) = scan_calc.process(row)? else {
                continue;
            };
            for agg_out in group_op.process(&scanned)? {
                let projected = match &post_project {
                    Some(calc) => {
                        let Some(r) = calc.process(&agg_out)? else {
                            continue;
                        };
                        r
                    }
                    None => agg_out,
                };
                materializer.process(&projected)?;
            }
        }
        latencies_us.push(bt0.elapsed().as_secs_f64() * 1_000_000.0);
    }
    let view = materializer.current_view()?;
    let elapsed_secs = started.elapsed().as_secs_f64();

    let mut out_lines = Vec::with_capacity(view.len());
    let mut checksum: i64 = 0;
    for r in &view {
        let region = match &r.fields[0] {
            VarChar(s) => s.as_str(),
            _ => "",
        };
        let category = match &r.fields[1] {
            VarChar(s) => s.as_str(),
            _ => "",
        };
        let cnt = match &r.fields[2] {
            BigInt(v) => *v,
            _ => 0,
        };
        let total_amount = match &r.fields[3] {
            BigInt(v) => *v,
            _ => 0,
        };
        let total_qty = match &r.fields[4] {
            BigInt(v) => *v,
            _ => 0,
        };
        checksum += total_amount;
        out_lines.push(format!(
            "{region}	{category}	{cnt}	{total_amount}	{total_qty}"
        ));
    }
    if let Some(out) = &opts.output {
        write_sorted_lines(out, out_lines)?;
    }

    let (p50, p95, p99) = quantiles(&mut latencies_us);
    let report = json!({
        "workload": "sql_agg",
        "records": total_records,
        "output_groups": view.len(),
        "elapsed_ms": elapsed_secs * 1000.0,
        "throughput_rps": (total_records as f64) / elapsed_secs.max(1e-9),
        "p50_us": p50,
        "p95_us": p95,
        "p99_us": p99,
        "latency_samples": latencies_us.len(),
        "peak_rss_mib": peak_rss_mib(),
        "checksum": checksum,
    });
    println!("{report}");
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let opts = parse_args()?;
    match opts.workload.as_str() {
        "wordcount" => run_wordcount(&opts),
        "keyed_window" => run_keyed_window(&opts),
        "state_backend" => run_state_backend(&opts).await,
        "sql_agg" => run_sql_agg(&opts).await,
        other => Err(RhError::new(
            ErrorCode::Config,
            format!(
                "expected --workload wordcount|keyed_window|state_backend|sql_agg, got {other}"
            ),
        )),
    }
}
