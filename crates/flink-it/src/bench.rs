//! M3 single-threaded state benchmarks. Backend construction lives in the
//! example because the concrete backends are dev-dependencies of flink-it.
use flink_core::{MapState, ValueState};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::BTreeMap,
    fs,
    io::{self, BufRead, Write},
    time::{Duration, Instant},
};

pub const BATCH_LINES: usize = 256;
pub type Counts = BTreeMap<String, i64>;

/// Eight tokens per line, with repeats, case changes and non-word delimiters.
pub fn generate_wordcount(mut out: impl Write, lines: usize) -> io::Result<()> {
    for i in 0..lines {
        writeln!(
            out,
            "Flink, state! KEY_{} rust-stream Flink; batch {}",
            i % 8,
            i % 5
        )?;
    }
    out.flush()
}

/// Nearest ranks, retaining sub-microsecond resolution until presentation.
pub fn percentiles_us(samples: &mut [Duration]) -> [f64; 3] {
    if samples.is_empty() {
        return [0.0; 3];
    }
    samples.sort_unstable();
    [50, 95, 99].map(|p| samples[(samples.len() * p).div_ceil(100) - 1].as_secs_f64() * 1e6)
}

pub fn peak_rss_mib() -> io::Result<f64> {
    let status = fs::read_to_string("/proc/self/status")?;
    let kib = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|value| value.trim().strip_suffix(" kB"))
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing or invalid VmHWM"))?;
    Ok(kib as f64 / 1024.0)
}

#[derive(Debug)]
pub struct Metrics {
    pub records: usize,
    pub elapsed_ms: f64,
    pub throughput_rps: f64,
    pub latency_us: [f64; 3],
    pub peak_rss_mib: f64,
    pub checksum: i64,
}

fn metrics(
    records: usize,
    elapsed: Duration,
    mut samples: Vec<Duration>,
    checksum: i64,
) -> Result<Metrics> {
    Ok(Metrics {
        records,
        elapsed_ms: elapsed.as_secs_f64() * 1e3,
        throughput_rps: records as f64 / elapsed.as_secs_f64(),
        latency_us: percentiles_us(&mut samples),
        peak_rss_mib: peak_rss_mib()?,
        checksum,
    })
}

/// Pre-aggregate a bounded batch, then merge each partial count into keyed state.
/// Only the final, untimed readback supplies the output and checksum.
pub fn word_count(
    input: impl BufRead,
    mut select: impl FnMut(String) -> Result<()>,
    state: &dyn ValueState<i64>,
) -> Result<(Metrics, Counts)> {
    let mut lines = input.lines().peekable();
    let mut counts = Counts::new();
    let mut samples = Vec::new();
    let mut records = 0;
    let start = Instant::now();
    loop {
        let batch = Instant::now();
        if lines.peek().is_none() {
            break;
        }
        let mut partial = Counts::new();
        for line in lines.by_ref().take(BATCH_LINES) {
            // WordCount.jar applies lowercasing before Java's ASCII \W+ split.
            let lower = line?.to_lowercase();
            for word in lower
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .filter(|w| !w.is_empty())
            {
                *partial.entry(word.to_owned()).or_default() += 1;
                records += 1;
            }
        }
        for (word, delta) in partial {
            select(word.clone())?;
            state.update(state.value()?.unwrap_or_default() + delta)?;
            counts.entry(word).or_default();
        }
        samples.push(batch.elapsed());
    }
    let elapsed = start.elapsed();
    for (word, count) in &mut counts {
        select(word.clone())?;
        *count = state
            .value()?
            .ok_or_else(|| RhError::new(ErrorCode::State, "missing word"))?;
    }
    let checksum = counts.values().sum();
    if checksum != records as i64 {
        return Err(RhError::new(
            ErrorCode::State,
            "word count checksum mismatch",
        ));
    }
    Ok((metrics(records, elapsed, samples, checksum)?, counts))
}

/// Round-robin keys. Each visit increments a total and one of four map buckets.
pub fn keyed_state(
    records: usize,
    keys: i32,
    mut select: impl FnMut(i32) -> Result<()>,
    value: &dyn ValueState<i64>,
    map: &dyn MapState<i32, i64>,
) -> Result<Metrics> {
    if keys <= 0 || records == 0 {
        return Err(RhError::new(
            ErrorCode::Config,
            "records and keys must be positive",
        ));
    }
    let keys = keys as usize;
    let mut samples = Vec::with_capacity(records);
    let start = Instant::now();
    for i in 0..records {
        let before = Instant::now();
        select((i % keys) as i32)?;
        let bucket = (i / keys % 4) as i32;
        value.update(value.value()?.unwrap_or_default() + 1)?;
        map.put(bucket, map.get(&bucket)?.unwrap_or_default() + 1)?;
        samples.push(before.elapsed());
    }
    let elapsed = start.elapsed();
    let mut checksum = 0;
    for key in 0..keys.min(records) {
        select(key as i32)?;
        let visits = (records - key).div_ceil(keys) as i64;
        let total = value.value()?.unwrap_or_default();
        if total != visits {
            return Err(RhError::new(
                ErrorCode::State,
                format!("wrong total for key {key}"),
            ));
        }
        checksum += total;
        for bucket in 0..4 {
            let count = map.get(&bucket)?.unwrap_or_default();
            if count != (visits + 3 - i64::from(bucket)) / 4 {
                return Err(RhError::new(
                    ErrorCode::State,
                    format!("wrong bucket {bucket} for key {key}"),
                ));
            }
            checksum += count;
        }
    }
    metrics(records, elapsed, samples, checksum)
}
