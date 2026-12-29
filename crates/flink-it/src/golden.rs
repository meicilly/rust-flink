//! Deterministic M1 fixtures. Only the WordCount files come from the JVM oracle.
use flink_core::{KeyGroupRange, StreamRecord, Watermark};
use flink_streaming_runtime::{
    DefaultKeyedProcessOperator, KeyedProcessFunction, StreamElement, TimeWindow,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::BTreeMap;
use std::fmt::Write;

pub const WORDCOUNT_INPUT: &str = include_str!("../../../tools/wordcount_golden_input.txt");
pub const WORDCOUNT_EXPECTED_TSV: &str =
    include_str!("../../../tools/wordcount_golden_expected.tsv");

/// Java's default regex word characters are ASCII letters, digits and underscore.
pub fn wordcount_tokens() -> impl Iterator<Item = String> {
    WORDCOUNT_INPUT
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|word| !word.is_empty())
        .map(str::to_ascii_lowercase)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WordCountMode {
    Batch,
    Streaming,
}

/// Match run_flink2_oracle.sh, including the per-key checks *before* sorting.
pub fn validate_wordcount<'a>(
    mode: WordCountMode,
    rows: impl IntoIterator<Item = (&'a str, u64)>,
) -> Result<()> {
    let mut counts = BTreeMap::new();
    for (index, (word, count)) in rows.into_iter().enumerate() {
        let previous = counts.insert(word, count);
        let valid_count = match mode {
            WordCountMode::Batch => previous.is_none() && count > 0,
            WordCountMode::Streaming => count.checked_sub(1) == Some(previous.unwrap_or(0)),
        };
        if !valid_count
            || word.is_empty()
            || !word
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
        {
            return Err(mismatch(format!(
                "{mode:?} WordCount row {}: ({word:?}, {count}), previous {previous:?}",
                index + 1
            )));
        }
    }
    let mut actual = String::with_capacity(WORDCOUNT_EXPECTED_TSV.len());
    for (word, count) in counts {
        writeln!(actual, "{word}\t{count}").expect("writing to a String cannot fail");
    }
    if actual != WORDCOUNT_EXPECTED_TSV {
        return Err(mismatch(format!(
            "{mode:?} WordCount expected:\n{WORDCOUNT_EXPECTED_TSV}got:\n{actual}"
        )));
    }
    Ok(())
}

pub const WINDOW_SIZE_MS: i64 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowResult {
    pub key: i32,
    pub window: TimeWindow,
    pub sum: i32,
}

#[derive(Debug, Clone, Copy)]
pub enum WindowStep {
    Event {
        key: i32,
        timestamp: i64,
        value: i32,
        late: bool,
    },
    /// Each advancing watermark follows the results it triggered.
    Watermark(i64, &'static [WindowResult]),
}

const fn event(key: i32, timestamp: i64, value: i32) -> WindowStep {
    WindowStep::Event {
        key,
        timestamp,
        value,
        late: false,
    }
}

const fn window(key: i32, start: i64, end: i64, sum: i32) -> WindowResult {
    WindowResult {
        key,
        window: TimeWindow { start, end },
        sum,
    }
}

/// Half-open windows with zero allowed lateness. A record behind the watermark
/// still contributes until its *window* closes. The final watermark drains the tail.
pub const TUMBLING_WINDOW_STEPS: &[WindowStep] = &[
    event(42, 7, 3),
    event(-1, 1, 5),
    event(42, 10, 11),
    event(42, 2, 4),
    WindowStep::Watermark(8, &[]),
    event(-1, 6, 1),
    event(42, 9, 2),
    WindowStep::Watermark(9, &[window(42, 0, 10, 9), window(-1, 0, 10, 6)]),
    WindowStep::Event {
        key: 42,
        timestamp: 9,
        value: 100,
        late: true,
    },
    event(42, 21, 13),
    event(42, 15, 7),
    WindowStep::Watermark(19, &[window(42, 10, 20, 18)]),
    WindowStep::Watermark(i64::MAX, &[window(42, 20, 30, 13)]),
];

impl WindowStep {
    /// Check just this step's emissions and increment in the late-record counter.
    /// Keys firing together may arrive in either order, always before the watermark.
    pub fn validate(&self, output: &[StreamElement<WindowResult>], dropped: u64) -> Result<()> {
        let valid = match *self {
            Self::Event { late, .. } => output.is_empty() && dropped == u64::from(late),
            Self::Watermark(time, expected) => {
                dropped == 0
                    && output.last() == Some(&StreamElement::Watermark(Watermark(time)))
                    && output.len() == expected.len() + 1
                    && expected.iter().all(|row| {
                        output.contains(&StreamElement::Record(StreamRecord::with_timestamp(
                            *row,
                            row.window.end - 1,
                        )))
                    })
            }
        };
        if !valid {
            return Err(mismatch(format!(
                "window step {self:?} emitted {output:?}, dropped {dropped}"
            )));
        }
        Ok(())
    }
}

/// One key in the checkpoint probe set, including keys expected to have no value.
/// Supply independent key groups so a partitioning error cannot validate itself.
#[derive(Debug)]
pub struct KeyedSnapshotEntry<'a> {
    pub key: i32,
    pub key_group: i32,
    pub value: Option<i64>,
    pub event_timers: &'a [i64],
    pub processing_timers: &'a [i64],
}

/// Probe all fixture keys and compare the complete timer queues in both domains.
/// The same expectations apply before snapshot and after restoring any subrange.
pub fn validate_keyed_snapshot<I, F>(
    operator: &DefaultKeyedProcessOperator<i32, I, F>,
    range: KeyGroupRange,
    entries: &[KeyedSnapshotEntry<'_>],
) -> Result<()>
where
    F: KeyedProcessFunction<i32, I, State = i64>,
{
    let mut event = Vec::new();
    let mut processing = Vec::new();
    for entry in entries {
        let owns = range.contains(entry.key_group);
        let expected = if owns { entry.value } else { None };
        let actual = operator.state_for_key(&entry.key).copied();
        if actual != expected {
            return Err(mismatch(format!(
                "key {} in group {} restored to {range:?}: expected {expected:?}, got {actual:?}",
                entry.key, entry.key_group
            )));
        }
        if owns {
            event.extend(entry.event_timers.iter().map(|&t| (entry.key, t)));
            processing.extend(entry.processing_timers.iter().map(|&t| (entry.key, t)));
        }
    }
    let timers = operator.timers();
    for (domain, mut expected, queue) in [
        ("event", event, timers.event_time_timers()),
        ("processing", processing, timers.processing_time_timers()),
    ] {
        let mut actual: Vec<_> = queue.into_iter().map(|(&key, t)| (key, t)).collect();
        // Preserve multiplicity, but do not require a particular heap layout.
        expected.sort_unstable();
        actual.sort_unstable();
        if actual != expected {
            return Err(mismatch(format!(
                "{domain} timers for {range:?}: expected {expected:?}, got {actual:?}"
            )));
        }
    }
    Ok(())
}

fn mismatch(message: String) -> RhError {
    RhError::new(ErrorCode::State, message)
}
