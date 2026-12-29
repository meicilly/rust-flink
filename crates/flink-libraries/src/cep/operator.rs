use super::{nfa::ComputationState, CepOutput, Nfa, Pattern, State, TimedOutPartialMatch};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct KeyState<T> {
    last_timestamp_ms: i64,
    active: Vec<ComputationState<T>>,
}

/// Serializable computation state. Supply the same pattern, including its
/// predicates, on restore. Closures are deliberately outside the snapshot.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct KeyedCepSnapshot<K, T> {
    states: Vec<State>,
    window_ms: Option<u64>,
    watermark_ms: Option<i64>,
    keys: Vec<(K, KeyState<T>)>,
}

pub type CepSnapshot<T> = KeyedCepSnapshot<(), T>;

/// Direct event-time processing. Events must be ordered within each key.
/// An event behind that key's active time or at/before the last watermark
/// is late and is dropped. Watermarks apply to all keys.
pub struct KeyedCepOperator<K, T> {
    nfa: Nfa<T>,
    watermark_ms: Option<i64>,
    keys: BTreeMap<K, KeyState<T>>,
}

impl<K: Ord + Clone, T: Clone> KeyedCepOperator<K, T> {
    pub fn new(pattern: Pattern<T>) -> Result<Self> {
        Ok(Self::from_nfa(Nfa::compile(pattern)?))
    }

    pub fn from_nfa(nfa: Nfa<T>) -> Self {
        Self {
            nfa,
            watermark_ms: None,
            keys: BTreeMap::new(),
        }
    }

    /// Only this key's time advances. Other keys may still have earlier events.
    pub fn process_element(&mut self, key: K, event: T, timestamp_ms: i64) -> CepOutput<T> {
        if self.is_late(timestamp_ms) {
            return CepOutput::default();
        }
        let state = self.keys.entry(key.clone()).or_insert_with(|| KeyState {
            last_timestamp_ms: timestamp_ms,
            active: Vec::new(),
        });
        if timestamp_ms < state.last_timestamp_ms {
            return CepOutput::default();
        }
        state.last_timestamp_ms = timestamp_ms;
        let output = self.nfa.process(&mut state.active, event, timestamp_ms);
        if state.active.is_empty() {
            self.keys.remove(&key);
        }
        output
    }

    fn is_late(&self, timestamp_ms: i64) -> bool {
        self.watermark_ms.is_some_and(|w| timestamp_ms <= w)
    }

    pub fn advance_watermark(&mut self, watermark_ms: i64) -> Vec<(K, TimedOutPartialMatch<T>)> {
        if self.watermark_ms.is_some_and(|w| watermark_ms <= w) {
            return Vec::new();
        }
        self.watermark_ms = Some(watermark_ms);
        let mut expired = Vec::new();
        self.keys.retain(|key, state| {
            let timed_out = self.nfa.expire(&mut state.active, watermark_ms);
            expired.extend(timed_out.into_iter().map(|m| (key.clone(), m)));
            !state.active.is_empty()
        });
        expired
    }

    pub fn active_paths(&self) -> usize {
        self.keys.values().map(|state| state.active.len()).sum()
    }

    pub fn snapshot(&self) -> KeyedCepSnapshot<K, T> {
        KeyedCepSnapshot {
            states: self.nfa.states().to_vec(),
            window_ms: self.nfa.window_ms,
            watermark_ms: self.watermark_ms,
            keys: self
                .keys
                .iter()
                .map(|(key, state)| (key.clone(), state.clone()))
                .collect(),
        }
    }

    pub fn restore(pattern: Pattern<T>, snapshot: KeyedCepSnapshot<K, T>) -> Result<Self> {
        let mut operator = Self::new(pattern)?;
        if snapshot.states != operator.nfa.states() || snapshot.window_ms != operator.nfa.window_ms
        {
            return Err(RhError::new(
                ErrorCode::State,
                "CEP snapshot belongs to a different pattern",
            ));
        }
        operator.watermark_ms = snapshot.watermark_ms;
        for (key, state) in snapshot.keys {
            if state.active.is_empty()
                || !state
                    .active
                    .is_sorted_by_key(|p| p.matched.start_timestamp_ms)
                || state.active.iter().any(|p| {
                    p.state == 0
                        || p.state >= snapshot.states.len() - 1
                        || p.matched.events.is_empty()
                        || p.matched.start_timestamp_ms > p.matched.end_timestamp_ms
                        || p.matched.end_timestamp_ms > state.last_timestamp_ms
                })
                || operator.keys.insert(key, state).is_some()
            {
                return Err(RhError::new(
                    ErrorCode::State,
                    "invalid CEP computation state",
                ));
            }
        }
        Ok(operator)
    }
}

/// An ordered stream with a single implicit key.
pub struct CepOperator<T>(KeyedCepOperator<(), T>);

impl<T: Clone> CepOperator<T> {
    pub fn new(pattern: Pattern<T>) -> Result<Self> {
        KeyedCepOperator::new(pattern).map(Self)
    }

    pub fn from_nfa(nfa: Nfa<T>) -> Self {
        Self(KeyedCepOperator::from_nfa(nfa))
    }

    pub fn process_element(&mut self, event: T, timestamp_ms: i64) -> CepOutput<T> {
        self.0.process_element((), event, timestamp_ms)
    }

    pub fn advance_watermark(&mut self, watermark_ms: i64) -> Vec<TimedOutPartialMatch<T>> {
        self.0
            .advance_watermark(watermark_ms)
            .into_iter()
            .map(|(_, m)| m)
            .collect()
    }

    pub fn active_paths(&self) -> usize {
        self.0.active_paths()
    }

    pub fn snapshot(&self) -> CepSnapshot<T> {
        self.0.snapshot()
    }

    pub fn restore(pattern: Pattern<T>, snapshot: CepSnapshot<T>) -> Result<Self> {
        KeyedCepOperator::restore(pattern, snapshot).map(Self)
    }
}

/// Event-time buffering for out-of-order input. Equal timestamps retain arrival order.
pub struct PatternStream<T> {
    operator: CepOperator<T>,
    buffered: BTreeMap<i64, Vec<T>>,
}

impl<T> PatternStream<T> {
    pub(super) fn nfa(&self) -> &Nfa<T> {
        &self.operator.0.nfa
    }
}

/// Includes events waiting for the next watermark as well as active paths.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PatternStreamSnapshot<T> {
    operator: CepSnapshot<T>,
    buffered: BTreeMap<i64, Vec<T>>,
}

impl<T: Clone> PatternStream<T> {
    pub fn new(pattern: Pattern<T>) -> Result<Self> {
        Ok(Self {
            operator: CepOperator::new(pattern)?,
            buffered: BTreeMap::new(),
        })
    }

    /// Returns false for a late event.
    pub fn process_element(&mut self, event: T, timestamp_ms: i64) -> bool {
        if self.operator.0.is_late(timestamp_ms) {
            return false;
        }
        self.buffered.entry(timestamp_ms).or_default().push(event);
        true
    }

    pub fn advance_watermark(&mut self, watermark_ms: i64) -> CepOutput<T> {
        let mut output = CepOutput::default();
        while self
            .buffered
            .first_key_value()
            .is_some_and(|(&t, _)| t <= watermark_ms)
        {
            let (timestamp, events) = self.buffered.pop_first().unwrap();
            for event in events {
                let result = self.operator.process_element(event, timestamp);
                output.matches.extend(result.matches);
                output.timed_out.extend(result.timed_out);
            }
        }
        output
            .timed_out
            .extend(self.operator.advance_watermark(watermark_ms));
        output
    }

    pub fn snapshot(&self) -> PatternStreamSnapshot<T> {
        PatternStreamSnapshot {
            operator: self.operator.snapshot(),
            buffered: self.buffered.clone(),
        }
    }

    pub fn restore(pattern: Pattern<T>, snapshot: PatternStreamSnapshot<T>) -> Result<Self> {
        let operator = CepOperator::restore(pattern, snapshot.operator)?;
        if snapshot
            .buffered
            .keys()
            .next()
            .is_some_and(|&t| operator.0.is_late(t))
        {
            return Err(RhError::new(
                ErrorCode::State,
                "buffered event behind CEP watermark",
            ));
        }
        Ok(Self {
            operator,
            buffered: snapshot.buffered,
        })
    }
}
