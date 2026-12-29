use super::Nfa;
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};

type Predicate<T> = Arc<dyn Fn(&T) -> bool + Send + Sync>;

/// How the first occurrence follows the preceding stage. Begin uses Next.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CepContiguity {
    Next,
    FollowedBy,
    FollowedByAny,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CepQuantifier {
    Single,
    Times(usize),
    OneOrMore,
}

/// Portable structure of one pattern node. Optional applies to the whole group.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CepPatternStage {
    pub name: String,
    pub contiguity: CepContiguity,
    pub quantifier: CepQuantifier,
    pub optional: bool,
}

#[derive(Clone)]
pub(super) struct Stage<T> {
    pub spec: CepPatternStage,
    pub predicate: Option<Predicate<T>>,
}

/// A chain of named patterns. Conditions are combined from left to right.
/// A node without conditions accepts every event.
#[derive(Clone)]
pub struct Pattern<T> {
    pub(super) stages: Vec<Stage<T>>,
    pub(super) window: Option<Duration>,
    pub(super) error: Option<&'static str>,
}

impl<T: 'static> Pattern<T> {
    pub fn begin(name: impl Into<String>) -> Self {
        Self {
            stages: Vec::new(),
            window: None,
            error: None,
        }
        .append(name, CepContiguity::Next)
    }

    fn append(mut self, name: impl Into<String>, contiguity: CepContiguity) -> Self {
        self.stages.push(Stage {
            spec: CepPatternStage {
                name: name.into(),
                contiguity,
                quantifier: CepQuantifier::Single,
                optional: false,
            },
            predicate: None,
        });
        self
    }

    fn current(&mut self) -> &mut Stage<T> {
        self.stages
            .last_mut()
            .expect("begin creates the first stage")
    }

    pub fn where_cond(mut self, predicate: impl Fn(&T) -> bool + Send + Sync + 'static) -> Self {
        let stage = self.current();
        stage.predicate = Some(match stage.predicate.take() {
            Some(previous) => Arc::new(move |event| previous(event) && predicate(event)),
            None => Arc::new(predicate),
        });
        self
    }

    pub fn or(mut self, predicate: impl Fn(&T) -> bool + Send + Sync + 'static) -> Self {
        let stage = self.current();
        stage.predicate = Some(match stage.predicate.take() {
            Some(previous) => Arc::new(move |event| previous(event) || predicate(event)),
            None => Arc::new(predicate),
        });
        self
    }

    /// Only the immediately following event can match.
    pub fn next(self, name: impl Into<String>) -> Self {
        self.append(name, CepContiguity::Next)
    }

    /// Take the first subsequent event that satisfies the condition.
    pub fn followed_by(self, name: impl Into<String>) -> Self {
        self.append(name, CepContiguity::FollowedBy)
    }

    /// Fork a new path for every subsequent matching event.
    pub fn followed_by_any(self, name: impl Into<String>) -> Self {
        self.append(name, CepContiguity::FollowedByAny)
    }

    fn quantify(mut self, quantifier: CepQuantifier) -> Self {
        if !matches!(self.current().spec.quantifier, CepQuantifier::Single) {
            self.error = Some("a stage can have only one repetition quantifier");
        }
        self.current().spec.quantifier = quantifier;
        self
    }

    /// Take exactly `n` occurrences, skipping non-matches between repetitions.
    pub fn times(self, n: usize) -> Self {
        self.quantify(CepQuantifier::Times(n))
    }

    /// Each nonempty prefix of the repetitions may continue to the next node.
    pub fn one_or_more(self) -> Self {
        self.quantify(CepQuantifier::OneOrMore)
    }

    /// Permit skipping the entire node, including all its repetitions.
    pub fn optional(mut self) -> Self {
        if self.current().spec.optional {
            self.error = Some("optional already applied");
        }
        self.current().spec.optional = true;
        self
    }

    /// Bound the time between first and last events, including the deadline.
    pub fn within(mut self, duration: Duration) -> Self {
        self.window = Some(duration);
        self
    }

    pub fn compile(self) -> Result<Nfa<T>> {
        Nfa::compile(self)
    }
}

impl<T> Pattern<T> {
    pub(super) fn window_ms(&self) -> Option<u64> {
        self.window
            .map(|d| d.as_millis().try_into().unwrap_or(u64::MAX))
    }
}
