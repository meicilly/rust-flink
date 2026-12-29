use super::{
    pattern::{CepContiguity as Contiguity, CepPatternStage, CepQuantifier as Quantifier, Stage},
    CepOutput, Pattern, PatternMatch, TimedOutPartialMatch,
};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// Targets index [`Nfa::states`]. The last state is the accepting sink.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StateTransition {
    /// Consume a matching event. Stay here until the node has `min_count` events.
    Take { target: usize, min_count: usize },
    /// Wait for another event, even on a match for `followed_by_any`.
    Ignore { on_match: bool },
    /// Try the target against the same event (epsilon transition).
    Proceed { target: usize },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    pub name: String,
    pub transitions: Vec<StateTransition>,
    stage: usize,
}

impl State {
    fn new(name: String, stage: usize, target: usize, min_count: usize, mode: Contiguity) -> Self {
        let mut transitions = vec![StateTransition::Take { target, min_count }];
        if mode != Contiguity::Next {
            transitions.push(StateTransition::Ignore {
                on_match: mode == Contiguity::FollowedByAny,
            });
        }
        Self {
            name,
            stage,
            transitions,
        }
    }

    fn proceed(&self) -> Option<usize> {
        self.transitions.iter().find_map(|edge| match edge {
            StateTransition::Proceed { target } => Some(*target),
            _ => None,
        })
    }
}

/// A compiled graph shared by all keys. Only the computation paths are mutable.
pub struct Nfa<T> {
    pub(super) stages: Vec<Stage<T>>,
    states: Vec<State>,
    accepting: Vec<bool>,
    pub(super) window_ms: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct ComputationState<T> {
    pub state: usize,
    // An ignored event has already explored this state's epsilon branch.
    can_proceed: bool,
    pub matched: PatternMatch<T>,
}

/// Shared by local execution and validation of portable CEP plans.
pub(super) fn compile_states<'a>(
    stages: impl ExactSizeIterator<Item = &'a CepPatternStage>,
) -> Result<Vec<State>> {
    let stage_count = stages.len();
    if stage_count == 0 {
        return Err(RhError::new(ErrorCode::Config, "empty CEP pattern"));
    }
    let mut names = HashSet::new();
    let mut states = Vec::new();
    for (i, stage) in stages.enumerate() {
        if stage.name.trim().is_empty() || !names.insert(&stage.name) {
            return Err(RhError::new(
                ErrorCode::Config,
                "expected unique, nonempty pattern names",
            ));
        }
        let repeat = match stage.quantifier {
            Quantifier::Times(0) => {
                return Err(RhError::new(ErrorCode::Config, "times must be positive"))
            }
            Quantifier::Single | Quantifier::Times(1) => None,
            Quantifier::Times(n) => Some(n),
            Quantifier::OneOrMore => Some(1),
        };
        let inner = states.len() + 1;
        let next = inner + usize::from(repeat.is_some());
        let mut entry = State::new(stage.name.clone(), i, inner, 1, stage.contiguity);
        if stage.optional {
            entry
                .transitions
                .push(StateTransition::Proceed { target: next });
        }
        states.push(entry);
        // The outer contiguity applies only to the first occurrence. Flink's
        // default inside a quantifier is SKIP_TILL_NEXT. A counted edge keeps
        // the graph size independent of the value supplied to times(n).
        if let Some(count) = repeat {
            let looping = matches!(stage.quantifier, Quantifier::OneOrMore);
            let target = if looping { inner } else { next };
            let mut body = State::new(stage.name.clone(), i, target, count, Contiguity::FollowedBy);
            if looping {
                body.transitions
                    .push(StateTransition::Proceed { target: next });
            }
            states.push(body);
        }
    }
    states.push(State {
        name: String::new(),
        stage: stage_count,
        transitions: Vec::new(),
    });
    Ok(states)
}

impl<T> Nfa<T> {
    pub fn compile(pattern: Pattern<T>) -> Result<Self> {
        if let Some(error) = pattern.error {
            return Err(RhError::new(ErrorCode::Config, error));
        }
        let states = compile_states(pattern.stages.iter().map(|s| &s.spec))?;
        let end = states.len() - 1;
        // A trailing optional node or loop can complete a match immediately.
        let mut accepting = vec![false; end + 1];
        accepting[end] = true;
        for index in (0..end).rev() {
            accepting[index] = states[index].proceed().is_some_and(|next| accepting[next]);
        }
        Ok(Self {
            window_ms: pattern.window_ms(),
            stages: pattern.stages,
            states,
            accepting,
        })
    }

    pub fn states(&self) -> &[State] {
        &self.states
    }

    pub(super) fn expire(
        &self,
        active: &mut Vec<ComputationState<T>>,
        now: i64,
    ) -> Vec<TimedOutPartialMatch<T>> {
        let Some(window_ms) = self.window_ms else {
            return Vec::new();
        };
        let deadline = |p: &ComputationState<T>| {
            p.matched
                .start_timestamp_ms
                .saturating_add_unsigned(window_ms)
        };
        // Paths remain in start-time order, including branches with the same start.
        let count = active.partition_point(|p| deadline(p) < now);
        active
            .drain(..count)
            .map(|p| TimedOutPartialMatch {
                timeout_timestamp_ms: deadline(&p),
                partial_match: p.matched,
            })
            .collect()
    }

    fn decisions(
        &self,
        path: Option<&ComputationState<T>>,
        event: &T,
        edges: &mut Vec<(usize, StateTransition)>,
    ) {
        let mut index = path.map_or(0, |p| p.state);
        let mut proceed = path.is_none_or(|p| p.can_proceed);
        loop {
            let state = &self.states[index];
            if state.transitions.is_empty() {
                break;
            }
            let matches = self.stages[state.stage]
                .predicate
                .as_ref()
                .is_none_or(|test| test(event));
            let mut next = None;
            for &edge in &state.transitions {
                match edge {
                    StateTransition::Take { .. } if matches => edges.push((index, edge)),
                    StateTransition::Ignore { on_match }
                        if path.is_some() && (!matches || on_match) =>
                    {
                        edges.push((index, edge));
                    }
                    StateTransition::Proceed { target } if proceed => next = Some(target),
                    _ => {}
                }
            }
            let Some(target) = next else { break };
            index = target;
            proceed = true;
        }
    }
}

impl<T: Clone> Nfa<T> {
    pub(super) fn process(
        &self,
        active: &mut Vec<ComputationState<T>>,
        event: T,
        timestamp_ms: i64,
    ) -> CepOutput<T> {
        let mut output = CepOutput {
            matches: Vec::new(),
            timed_out: self.expire(active, timestamp_ms),
        };
        let mut edges = Vec::new();
        // Offer the event to old paths first, then to a fresh start path.
        // A path created by a Take cannot consume this same event twice.
        let paths = std::mem::take(active).into_iter().map(Some).chain([None]);
        for path in paths {
            self.decisions(path.as_ref(), &event, &mut edges);
            let mut previous = path.map(|p| p.matched);
            let branches = edges.len();
            for (branch, (index, edge)) in edges.drain(..).enumerate() {
                // Move history on the last branch. Waiting on unrelated events
                // does not copy the events accumulated by a long-running loop.
                let mut matched = if branch + 1 == branches {
                    previous.take()
                } else {
                    previous.clone()
                }
                .unwrap_or_else(|| PatternMatch {
                    events: Default::default(),
                    start_timestamp_ms: timestamp_ms,
                    end_timestamp_ms: timestamp_ms,
                });
                match edge {
                    StateTransition::Ignore { .. } => active.push(ComputationState {
                        state: index,
                        can_proceed: false,
                        matched,
                    }),
                    StateTransition::Take { target, min_count } => {
                        let values = matched
                            .events
                            .entry(self.states[index].name.clone())
                            .or_default();
                        values.push(event.clone());
                        matched.end_timestamp_ms = timestamp_ms;
                        let state = if values.len() < min_count {
                            index
                        } else {
                            target
                        };
                        if self.states[state].transitions.is_empty() {
                            output.matches.push(matched);
                        } else {
                            if self.accepting[state] {
                                output.matches.push(matched.clone());
                            }
                            active.push(ComputationState {
                                state,
                                can_proceed: true,
                                matched,
                            });
                        }
                    }
                    StateTransition::Proceed { .. } => unreachable!("resolved in decisions"),
                }
            }
        }
        output
    }
}
