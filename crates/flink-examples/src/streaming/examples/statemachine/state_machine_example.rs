//! Run Flink's deterministic finite automaton independently for each source IP.

use super::{
    dfa::state::State,
    event::{Alert, Event},
};
use flink_datastream::{
    Collector, ExecutionEnvironment, OneInputStreamProcessFunction, PartitionedContext, Result,
    StateDeclaration, ValueStateDeclaration,
};

pub struct StateMachineExample {
    current: ValueStateDeclaration<State>,
}

impl StateMachineExample {
    /// Return alerts in input order for a bounded sequence of events.
    pub fn run(events: impl IntoIterator<Item = Event>) -> Result<Vec<Alert>> {
        ExecutionEnvironment::new()
            .from_collection(events)
            .key_by(|event| event.source_address)
            .process(Self {
                current: ValueStateDeclaration::new("state"),
            })
            .collect()
    }
}

impl OneInputStreamProcessFunction<Event, Alert> for StateMachineExample {
    fn uses_states(&self) -> Vec<StateDeclaration> {
        vec![self.current.declaration()]
    }

    fn process_record(
        &mut self,
        event: Event,
        out: &mut Collector<Alert>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        let mut current = ctx.state_manager().value_state(&self.current)?;
        let state = current.value().copied().unwrap_or_default();
        match state.transition(event.event_type) {
            // An illegal transition leaves this address in its previous state.
            State::InvalidTransition => out.collect(Alert {
                address: event.source_address,
                state,
                transition: event.event_type,
            }),
            State::Terminal => current.clear(),
            next => current.update(next),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EventType::*;

    #[test]
    fn interleaved_addresses_keep_their_state_after_alerts() -> Result<()> {
        let alerts = StateMachineExample::run([
            Event::new(A, 1),
            Event::new(C, 2),
            Event::new(D, 1),
            Event::new(D, 2),
            Event::new(B, 1),
            Event::new(E, 2),
            Event::new(E, 1),
            Event::new(G, 2),
            Event::new(G, 1),
            Event::new(B, 2),
        ])?;
        assert_eq!(
            alerts,
            [
                Alert {
                    address: 1,
                    state: State::W,
                    transition: D
                },
                Alert {
                    address: 2,
                    state: State::Z,
                    transition: E
                },
                Alert {
                    address: 2,
                    state: State::Initial,
                    transition: B
                },
            ]
        );
        Ok(())
    }

    #[test]
    fn terminal_clears_the_key_for_the_next_sequence() -> Result<()> {
        let events = [A, B, E, G, C, B, E, G, C, D, G].map(|kind| Event::new(kind, 42));
        assert!(StateMachineExample::run(events)?.is_empty());
        Ok(())
    }
}
