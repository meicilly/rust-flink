use super::super::event::event_type::EventType;

/// Valid paths from Initial to Terminal are abeg, cbeg and cdg.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum State {
    #[default]
    Initial,
    W,
    X,
    Y,
    Z,
    Terminal,
    InvalidTransition,
}

impl State {
    pub fn transition(self, event: EventType) -> Self {
        use EventType::*;
        match (self, event) {
            (Self::Initial, A) => Self::W,
            (Self::Initial, C) => Self::X,
            (Self::W | Self::X, B) => Self::Y,
            (Self::X, D) | (Self::Y, E) => Self::Z,
            (Self::Z, G) => Self::Terminal,
            _ => Self::InvalidTransition,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{EventType::*, State::*};

    #[test]
    fn all_three_paths_terminate_and_f_is_always_invalid() {
        for path in [&[A, B, E, G][..], &[C, B, E, G], &[C, D, G]] {
            let mut state = Initial;
            for &event in path {
                assert_eq!(state.transition(F), InvalidTransition);
                state = state.transition(event);
            }
            assert_eq!(state, Terminal);
        }
    }
}
