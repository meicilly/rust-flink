use super::super::dfa::state::State;
use super::event_type::EventType;
use std::{fmt, net::Ipv4Addr};

/// The state before the invalid transition, together with the offending event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Alert {
    pub address: u32,
    pub state: State,
    pub transition: EventType,
}

impl fmt::Display for Alert {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ALERT {} : {:?} -> {}",
            Ipv4Addr::from(self.address),
            self.state,
            self.transition
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alert_uses_the_java_ipv4_and_event_format() {
        let alert = Alert {
            address: 0xc000_0201,
            state: State::X,
            transition: EventType::F,
        };
        assert_eq!(alert.to_string(), "ALERT 192.0.2.1 : X -> f");
    }
}
