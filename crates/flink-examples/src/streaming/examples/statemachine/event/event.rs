use super::event_type::EventType;

/// An input symbol and its originating IPv4 address, most significant byte first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Event {
    pub event_type: EventType,
    pub source_address: u32,
}

impl Event {
    pub fn new(event_type: EventType, source_address: u32) -> Self {
        Self {
            event_type,
            source_address,
        }
    }
}
