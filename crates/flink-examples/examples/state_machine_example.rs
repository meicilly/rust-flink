use flink_datastream::Result;
use flink_examples::{Event, EventType::*, StateMachineExample};
use std::net::Ipv4Addr;

fn main() -> Result<()> {
    let first = u32::from(Ipv4Addr::new(192, 0, 2, 1));
    let second = u32::from(Ipv4Addr::new(192, 0, 2, 2));
    let events = [
        Event::new(A, first),
        Event::new(C, second),
        Event::new(D, first), // invalid from W
        Event::new(D, second),
        Event::new(B, first),
        Event::new(F, second), // invalid from Z
        Event::new(E, first),
        Event::new(G, second),
        Event::new(G, first),
    ];
    for alert in StateMachineExample::run(events)? {
        println!("{alert}");
    }
    Ok(())
}
