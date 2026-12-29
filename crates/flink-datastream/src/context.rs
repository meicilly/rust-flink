use crate::state::Declarations;
use crate::{Result, RuntimeExecutionMode, StateManager};
use std::any::Any;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;

struct Timers {
    now: i64,
    // Partition numbers are assigned in first-record order, so simultaneous
    // timers never depend on hash map iteration or the ordering of user keys.
    pending: BTreeSet<(i64, usize)>,
    due: BTreeSet<(i64, usize)>,
}

#[derive(Clone)]
pub(crate) struct Clock(Rc<RefCell<Timers>>);

impl Clock {
    fn new(now: i64) -> Self {
        Self(Rc::new(RefCell::new(Timers {
            now,
            pending: BTreeSet::new(),
            due: BTreeSet::new(),
        })))
    }

    pub fn now(&self) -> i64 {
        self.0.borrow().now
    }

    pub fn advance(&self, timestamp: i64) {
        let mut timers = self.0.borrow_mut();
        timers.now = timers.now.max(timestamp);
        let now = timers.now;
        if timers.pending.first().is_some_and(|&(time, _)| time <= now) {
            // Snapshot the due set. A callback may cancel another timer, or
            // schedule a timer for the next advance, even at the final watermark.
            let later = match now.checked_add(1) {
                Some(next) => timers.pending.split_off(&(next, 0)),
                None => BTreeSet::new(),
            };
            timers.due = std::mem::replace(&mut timers.pending, later);
        }
    }

    pub fn pop_due(&self) -> Option<(i64, usize)> {
        self.0.borrow_mut().due.pop_first()
    }
}

macro_rules! time_manager {
    ($name:ident) => {
        pub struct $name {
            clock: Clock,
            partition: usize,
        }

        impl $name {
            pub fn current_time(&self) -> i64 {
                self.clock.now()
            }
            /// Registrations are unique per (clock, partition, timestamp).
            pub fn register_timer(&self, timestamp: i64) -> bool {
                let mut timers = self.clock.0.borrow_mut();
                let key = (timestamp, self.partition);
                !timers.due.contains(&key) && timers.pending.insert(key)
            }
            pub fn delete_timer(&self, timestamp: i64) -> bool {
                let mut timers = self.clock.0.borrow_mut();
                let key = (timestamp, self.partition);
                timers.pending.remove(&key) || timers.due.remove(&key)
            }
        }
    };
}

time_manager!(ProcessingTimeManager);
time_manager!(EventTimeManager);

/// Operator-wide context for watermarks, initialization and input completion.
/// These callbacks have no current key.
pub struct NonPartitionedContext {
    pub(crate) processing: Clock,
    pub(crate) event: Clock,
    pub execution_mode: RuntimeExecutionMode,
    pub parallelism: usize,
}

impl NonPartitionedContext {
    pub(crate) fn new(execution_mode: RuntimeExecutionMode, parallelism: usize) -> Self {
        Self {
            processing: Clock::new(0),
            event: Clock::new(i64::MIN),
            execution_mode,
            parallelism,
        }
    }

    pub fn current_processing_time(&self) -> i64 {
        self.processing.now()
    }
    pub fn current_event_time(&self) -> i64 {
        self.event.now()
    }

    pub(crate) fn partition(
        &self,
        partition: usize,
        key: Option<Box<dyn Any>>,
        states: Declarations,
    ) -> PartitionedContext {
        PartitionedContext {
            state: StateManager::new(key, states),
            processing: ProcessingTimeManager {
                clock: self.processing.clone(),
                partition,
            },
            event: EventTimeManager {
                clock: self.event.clone(),
                partition,
            },
            execution_mode: self.execution_mode,
            parallelism: self.parallelism,
        }
    }
}

pub struct PartitionedContext {
    state: StateManager,
    processing: ProcessingTimeManager,
    event: EventTimeManager,
    pub execution_mode: RuntimeExecutionMode,
    pub parallelism: usize,
}

impl PartitionedContext {
    pub fn current_key<K: 'static>(&self) -> Result<&K> {
        self.state.current_key()
    }
    pub fn state_manager(&mut self) -> &mut StateManager {
        &mut self.state
    }
    pub fn processing_time_manager(&self) -> &ProcessingTimeManager {
        &self.processing
    }
    pub fn event_time_manager(&self) -> &EventTimeManager {
        &self.event
    }
}
