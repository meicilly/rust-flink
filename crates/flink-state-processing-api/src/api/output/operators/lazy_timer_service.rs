use crate::api::functions::state_bootstrap_function::processing_time;
use flink_state::{DistributionMode, OperatorStateHandle, StateMetaInfo, StreamStateHandle};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::Serialize;
use serde_json::Value;
use std::collections::HashMap;

fn serialization_error(error: serde_json::Error) -> RhError {
    RhError::new(ErrorCode::Serialization, error.to_string())
}

#[derive(Default)]
struct Queue {
    next: u64,
    active: HashMap<(Value, i64), u64>,
}

impl Queue {
    fn register(&mut self, key: Value, time: i64) {
        self.active.entry((key, time)).or_insert(self.next);
        self.next += 1;
    }

    fn ordered(self) -> Vec<(Value, i64)> {
        let mut timers: Vec<_> = self.active.into_iter().collect();
        timers.sort_unstable_by_key(|((_, time), sequence)| (*time, *sequence));
        timers.into_iter().map(|(timer, _)| timer).collect()
    }
}

#[derive(Default)]
pub(crate) struct Timers {
    event: Queue,
    processing: Queue,
}

impl Timers {
    pub(crate) fn snapshot(self, max_parallelism: i32) -> Result<Option<OperatorStateHandle>> {
        if self.event.active.is_empty() && self.processing.active.is_empty() {
            return Ok(None);
        }
        // DefaultKeyedProcessOperator restores its timers from a separate
        // union image (max, process-function entries, event, processing).
        // Managed state descriptors stay in the keyed backend's FKGS stream.
        let image = (
            max_parallelism,
            Vec::<()>::new(),
            self.event.ordered(),
            self.processing.ordered(),
        );
        let bytes = serde_json::to_vec(&image).map_err(serialization_error)?;
        let meta = StateMetaInfo {
            offsets: vec![0],
            distribution_mode: DistributionMode::Union,
        };
        Ok(Some(OperatorStateHandle {
            state_name_to_partition_offsets: [("keyed-process-v1".to_owned(), meta)].into(),
            delegate: StreamStateHandle::Inline(bytes.into()),
        }))
    }
}

/// Registers timers for the current key without advancing time or firing
/// callbacks. Only operators with pending timers get a timer snapshot.
pub struct LazyTimerService<'a, K> {
    pub(crate) key: &'a K,
    pub(crate) timers: &'a mut Timers,
}

impl<K> LazyTimerService<'_, K> {
    pub fn current_processing_time(&self) -> i64 {
        processing_time()
    }

    pub fn current_watermark(&self) -> i64 {
        i64::MIN
    }
}

impl<K: Serialize> LazyTimerService<'_, K> {
    pub fn register_event_time_timer(&mut self, time: i64) -> Result<()> {
        let key = serde_json::to_value(self.key).map_err(serialization_error)?;
        self.timers.event.register(key, time);
        Ok(())
    }

    pub fn register_processing_time_timer(&mut self, time: i64) -> Result<()> {
        let key = serde_json::to_value(self.key).map_err(serialization_error)?;
        self.timers.processing.register(key, time);
        Ok(())
    }

    pub fn delete_event_time_timer(&mut self, time: i64) -> Result<()> {
        let key = serde_json::to_value(self.key).map_err(serialization_error)?;
        self.timers.event.active.remove(&(key, time));
        Ok(())
    }

    pub fn delete_processing_time_timer(&mut self, time: i64) -> Result<()> {
        let key = serde_json::to_value(self.key).map_err(serialization_error)?;
        self.timers.processing.active.remove(&(key, time));
        Ok(())
    }
}
