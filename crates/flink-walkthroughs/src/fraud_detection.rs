//! Replay a bounded transaction stream through a keyed fraud detector.
//!
//! The timestamps drive a virtual processing clock. Inputs must be ordered by
//! timestamp, with ties processed in arrival order. A small payment arms its
//! account for `[timestamp, timestamp + 60_000)`. Another small payment renews
//! the minute. Ordinary payments leave the flag alone.
//!
//! ```
//! use flink_walkthroughs::{run_fraud_detection, Alert, Transaction};
//!
//! let alerts = run_fraud_detection([
//!     Transaction::new(3, 0, 0.80),
//!     Transaction::new(4, 100, 700.00),
//!     Transaction::new(3, 200, 871.15),
//! ])?;
//! assert_eq!(alerts, [Alert { id: 3 }]);
//! # Ok::<(), flink_datastream::RhError>(())
//! ```

use crate::invalid_data;
use flink_core::{
    IntSerializer, KeyGroupRange, LongSerializer, OperatorID, ValueState, ValueStateDescriptor,
};
use flink_datastream::{
    Collector, DataStream, ExecutionEnvironment, NonPartitionedContext,
    OneInputStreamProcessFunction, PartitionedContext, Result,
};
use flink_state::{
    HashMapKeyedStateBackend, HashMapStateBackend, KeyedBackendParameters, KeyedStateBackend,
    MemoryManager, StateBackend,
};
use flink_streaming_runtime::{InternalTimerService, TimerService};
use std::{cell::RefCell, rc::Rc, sync::Arc};

pub const SMALL_AMOUNT: f64 = 1.00;
pub const LARGE_AMOUNT: f64 = 500.00;
pub const ONE_MINUTE_MS: i64 = 60_000;

/// A payment with a millisecond timestamp and an amount in dollars.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Transaction {
    pub account_id: i64,
    pub timestamp: i64,
    pub amount: f64,
}

impl Transaction {
    pub fn new(account_id: i64, timestamp: i64, amount: f64) -> Self {
        Self {
            account_id,
            timestamp,
            amount,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if !self.amount.is_finite() || self.amount < 0.0 {
            return Err(invalid_data(
                "transaction amount must be finite and nonnegative",
            ));
        }
        Ok(())
    }
}

/// The alert ID is the account ID, as in the Java walkthrough.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Alert {
    pub id: i64,
}

/// A finite replacement for the rate-limited Java iterator.
pub struct TransactionSource<'a> {
    transactions: &'a [Transaction],
}

impl<'a> TransactionSource<'a> {
    pub fn new(transactions: &'a [Transaction]) -> Self {
        Self { transactions }
    }

    pub fn stream(&self, env: &ExecutionEnvironment) -> DataStream<Transaction> {
        env.from_collection(self.transactions.iter().copied())
            .with_name("transactions")
    }
}

/// Log and retain alerts from a local DataStream job.
#[derive(Default)]
pub struct AlertSink {
    alerts: Rc<RefCell<Vec<Alert>>>,
}

impl AlertSink {
    pub fn attach(&self, stream: DataStream<Alert>) {
        let alerts = Rc::clone(&self.alerts);
        stream.to_sink(move |alert| {
            tracing::info!(account_id = alert.id, "fraud alert");
            alerts.borrow_mut().push(alert);
        });
    }

    pub fn take(&self) -> Vec<Alert> {
        self.alerts.take()
    }
}

/// Both state handles follow the backend's current account. The flag is a
/// presence marker (1 or absent), and the timer state holds its exact deadline.
pub struct FraudDetector {
    backend: HashMapKeyedStateBackend<i64>,
    flag_state: Arc<dyn ValueState<i32>>,
    timer_state: Arc<dyn ValueState<i64>>,
    timers: InternalTimerService<i64>,
}

impl FraudDetector {
    pub fn new() -> Result<Self> {
        // One local subtask owns every account in the single key group.
        let mut backend =
            HashMapStateBackend::default().create_keyed_state_backend(KeyedBackendParameters {
                operator_id: OperatorID::new(),
                key_group_range: KeyGroupRange::new(0, 0)?,
                max_parallelism: 1,
                key_serializer: Arc::new(LongSerializer),
                memory_manager: Arc::new(MemoryManager::new(0)),
                restore_handles: vec![],
            })?;
        let flag_state = backend.get_value_state(
            0,
            Arc::new(IntSerializer),
            &ValueStateDescriptor::new("flag_state", Arc::new(IntSerializer)),
        )?;
        let timer_state = backend.get_value_state(
            0,
            Arc::new(IntSerializer),
            &ValueStateDescriptor::new("timer_state", Arc::new(LongSerializer)),
        )?;
        Ok(Self {
            backend,
            flag_state,
            timer_state,
            timers: InternalTimerService::new(),
        })
    }

    fn clear(&self) -> Result<()> {
        self.flag_state.clear()?;
        self.timer_state.clear()
    }

    fn cancel_timer(&mut self) -> Result<()> {
        if let Some(deadline) = self.timer_state.value()? {
            self.timers.delete_processing_time_timer(deadline);
        }
        Ok(())
    }

    // Dispatch all due timers before the next record, including timers owned
    // by other accounts. No per-account scan or wall-clock wait is required.
    fn advance_time(&mut self, now: i64) -> Result<()> {
        if now < self.timers.current_processing_time() {
            return Err(invalid_data("transaction timestamps must be nondecreasing"));
        }
        while let Some(timer) = self.timers.poll_processing_time(now) {
            self.backend.set_current_key(timer.key)?;
            if self.timer_state.value()? == Some(timer.timestamp) {
                self.clear()?;
            }
        }
        Ok(())
    }

    fn detect(&mut self, account_id: i64, amount: f64) -> Result<Option<Alert>> {
        self.backend.set_current_key(account_id)?;
        self.timers.set_current_key(account_id);

        if amount < SMALL_AMOUNT {
            let deadline = self
                .timers
                .current_processing_time()
                .checked_add(ONE_MINUTE_MS)
                .ok_or_else(|| invalid_data("fraud timer deadline overflow"))?;
            self.cancel_timer()?;
            self.timers.register_processing_time_timer(deadline)?;
            self.timer_state.update(deadline)?;
            self.flag_state.update(1)?;
        } else if amount > LARGE_AMOUNT && self.flag_state.value()?.is_some() {
            self.cancel_timer()?;
            self.clear()?;
            return Ok(Some(Alert { id: account_id }));
        }
        Ok(None)
    }
}

impl OneInputStreamProcessFunction<Transaction, Alert> for FraudDetector {
    fn process_record(
        &mut self,
        transaction: Transaction,
        output: &mut Collector<Alert>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        transaction.validate()?;
        self.advance_time(transaction.timestamp)?;
        if let Some(alert) = self.detect(*ctx.current_key::<i64>()?, transaction.amount)? {
            output.collect(alert);
        }
        Ok(())
    }

    fn end_input(&mut self, _: &mut Collector<Alert>, _: &NonPartitionedContext) -> Result<()> {
        self.advance_time(i64::MAX)
    }
}

/// Run the complete source → keyed detector → alert sink job.
pub fn run_fraud_detection(transactions: impl AsRef<[Transaction]>) -> Result<Vec<Alert>> {
    let env = ExecutionEnvironment::new();
    let alerts = TransactionSource::new(transactions.as_ref())
        .stream(&env)
        .key_by(|transaction| transaction.account_id)
        .process(FraudDetector::new()?)
        .with_name("fraud-detector");
    let sink = AlertSink::default();
    sink.attach(alerts);
    env.execute()?;
    Ok(sink.take())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renewal_replaces_the_timer_and_both_exit_paths_release_state() -> Result<()> {
        let mut detector = FraudDetector::new()?;
        detector.advance_time(0)?;
        detector.detect(7, 0.20)?;
        detector.advance_time(10)?;
        detector.detect(7, 0.30)?;
        assert_eq!(detector.flag_state.value()?, Some(1));
        assert_eq!(detector.timer_state.value()?, Some(60_010));
        assert_eq!(detector.timers.processing_time_timers(), [(&7, 60_010)]);

        assert_eq!(detector.detect(7, 501.00)?, Some(Alert { id: 7 }));
        assert_eq!(detector.timers.num_processing_time_timers(), 0);
        assert_eq!(detector.flag_state.value()?, None);
        assert_eq!(detector.timer_state.value()?, None);

        detector.detect(7, 0.10)?;
        detector.advance_time(60_010)?;
        assert_eq!(detector.timers.num_processing_time_timers(), 0);
        assert_eq!(detector.flag_state.value()?, None);
        assert_eq!(detector.timer_state.value()?, None);
        Ok(())
    }
}
