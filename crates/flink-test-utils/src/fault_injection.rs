//! Deterministic, rule-based faults for synchronous and asynchronous test code.
use rh_common_error::{ErrorCode, Result, RhError};
use std::{sync::Mutex, thread, time::Duration};

/// SplitMix64 state. Every seed, including zero, defines a reproducible stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChaosSeed(pub u64);

impl ChaosSeed {
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn sample(&mut self) -> f64 {
        // The high 53 bits are exactly representable. Never return 1.0.
        (self.next_u64() >> 11) as f64 / (1_u64 << 53) as f64
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FaultAction {
    Delay(Duration),
    Fail {
        code: ErrorCode,
        message: String,
    },
    /// Simulate a broken connection by returning a network error.
    ChannelDrop,
    /// Return a cancellation error without terminating the test runner.
    ProcessInterrupt,
}

/// Target and operation are exact matches, with `"*"` matching any value.
#[derive(Debug, Clone)]
pub struct FaultRule {
    pub target: String,
    pub op: String,
    pub action: FaultAction,
    pub probability: f64,
    pub max_triggers: Option<u64>,
    pub skip_first: u64,
}

impl FaultRule {
    pub fn new(target: impl Into<String>, op: impl Into<String>, action: FaultAction) -> Self {
        Self {
            target: target.into(),
            op: op.into(),
            action,
            probability: 1.0,
            max_triggers: None,
            skip_first: 0,
        }
    }

    fn triggers(&mut self, target: &str, op: &str, seed: &mut ChaosSeed) -> bool {
        if (self.target != "*" && self.target != target)
            || (self.op != "*" && self.op != op)
            || self.max_triggers == Some(0)
        {
            return false;
        }
        if self.skip_first > 0 {
            self.skip_first -= 1;
            return false;
        }
        if self.probability == 0.0 || (self.probability < 1.0 && seed.sample() >= self.probability)
        {
            return false;
        }
        if let Some(remaining) = &mut self.max_triggers {
            *remaining -= 1;
        }
        true
    }
}

/// A selected action, recorded before any delay or error is applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultEvent {
    pub rule_index: usize,
    pub target: String,
    pub op: String,
    pub action: FaultAction,
}

#[derive(Debug)]
struct State {
    seed: ChaosSeed,
    rules: Vec<FaultRule>,
    history: Vec<FaultEvent>,
}

/// Rules run in insertion order. The first trigger wins for each call.
/// Replaying the same sequence of calls with the same seed reproduces the history.
#[derive(Debug)]
pub struct FaultInjector {
    state: Mutex<State>,
}

impl FaultInjector {
    pub fn new(seed: ChaosSeed) -> Self {
        Self {
            state: Mutex::new(State {
                seed,
                rules: Vec::new(),
                history: Vec::new(),
            }),
        }
    }

    pub fn add_rule(&self, rule: FaultRule) -> Result<()> {
        if !(0.0..=1.0).contains(&rule.probability) {
            return Err(RhError::new(
                ErrorCode::Config,
                "fault probability must be in [0, 1]",
            ));
        }
        self.state.lock().unwrap().rules.push(rule);
        Ok(())
    }

    pub fn history(&self) -> Vec<FaultEvent> {
        self.state.lock().unwrap().history.clone()
    }

    pub fn maybe_inject(&self, target: &str, op: &str) -> Result<()> {
        if let Some(delay) = self.check(target, op)? {
            thread::sleep(delay);
        }
        Ok(())
    }

    pub async fn maybe_inject_async(&self, target: &str, op: &str) -> Result<()> {
        if let Some(delay) = self.check(target, op)? {
            tokio::time::sleep(delay).await;
        }
        Ok(())
    }

    // Serialize the decision, budget and history, releasing the lock before sleep.
    fn check(&self, target: &str, op: &str) -> Result<Option<Duration>> {
        let mut state = self.state.lock().unwrap();
        let State {
            seed,
            rules,
            history,
        } = &mut *state;
        for (rule_index, rule) in rules.iter_mut().enumerate() {
            if !rule.triggers(target, op, seed) {
                continue;
            }
            history.push(FaultEvent {
                rule_index,
                target: target.into(),
                op: op.into(),
                action: rule.action.clone(),
            });
            return match &rule.action {
                FaultAction::Delay(duration) => Ok(Some(*duration)),
                FaultAction::Fail { code, message } => Err(RhError::new(*code, message)),
                FaultAction::ChannelDrop => Err(RhError::new(
                    ErrorCode::Network,
                    format!("channel dropped at {target}/{op}"),
                )),
                FaultAction::ProcessInterrupt => Err(RhError::new(
                    ErrorCode::Cancelled,
                    format!("process interrupted at {target}/{op}"),
                )),
            };
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn splitmix64_reference_stream() {
        let mut seed = ChaosSeed(0);
        assert_eq!(seed.next_u64(), 0xe220_a839_7b1d_cdaf);
        assert_eq!(seed.next_u64(), 0x6e78_9e6a_a1b9_65f4);
        assert_eq!(seed.next_u64(), 0x06c4_5d18_8009_454f);
    }

    #[test]
    fn seed_replays_probabilistic_history() -> Result<()> {
        fn run(seed: u64) -> Result<Vec<FaultEvent>> {
            let injector = FaultInjector::new(ChaosSeed(seed));
            injector.add_rule(FaultRule {
                probability: 0.5,
                ..FaultRule::new("*", "receive", FaultAction::ChannelDrop)
            })?;
            for i in 0..64 {
                if let Err(error) = injector.maybe_inject(&i.to_string(), "receive") {
                    assert_eq!(error.code(), ErrorCode::Network);
                }
            }
            Ok(injector.history())
        }
        let history = run(17)?;
        assert!(!history.is_empty() && history.len() < 64);
        assert_eq!(history, run(17)?);
        assert_ne!(history, run(18)?);
        Ok(())
    }

    #[test]
    fn skip_and_budget_apply_only_to_matches() -> Result<()> {
        let injector = FaultInjector::new(ChaosSeed(2));
        let fail = FaultAction::Fail {
            code: ErrorCode::Checkpoint,
            message: "disk full".into(),
        };
        injector.add_rule(FaultRule {
            skip_first: 1,
            max_triggers: Some(2),
            ..FaultRule::new("store", "save", fail.clone())
        })?;
        injector.maybe_inject("other", "save")?;
        injector.maybe_inject("store", "read")?;
        injector.maybe_inject("store", "save")?;
        for _ in 0..2 {
            let error = injector.maybe_inject("store", "save").unwrap_err();
            assert_eq!(error.code(), ErrorCode::Checkpoint);
            assert_eq!(error.message, "disk full");
        }
        injector.maybe_inject("store", "save")?;
        let events = injector.history();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].action, fail);
        Ok(())
    }

    #[test]
    fn invalid_probabilities_are_rejected_and_zero_never_triggers() -> Result<()> {
        let injector = FaultInjector::new(ChaosSeed(0));
        for probability in [f64::NAN, -0.1, 1.1] {
            let error = injector
                .add_rule(FaultRule {
                    probability,
                    ..FaultRule::new("*", "*", FaultAction::ProcessInterrupt)
                })
                .unwrap_err();
            assert_eq!(error.code(), ErrorCode::Config);
        }
        injector.add_rule(FaultRule {
            probability: 0.0,
            ..FaultRule::new("*", "*", FaultAction::ProcessInterrupt)
        })?;
        injector.maybe_inject("worker", "run")?;
        assert!(injector.history().is_empty());
        Ok(())
    }

    #[test]
    fn sync_delay_runs_before_return() -> Result<()> {
        let injector = FaultInjector::new(ChaosSeed(1));
        let delay = Duration::from_millis(2);
        injector.add_rule(FaultRule::new("rpc", "*", FaultAction::Delay(delay)))?;
        let start = Instant::now();
        injector.maybe_inject("rpc", "connect")?;
        assert!(start.elapsed() >= delay);
        assert_eq!(injector.history()[0].action, FaultAction::Delay(delay));
        Ok(())
    }

    #[tokio::test]
    async fn async_delay_yields_and_allows_the_next_rule_to_interrupt() -> Result<()> {
        let injector = FaultInjector::new(ChaosSeed(9));
        injector.add_rule(FaultRule {
            max_triggers: Some(1),
            ..FaultRule::new("worker", "*", FaultAction::Delay(Duration::from_millis(5)))
        })?;
        injector.add_rule(FaultRule::new("*", "*", FaultAction::ProcessInterrupt))?;
        let delayed = injector.maybe_inject_async("worker", "start");
        tokio::pin!(delayed);
        tokio::select! {
            biased;
            _ = &mut delayed => panic!("delay should yield on the first poll"),
            _ = std::future::ready(()) => {}
        }
        let error = injector
            .maybe_inject_async("worker", "poll")
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::Cancelled);
        delayed.await?;
        let events = injector.history();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].op, "start");
        assert_eq!(events[1].rule_index, 1);
        assert_eq!(events[1].action, FaultAction::ProcessInterrupt);
        Ok(())
    }
}
