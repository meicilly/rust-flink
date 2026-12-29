//! A keyed CEP pattern for two failed logins followed by a large transfer.

use flink_core::JobID;
use flink_datastream::Result;
use flink_libraries::cep::{
    CepJobGraphTranslator, CepTranslationConfig, KeyedCepOperator, Nfa, Pattern, PatternMatch,
    TranslatedCepJobGraph,
};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountAction {
    FailedLogin,
    Transfer { amount_cents: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccountEvent {
    pub account_id: i64,
    pub timestamp_ms: i64,
    pub action: AccountAction,
}

impl AccountEvent {
    pub fn failed_login(account_id: i64, timestamp_ms: i64) -> Self {
        Self {
            account_id,
            timestamp_ms,
            action: AccountAction::FailedLogin,
        }
    }

    pub fn transfer(account_id: i64, timestamp_ms: i64, amount_cents: u64) -> Self {
        Self {
            account_id,
            timestamp_ms,
            action: AccountAction::Transfer { amount_cents },
        }
    }
}

/// The matched events and the distributed plan built from the same pattern.
#[derive(Debug)]
pub struct FraudDetection {
    pub matches: Vec<PatternMatch<AccountEvent>>,
    pub graph: TranslatedCepJobGraph,
}

impl FraudDetection {
    /// The first failure and a transfer of at least $10,000 must be at most
    /// five minutes apart. Unrelated events may occur between the stages.
    pub fn pattern() -> Pattern<AccountEvent> {
        Pattern::<AccountEvent>::begin("failed_login")
            .where_cond(|event| event.action == AccountAction::FailedLogin)
            .times(2)
            .followed_by("transfer")
            .where_cond(|event| matches!(
                event.action, AccountAction::Transfer { amount_cents } if amount_cents >= 1_000_000
            ))
            .within(Duration::from_secs(5 * 60))
    }

    /// Feed events in nondecreasing timestamp order within each account.
    pub fn run(events: impl IntoIterator<Item = AccountEvent>) -> Result<Self> {
        let pattern = Self::pattern();
        let config = CepTranslationConfig {
            job_id: JobID::from_parts(2, 0),
            ..CepTranslationConfig::keyed("FraudDetection", 2, "account_id", "i64")
        };
        let graph = CepJobGraphTranslator::new(config).translate_pattern(&pattern)?;
        let mut matcher = KeyedCepOperator::from_nfa(Nfa::compile(pattern)?);
        let mut matches = Vec::new();
        for event in events {
            let output = matcher.process_element(event.account_id, event, event.timestamp_ms);
            matches.extend(output.matches);
        }
        Ok(Self { matches, graph })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flink_libraries::cep::{CepPartitioner, CepQuantifier};

    #[test]
    fn matches_each_account_independently_including_the_deadline() -> Result<()> {
        let a1 = AccountEvent::failed_login(1, 10);
        let a2 = AccountEvent::failed_login(1, 40);
        let a3 = AccountEvent::transfer(1, 300_010, 1_000_000);
        let b1 = AccountEvent::failed_login(2, 20);
        let b2 = AccountEvent::failed_login(2, 30);
        let b3 = AccountEvent::transfer(2, 100, 2_500_000);
        let result =
            FraudDetection::run([a1, b1, b2, a2, AccountEvent::transfer(1, 50, 99), b3, a3])?;

        let expected = |first: AccountEvent, second, transfer: AccountEvent| PatternMatch {
            events: [
                ("failed_login".into(), vec![first, second]),
                ("transfer".into(), vec![transfer]),
            ]
            .into(),
            start_timestamp_ms: first.timestamp_ms,
            end_timestamp_ms: transfer.timestamp_ms,
        };
        assert_eq!(result.matches, [expected(b1, b2, b3), expected(a1, a2, a3)]);
        Ok(())
    }

    #[test]
    fn rejects_wrong_key_too_few_failures_small_and_expired_transfers() -> Result<()> {
        let result = FraudDetection::run([
            AccountEvent::failed_login(1, 0),
            AccountEvent::failed_login(2, 1),
            AccountEvent::failed_login(1, 2),
            AccountEvent::transfer(2, 3, 5_000_000),
            AccountEvent::transfer(1, 4, 999_999),
            AccountEvent::transfer(3, 5, 5_000_000),
            AccountEvent::transfer(1, 300_001, 1_000_000),
        ])?;
        assert!(result.matches.is_empty());
        Ok(())
    }

    #[test]
    fn translated_job_preserves_keying_conditions_and_compiled_nfa() -> Result<()> {
        let run = FraudDetection::run([])?;
        let graph = TranslatedCepJobGraph::from_json(&run.graph.to_json()?)?;
        let vertices = &graph.job_graph.vertices;
        let names: Vec<_> = vertices.iter().map(|v| v.name.as_str()).collect();
        assert_eq!(names, ["Source", "CepOperator", "Sink"]);
        assert!(matches!(
            &graph.partitioners[&vertices[1].inputs[0].source],
            CepPartitioner::KeyBy { selector, parallelism: 2, .. }
                if selector.name == "account_id" && selector.key_type == "i64"
        ));
        let meta = &graph.operator;
        assert_eq!(
            meta.nfa_states,
            FraudDetection::pattern().compile()?.states()
        );
        assert_eq!(meta.pattern.window_ms, Some(300_000));
        assert_eq!(meta.pattern.stages[0].quantifier, CepQuantifier::Times(2));
        assert_eq!(
            meta.pattern.condition_stages,
            ["failed_login".into(), "transfer".into()].into()
        );
        Ok(())
    }
}
