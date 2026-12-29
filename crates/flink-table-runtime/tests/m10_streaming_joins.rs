use async_trait::async_trait;
use flink_table_common::{FieldValue::*, RowData, RowKind};
use flink_table_runtime::{
    AsyncLookupFunction, AsyncLookupJoinConfig, AsyncLookupJoinRunner, AsyncOutputMode,
    FlinkJoinType::{Inner, Left},
    IntervalJoinOperator, IntervalTimeMode, JoinSpec, LookupCacheConfig, LookupRetryPolicy,
    StreamingJoinOperator, TemporalRowTimeJoinOperator,
};
use rh_common_error::Result;
use std::time::Duration;

struct CurrencyNames;

#[async_trait]
impl AsyncLookupFunction for CurrencyNames {
    async fn async_lookup(&self, key: &RowData) -> Result<Vec<RowData>> {
        match key.fields.as_slice() {
            [Int(7)] => Ok(vec![RowData::insert(vec![VarChar("USD".into())])]),
            [Int(8)] => Ok(vec![]),
            _ => panic!("unexpected currency key {key:?}"),
        }
    }
}

fn event(account: i32, time: i64) -> RowData {
    RowData::insert(vec![Int(account), Timestamp(time)])
}

#[tokio::test]
async fn orders_join_accounts_payments_historical_rates_and_currency_names() -> Result<()> {
    // The regular join adds the account's currency to each order.
    let mut accounts =
        StreamingJoinOperator::new(JoinSpec::new(Inner, vec![0], vec![0], 2, 2), None, None)?;
    accounts.process_right(&RowData::insert(vec![Int(1), Int(7)]))?;
    accounts.process_right(&RowData::insert(vec![Int(2), Int(8)]))?;

    // Accept a payment up to three milliseconds after the order, inclusively.
    let mut payments = IntervalJoinOperator::new(
        JoinSpec::new(Left, vec![0], vec![0], 4, 2),
        IntervalTimeMode::EventTime,
        0,
        3,
        Some(1),
        Some(1),
    )?;
    payments.process_right(&event(1, 13))?;
    payments.process_right(&event(1, 22))?;
    let mut orders = Vec::new();
    for order in [event(1, 10), event(2, 14), event(1, 20), event(3, 12)] {
        for enriched in accounts.process_left(&order)? {
            orders.extend(payments.process_left(&enriched)?);
        }
    }
    assert_eq!(orders.len(), 2);
    orders.extend(payments.advance_watermark(24)?);
    assert_eq!(orders.len(), 3);
    assert_eq!(payments.num_buffered_rows(), 0);

    // Rates are keyed by the currency column added by the regular join.
    let rates =
        || TemporalRowTimeJoinOperator::new(JoinSpec::new(Left, vec![3], vec![0], 6, 3), 1, 1);
    let mut original = rates()?;
    for order in orders {
        assert!(original.process_left(&order)?.is_empty());
    }
    original.process_right(&RowData::insert(vec![Int(7), BigInt(1), Int(100)]))?;
    original.process_right(&RowData::insert(vec![Int(8), BigInt(7), Int(150)]))?;
    assert!(original.advance_watermark(9)?.is_empty());
    let mut restored = rates()?;
    restored.restore(original.snapshot()?)?;
    assert_eq!(restored.current_watermark(), 9);
    restored.process_right(&RowData::with_kind(
        RowKind::UpdateAfter,
        vec![Int(7), BigInt(15), Int(120)],
    ))?;
    restored.process_right(&RowData::with_kind(
        RowKind::Delete,
        vec![Int(8), BigInt(14), Int(150)],
    ))?;
    let priced = restored.advance_watermark(20)?;
    assert_eq!(restored.num_buffered_rows(), 1);

    let names = AsyncLookupJoinRunner::new(
        CurrencyNames,
        AsyncLookupJoinConfig {
            join_type: Left,
            left_key_indices: vec![3],
            right_arity: 1,
            output_mode: AsyncOutputMode::Ordered,
            capacity: 2,
            timeout: Duration::from_secs(1),
            retry_policy: LookupRetryPolicy::default(),
            cache_config: Some(LookupCacheConfig {
                max_entries: 2,
                ttl: None,
                cache_missing_keys: true,
            }),
            condition: None,
        },
    )?;
    let results = names.process_batch(priced).await?;
    let paid = |order, payment, version, rate| {
        RowData::insert(vec![
            Int(1),
            Timestamp(order),
            Int(1),
            Int(7),
            Int(1),
            Timestamp(payment),
            Int(7),
            BigInt(version),
            Int(rate),
            VarChar("USD".into()),
        ])
    };
    assert_eq!(
        results,
        [
            paid(10, 13, 1, 100),
            paid(20, 22, 15, 120),
            RowData::insert(vec![
                Int(2),
                Timestamp(14),
                Int(2),
                Int(8),
                Null,
                Null,
                Null,
                Null,
                Null,
                Null
            ]),
        ]
    );
    assert_eq!(names.metrics().hits, 1);
    assert_eq!(names.metrics().misses, 2);
    Ok(())
}
