use bytes::Bytes;
use flink_state::{KeyGroupsStateHandle, StreamStateHandle};
use flink_table_common::{
    FieldValue::{self as V, *},
    RowData,
    RowKind::{self, *},
};
use flink_table_runtime::{AggregateCall::*, GroupAggregateOperator};
use rh_common_error::{ErrorCode, Result};
use std::sync::Arc;

fn group(before: bool) -> Result<GroupAggregateOperator> {
    GroupAggregateOperator::new(
        vec![0],
        vec![Sum(1), CountStar, Count(1), Min(1), Max(1)],
        before,
    )
}

fn row(kind: RowKind, value: V) -> RowData {
    RowData::with_kind(kind, vec![Int(10), value])
}

fn expected(kind: RowKind, sum: V, total: i64, count: i64, min: V, max: V) -> RowData {
    RowData::with_kind(
        kind,
        vec![Int(10), sum, BigInt(total), BigInt(count), min, max],
    )
}

#[test]
fn null_measures_and_removal_of_final_row() -> Result<()> {
    let mut op = group(true)?;
    let empty = |kind| expected(kind, Null, 1, 0, Null, Null);
    let mixed = |kind| expected(kind, BigInt(3), 2, 1, Int(3), Int(3));
    assert!(op.process(&row(Delete, Int(3)))?.is_empty());
    assert!(op.process(&row(UpdateBefore, Null))?.is_empty());
    assert_eq!(op.process(&row(Insert, Null))?, [empty(Insert)]);
    assert_eq!(
        op.process(&row(UpdateAfter, Int(3)))?,
        [empty(UpdateBefore), mixed(UpdateAfter)]
    );
    assert_eq!(
        op.process(&row(UpdateBefore, Int(3)))?,
        [mixed(UpdateBefore), empty(UpdateAfter)]
    );
    assert_eq!(op.process(&row(Delete, Null))?, [empty(Delete)]);
    assert_eq!(op.num_groups()?, 0);
    assert_eq!(op.process(&row(UpdateAfter, Null))?, [empty(Insert)]);
    Ok(())
}

#[test]
fn duplicates_and_retracting_both_extrema_after_recovery() -> Result<()> {
    let mut op = group(false)?;
    for v in [3, 1, 6, 1, 5, 6] {
        op.process(&row(Insert, Int(v)))?;
    }
    let checkpoint = op.snapshot()?;
    assert_eq!(checkpoint.managed_keyed_state.len(), 1);
    op.process(&row(Insert, Int(100)))?;
    let mut restored = group(false)?;
    restored.restore(checkpoint)?;
    for (kind, value, sum, count, min, max) in [
        (UpdateBefore, 1, 21, 5, 1, 6),
        (Delete, 1, 20, 4, 3, 6),
        (Delete, 6, 14, 3, 3, 6),
        (UpdateBefore, 6, 8, 2, 3, 5),
        (UpdateAfter, -1, 7, 3, -1, 5),
        (Delete, 5, 2, 2, -1, 3),
        (Delete, -1, 3, 1, 3, 3),
    ] {
        assert_eq!(
            restored.process(&row(kind, Int(value)))?,
            [expected(
                UpdateAfter,
                BigInt(sum),
                count,
                count,
                Int(min),
                Int(max)
            )]
        );
    }
    assert_eq!(
        restored.process(&row(Delete, Int(3)))?,
        [expected(Delete, BigInt(3), 1, 1, Int(3), Int(3))]
    );
    assert_eq!(restored.num_groups()?, 0);
    Ok(())
}

#[test]
fn unchanged_aggregate_suppresses_changes_but_updates_hidden_counts() -> Result<()> {
    let mut op = GroupAggregateOperator::new(vec![], vec![Min(1)], true)?;
    let result = |kind, n| RowData::with_kind(kind, vec![Int(n)]);
    assert_eq!(op.process(&row(Insert, Int(1)))?, [result(Insert, 1)]);
    for n in [2, 1, 8] {
        assert!(op.process(&row(Insert, Int(n)))?.is_empty());
    }
    assert!(op.process(&row(Delete, Int(1)))?.is_empty());
    assert_eq!(
        op.process(&row(Delete, Int(1)))?,
        [result(UpdateBefore, 1), result(UpdateAfter, 2)]
    );
    assert!(op.process(&row(Delete, Int(8)))?.is_empty());
    assert_eq!(op.process(&row(Delete, Int(2)))?, [result(Delete, 2)]);
    Ok(())
}

#[test]
fn composite_keys_include_null_and_maintain_independent_groups() -> Result<()> {
    let mut op = GroupAggregateOperator::new(vec![2, 0], vec![CountStar, Max(1)], false)?;
    let input = |key, v: &str| RowData::insert(vec![Int(7), VarChar(v.into()), key]);
    for key in [Null, VarBinary(vec![]), VarBinary(vec![0])] {
        assert_eq!(
            op.process(&input(key.clone(), "apple"))?,
            [RowData::insert(vec![
                key,
                Int(7),
                BigInt(1),
                VarChar("apple".into())
            ])]
        );
    }
    assert_eq!(op.num_groups()?, 3);
    assert_eq!(
        op.process(&input(Null, "b"))?,
        [RowData::with_kind(
            UpdateAfter,
            vec![Null, Int(7), BigInt(2), VarChar("b".into())]
        )]
    );
    Ok(())
}

#[test]
fn floating_sum_returns_to_null_and_restarts_after_last_non_null() -> Result<()> {
    let mut op = group(false)?;
    op.process(&row(Insert, Null))?;
    op.process(&row(Insert, Float(0.5)))?;
    assert_eq!(
        op.process(&row(Insert, Float(-1.25)))?,
        [expected(
            UpdateAfter,
            Double(-0.75),
            3,
            2,
            Float(-1.25),
            Float(0.5)
        )]
    );
    op.process(&row(Delete, Float(0.5)))?;
    assert_eq!(
        op.process(&row(Delete, Float(-1.25)))?,
        [expected(UpdateAfter, Null, 1, 0, Null, Null)]
    );
    assert_eq!(
        op.process(&row(Insert, Float(3.0)))?,
        [expected(
            UpdateAfter,
            Double(3.0),
            2,
            1,
            Float(3.0),
            Float(3.0)
        )]
    );
    Ok(())
}

#[test]
fn errors_do_not_partially_commit_group_updates() -> Result<()> {
    let mut op = group(true)?;
    let v = BigInt(i64::MAX);
    op.process(&row(Insert, v.clone()))?;
    assert!(op.process(&row(Insert, BigInt(1))).is_err());
    assert!(op.process(&row(Delete, BigInt(9))).is_err());
    assert!(op.process(&row(Insert, Boolean(false))).is_err());
    assert!(op.process(&RowData::insert(vec![Int(10)])).is_err());
    assert_eq!(
        op.process(&row(Delete, v.clone()))?,
        [expected(Delete, v.clone(), 1, 1, v.clone(), v)]
    );
    Ok(())
}

#[test]
fn incompatible_and_corrupt_snapshots_leave_live_state_intact() -> Result<()> {
    let mut op = group(true)?;
    op.process(&row(Insert, Int(3)))?;
    let mut other = GroupAggregateOperator::new(vec![0], vec![CountStar], true)?;
    assert_eq!(
        op.restore(other.snapshot()?).unwrap_err().code,
        ErrorCode::Checkpoint
    );
    let mut snapshot = op.snapshot()?;
    let handle = snapshot.managed_keyed_state[0].as_key_groups().unwrap();
    let StreamStateHandle::Inline(data) = &handle.delegate else {
        panic!("expected memory snapshot")
    };
    let mut corrupt = data.to_vec();
    corrupt[0] ^= 1;
    snapshot.managed_keyed_state[0] = Arc::new(KeyGroupsStateHandle {
        delegate: StreamStateHandle::Inline(Bytes::from(corrupt)),
        ..handle.clone()
    });
    assert_eq!(
        op.restore(snapshot).unwrap_err().code,
        ErrorCode::Checkpoint
    );
    assert_eq!(
        op.process(&row(Delete, Int(3)))?,
        [expected(Delete, BigInt(3), 1, 1, Int(3), Int(3))]
    );
    Ok(())
}

#[test]
fn unmatched_null_retractions_cannot_corrupt_counts_or_remove_a_live_group() -> Result<()> {
    for call in [Count(1), Sum(1), Min(1), Max(1)] {
        let mut op = GroupAggregateOperator::new(vec![0], vec![call], false)?;
        op.process(&row(Insert, Int(4)))?;
        op.process(&row(Insert, Int(5)))?;
        assert!(op.process(&row(Delete, Null)).is_err());
        op.process(&row(Delete, Int(4)))?;
        assert!(op.process(&row(UpdateBefore, Null)).is_err());
        assert_eq!(op.process(&row(Delete, Int(5)))?[0].kind, Delete);
        assert_eq!(op.num_groups()?, 0);
    }
    Ok(())
}

#[test]
fn failed_later_expression_does_not_commit_a_pending_frequency_change() -> Result<()> {
    let mut op = GroupAggregateOperator::new(vec![0], vec![Min(1), Max(1), Sum(2)], false)?;
    let input = |kind, x, value| RowData::with_kind(kind, vec![Int(1), Int(x), value]);
    op.process(&input(Insert, 1, Int(0)))?;
    op.process(&input(Insert, 4, Int(0)))?;
    assert!(op.process(&input(Insert, 1, Boolean(true))).is_err());
    assert_eq!(
        op.process(&input(Delete, 1, Int(0)))?,
        [RowData::with_kind(
            UpdateAfter,
            vec![Int(1), Int(4), Int(4), BigInt(0)]
        )]
    );
    Ok(())
}
