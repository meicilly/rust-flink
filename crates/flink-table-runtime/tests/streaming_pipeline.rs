use flink_core::{OperatorID, StateFuture, StreamRecord, Watermark};
use flink_state::{BarrierOptions, CheckpointBarrier, OperatorSubtaskState};
use flink_streaming_runtime::{
    OneInputStreamOperator, StreamElement, StreamOperator, StreamOperatorTestHarness,
};
use flink_table_common::{
    Column,
    FieldValue::*,
    LogicalType, RowData,
    RowKind::{self, *},
    Schema,
};
use flink_table_runtime::{
    AggregateCall::*, BinaryOp, BinaryRowData, CalcOperator, ChangelogSinkMaterializer, Expr,
    GroupAggregateOperator, TumbleWindowAggregateOperator,
};
use rh_common_error::Result;
use std::task::{Context, Poll, Waker};

fn barrier() -> CheckpointBarrier {
    CheckpointBarrier {
        id: 37,
        timestamp: 1234,
        options: BarrierOptions::Aligned,
    }
}

fn complete(mut snapshot: StateFuture<OperatorSubtaskState>) -> Result<OperatorSubtaskState> {
    // The in-memory checkpoint factory completes in one poll.
    match snapshot
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(state) => state,
        Poll::Pending => panic!("in-memory checkpoint pending"),
    }
}

fn transfer<O: OneInputStreamOperator<RowData>>(
    source: &mut Vec<StreamElement<RowData>>,
    target: &mut StreamOperatorTestHarness<O>,
) -> Result<()> {
    for event in source.drain(..) {
        match event {
            StreamElement::Record(record) => target.process_element(record)?,
            StreamElement::Watermark(mark) => target.process_watermark(mark)?,
            _ => panic!("unexpected control event"),
        }
    }
    Ok(())
}

fn record(kind: RowKind, key: i32, sum: i64, time: i64) -> StreamElement<RowData> {
    StreamElement::Record(StreamRecord::with_timestamp(
        RowData::with_kind(kind, vec![Int(key), BigInt(sum)]),
        time,
    ))
}

#[test]
fn binary_calc_group_and_upsert_sink_propagate_changes_and_time() -> Result<()> {
    let schema = Schema::new(vec![
        Column::new("id", LogicalType::Int).not_null(),
        Column::new("value", LogicalType::Int),
    ]);
    let filter = Expr::Column(1).binary(BinaryOp::Gt, Expr::Literal(Int(0)));
    let double = Expr::Column(1).binary(BinaryOp::Mul, Expr::Literal(Int(2)));
    let mut calc = StreamOperatorTestHarness::new(CalcOperator::new(
        Some(filter),
        vec![Expr::Column(0), double],
    ));
    let mut group =
        StreamOperatorTestHarness::new(GroupAggregateOperator::new(vec![0], vec![Sum(1)], false)?);
    let mut sink = StreamOperatorTestHarness::new(
        ChangelogSinkMaterializer::with_input_upsert_key(vec![0], vec![0])?,
    );
    calc.open(None)?;
    group.open(None)?;
    sink.open(None)?;
    for (t, (kind, k, v)) in [
        (Insert, 1, Int(4)),
        (Insert, 1, Null),
        (Insert, 2, Int(-1)),
        (Insert, 1, Int(6)),
        (UpdateBefore, 1, Int(4)),
        (UpdateAfter, 1, Int(9)),
        (Insert, 2, Int(3)),
        (Delete, 1, Int(6)),
        (Delete, 1, Int(9)),
    ]
    .into_iter()
    .enumerate()
    {
        let row = RowData::with_kind(kind, vec![Int(k), v]);
        let bytes = BinaryRowData::encode(&row, &schema)?.into_bytes();
        let decoded = BinaryRowData::from_bytes(bytes, &schema)?.decode()?;
        calc.process_element(StreamRecord::with_timestamp(decoded, t as i64))?;
    }
    calc.process_watermark(Watermark(10))?;
    transfer(&mut calc.output, &mut group)?;
    transfer(&mut group.output, &mut sink)?;
    assert_eq!(
        sink.output,
        [
            record(Insert, 1, 8, 0),
            record(UpdateAfter, 1, 20, 3),
            record(UpdateAfter, 1, 12, 4),
            record(UpdateAfter, 1, 30, 5),
            record(Insert, 2, 6, 6),
            record(UpdateAfter, 1, 18, 7),
            record(Delete, 1, 18, 8),
            StreamElement::Watermark(Watermark(10)),
        ]
    );
    assert_eq!(
        sink.operator.current_view()?,
        [RowData::insert(vec![Int(2), BigInt(6)])]
    );
    calc.close()?;
    group.close()?;
    sink.close()
}

#[test]
fn barrier_freezes_group_and_sink_before_new_input_and_out_of_order_delivery() -> Result<()> {
    let id = OperatorID::from_parts(1, 2);
    let build_group = || -> Result<_> {
        Ok(StreamOperatorTestHarness::new(
            GroupAggregateOperator::new(vec![0], vec![Sum(1)], true)?.with_operator_id(id),
        ))
    };
    let build_sink = || -> Result<_> {
        Ok(StreamOperatorTestHarness::new(
            ChangelogSinkMaterializer::new(vec![0])?,
        ))
    };
    let mut group = build_group()?;
    let mut sink = build_sink()?;
    assert_eq!(group.operator.operator_id(), id);
    group.open(None)?;
    sink.open(None)?;
    let input =
        |value, t| StreamRecord::with_timestamp(RowData::insert(vec![Int(4), Int(value)]), t);
    group.process_element(input(2, 0))?;
    transfer(&mut group.output, &mut sink)?;
    let group_checkpoint = group.snapshot(barrier())?;
    let sink_checkpoint = sink.snapshot(barrier())?;
    group.process_element(input(100, 1))?;
    transfer(&mut group.output, &mut sink)?;
    assert_eq!(
        sink.operator.current(&[Int(4)])?.unwrap().fields[1],
        BigInt(102)
    );

    let mut group = build_group()?;
    let mut sink = build_sink()?;
    group.open(Some(complete(group_checkpoint)?))?;
    sink.open(Some(complete(sink_checkpoint)?))?;
    group.process_element(input(3, 2))?;
    assert_eq!(
        group.output,
        [record(UpdateBefore, 4, 2, 2), record(UpdateAfter, 4, 5, 2)]
    );
    group.output.reverse();
    transfer(&mut group.output, &mut sink)?;
    assert_eq!(sink.output, [record(UpdateAfter, 4, 5, 2)]);
    assert_eq!(
        sink.operator.current_view()?,
        [RowData::insert(vec![Int(4), BigInt(5)])]
    );
    Ok(())
}

#[test]
fn restored_window_emits_once_into_composite_key_materializer() -> Result<()> {
    let build = || -> Result<_> {
        Ok(StreamOperatorTestHarness::new(
            TumbleWindowAggregateOperator::new(vec![0], vec![Sum(1)], 2, 10, 0)?,
        ))
    };
    let mut windows = build()?;
    windows.open(None)?;
    for (t, v) in [(12, 4), (2, 5)] {
        windows.process_element(StreamRecord::new(RowData::insert(vec![
            Int(1),
            Int(v),
            Timestamp(t),
        ])))?;
    }
    windows.process_watermark(Watermark(8))?;
    let snapshot = windows.snapshot(barrier())?;
    windows.process_watermark(Watermark::MAX_WATERMARK)?;
    let mut replay = build()?;
    replay.open(Some(complete(snapshot)?))?;
    let mut sink = StreamOperatorTestHarness::new(ChangelogSinkMaterializer::new(vec![0, 2])?);
    sink.open(None)?;
    replay.process_watermark(Watermark(9))?;
    replay.process_watermark(Watermark(10))?;
    replay.process_watermark(Watermark(19))?;
    transfer(&mut replay.output, &mut sink)?;
    let first = RowData::insert(vec![Int(1), BigInt(5), Timestamp(0), Timestamp(10)]);
    let second = RowData::insert(vec![Int(1), BigInt(4), Timestamp(10), Timestamp(20)]);
    assert_eq!(
        sink.output,
        [
            StreamElement::Record(StreamRecord::with_timestamp(first.clone(), 9)),
            StreamElement::Watermark(Watermark(9)),
            StreamElement::Watermark(Watermark(10)),
            StreamElement::Record(StreamRecord::with_timestamp(second.clone(), 19)),
            StreamElement::Watermark(Watermark(19)),
        ]
    );
    assert_eq!(sink.operator.current_view()?, [first, second]);
    assert_eq!(replay.operator.num_windows(), 0);
    Ok(())
}
