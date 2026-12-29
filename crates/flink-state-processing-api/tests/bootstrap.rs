mod common;

use common::{int, Directory};
use flink_core::{
    KeyGroupRange, KeyGroupRangeAssignment as Assignment, ListStateDescriptor, LongSerializer,
    MapStateDescriptor, ReducingStateDescriptor, Serializer, SubtaskIndex, ValueStateDescriptor,
};
use flink_state::{
    storage::{deserialize, StateData},
    KeyedStateBackend, OperatorStateBackend,
};
use flink_state_processing_api::{
    BroadcastStateBootstrapContext, KeyedStateAction, KeyedStateBootstrapContext,
    KeyedStateBootstrapFunction, KeyedStateContext, OperatorIdentifier, OperatorTransformation,
    SavepointReader, SavepointWriter, StateBootstrapContext, StateBootstrapFunction,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::sync::Arc;

struct Offsets(i32);

impl StateBootstrapFunction<i32> for Offsets {
    fn initialize_state(&mut self, ctx: &mut StateBootstrapContext<'_>) -> Result<()> {
        ctx.get_list_state(&ListStateDescriptor::new("offsets", int()))?
            .add(0)
    }

    fn process_element(&mut self, value: i32, ctx: &mut StateBootstrapContext<'_>) -> Result<()> {
        assert!(ctx.current_processing_time() > 0);
        self.0 += value;
        ctx.get_list_state(&ListStateDescriptor::new("offsets", int()))?
            .add(value)
    }

    fn snapshot_state(&mut self, ctx: &mut StateBootstrapContext<'_>) -> Result<()> {
        ctx.get_union_list_state(&ListStateDescriptor::new("total", int()))?
            .add(self.0)
    }
}

fn sums(reader: &SavepointReader, uid: &OperatorIdentifier) -> Result<Vec<(i32, i32)>> {
    let mut result = reader.read_keyed_state(
        uid,
        |key: &[u8], ctx: &KeyedStateContext, out: &mut Vec<_>| {
            let key = deserialize(&int(), key)?;
            let Some(StateData::Scalar(Some(sum))) = ctx.get("sum", &0i32.to_be_bytes()) else {
                panic!("expected a sum")
            };
            out.push((key, deserialize(&int(), sum)?));
            Ok(())
        },
    )?;
    result.sort_unstable();
    Ok(result)
}

fn bootstrap(writer: &mut SavepointWriter, uid: &OperatorIdentifier) -> Result<()> {
    let records = [(0, 10), (-1, 20), (0, 30)];
    let sum = ValueStateDescriptor::new("sum", int());
    let reduce = ReducingStateDescriptor::new("reduce", int(), Arc::new(|a, b| Ok(a + b)));
    let input = OperatorTransformation::bootstrap_with(records)
        .set_max_parallelism(16)
        .key_by(|row| row.0, int())
        .transform(
            |(key, amount): (i32, i32), ctx: &mut KeyedStateBootstrapContext<i32>| {
                assert_eq!(ctx.get_current_key(), &key);
                let value = ctx.keyed_state().get_value_state(0, int(), &sum)?;
                value.update(value.value()?.unwrap_or_default() + amount)?;
                ctx.keyed_state()
                    .get_reducing_state(0, int(), &reduce)?
                    .add(amount)?;
                ctx.keyed_state()
                    .get_list_state(0, int(), &ListStateDescriptor::new("events", int()))?
                    .add(amount)?;
                ctx.keyed_state()
                    .get_map_state(0, int(), &MapStateDescriptor::new("prices", int(), int()))?
                    .put(amount, key)?;
                ctx.operator_state()
                    .get_list_state(&ListStateDescriptor::new("input", int()))?
                    .add(key)
            },
        );
    assert_eq!(input.get_max_parallelism(2), 16);
    writer.with_bootstrap(uid, input)?;
    Ok(())
}

#[test]
fn bounded_transformations_snapshot_keyed_operator_union_and_broadcast_state() -> Result<()> {
    let dir = Directory::new()?;
    let path = dir.0.join("all");
    let keyed = OperatorIdentifier::for_uid("sales");
    let list = OperatorIdentifier::for_uid("source");
    let broadcast = OperatorIdentifier::for_uid("rules");
    let rules = MapStateDescriptor::new("rules", int(), int());
    let mut writer = SavepointWriter::new_savepoint(2)?;
    bootstrap(&mut writer, &keyed)?;
    let split = OperatorTransformation::bootstrap_with([3, 5, 3]).transform(Offsets(0));
    let maps = OperatorTransformation::bootstrap_with([(1, 2), (3, 4), (1, 5)])
        .transform_broadcast(|(key, value), ctx: &mut BroadcastStateBootstrapContext| {
            assert!(ctx.current_processing_time() > 0);
            ctx.get_broadcast_state(&rules)?.put(key, value)
        });
    writer
        .with_bootstrap(&list, split)?
        .with_bootstrap(&broadcast, maps)?
        .write(path.as_path())?;
    let reader = SavepointReader::read(path.as_path())?;
    assert_eq!(reader.metadata().get_max_parallelism(), 16);
    assert_eq!(sums(&reader, &keyed)?, [(-1, 20), (0, 40)]);
    assert_eq!(
        reader.read_list_state(&keyed, &ListStateDescriptor::new("input", int()))?,
        [0, -1, 0]
    );
    assert_eq!(
        reader.read_list_state(&list, &ListStateDescriptor::new("offsets", int()))?,
        [0, 3, 5, 3]
    );
    assert_eq!(
        reader.read_union_state(&list, &ListStateDescriptor::new("total", int()))?,
        [11]
    );
    assert_eq!(
        reader.read_broadcast_state(&broadcast, &rules)?,
        [(1, 5), (3, 4)]
    );
    assert_eq!(reader.get_operator_state(&broadcast)?.len(), 1);
    Ok(())
}

#[test]
fn collisions_callback_errors_and_bad_serializers_leave_writer_unchanged() -> Result<()> {
    let dir = Directory::new()?;
    let path = dir.0.join("unchanged");
    let uid = OperatorIdentifier::for_uid("atomic");
    let mut writer = SavepointWriter::new_savepoint(8)?;
    bootstrap(&mut writer, &uid)?;
    let collision = writer
        .rewrite_keyed_state(&uid, int(), |_, _| Ok(KeyedStateAction::MoveTo(0)))
        .unwrap_err();
    assert_eq!(collision.code, ErrorCode::State);
    let mut visited = 0;
    let error = writer
        .rewrite_keyed_state(&uid, int(), |_, _| {
            visited += 1;
            if visited == 1 {
                return Ok(KeyedStateAction::Delete);
            }
            Err(RhError::new(ErrorCode::Cancelled, "stop"))
        })
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Cancelled);
    let long: Serializer<i64> = Arc::new(LongSerializer);
    assert!(writer
        .rewrite_keyed_state(&uid, long, |_, _| panic!("bad key decoded"))
        .is_err());
    assert!(writer
        .rewrite_keyed_state(&uid, int(), |_, ctx| {
            ctx.set_list(
                &0i32.to_be_bytes(),
                &ListStateDescriptor::new("sum", int()),
                [3],
            )?;
            Ok(KeyedStateAction::Keep)
        })
        .is_err());
    assert!(writer
        .rewrite_keyed_state(
            &OperatorIdentifier::for_uid("missing"),
            int(),
            |_, _| panic!()
        )
        .is_err());
    writer.write(path.as_path())?;
    assert_eq!(
        sums(&SavepointReader::read(path.as_path())?, &uid)?,
        [(-1, 20), (0, 40)]
    );
    Ok(())
}

#[test]
fn keyed_swaps_keep_accumulators_operator_state_and_pending_uid_changes() -> Result<()> {
    let dir = Directory::new()?;
    let path = dir.0.join("swapped");
    let uid = OperatorIdentifier::for_uid("source");
    let renamed = OperatorIdentifier::for_uid("moved");
    let hash = OperatorIdentifier::for_uid_hash(uid.get_operator_id().to_string())?;
    let mut writer = SavepointWriter::new_savepoint(8)?;
    bootstrap(&mut writer, &uid)?;
    writer
        .change_operator_identifier(&uid, &renamed)?
        .rewrite_keyed_state(&hash, int(), |&key, ctx| {
            ctx.get_mut("events", &0i32.to_be_bytes()).unwrap().clear();
            Ok(KeyedStateAction::MoveTo(if key == -1 { 0 } else { -1 }))
        })?
        .write(path.as_path())?;
    let reader = SavepointReader::read(path.as_path())?;
    assert_eq!(sums(&reader, &renamed)?, [(-1, 40), (0, 20)]);
    assert_eq!(
        reader.read_list_state(&renamed, &ListStateDescriptor::new("input", int()))?,
        [0, -1, 0]
    );
    reader.read_keyed_state(
        &renamed,
        |key: &[u8], ctx: &KeyedStateContext, _: &mut Vec<()>| {
            let key = deserialize(&int(), key)?;
            let ns = &0i32.to_be_bytes();
            assert_eq!(ctx.key_group, Assignment::assign_to_key_group(&key, 16)?);
            assert!(ctx.get("events", ns).is_none());
            let Some(StateData::Scalar(Some(acc))) = ctx.get("reduce", ns) else {
                panic!()
            };
            assert_eq!(deserialize(&int(), acc)?, if key == -1 { 40 } else { 20 });
            Ok(())
        },
    )?;
    Ok(())
}

#[test]
fn intersected_groups_reject_out_of_range_moves_and_support_complete_cleanup() -> Result<()> {
    let dir = Directory::new()?;
    let uid = OperatorIdentifier::for_uid("subset");
    let mut source = SavepointWriter::new_savepoint(8)?;
    bootstrap(&mut source, &uid)?;
    let mut subset = source.metadata().get_operator_state(&uid)?.clone();
    let handles = &mut subset
        .get_mut(&SubtaskIndex(0))
        .unwrap()
        .managed_keyed_state;
    let group = Assignment::assign_to_key_group(&-1, 16)?;
    let range = KeyGroupRange::new(group, group)?;
    handles[0] = handles[0].clone().intersection(range).unwrap();
    let mut writer = SavepointWriter::new_savepoint(1)?;
    writer.with_operator(&uid, subset)?;
    assert!(writer
        .rewrite_keyed_state(&uid, int(), |_, _| Ok(KeyedStateAction::MoveTo(0)))
        .is_err());
    let path = dir.0.join("empty");
    writer
        .rewrite_keyed_state(&uid, int(), |&key, _| {
            assert_eq!(key, -1);
            Ok(KeyedStateAction::Delete)
        })?
        .write(path.as_path())?;
    let reader = SavepointReader::read(path.as_path())?;
    assert!(sums(&reader, &uid)?.is_empty());
    assert_eq!(
        reader.get_operator_state(&uid)?[&SubtaskIndex(0)].managed_keyed_state[0].key_group_range(),
        range
    );
    Ok(())
}

struct Failing<'a>(&'a mut Vec<&'static str>);

impl KeyedStateBootstrapFunction<i32, i32> for Failing<'_> {
    fn open(&mut self) -> Result<()> {
        self.0.push("open");
        Ok(())
    }

    fn process_element(&mut self, _: i32, _: &mut KeyedStateBootstrapContext<i32>) -> Result<()> {
        self.0.push("process");
        Err(RhError::new(ErrorCode::Cancelled, "processing failed"))
    }

    fn close(&mut self) -> Result<()> {
        self.0.push("close");
        Err(RhError::new(ErrorCode::Internal, "cleanup failed"))
    }
}

#[test]
fn failed_bootstraps_close_without_publishing_or_consuming_duplicate_inputs() -> Result<()> {
    let uid = OperatorIdentifier::for_uid("hooks");
    let mut writer = SavepointWriter::new_savepoint(8)?;
    let mut log = Vec::new();
    let failed = OperatorTransformation::bootstrap_with([1, 2])
        .key_by(|&k| k, int())
        .transform(Failing(&mut log));
    let err = writer.with_bootstrap(&uid, failed).unwrap_err();
    assert_eq!(err.code, ErrorCode::Cancelled);
    assert_eq!(log, ["open", "process", "close"]);
    assert!(writer.metadata().get_new_operators().is_empty());
    let invalid = OperatorTransformation::bootstrap_with([1])
        .set_max_parallelism(0)
        .transform(Offsets(0));
    assert!(writer.with_bootstrap(&uid, invalid).is_err());
    let empty = OperatorTransformation::bootstrap_with([]).transform(Offsets(0));
    writer.with_bootstrap(&uid, empty)?;
    let duplicate = OperatorTransformation::bootstrap_with([1])
        .transform(|_: i32, _: &mut StateBootstrapContext| panic!("duplicate ran"));
    assert!(writer.with_bootstrap(&uid, duplicate).is_err());
    Ok(())
}
