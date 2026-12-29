use crate::{
    decode_row_batch, encode_row_batch, PythonConfigOptions as Options, PythonEnvManager,
    PythonFunctionKind as Kind, PythonFunctionRunner, PythonProcessTransport, PythonUdfDescriptor,
};
use flink_table_common::{FieldValue as F, LogicalType as T, RowData, RowKind as K};
use rh_common_error::{ErrorCode, Result};
use std::{fs, path::Path, time::Duration};
use tokio::time::{sleep, timeout};

const JOB: &str = r#"
import os
from decimal import Decimal

class Scale:
    def open(self, context):
        self.factor = int(context.get_job_parameter('factor', '1'))

    def eval(self, x, y):
        if x is None or y is None:
            return None
        return (x + y) * self.factor

    def close(self):
        with open(os.environ['CLOSE_MARKER'], 'w') as marker:
            marker.write(str(os.getpid()))

def row_input(row):
    flag, tiny, small, n, big, f, d, text, data, ts, money = row
    assert row[:5] == (True, -2, 3, 4, 2**62)
    assert f == 0.5 and d == 1.25 and text == '水'
    assert data == b'\x00\xff' and ts == -23
    assert isinstance(money, Decimal)
    return money + Decimal('0.07')

def identity(data):
    return data

def fail(n):
    raise ValueError('bad row 水 ' + str(n))

def oversized(n):
    return '水' * n

def stall(n):
    import time
    time.sleep(60)

class Expand:
    def eval(self, text):
        for i, word in enumerate(text.split() if text else []):
            yield word, i

def alternatives(n):
    if n == 0:
        return None
    if n == 1:
        return [None, 10]
    if n == 2:
        return (11, 12)
    return iter(((13,), (14,)))

def pairs(n):
    if n:
        return (n, 'one')
    return [(2, 'two'), (3, None)]

class Total:
    def create_accumulator(self):
        return {b'sum': [0], 'check': (Decimal('1.20'), 0.5)}

    def accumulate(self, acc, x, weight):
        if x is not None:
            acc[b'sum'][0] += x * weight

    def retract(self, acc, x, weight):
        self.accumulate(acc, x, -weight)

    def merge(self, acc, others):
        for other in others:
            acc[b'sum'][0] += other[b'sum'][0]

    def get_value(self, acc):
        assert acc['check'] == (Decimal('1.20'), 0.5)
        return acc[b'sum'][0]

class Immutable:
    def create_accumulator(self):
        return 0

    def accumulate(self, acc, x):
        return acc + x

    def get_value(self, acc):
        return acc

class Distinct:
    def create_accumulator(self):
        return set()

    def accumulate(self, acc, x):
        acc.add(x)

    def merge(self, acc, others):
        for other in others:
            acc.update(other)

    def get_value(self, acc):
        return len(acc)
"#;

fn job() -> Result<(PythonEnvManager, Options)> {
    let fixture = PythonEnvManager::open(&Options::default())?;
    let root = &fixture.spec().working_dir;
    let file = root.join("job.py");
    fs::write(&file, JOB)?;
    let options = Options {
        files: vec![file.display().to_string()],
        bundle_size: 3,
        bundle_time_ms: 60_000,
        env: [(
            "CLOSE_MARKER".into(),
            root.join("closed").display().to_string(),
        )]
        .into(),
        ..Options::default()
    };
    Ok((fixture, options))
}

fn udf(name: &str, kind: Kind, inputs: Vec<T>, output: T) -> PythonUdfDescriptor {
    PythonUdfDescriptor::new(format!("任务-{name}"), "job", name, kind, inputs, output)
}

fn int(n: i32) -> RowData {
    RowData::insert(vec![F::Int(n)])
}

fn text(value: &str) -> F {
    F::VarChar(value.to_owned())
}

fn assert_reaped(id: u32, work: &Path) {
    assert!(!work.exists(), "work directory still exists: {work:?}");
    #[cfg(target_os = "linux")]
    assert!(
        !Path::new(&format!("/proc/{id}")).exists(),
        "worker {id} was not reaped"
    );
}

#[tokio::test]
async fn scalar_batches_preserve_nulls_changelog_order_and_shutdown() -> Result<()> {
    let (fixture, options) = job()?;
    let mut descriptor = udf(
        "Scale",
        Kind::ScalarFunction,
        vec![T::Int, T::BigInt],
        T::BigInt,
    );
    descriptor.extra_args.insert("factor".into(), "3".into());
    let transport = PythonProcessTransport::spawn(&options).await?;
    let id = transport.id();
    let work = transport.environment().working_dir.clone();
    let mut runner = PythonFunctionRunner::new(options, descriptor, transport);
    runner.open().await?;
    let first = RowData::insert(vec![F::TinyInt(-2), F::BigInt(5)]);
    runner.process_row(&first).await?;
    runner
        .process_rows(&[
            RowData::with_kind(K::Delete, vec![F::Int(4), F::Null]),
            RowData::with_kind(K::UpdateAfter, vec![F::Int(1), F::Int(2)]),
            RowData::with_kind(K::UpdateBefore, vec![F::Null, F::BigInt(3)]),
            first.clone(),
            first.clone(),
        ])
        .await?;
    assert_eq!(runner.start_bundle().await?, 3);
    let nine = RowData::insert(vec![F::BigInt(9)]);
    assert_eq!(
        runner.finish_rows().await?,
        [
            nine.clone(),
            RowData::with_kind(K::Delete, vec![F::Null]),
            RowData::with_kind(K::UpdateAfter, vec![F::BigInt(9)]),
            RowData::with_kind(K::UpdateBefore, vec![F::Null]),
            nine.clone(),
            nine.clone(),
        ]
    );
    assert!(runner.finish_rows().await?.is_empty());
    runner.process_element(encode_row_batch(&[first])?).await?;
    let outputs = runner.close().await?;
    assert_eq!(decode_row_batch(&outputs[0])?, [nine]);
    assert_eq!(
        fs::read_to_string(fixture.spec().working_dir.join("closed"))?,
        id.to_string()
    );
    assert_reaped(id, &work);
    assert!(runner.close().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn scalar_row_input_supports_every_wire_type_and_exact_decimal() -> Result<()> {
    let (_fixture, options) = job()?;
    let money = T::Decimal {
        precision: 12,
        scale: 2,
    };
    let mut descriptor = udf(
        "row_input",
        Kind::ScalarFunction,
        vec![
            T::Boolean,
            T::TinyInt,
            T::SmallInt,
            T::Int,
            T::BigInt,
            T::Float,
            T::Double,
            T::VarChar,
            T::VarBinary,
            T::Timestamp { precision: 3 },
            money.clone(),
        ],
        money,
    );
    descriptor.takes_row_as_input = true;
    let mut runner = PythonFunctionRunner::process(options, descriptor).await?;
    runner.open().await?;
    runner
        .process_row(&RowData::insert(vec![
            F::Boolean(true),
            F::TinyInt(-2),
            F::SmallInt(3),
            F::Int(4),
            F::BigInt(1 << 62),
            F::Float(0.5),
            F::Double(1.25),
            text("水"),
            F::VarBinary(vec![0, 255]),
            F::Timestamp(-23),
            text("1.23"),
        ]))
        .await?;
    assert_eq!(
        runner.finish_rows().await?,
        [RowData::insert(vec![text("1.30")])]
    );
    runner.close().await?;
    Ok(())
}

#[tokio::test]
async fn scalar_binary_batches_split_at_frame_limit_and_stream_large_records() -> Result<()> {
    let (_fixture, mut options) = job()?;
    let descriptor = udf(
        "identity",
        Kind::ScalarFunction,
        vec![T::VarBinary],
        T::VarBinary,
    );
    options.bundle_size = 32;
    for (limit, size) in [(512, 200), (300_000, 150_000)] {
        options.max_frame_bytes = limit;
        let mut runner = PythonFunctionRunner::process(options.clone(), descriptor.clone()).await?;
        runner.open().await?;
        let input: Vec<_> = (0..8)
            .map(|n| RowData::insert(vec![F::VarBinary(vec![n; size])]))
            .collect();
        runner.process_rows(&input).await?;
        assert_eq!(runner.finish_rows().await?, input);
        runner.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn serialized_scalar_runs_in_python_without_an_import() -> Result<()> {
    let mut descriptor =
        PythonUdfDescriptor::new("abs", "", "", Kind::ScalarFunction, vec![T::Int], T::Int);
    descriptor.serialized_fn = b"cbuiltins\nabs\n.".to_vec();
    let mut runner = PythonFunctionRunner::process(Options::default(), descriptor).await?;
    runner.open().await?;
    runner.process_row(&int(-19)).await?;
    assert_eq!(runner.finish_rows().await?, [int(19)]);
    runner.close().await?;
    Ok(())
}

#[tokio::test]
async fn worker_diagnostics_and_timeout_are_terminal_and_reap_the_child() -> Result<()> {
    let (_fixture, mut options) = job()?;
    options.max_frame_bytes = 512;
    for (name, input, message) in [
        ("missing", int(1), "AttributeError"),
        ("fail", int(42), "ValueError: bad row 水 42"),
        (
            "identity",
            RowData::insert(vec![text("bad")]),
            "expected Int",
        ),
        ("identity", RowData::insert(vec![]), "input arity"),
        ("oversized", int(1000), "413"),
        ("stall", int(1), "timed out"),
    ] {
        if name == "stall" {
            options.worker_timeout_ms = 1000;
        }
        let output = if name == "oversized" {
            T::VarChar
        } else {
            T::Int
        };
        let descriptor = udf(name, Kind::ScalarFunction, vec![T::Int], output);
        let transport = PythonProcessTransport::spawn(&options).await?;
        let id = transport.id();
        let work = transport.environment().working_dir.clone();
        let mut runner = PythonFunctionRunner::new(options.clone(), descriptor, transport);
        let error = if name == "missing" {
            runner.open().await.unwrap_err()
        } else {
            runner.open().await?;
            runner.process_row(&input).await.unwrap_err()
        };
        assert_eq!(error.code, ErrorCode::Rpc);
        assert!(error.message.contains(message), "{error}");
        assert_reaped(id, &work);
        runner.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn dropping_open_or_unopened_runner_reaps_worker_and_removes_staging() -> Result<()> {
    let (_fixture, options) = job()?;
    for open in [false, true] {
        let transport = PythonProcessTransport::spawn(&options).await?;
        let id = transport.id();
        let work = transport.environment().working_dir.clone();
        let descriptor = udf("identity", Kind::ScalarFunction, vec![T::Int], T::Int);
        let mut runner = PythonFunctionRunner::new(options.clone(), descriptor, transport);
        if open {
            runner.open().await?;
            runner.process_row(&int(1)).await?;
        }
        drop(runner);
        timeout(Duration::from_secs(3), async {
            while work.exists() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_reaped(id, &work);
    }
    Ok(())
}

#[tokio::test]
async fn generator_emits_zero_one_or_many_joined_rows_with_original_kinds() -> Result<()> {
    let (_fixture, options) = job()?;
    let descriptor = udf("Expand", Kind::TableFunction, vec![T::VarChar], T::VarChar)
        .with_table_output(vec![T::VarChar, T::Int], true)?;
    let mut runner = PythonFunctionRunner::process(options, descriptor).await?;
    runner.open().await?;
    runner
        .process_rows(&[
            RowData::insert(vec![F::Null]),
            RowData::insert(vec![text("水")]),
            RowData::with_kind(K::Delete, vec![text("a b")]),
            RowData::insert(vec![text("")]),
        ])
        .await?;
    assert_eq!(
        runner.finish_rows().await?,
        [
            RowData::insert(vec![text("水"), text("水"), F::Int(0)]),
            RowData::with_kind(K::Delete, vec![text("a b"), text("a"), F::Int(0)]),
            RowData::with_kind(K::Delete, vec![text("a b"), text("b"), F::Int(1)]),
        ]
    );
    runner.close().await?;
    Ok(())
}

#[tokio::test]
async fn table_returns_lists_tuples_iterators_and_unjoined_columns() -> Result<()> {
    let (_fixture, options) = job()?;
    let descriptor = udf("alternatives", Kind::TableFunction, vec![T::Int], T::Int);
    let mut runner = PythonFunctionRunner::process(options.clone(), descriptor).await?;
    runner.open().await?;
    runner
        .process_rows(&[int(0), int(1), int(2), int(3)])
        .await?;
    assert_eq!(
        runner.finish_rows().await?,
        [
            RowData::insert(vec![F::Null]),
            int(10),
            int(11),
            int(12),
            int(13),
            int(14)
        ]
    );
    runner.close().await?;
    let descriptor = udf("pairs", Kind::TableFunction, vec![T::Int], T::Int)
        .with_table_output(vec![T::Int, T::VarChar], false)?;
    let mut runner = PythonFunctionRunner::process(options, descriptor).await?;
    runner.open().await?;
    runner.process_rows(&[int(1), int(0)]).await?;
    assert_eq!(
        runner.finish_rows().await?,
        [
            RowData::insert(vec![F::Int(1), text("one")]),
            RowData::insert(vec![F::Int(2), text("two")]),
            RowData::insert(vec![F::Int(3), F::Null]),
        ]
    );
    runner.close().await?;
    Ok(())
}

#[tokio::test]
async fn aggregate_retract_merge_isolation_and_checkpoint_across_processes() -> Result<()> {
    let (_fixture, options) = job()?;
    let descriptor = udf(
        "Total",
        Kind::AggregateFunction,
        vec![T::Int, T::Int],
        T::BigInt,
    );
    let mut runner = PythonFunctionRunner::process(options.clone(), descriptor.clone()).await?;
    runner.open().await?;
    let a = [0, 255];
    let b = b"second";
    runner.create_accumulator(a).await?;
    assert_eq!(runner.get_value(a).await?, F::BigInt(0));
    let row = |kind, n, weight| RowData::with_kind(kind, vec![F::Int(n), F::Int(weight)]);
    runner
        .process_keyed_rows(
            a,
            &[
                row(K::Insert, 5, 2),
                row(K::Insert, 7, 3),
                row(K::UpdateBefore, 5, 2),
                row(K::UpdateAfter, 8, 2),
                row(K::Delete, 7, 3),
                RowData::insert(vec![F::Null, F::Int(10)]),
            ],
        )
        .await?;
    runner.process_keyed_row(b, &row(K::Insert, 1, 2)).await?;
    runner.create_accumulator(a).await?;
    assert_eq!(runner.get_value(a).await?, F::BigInt(16));
    assert_eq!(runner.get_value(b).await?, F::BigInt(2));
    let mut partition = descriptor.clone();
    partition.name = "another-partition".into();
    let mut other = PythonFunctionRunner::process(options.clone(), partition).await?;
    other.open().await?;
    other.process_keyed_row(a, &row(K::Insert, 3, 4)).await?;
    other.process_keyed_row(b, &row(K::Insert, -1, 2)).await?;
    let snapshots = [
        other.snapshot_accumulator(a).await?,
        other.snapshot_accumulator(b).await?,
    ];
    other.close().await?;
    runner.merge(a, &snapshots).await?;
    assert_eq!(runner.get_value(a).await?, F::BigInt(26));
    assert_eq!(runner.get_value(b).await?, F::BigInt(2));
    let checkpoint = runner.snapshot_state().await?;
    assert!(serde_json::from_slice::<serde_json::Value>(&checkpoint).is_ok());
    assert!(runner.finish_bundle().await?.is_empty());
    runner.close().await?;

    let mut restored = PythonFunctionRunner::process(options, descriptor).await?;
    restored.open().await?;
    restored.create_accumulator("obsolete").await?;
    restored.restore_state(&checkpoint).await?;
    assert_eq!(restored.snapshot_state().await?, checkpoint);
    assert_eq!(restored.get_value(a).await?, F::BigInt(26));
    assert_eq!(restored.get_value(b).await?, F::BigInt(2));
    restored.process_keyed_row(a, &row(K::Delete, 8, 2)).await?;
    assert_eq!(restored.get_value(a).await?, F::BigInt(10));
    assert_eq!(restored.get_value(b).await?, F::BigInt(2));
    restored.close().await?;
    Ok(())
}

#[tokio::test]
async fn multi_frame_checkpoints_merge_and_replace_one_or_all_keys() -> Result<()> {
    let (_fixture, mut options) = job()?;
    options.max_frame_bytes = 512;
    options.bundle_size = 500;
    let descriptor = udf("Distinct", Kind::AggregateFunction, vec![T::Int], T::Int);
    let mut runner = PythonFunctionRunner::process(options, descriptor).await?;
    runner.open().await?;
    let input: Vec<_> = (0..350).map(int).collect();
    runner.process_keyed_rows("left", &input).await?;
    runner.process_keyed_row("right", &int(-1)).await?;
    let one = runner.snapshot_accumulator("left").await?;
    assert!(one.len() > 1024);
    runner.merge("right", &[one.clone(), one.clone()]).await?;
    assert_eq!(runner.get_value("right").await?, F::Int(351));
    let all = runner.snapshot_state().await?;
    runner.restore_accumulator("right", &one).await?;
    assert_eq!(runner.get_value("right").await?, F::Int(350));
    runner.restore_state(&all).await?;
    assert_eq!(runner.snapshot_state().await?, all);
    assert_eq!(runner.get_value("left").await?, F::Int(350));
    assert_eq!(runner.get_value("right").await?, F::Int(351));
    assert!(runner.close().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn aggregate_supports_global_immutable_state_and_rejects_wrong_snapshot() -> Result<()> {
    let (_fixture, options) = job()?;
    let descriptor = udf("Immutable", Kind::AggregateFunction, vec![T::Int], T::Int);
    let mut runner = PythonFunctionRunner::process(options, descriptor).await?;
    runner.open().await?;
    runner.process_rows(&[int(1), int(2), int(3)]).await?;
    assert_eq!(runner.get_value([]).await?, F::Int(6));
    let single = runner.snapshot_accumulator([]).await?;
    let err = runner.restore_state(&single).await.unwrap_err();
    assert!(err.message.contains("incompatible aggregate snapshot"));
    runner.close().await?;
    Ok(())
}

#[test]
fn table_schema_uses_compatible_descriptor_bytes_and_validates_each_type() -> Result<()> {
    let descriptor = udf("pairs", Kind::TableFunction, vec![T::Int], T::Int);
    assert!(descriptor.clone().with_table_output(vec![], false).is_err());
    assert!(descriptor
        .clone()
        .with_table_output(vec![T::Int, T::Timestamp { precision: 10 }], false)
        .is_err());
    let descriptor = descriptor.with_table_output(vec![T::Int, T::VarChar], true)?;
    assert_eq!(
        PythonUdfDescriptor::from_bytes(&descriptor.to_bytes()?)?,
        descriptor
    );
    Ok(())
}
