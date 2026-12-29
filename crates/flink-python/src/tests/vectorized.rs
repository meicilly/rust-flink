use super::{assert_reaped, python_job};
use crate::{
    decode_arrow_ipc_stream, encode_arrow_ipc_batches, ArrowDataType, ArrowField, ArrowRecordBatch,
    ArrowSchema, PythonFunctionKind as Kind, PythonFunctionRunner as Runner,
    PythonProcessTransport, PythonUdfDescriptor, PythonWorkerPool, PythonWorkerPoolConfig,
    VectorizedPythonUdf as Udf,
};
use flink_table_common::{FieldValue as F, LogicalType as T, RowData, RowKind};
use rh_common_error::Result;

const JOB: &str = r#"
import os, sys

def sizes(xs):
    assert isinstance(xs, list)
    return [len(xs) if x is not None else None for x in xs]

def large(xs):
    if os.name == "posix":
        assert sys.flags.no_site and "pandas" not in sys.modules and "pyarrow" not in sys.modules
    assert len(xs) == 4097 and isinstance(xs, list)
    return [None if x is None else -x for x in xs]

def batch(cols):
    assert list(cols) == ["id", "值", "label", "ok"]
    return [None if None in row else f"{row[2]}:{row[0] + row[1]}" if row[3] else ""
            for row in zip(*cols.values())]

def series(xs):
    try:
        import pandas as pd
    except ModuleNotFoundError:
        return [x * 2 if x is not None else None for x in xs]
    assert isinstance(xs, pd.Series)
    return xs * 2

def same(xs):
    return xs

def crash(xs):
    if 3 in xs:
        try:
            with open(os.environ["MARKER"], "x") as f:
                f.write(str(os.getpid()))
        except FileExistsError:
            pass
        else:
            os._exit(137)
    return [v * 10 for v in xs]

def short(xs):
    return xs[:-1]

def long(xs):
    return [*xs, 1]

def wrong(xs):
    return ["wrong"] * len(xs)
"#;

fn descriptor(name: &str, inputs: Vec<T>, output: T) -> PythonUdfDescriptor {
    PythonUdfDescriptor::new(
        name,
        "batch_job",
        name,
        Kind::ScalarFunction,
        inputs,
        output,
    )
}

fn udf(name: &str, max: usize) -> Result<Udf> {
    Udf::new(descriptor(name, vec![T::Int], T::Int), max)
}

fn int(n: i32) -> RowData {
    RowData::insert(vec![F::Int(n)])
}

#[test]
fn vectorized_metadata_round_trips_and_rejects_invalid_calls() -> Result<()> {
    let f = udf("same", 5)?.with_input_names(vec!["x".into()])?;
    assert_eq!(f.max_arrow_batch_size(), 5);
    let d = f.descriptor();
    assert!(d.is_vectorized());
    assert_eq!(&PythonUdfDescriptor::from_bytes(&d.to_bytes()?)?, d);
    assert!(udf("same", 0).is_err());
    assert!(f.with_input_names(vec![]).is_err());
    assert!(Udf::new(descriptor("same", vec![T::Int], T::VarBinary), 2).is_err());
    let mut invalid = descriptor("same", vec![T::Int], T::Int);
    invalid.kind = Kind::TableFunction;
    assert!(Udf::new(invalid, 2).is_err());
    Ok(())
}

#[tokio::test]
async fn real_worker_splits_by_udf_options_bundle_and_frame_and_keeps_kinds() -> Result<()> {
    let (_fixture, mut options) = python_job(JOB)?;
    options.arrow_batch_size = 4;
    options.bundle_size = 5;
    let mut runner = Runner::process_vectorized(options.clone(), udf("sizes", 3)?).await?;
    runner.open().await?;
    let null = RowData::with_kind(RowKind::Delete, vec![F::Null]);
    runner.process_rows(&[]).await?;
    runner
        .process_rows(&[int(1), null.clone(), int(2), int(3), int(4), int(5), int(6)])
        .await?;
    assert_eq!(
        runner.finish_rows().await?,
        [int(3), null, int(3), int(2), int(2), int(1), int(1)]
    );
    runner.close().await?;

    options.bundle_size = 100;
    options.max_frame_bytes = 512;
    let mut runner = Runner::process_vectorized(
        options,
        Udf::new(descriptor("same", vec![T::VarChar], T::VarChar), 10)?,
    )
    .await?;
    runner.open().await?;
    let rows = vec![RowData::insert(vec![F::VarChar("字".repeat(35))]); 5];
    runner.process_rows(&rows).await?;
    let frames = runner.finish_bundle().await?;
    assert!(frames.len() > 1);
    let mut result = Vec::new();
    for frame in frames {
        let batches = decode_arrow_ipc_stream(&frame)?;
        result.extend(batches[0].to_rows());
    }
    assert_eq!(result, rows);
    runner.close().await?;
    Ok(())
}

#[tokio::test]
async fn python_without_site_packages_receives_4097_rows_in_one_arrow_call() -> Result<()> {
    let (fixture, mut options) = python_job(JOB)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let wrapper = fixture.spec().working_dir.join("stdlib");
        std::fs::write(&wrapper, "#!/bin/sh\nexec python3 -S \"$@\"\n")?;
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700))?;
        options.executable = wrapper.display().to_string();
    }
    let transport = PythonProcessTransport::spawn(&options).await?;
    let pid = transport.id();
    let f = udf("large", 4097)?.with_pandas(true);
    let mut runner = Runner::new(options, f.into_descriptor(), transport);
    runner.open().await?;
    let rows: Vec<_> = (0..4097)
        .map(|n| {
            if n % 17 == 0 {
                RowData::insert(vec![F::Null])
            } else {
                int(n)
            }
        })
        .collect();
    runner.process_rows(&rows).await?;
    let frames = runner.finish_bundle().await?;
    assert_eq!(frames.len(), 1);
    let batches = decode_arrow_ipc_stream(&frames[0])?;
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 4097);
    for (i, row) in batches[0].to_rows().into_iter().enumerate() {
        assert_eq!(
            row.fields[0],
            if i % 17 == 0 {
                F::Null
            } else {
                F::BigInt(-(i as i64))
            }
        );
    }
    runner.close().await?;
    assert_reaped(pid);
    Ok(())
}

#[tokio::test]
async fn optional_pandas_series_or_list_fallback_handles_nullable_integers() -> Result<()> {
    let (_fixture, options) = python_job(JOB)?;
    let mut runner =
        Runner::process_vectorized(options, udf("series", 8)?.with_pandas(true)).await?;
    runner.open().await?;
    let null = RowData::insert(vec![F::Null]);
    runner
        .process_rows(&[int(4), null.clone(), int(-2)])
        .await?;
    assert_eq!(runner.finish_rows().await?, [int(8), null, int(-4)]);
    runner.close().await?;
    Ok(())
}

#[tokio::test]
async fn named_batch_receives_all_types_once_and_preserves_changelog() -> Result<()> {
    let (_fixture, options) = python_job(JOB)?;
    let mut d = descriptor(
        "batch",
        vec![T::BigInt, T::Double, T::VarChar, T::Boolean],
        T::VarChar,
    );
    d.takes_row_as_input = true;
    let f =
        Udf::new(d, 64)?.with_input_names(["id", "值", "label", "ok"].map(String::from).into())?;
    let mut runner = Runner::process_vectorized(options, f).await?;
    runner.open().await?;
    let row = |kind, ok| {
        RowData::with_kind(
            kind,
            vec![F::BigInt(4), F::Double(0.25), F::VarChar("🌊水".into()), ok],
        )
    };
    runner
        .process_rows(&[
            row(RowKind::Insert, F::Boolean(true)),
            row(RowKind::UpdateBefore, F::Boolean(false)),
            row(RowKind::UpdateAfter, F::Null),
        ])
        .await?;
    assert_eq!(
        runner.finish_rows().await?,
        [
            RowData::insert(vec![F::VarChar("🌊水:4.25".into())]),
            RowData::with_kind(RowKind::UpdateBefore, vec![F::VarChar("".into())]),
            RowData::with_kind(RowKind::UpdateAfter, vec![F::Null]),
        ]
    );
    runner.close().await?;
    Ok(())
}

#[tokio::test]
async fn worker_round_trips_raw_multi_batch_streams_including_empty_batches() -> Result<()> {
    let (_fixture, options) = python_job(JOB)?;
    for (ty, logical, value) in [
        (ArrowDataType::Boolean, T::Boolean, F::Boolean(true)),
        (ArrowDataType::Float64, T::Double, F::Double(-0.5)),
    ] {
        let schema = ArrowSchema::new(vec![ArrowField::new("result", ty, true)]);
        let batches = [
            ArrowRecordBatch::from_rows(schema.clone(), &[])?,
            ArrowRecordBatch::from_rows(
                schema,
                &[RowData::insert(vec![value]), RowData::insert(vec![F::Null])],
            )?,
        ];
        let f = Udf::new(descriptor("same", vec![logical.clone()], logical), 10)?;
        let mut runner = Runner::process_vectorized(options.clone(), f).await?;
        runner.open().await?;
        runner
            .process_element(encode_arrow_ipc_batches(&batches)?)
            .await?;
        let frames = runner.close().await?;
        assert_eq!(decode_arrow_ipc_stream(&frames[0])?, batches);
    }
    Ok(())
}

#[tokio::test]
async fn vectorized_pool_reuses_interpreter_and_replays_after_mid_call_crash() -> Result<()> {
    let (_fixture, options) = python_job(JOB)?;
    let pool = PythonWorkerPool::new(
        options,
        PythonWorkerPoolConfig {
            max_workers: 1,
            restart_backoff_ms: 1,
            ..Default::default()
        },
    )
    .await?;
    let old = pool.acquire().await?.pid();
    let f = udf("crash", 2)?;
    let input = [int(1), int(2), int(3), int(4), int(5)];
    let output = [int(10), int(20), int(30), int(40), int(50)];
    assert_eq!(pool.execute_vectorized(&f, &input).await?, output);
    assert_reaped(old);
    let new = pool.acquire().await?.pid();
    assert_ne!(old, new);
    assert_eq!(
        Runner::execute_vectorized_pooled(&pool, &f, &input).await?,
        output
    );
    assert_eq!(pool.metrics().total_spawned, 2);
    assert_eq!(pool.metrics().total_restarts, 1);
    assert_eq!(pool.metrics().total_crashes, 1);
    assert!(pool.metrics().total_reused >= 2);
    pool.shutdown().await?;
    assert_reaped(new);
    Ok(())
}

#[tokio::test]
async fn vectorized_wrong_lengths_and_types_fail_and_reap_workers() -> Result<()> {
    let (_fixture, options) = python_job(JOB)?;
    for (name, message) in [
        ("short", "expected 2 vectorized"),
        ("long", "expected 2 vectorized"),
        ("wrong", "expected Int"),
    ] {
        let transport = PythonProcessTransport::spawn(&options).await?;
        let pid = transport.id();
        let mut runner = Runner::new(
            options.clone(),
            udf(name, 100)?.into_descriptor(),
            transport,
        );
        runner.open().await?;
        let err = runner.process_rows(&[int(1), int(2)]).await.unwrap_err();
        assert!(err.message.contains(message), "{err}");
        assert_reaped(pid);
        runner.close().await?;
    }
    Ok(())
}
