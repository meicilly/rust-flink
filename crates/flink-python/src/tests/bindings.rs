use super::{assert_reaped, python_job};
use crate::{
    api::table::PythonFunctionKind as TableKind, DataStreamBindingPlan, PythonFunctionKind as Kind,
    PythonStreamExecutionEnvironment, PythonTableColumn as Column, PythonTableEnvironment,
    PythonTableSchema as Schema, PythonUdfDescriptor as Descriptor, PythonWorkerPool,
    PythonWorkerPoolConfig, TableBindingPlan, VectorizedPythonUdf,
};
use flink_core::KeyGroupRangeAssignment as Assignment;
use flink_table_common::{FieldValue as F, LogicalType as T, RowData, RowKind as K};
use rh_common_error::{ErrorCode, Result};

const JOB: &str = r#"
def twice(n):
    return n * 2

class Expand:
    def flat_map(self, n):
        yield n
        yield n + 1

class Odd:
    def filter(self, n):
        return n % 2 == 1

class Key:
    def get_key(self, n):
        return n % 5

class Keyed:
    def process_element(self, value, ctx):
        assert ctx.get_current_key() == value % 5
        yield ctx.get_current_key() * 100 + value

class Unkeyed:
    def process_element(self, value, ctx):
        assert ctx.get_current_key() is None
        if value:
            yield value
            yield -value

def no_key(n):
    return None

def split(text):
    for word in text.split():
        yield word, len(word)

class Sum:
    def create_accumulator(self):
        return 0
    def accumulate(self, acc, value):
        return acc + value
    def retract(self, acc, value):
        return acc - value
    def get_value(self, acc):
        return acc

def add_batch(columns):
    assert list(columns) == ["amount", "weight"]
    amount = columns["amount"]
    return [None if x is None else x * y + len(amount)
            for x, y in zip(amount, columns["weight"])]
"#;

fn function(name: &str, kind: Kind, input: T, output: T) -> Descriptor {
    Descriptor::new(name, "batch_job", name, kind, vec![input], output)
}

fn scalar(name: &str) -> Descriptor {
    function(name, Kind::ScalarFunction, T::Int, T::Int)
}

fn int(value: i32) -> RowData {
    RowData::insert(vec![F::Int(value)])
}

fn text(value: &str) -> F {
    F::VarChar(value.into())
}

#[tokio::test]
async fn datastream_json_executes_map_flat_map_key_by_with_flink_routing() -> Result<()> {
    let (_fixture, options) = python_job(JOB)?;
    let pool = PythonWorkerPool::new(options, PythonWorkerPoolConfig::default()).await?;
    let pid = pool.acquire().await?.pid();
    let mut env = PythonStreamExecutionEnvironment::get_execution_environment();
    env.set_parallelism(3)?;
    let keyed = env
        .from_collection([int(0), int(1), int(2), int(3), int(4)])
        .map(scalar("twice"))?
        .flat_map(function("Expand", Kind::TableFunction, T::Int, T::Int))?
        .key_by(scalar("Key"))?;
    let json = keyed.plan().to_json()?;
    let ir: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(ir["parallelism"], 3);
    assert_eq!(ir["source"].as_array().unwrap().len(), 5);
    assert_eq!(ir["operators"][0]["op"], "map");
    assert_eq!(ir["operators"][1]["op"], "flat_map");
    assert_eq!(ir["operators"][2]["op"], "key_by");
    assert_eq!(ir["operators"][2]["function"]["qualname"], "Key");
    let restored = DataStreamBindingPlan::from_json(&json)?;
    assert_eq!(&restored, keyed.plan());
    let partitions = restored.execute_partitioned(&pool).await?;
    let mut expected = vec![vec![]; 3];
    for i in 0..10 {
        let partition = Assignment::assign_key_to_parallel_operator(&(i % 5), 128, 3)?;
        expected[partition as usize].push(int(i));
    }
    assert!(expected.iter().filter(|p| !p.is_empty()).count() > 1);
    assert_eq!(partitions, expected);
    assert_eq!(keyed.execute_and_collect(&pool).await?, expected.concat());
    assert_eq!(pool.metrics().total_spawned, 1);
    pool.shutdown().await?;
    assert_reaped(pid);
    Ok(())
}

#[tokio::test]
async fn datastream_filter_process_and_keyed_context_keep_changelog_and_partition_order(
) -> Result<()> {
    let (_fixture, options) = python_job(JOB)?;
    let mut env = PythonStreamExecutionEnvironment::new();
    env.set_parallelism(2)?;
    let source = vec![
        int(1),
        int(2),
        RowData::with_kind(K::Delete, vec![F::Int(11)]),
        int(6),
    ];
    let stream = env
        .from_collection(source)
        .filter(function("Odd", Kind::ScalarFunction, T::Int, T::Boolean))?
        .key_by(scalar("Key"))?
        .process(function("Keyed", Kind::ProcessFunction, T::Int, T::Int))?;
    assert_eq!(
        stream.plan().execute_local(options.clone()).await?,
        [int(101), RowData::with_kind(K::Delete, vec![F::Int(111)])]
    );
    let stream = env.from_collection([int(0), int(5)]).process(function(
        "Unkeyed",
        Kind::ProcessFunction,
        T::Int,
        T::Int,
    ))?;
    assert_eq!(
        stream.plan().execute_local(options).await?,
        [int(5), int(-5)]
    );
    Ok(())
}

#[tokio::test]
async fn datastream_invalid_plan_and_null_keys_fail_explicitly() -> Result<()> {
    let mut env = PythonStreamExecutionEnvironment::new();
    assert!(env.set_parallelism(0).is_err());
    assert!(env
        .from_collection([int(1)])
        .filter(scalar("twice"))
        .is_err());
    let (_fixture, options) = python_job(JOB)?;
    let keyed = env.from_collection([int(2)]).key_by(scalar("no_key"))?;
    let mut bad = keyed.plan().clone();
    bad.parallelism = i32::MAX;
    assert!(DataStreamBindingPlan::from_json(&serde_json::to_string(&bad).unwrap()).is_err());
    let error = keyed.plan().execute_local(options).await.unwrap_err();
    assert!(error.message.contains("null key"));
    Ok(())
}

fn table_env() -> Result<PythonTableEnvironment> {
    let mut env = PythonTableEnvironment::create();
    env.register_function("double", scalar("twice"))?;
    let table = function("split", Kind::TableFunction, T::VarChar, T::VarChar)
        .with_table_output(vec![T::VarChar, T::Int], true)?;
    env.create_temporary_system_function("words", table)?;
    env.register_function(
        "sum",
        function("Sum", Kind::AggregateFunction, T::Int, T::BigInt),
    )?;
    let mut batch = Descriptor::new(
        "batch",
        "batch_job",
        "add_batch",
        Kind::ScalarFunction,
        vec![T::Int, T::Int],
        T::Int,
    );
    batch.takes_row_as_input = true;
    env.create_temporary_system_function("weighted", VectorizedPythonUdf::new(batch, 2)?)?;
    Ok(env)
}

#[tokio::test]
async fn table_registry_json_udtf_and_scalar_projection_form_replayable_plan() -> Result<()> {
    let (_fixture, options) = python_job(JOB)?;
    let pool = PythonWorkerPool::new(options, PythonWorkerPoolConfig::default()).await?;
    let pid = pool.acquire().await?.pid();
    let env = table_env()?;
    for (name, kind) in [
        ("double", TableKind::Scalar),
        ("words", TableKind::Table),
        ("sum", TableKind::Aggregate),
        ("weighted", TableKind::VectorizedScalar),
    ] {
        assert_eq!(env.function_kind(name)?, kind);
    }
    let table = env
        .from_elements(
            [
                RowData::with_kind(K::UpdateAfter, vec![text("水 rust")]),
                RowData::insert(vec![text("")]),
            ],
            Schema::new(vec![Column::new("input", T::VarChar)]),
        )?
        .flat_map("words", &["input"])?;
    assert_eq!(table.schema().index_of("words_1"), Some(2));
    assert_eq!(
        table.execute(&pool).await?,
        [
            RowData::with_kind(K::UpdateAfter, vec![text("水 rust"), text("水"), F::Int(1)]),
            RowData::with_kind(
                K::UpdateAfter,
                vec![text("水 rust"), text("rust"), F::Int(4)]
            ),
        ]
    );
    let selected = table.select("double", &["words_1"])?;
    let json = selected.plan().to_json()?;
    let restored = TableBindingPlan::from_json(&json)?;
    assert_eq!(&restored, selected.plan());
    drop(env);
    assert_eq!(
        restored.execute(&pool).await?,
        [
            RowData::with_kind(K::UpdateAfter, vec![F::Int(2)]),
            RowData::with_kind(K::UpdateAfter, vec![F::Int(8)]),
        ]
    );
    pool.shutdown().await?;
    assert_reaped(pid);
    Ok(())
}

#[tokio::test]
async fn table_group_by_retracts_updates_deletes_and_isolates_accumulators() -> Result<()> {
    let (_fixture, mut options) = python_job(JOB)?;
    options.bundle_size = 2;
    let env = table_env()?;
    let schema = Schema::new(vec![
        Column::new("account", T::VarChar),
        Column::new("amount", T::Int),
    ]);
    let change = |kind, key, n| RowData::with_kind(kind, vec![text(key), F::Int(n)]);
    let table = env
        .from_elements(
            [
                change(K::Insert, "甲", 10),
                change(K::Insert, "乙", 4),
                change(K::Insert, "甲", 3),
                change(K::Insert, "消失", 42),
                change(K::UpdateBefore, "甲", 10),
                change(K::UpdateAfter, "甲", 12),
                change(K::Delete, "甲", 3),
                change(K::Delete, "消失", 42),
            ],
            schema.clone(),
        )?
        .group_by(&["account"])
        .aggregate("sum", &["amount"])?;
    let restored = TableBindingPlan::from_json(&table.plan().to_json()?)?;
    assert_eq!(
        restored.execute_local(options.clone()).await?,
        [
            RowData::insert(vec![text("甲"), F::BigInt(12)]),
            RowData::insert(vec![text("乙"), F::BigInt(4)]),
        ]
    );
    let empty = env
        .from_elements(vec![], schema)?
        .group_by(&[])
        .aggregate("sum", &["amount"])?;
    assert_eq!(
        empty.plan().execute_local(options).await?,
        [RowData::insert(vec![F::BigInt(0)])]
    );
    Ok(())
}

#[tokio::test]
async fn table_select_vectorized_projects_named_columns_and_splits_real_batches() -> Result<()> {
    let (_fixture, options) = python_job(JOB)?;
    let env = table_env()?;
    let row = |kind, amount| RowData::with_kind(kind, vec![F::Int(3), text("unused"), amount]);
    let table = env
        .from_elements(
            [
                row(K::Insert, F::Int(4)),
                row(K::UpdateBefore, F::Null),
                row(K::UpdateAfter, F::Int(6)),
            ],
            Schema::new(vec![
                Column::new("weight", T::Int),
                Column::new("label", T::VarChar),
                Column::new("amount", T::Int),
            ]),
        )?
        .select_vectorized("weighted", &["amount", "weight"])?;
    let json = table.plan().to_json()?;
    assert!(json.contains("vectorized_scalar") && json.contains("flink.arrow.max_batch_size"));
    let plan = TableBindingPlan::from_json(&json)?;
    assert_eq!(
        plan.execute_local(options).await?,
        [
            int(14),
            RowData::with_kind(K::UpdateBefore, vec![F::Null]),
            RowData::with_kind(K::UpdateAfter, vec![F::Int(19)]),
        ]
    );
    Ok(())
}

#[test]
fn table_rejects_invalid_sources_registrations_and_deserialized_operations() -> Result<()> {
    let mut env = table_env()?;
    assert!(env.register_function("sum", scalar("twice")).is_err());
    assert!(env
        .register_function(
            "bad",
            function("Keyed", Kind::ProcessFunction, T::Int, T::Int)
        )
        .is_err());
    let schema = Schema::new(vec![Column::new("value", T::Int).not_null()]);
    assert!(env
        .from_elements([RowData::insert(vec![F::Null])], schema.clone())
        .is_err());
    let table = env.from_elements([int(1)], schema)?;
    assert!(table.clone().select("missing", &["value"]).is_err());
    assert!(table.clone().select("double", &["unknown"]).is_err());
    assert!(table
        .clone()
        .select_vectorized("double", &["value"])
        .is_err());
    assert!(table.clone().flat_map("words", &["value"]).is_err());
    let mut plan = table.select("double", &["value"])?.plan().clone();
    plan.operators[0].kind = TableKind::Aggregate;
    assert_eq!(
        TableBindingPlan::from_json(&serde_json::to_string(&plan).unwrap())
            .unwrap_err()
            .code,
        ErrorCode::Config
    );
    Ok(())
}
