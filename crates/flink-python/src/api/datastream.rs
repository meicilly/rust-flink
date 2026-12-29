//! Local collection sources and Python DataStream transformations.
//! Parallelism is the number of logical partitions. Collection preserves
//! order within each partition and visits partitions in subtask order.

use super::{json_error, run_local};
use crate::{
    config_error, invalid, PythonConfigOptions, PythonFunctionKind as Kind,
    PythonFunctionRunner as Runner, PythonUdfDescriptor, PythonWorkerPool,
};
use flink_core::{JavaHashCode, KeyGroupRangeAssignment as Assignment};
use flink_table_common::{FieldValue as F, LogicalType, RowData};
use rh_common_error::Result;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone)]
pub struct PythonStreamExecutionEnvironment {
    parallelism: i32,
}

impl Default for PythonStreamExecutionEnvironment {
    fn default() -> Self {
        Self { parallelism: 1 }
    }
}

impl PythonStreamExecutionEnvironment {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_execution_environment() -> Self {
        Self::new()
    }

    pub fn set_parallelism(&mut self, parallelism: i32) -> Result<&mut Self> {
        Assignment::check_parallelism_preconditions(parallelism)?;
        self.parallelism = parallelism;
        Ok(self)
    }

    pub fn get_parallelism(&self) -> i32 {
        self.parallelism
    }

    pub fn from_collection(&self, source: impl Into<Vec<RowData>>) -> PythonDataStream {
        PythonDataStream {
            plan: DataStreamBindingPlan {
                parallelism: self.parallelism,
                source: source.into(),
                operators: Vec::new(),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", content = "function", rename_all = "snake_case")]
pub enum DataStreamOperator {
    Map(PythonUdfDescriptor),
    FlatMap(PythonUdfDescriptor),
    Filter(PythonUdfDescriptor),
    KeyBy(PythonUdfDescriptor),
    Process(PythonUdfDescriptor),
}

impl DataStreamOperator {
    fn validate(&self) -> Result<()> {
        let (descriptor, kind) = match self {
            Self::Filter(f) if f.output_type != LogicalType::Boolean => {
                return Err(config_error("filter requires a Boolean result"))
            }
            Self::Filter(f) | Self::Map(f) | Self::KeyBy(f) => (f, Kind::ScalarFunction),
            Self::FlatMap(f) => (f, Kind::TableFunction),
            Self::Process(f) => (f, Kind::ProcessFunction),
        };
        if descriptor.kind != kind || descriptor.is_vectorized() {
            return Err(config_error(format!("expected DataStream {kind:?}")));
        }
        descriptor.validate()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DataStreamBindingPlan {
    pub parallelism: i32,
    pub source: Vec<RowData>,
    pub operators: Vec<DataStreamOperator>,
}

#[derive(Debug, Clone)]
pub struct PythonDataStream {
    plan: DataStreamBindingPlan,
}

#[derive(Debug, Clone)]
pub struct PythonKeyedStream(PythonDataStream);

impl PythonDataStream {
    pub fn plan(&self) -> &DataStreamBindingPlan {
        &self.plan
    }

    fn then(mut self, op: DataStreamOperator) -> Result<Self> {
        op.validate()?;
        self.plan.operators.push(op);
        Ok(self)
    }

    pub fn map(self, function: PythonUdfDescriptor) -> Result<Self> {
        self.then(DataStreamOperator::Map(function))
    }

    pub fn flat_map(self, function: PythonUdfDescriptor) -> Result<Self> {
        self.then(DataStreamOperator::FlatMap(function))
    }

    pub fn filter(self, function: PythonUdfDescriptor) -> Result<Self> {
        self.then(DataStreamOperator::Filter(function))
    }

    pub fn key_by(self, selector: PythonUdfDescriptor) -> Result<PythonKeyedStream> {
        self.then(DataStreamOperator::KeyBy(selector))
            .map(PythonKeyedStream)
    }

    pub fn process(self, function: PythonUdfDescriptor) -> Result<Self> {
        self.then(DataStreamOperator::Process(function))
    }

    pub async fn execute_and_collect(&self, pool: &PythonWorkerPool) -> Result<Vec<RowData>> {
        self.plan.execute(pool).await
    }
}

impl PythonKeyedStream {
    pub fn plan(&self) -> &DataStreamBindingPlan {
        self.0.plan()
    }

    /// A Python process_element(value, ctx) method can call ctx.get_current_key().
    pub fn process(self, function: PythonUdfDescriptor) -> Result<PythonDataStream> {
        self.0.process(function)
    }

    pub async fn execute_and_collect(&self, pool: &PythonWorkerPool) -> Result<Vec<RowData>> {
        self.0.execute_and_collect(pool).await
    }
}

fn key_hash(key: &F) -> Result<i32> {
    Ok(match key {
        F::Null => return Err(invalid("key_by cannot route a null key")),
        F::Boolean(b) => {
            if *b {
                1231
            } else {
                1237
            }
        }
        F::TinyInt(n) => i32::from(*n),
        F::SmallInt(n) => i32::from(*n),
        F::Int(n) => *n,
        F::BigInt(n) | F::Timestamp(n) => n.java_hash_code(),
        F::Float(x) => if x.is_nan() { f32::NAN } else { *x }.to_bits() as i32,
        F::Double(x) => (if x.is_nan() { f64::NAN } else { *x }.to_bits() as i64).java_hash_code(),
        F::VarChar(s) => s.java_hash_code(),
        F::VarBinary(bytes) => bytes.iter().fold(1i32, |hash, b| {
            hash.wrapping_mul(31).wrapping_add(*b as i8 as i32)
        }),
    })
}

fn method(function: &PythonUdfDescriptor, name: &str) -> PythonUdfDescriptor {
    let mut descriptor = function.clone();
    descriptor
        .extra_args
        .insert("flink.datastream.method".into(), name.into());
    descriptor
}

async fn scalar_values(
    pool: &PythonWorkerPool,
    function: &PythonUdfDescriptor,
    rows: &[RowData],
) -> Result<Vec<F>> {
    let results = Runner::execute_udf_pooled(pool, function, rows).await?;
    if results.len() != rows.len() || results.iter().any(|row| row.arity() != 1) {
        return Err(invalid("expected one Python scalar result per input"));
    }
    Ok(results
        .into_iter()
        .map(|mut row| row.fields.remove(0))
        .collect())
}

impl DataStreamBindingPlan {
    pub fn validate(&self) -> Result<()> {
        Assignment::check_parallelism_preconditions(self.parallelism)?;
        let mut keyed = false;
        for op in &self.operators {
            if keyed && !matches!(op, DataStreamOperator::Process(_)) {
                return Err(config_error(
                    "key_by must terminate the plan or precede process",
                ));
            }
            op.validate()?;
            keyed = matches!(op, DataStreamOperator::KeyBy(_));
        }
        Ok(())
    }

    pub fn to_json(&self) -> Result<String> {
        self.validate()?;
        serde_json::to_string(self).map_err(json_error)
    }

    pub fn from_json(json: &str) -> Result<Self> {
        let plan: Self = serde_json::from_str(json).map_err(json_error)?;
        plan.validate()?;
        Ok(plan)
    }

    pub async fn execute_local(&self, options: PythonConfigOptions) -> Result<Vec<RowData>> {
        run_local(options, |pool| async move { self.execute(&pool).await }).await
    }

    pub async fn execute(&self, pool: &PythonWorkerPool) -> Result<Vec<RowData>> {
        Ok(self
            .execute_partitioned(pool)
            .await?
            .into_iter()
            .flatten()
            .collect())
    }

    pub async fn execute_partitioned(&self, pool: &PythonWorkerPool) -> Result<Vec<Vec<RowData>>> {
        self.validate()?;
        let p = self.parallelism;
        let max = Assignment::compute_default_max_parallelism(p)?;
        let mut partitions = vec![Vec::new(); p as usize];
        // Collection sources start on subtask zero. key_by redistributes the
        // original rows, retaining the selector results for keyed process.
        partitions[0] = self.source.clone();
        let mut keys = vec![Vec::new(); p as usize];
        let mut key_type = None;
        for op in &self.operators {
            if let DataStreamOperator::KeyBy(selector) = op {
                let rows: Vec<_> = partitions.into_iter().flatten().collect();
                let values = scalar_values(pool, &method(selector, "get_key"), &rows).await?;
                partitions = vec![Vec::new(); p as usize];
                for (row, key) in rows.into_iter().zip(values) {
                    let group = Assignment::compute_key_group_for_key_hash(key_hash(&key)?, max)?;
                    let index =
                        Assignment::compute_operator_index_for_key_group(max, p, group)? as usize;
                    partitions[index].push(row);
                    keys[index].push(key);
                }
                key_type = Some(selector.output_type.clone());
                continue;
            }
            for (rows, keys) in partitions.iter_mut().zip(&mut keys) {
                if rows.is_empty() {
                    continue;
                }
                *rows = match op {
                    DataStreamOperator::Map(f) => {
                        Runner::execute_udf_pooled(pool, &method(f, "map"), rows).await?
                    }
                    DataStreamOperator::FlatMap(f) => {
                        Runner::execute_udtf_pooled(pool, &method(f, "flat_map"), rows).await?
                    }
                    DataStreamOperator::Filter(f) => {
                        let flags = scalar_values(pool, &method(f, "filter"), rows).await?;
                        std::mem::take(rows)
                            .into_iter()
                            .zip(flags)
                            .filter_map(|(row, flag)| (flag == F::Boolean(true)).then_some(row))
                            .collect()
                    }
                    DataStreamOperator::Process(f) => {
                        let mut process = f.clone();
                        process.extra_args.insert(
                            "flink.datastream.keyed".into(),
                            key_type.is_some().to_string(),
                        );
                        if let Some(ty) = &key_type {
                            process.input_types.push(ty.clone());
                            for (row, key) in rows.iter_mut().zip(keys.drain(..)) {
                                row.fields.push(key);
                            }
                        }
                        pool.execute(&process, Kind::ProcessFunction, rows).await?
                    }
                    DataStreamOperator::KeyBy(_) => {
                        unreachable!("handled before per-partition calls")
                    }
                };
            }
            key_type = None;
        }
        Ok(partitions)
    }
}
