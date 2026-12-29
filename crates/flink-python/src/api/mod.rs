//! Serializable local bindings for pyflink.datastream and pyflink.table.
//! Plans contain executable Python descriptors. Execute only trusted plans.

pub mod datastream;
pub mod table;

pub use datastream::*;
pub use table::{
    PythonFunctionKind as PythonTableFunctionKind, PythonGroupedTable, PythonTable,
    PythonTableColumn, PythonTableEnvironment, PythonTableSchema, TableBindingPlan, TableOperation,
};

use crate::{invalid, PythonConfigOptions, PythonWorkerPool, PythonWorkerPoolConfig};
use flink_table_common::RowData;
use rh_common_error::Result;
use std::future::Future;

async fn run_local<F: Future<Output = Result<Vec<RowData>>>>(
    options: PythonConfigOptions,
    execute: impl FnOnce(PythonWorkerPool) -> F,
) -> Result<Vec<RowData>> {
    let pool = PythonWorkerPool::new(options, PythonWorkerPoolConfig::default()).await?;
    let result = execute(pool.clone()).await;
    let shutdown = pool.shutdown().await;
    result.and_then(|rows| shutdown.map(|()| rows))
}

fn json_error(error: serde_json::Error) -> rh_common_error::RhError {
    invalid(format!("invalid Python binding plan: {error}"))
}
