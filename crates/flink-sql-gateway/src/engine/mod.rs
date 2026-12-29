//! Translate the planner's unary stream operators to the local table runtime.
//! No DDL or DML is published until the operation wins its commit lock.
mod aggregate;
mod expression;

use crate::{operation::Cursor, ResultKind};
use expression::{lower, project};
use flink_table_api::{Table, TableEnvironment};
use flink_table_common::{
    CatalogTable, Column, FieldValue, LogicalType, ObjectIdentifier, RowData, Schema,
};
use flink_table_planner::{ExecNode, Planner};
use flink_table_runtime::{BinaryOp, CalcOperator, Expr};
use rh_common_error::{ErrorCode, Result, RhError};
use tokio::task::consume_budget;

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

fn path(table: &ObjectIdentifier) -> String {
    format!("{}.{}.{}", table.catalog, table.database, table.object)
}

async fn schema_of(env: &TableEnvironment, name: &str) -> Result<Schema> {
    let id = env.resolve_path(name)?;
    env.catalog(&id.catalog)?
        .get_table(&id.database, &id.object)
        .await?
        .map(|table| table.schema)
        .ok_or_else(|| invalid(format!("Unknown table {name}")))
}

pub(crate) async fn insert_rows(
    env: &TableEnvironment,
    name: &str,
    rows: Vec<RowData>,
) -> Result<usize> {
    let size = rows.len();
    let table = env.from_values(schema_of(env, name).await?, rows)?;
    env.execute_insert(name, table).await?;
    Ok(size)
}

pub(crate) enum Prepared {
    Create(String, CatalogTable),
    Insert(String, Table),
    Query(Cursor),
}

impl Prepared {
    pub async fn commit(self, env: &TableEnvironment) -> Result<Cursor> {
        match self {
            Self::Create(name, definition) => {
                env.create_table(&name, definition).await?;
                Ok(Cursor::new(
                    Schema::new(vec![Column::new("result", LogicalType::VarChar).not_null()]),
                    vec![RowData::insert(vec![FieldValue::VarChar("OK".into())])],
                    false,
                    ResultKind::Success,
                ))
            }
            Self::Insert(name, table) => {
                let counts = env.execute_insert(&name, table).await?;
                Ok(Cursor::new(
                    counts.schema().clone(),
                    counts.collect(),
                    false,
                    ResultKind::SuccessWithContent,
                ))
            }
            Self::Query(result) => Ok(result),
        }
    }
}

pub(crate) async fn prepare(
    env: &TableEnvironment,
    sql: &str,
    changelog: bool,
) -> Result<Prepared> {
    let catalog = env.catalog(&env.current_catalog())?;
    let plan = Planner::new(catalog.as_ref()).plan_exec(sql).await?;
    match plan {
        ExecNode::CreateTable { table, definition } => {
            Ok(Prepared::Create(path(&table), definition))
        }
        ExecNode::StreamExecSink {
            target_table,
            input,
        } => {
            let name = path(&target_table);
            let schema = schema_of(env, &name).await?;
            let batch = evaluate(env, &input, false).await?;
            // Planner accepts compatible numeric types. The Table API requires
            // exact target types, including for literals in VALUES.
            let casts = schema
                .columns
                .iter()
                .enumerate()
                .map(|(i, column)| Expr::Column(i).cast(column.data_type.clone()))
                .collect();
            let batch = calculate(&batch.rows, None, casts, schema).await?;
            Ok(Prepared::Insert(
                name,
                env.from_values(batch.schema, batch.rows)?,
            ))
        }
        _ => {
            let batch = evaluate(env, &plan, changelog).await?;
            Ok(Prepared::Query(Cursor::new(
                batch.schema,
                batch.rows,
                true,
                ResultKind::SuccessWithContent,
            )))
        }
    }
}

struct Batch {
    schema: Schema,
    rows: Vec<RowData>,
}

async fn calculate(
    input: &[RowData],
    predicate: Option<Expr>,
    projection: Vec<Expr>,
    schema: Schema,
) -> Result<Batch> {
    let calc = CalcOperator::new(predicate, projection);
    let mut rows = Vec::new();
    for row in input {
        consume_budget().await;
        if let Some(mut row) = calc.process(row)? {
            // A pruned COUNT(*) scan needs one zero-arity row per input. The
            // runtime's empty projection normally means "pass through".
            if schema.columns.is_empty() {
                row.fields.clear();
            }
            rows.push(row);
        }
    }
    Ok(Batch { schema, rows })
}

async fn evaluate(env: &TableEnvironment, mut node: &ExecNode, changelog: bool) -> Result<Batch> {
    use ExecNode::*;
    // Walk down to the source and execute each physical operator once on the
    // way back up. No recursive futures or secondary SQL parser are needed.
    let mut operators = Vec::new();
    let mut batch = loop {
        match node {
            StreamExecTableSourceScan {
                table,
                schema,
                projected_columns,
                pushed_filters,
            } => {
                let source = env.from_table(&path(table)).await?.execute();
                let predicate = pushed_filters
                    .iter()
                    .map(|filter| lower(filter, schema))
                    .collect::<Result<Vec<_>>>()?
                    .into_iter()
                    .reduce(|a, b| a.binary(BinaryOp::And, b));
                let projection = projected_columns
                    .iter()
                    .copied()
                    .map(Expr::Column)
                    .collect();
                let output = Schema::new(
                    projected_columns
                        .iter()
                        .map(|&i| schema.columns[i].clone())
                        .collect(),
                );
                break calculate(source.rows(), predicate, projection, output).await?;
            }
            StreamExecValues {
                rows,
                output_schema,
            } => {
                let empty = Schema::new(vec![]);
                let input = RowData::insert(vec![]);
                let mut values = Vec::with_capacity(rows.len());
                for row in rows {
                    consume_budget().await;
                    let fields = row
                        .iter()
                        .map(|expr| lower(expr, &empty)?.eval(&input))
                        .collect::<Result<_>>()?;
                    values.push(RowData::insert(fields));
                }
                break Batch {
                    schema: output_schema.clone(),
                    rows: values,
                };
            }
            StreamExecCalc { input, .. }
            | StreamExecGroupAggregate { input, .. }
            | StreamExecWindowAggregate { input, .. } => {
                operators.push(node);
                node = input;
            }
            _ => return Err(invalid("Unexpected sink or DDL inside a query")),
        }
    };
    for operator in operators.into_iter().rev() {
        batch = match operator {
            StreamExecCalc {
                predicate,
                expressions,
                output_schema,
                ..
            } => {
                let filter = predicate
                    .as_ref()
                    .map(|expr| lower(expr, &batch.schema))
                    .transpose()?;
                let projection = project(expressions, &batch.schema)?;
                calculate(&batch.rows, filter, projection, output_schema.clone()).await?
            }
            StreamExecGroupAggregate {
                group_keys,
                aggregates,
                output_schema,
                ..
            } => {
                aggregate::execute(
                    batch,
                    group_keys,
                    aggregates,
                    output_schema,
                    None,
                    changelog,
                )
                .await?
            }
            StreamExecWindowAggregate {
                time_col,
                window_size_ms,
                group_keys,
                aggregates,
                output_schema,
                ..
            } => {
                aggregate::execute(
                    batch,
                    group_keys,
                    aggregates,
                    output_schema,
                    Some((time_col, *window_size_ms)),
                    false,
                )
                .await?
            }
            _ => unreachable!("only unary query operators were stacked"),
        };
    }
    Ok(batch)
}
