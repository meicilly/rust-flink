//! Catalog resolution and translation from SQL to relational operations.

use crate::{
    ast::*,
    invalid, parse_sql,
    types::{infer, Context},
    ExecNode, Optimizer, RelNode,
};
use flink_table_common::{Catalog, CatalogTable, LogicalType, ObjectIdentifier, Schema};
use rh_common_error::Result;

mod join;
mod join_rules;

/// Resolves names against one catalog. Unqualified tables use its default database.
pub struct Planner<'a> {
    catalog: &'a dyn Catalog,
}

impl<'a> Planner<'a> {
    pub fn new(catalog: &'a dyn Catalog) -> Self {
        Self { catalog }
    }

    /// Parse, resolve, run the default optimization rules and lower to stream operators.
    pub async fn plan_exec(&self, sql: &str) -> Result<ExecNode> {
        Ok(Optimizer::default()
            .optimize(self.plan_sql(sql).await?)
            .into())
    }

    /// Return the logical plan before optimization, without modifying the catalog.
    pub async fn plan_sql(&self, sql: &str) -> Result<RelNode> {
        self.plan(&parse_sql(sql)?).await
    }

    pub async fn plan(&self, statement: &Statement) -> Result<RelNode> {
        match statement {
            Statement::CreateTable {
                name,
                schema,
                options,
            } => Ok(RelNode::LogicalCreateTable {
                table: self.resolve_name(name)?,
                definition: CatalogTable::new(schema.clone(), options.clone()),
            }),
            Statement::Select(query) => self.select(query, None, None).await,
            Statement::JoinSelect(query) => self.select(&query.select, Some(query), None).await,
            Statement::Insert {
                target_table,
                source,
            } => {
                let (target_table, target) = self.lookup(target_table).await?;
                let target = target.schema;
                let input = match source {
                    InsertSource::Select(query) => self.select(query, None, Some(&target)).await?,
                    InsertSource::JoinSelect(query) => {
                        self.select(&query.select, Some(query), Some(&target))
                            .await?
                    }
                    InsertSource::Values(rows) => {
                        let empty = Schema::new(Vec::new());
                        for row in rows {
                            check_arity(row.len(), &target)?;
                            for (expr, col) in row.iter().zip(&target.columns) {
                                infer(expr, &empty, Context::Scalar)?.check_target(col)?;
                            }
                        }
                        RelNode::LogicalValues {
                            rows: rows.clone(),
                            output_schema: target,
                        }
                    }
                };
                Ok(RelNode::LogicalSink {
                    target_table,
                    input: Box::new(input),
                })
            }
        }
    }

    fn resolve_name(&self, name: &ObjectName) -> Result<ObjectIdentifier> {
        let database = match name.qualifiers.as_slice() {
            [] => self.catalog.default_database(),
            [db] => db,
            [catalog, db] if catalog == self.catalog.name() => db,
            _ => {
                return Err(invalid(format!(
                    "cannot resolve table {name} in catalog {}",
                    self.catalog.name()
                )))
            }
        };
        Ok(ObjectIdentifier::new(
            self.catalog.name(),
            database,
            &name.name,
        ))
    }

    async fn lookup(&self, name: &ObjectName) -> Result<(ObjectIdentifier, CatalogTable)> {
        let id = self.resolve_name(name)?;
        let table = self
            .catalog
            .get_table(&id.database, &id.object)
            .await?
            .ok_or_else(|| invalid(format!("unknown table {name}")))?;
        Ok((id, table))
    }

    async fn select(
        &self,
        query: &Select,
        joins: Option<&JoinSelect>,
        target: Option<&Schema>,
    ) -> Result<RelNode> {
        let (mut input, query) = self.resolve_from(query, joins).await?;
        let schema = input.output_schema();
        if let Some(predicate) = query.selection {
            let ty = infer(&predicate, &schema, Context::Scalar)?;
            if ty.ty.is_some_and(|t| t != LogicalType::Boolean) {
                return Err(invalid("WHERE requires a boolean expression"));
            }
            input = RelNode::LogicalFilter {
                input: Box::new(input),
                predicate,
            };
        }

        let (expressions, output_schema) = resolve_items(&query.items, &schema, target)?;
        let grouping = Grouping::resolve(&query.group_by, &expressions, &schema)?;
        grouping.plan(input, expressions, output_schema, &schema)
    }
}

fn resolve_items(
    items: &[SelectItem],
    schema: &Schema,
    target: Option<&Schema>,
) -> Result<(Vec<Expr>, Schema)> {
    let mut expressions = Vec::new();
    let mut columns = Vec::new();
    for item in items {
        if item.expr == Expr::Wildcard {
            for column in &schema.columns {
                let expr = Expr::column(&column.name);
                if let Some(dest) = target.and_then(|s| s.columns.get(columns.len())) {
                    infer(&expr, schema, Context::Scalar)?.check_target(dest)?;
                }
                expressions.push(expr);
                columns.push(column.clone());
            }
            continue;
        }
        let expr = item.expr.clone();
        let mut ty = infer(&expr, schema, Context::Projection)?;
        if let Some(dest) = target.and_then(|s| s.columns.get(columns.len())) {
            ty.check_target(dest)?;
            ty.ty.get_or_insert_with(|| dest.data_type.clone());
        }
        let name = item.alias.clone().unwrap_or_else(|| expr.to_string());
        columns.push(ty.column(name));
        expressions.push(expr);
    }
    if let Some(dest) = target {
        check_arity(columns.len(), dest)?;
    }
    Ok((expressions, Schema::new(columns)))
}

struct Grouping {
    group_keys: Vec<Expr>,
    aggregates: Vec<Expr>,
    window: Option<Expr>,
    selects_window: bool,
}

impl Grouping {
    fn resolve(group_by: &[Expr], expressions: &[Expr], schema: &Schema) -> Result<Self> {
        let mut group_keys = Vec::new();
        let mut window = None;
        for key in group_by.iter().cloned() {
            if matches!(key, Expr::Tumble { .. }) {
                infer(&key, schema, Context::Projection)?;
                if window.replace(key).is_some() {
                    return Err(invalid("only one TUMBLE grouping key is supported"));
                }
            } else {
                infer(&key, schema, Context::Scalar)?;
                if !group_keys.contains(&key) {
                    group_keys.push(key);
                }
            }
        }

        let mut aggregates = Vec::new();
        let mut selects_window = false;
        for expr in expressions {
            expr.visit(&mut |sub| match sub {
                Expr::Aggregate { .. } if !aggregates.contains(sub) => aggregates.push(sub.clone()),
                Expr::Tumble { .. } => selects_window = true,
                _ => {}
            });
        }
        if selects_window && window.is_none() {
            return Err(invalid("TUMBLE must appear in GROUP BY"));
        }
        Ok(Self {
            group_keys,
            aggregates,
            window,
            selects_window,
        })
    }

    fn plan(
        self,
        input: RelNode,
        mut expressions: Vec<Expr>,
        output_schema: Schema,
        schema: &Schema,
    ) -> Result<RelNode> {
        let Self {
            group_keys,
            aggregates,
            window,
            selects_window,
        } = self;
        if group_keys.is_empty() && aggregates.is_empty() && window.is_none() {
            return Ok(RelNode::LogicalProject {
                input: Box::new(input),
                expressions,
                output_schema,
            });
        }

        // A grouped row has one field per key and distinct aggregate call, plus
        // the window timestamp when requested. Reorder or compute over these
        // fields in a separate project only when the SELECT list requires it.
        let mut fields: Vec<_> = group_keys.iter().chain(&aggregates).collect();
        if selects_window {
            fields.extend(window.as_ref());
        }
        let direct = fields.iter().copied().eq(&expressions);
        let grouped_schema = if direct {
            output_schema.clone()
        } else {
            for expr in &mut expressions {
                rewrite_grouped(expr, &fields)?;
            }
            let columns = fields
                .iter()
                .enumerate()
                .map(|(i, field)| {
                    Ok(infer(field, schema, Context::Projection)?.column(format!("$f{i}")))
                })
                .collect::<Result<_>>()?;
            Schema::new(columns)
        };
        let input = Box::new(input);
        let aggregate = if let Some(Expr::Tumble {
            time_col,
            window_size_ms,
        }) = window
        {
            RelNode::LogicalWindowAggregate {
                input,
                time_col: time_col.name,
                window_size_ms,
                group_keys,
                aggregates,
                output_schema: grouped_schema,
            }
        } else {
            RelNode::LogicalAggregate {
                input,
                group_keys,
                aggregates,
                output_schema: grouped_schema,
            }
        };
        if direct {
            Ok(aggregate)
        } else {
            Ok(RelNode::LogicalProject {
                input: Box::new(aggregate),
                expressions,
                output_schema,
            })
        }
    }
}

fn check_arity(actual: usize, target: &Schema) -> Result<()> {
    let expected = target.columns.len();
    if actual != expected {
        return Err(invalid(format!(
            "INSERT expects {expected} columns, got {actual}"
        )));
    }
    Ok(())
}

fn rewrite_grouped(expr: &mut Expr, fields: &[&Expr]) -> Result<()> {
    if let Some(i) = fields.iter().position(|field| *field == expr) {
        *expr = Expr::column(format!("$f{i}"));
        return Ok(());
    }
    match expr {
        Expr::Binary { left, right, .. } => {
            rewrite_grouped(left, fields)?;
            rewrite_grouped(right, fields)
        }
        Expr::Unary { expr, .. } => rewrite_grouped(expr, fields),
        Expr::Literal(_) => Ok(()),
        _ => Err(invalid(format!(
            "{expr} must appear in GROUP BY or be aggregated"
        ))),
    }
}
