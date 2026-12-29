use crate::{
    ExecNode, Expr, IntervalBounds, JoinSpec, JoinStrategy, LookupCache, LookupJoinSpec,
    LookupRetry, RelNode, StreamPhysicalJoin, TemporalJoinSpec,
};
use flink_table_common::{ChangelogMode, ObjectIdentifier, Schema};
use std::fmt::Display;

fn list(items: impl IntoIterator<Item = impl Display>) -> String {
    items
        .into_iter()
        .map(|x| x.to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

fn name(id: &ObjectIdentifier) -> String {
    format!("{}.{}.{}", id.catalog, id.database, id.object)
}

fn fields(schema: &Schema) -> String {
    list(schema.columns.iter().map(|c| &c.name))
}

fn scan(
    table: &ObjectIdentifier,
    schema: &Schema,
    projected: &[usize],
    filters: &[Expr],
) -> String {
    let columns = list(projected.iter().map(|&i| &schema.columns[i].name));
    format!(
        "table=[{}], fields=[{columns}], pushedFilters=[{}]",
        name(table),
        list(filters)
    )
}

fn project(expressions: &[Expr], schema: &Schema) -> String {
    let items = expressions.iter().zip(&schema.columns).map(|(expr, col)| {
        let text = expr.to_string();
        if text == col.name {
            text
        } else {
            format!("{text} AS {}", col.name)
        }
    });
    format!("select=[{}]", list(items))
}

fn group(keys: &[Expr], aggregates: &[Expr], schema: &Schema) -> String {
    format!(
        "groupBy=[{}], aggregates=[{}], fields=[{}]",
        list(keys),
        list(aggregates),
        fields(schema)
    )
}

fn changelog(mode: &ChangelogMode) -> String {
    list(mode.kinds().iter().map(|kind| kind.short_string()))
}

fn join(spec: &JoinSpec) -> String {
    let keys = list(
        spec.equi_keys
            .iter()
            .map(|key| format!("{} = {}", key.left, key.right)),
    );
    let changes = &spec.changelog;
    format!(
        "joinType=[{}], equiKeys=[{keys}], nonEquiCondition=[{}], leftChangelog=[{}], rightChangelog=[{}], outputChangelog=[{}]",
        spec.join_type, list(&spec.non_equi_condition), changelog(&changes.left),
        changelog(&changes.right), changelog(&changes.output)
    )
}

fn interval(bounds: &IntervalBounds) -> String {
    format!(", timeAttribute=[{:?}], leftTime=[{}], rightTime=[{}], lowerBound=[{} ms], upperBound=[{} ms]",
        bounds.time_attribute, bounds.left_time, bounds.right_time, bounds.lower_bound_ms, bounds.upper_bound_ms)
}

fn temporal(spec: &TemporalJoinSpec) -> String {
    format!(
        ", snapshot=[FOR SYSTEM_TIME AS OF {}], rightTime=[{}], rightPrimaryKey=[{}]",
        spec.left_time,
        spec.right_time,
        list(&spec.right_primary_key)
    )
}

fn lookup(spec: &LookupJoinSpec, keys: &JoinSpec) -> String {
    let cache = match spec.config.cache {
        LookupCache::None => "NONE".to_owned(),
        LookupCache::Partial { max_rows, ttl_ms } => {
            format!("PARTIAL, maxRows={max_rows}, ttl={ttl_ms} ms")
        }
    };
    let retry = match &spec.config.retry {
        None => "NONE".to_owned(),
        Some(LookupRetry::LookupMiss { strategy: None }) => "lookup-miss".to_owned(),
        Some(LookupRetry::LookupMiss { strategy: Some(s) }) => format!(
            "lookup-miss, fixed-delay={} ms, maxAttempts={}",
            s.delay_ms, s.max_attempts
        ),
    };
    format!(", snapshot=[FOR SYSTEM_TIME AS OF {}], lookupKeys=[{}], mode=[{:?}], cache=[{cache}], retry=[{retry}]",
        spec.left_time, list(keys.equi_keys.iter().map(|key| &key.right)), spec.config.mode)
}

fn physical_join<'a>(
    name: &str,
    node: &'a StreamPhysicalJoin,
    details: &str,
) -> (String, Vec<&'a ExecNode>) {
    (
        format!("{name}({}{details})", join(&node.spec)),
        vec![&node.left, &node.right],
    )
}

fn tree<T>(node: &T, describe: fn(&T) -> (String, Vec<&T>)) -> String {
    let mut output = String::new();
    let mut stack = vec![(node, String::new(), "")];
    while let Some((node, mut indent, branch)) = stack.pop() {
        let (line, children) = describe(node);
        if !branch.is_empty() {
            output.push('\n');
            output.push_str(&indent);
            output.push_str(branch);
            indent.push_str(if branch == ":- " { ":  " } else { "   " });
        }
        output.push_str(&line);
        for (i, child) in children.into_iter().rev().enumerate() {
            stack.push((child, indent.clone(), if i == 0 { "+- " } else { ":- " }));
        }
    }
    output
}

impl RelNode {
    pub fn explain(&self) -> String {
        tree(self, |node| match node {
            Self::LogicalJoin(node) => {
                let (strategy, details) = match &node.strategy {
                    JoinStrategy::Regular => ("Regular", String::new()),
                    JoinStrategy::Interval(b) => ("Interval", interval(b)),
                    JoinStrategy::Temporal(t) => ("Temporal", temporal(t)),
                    JoinStrategy::Lookup(l) => ("Lookup", lookup(l, &node.spec)),
                };
                (
                    format!(
                        "LogicalJoin(strategy=[{strategy}], {}{details})",
                        join(&node.spec)
                    ),
                    vec![&node.left, &node.right],
                )
            }
            Self::LogicalTableScan {
                table,
                schema,
                projected_columns,
                pushed_filters,
            } => (
                format!(
                    "LogicalTableScan({})",
                    scan(table, schema, projected_columns, pushed_filters)
                ),
                vec![],
            ),
            Self::LogicalFilter { input, predicate } => {
                (format!("LogicalFilter(where=[{predicate}])"), vec![input])
            }
            Self::LogicalProject {
                input,
                expressions,
                output_schema,
            } => (
                format!("LogicalProject({})", project(expressions, output_schema)),
                vec![input],
            ),
            Self::LogicalAggregate {
                input,
                group_keys,
                aggregates,
                output_schema,
            } => (
                format!(
                    "LogicalAggregate({})",
                    group(group_keys, aggregates, output_schema)
                ),
                vec![input],
            ),
            Self::LogicalWindowAggregate {
                input,
                time_col,
                window_size_ms,
                group_keys,
                aggregates,
                output_schema,
            } => (
                format!(
                    "LogicalWindowAggregate(window=[TUMBLE({time_col}, {window_size_ms} ms)], {})",
                    group(group_keys, aggregates, output_schema)
                ),
                vec![input],
            ),
            Self::LogicalSink {
                target_table,
                input,
            } => (
                format!("LogicalSink(table=[{}])", name(target_table)),
                vec![input],
            ),
            Self::LogicalValues {
                rows,
                output_schema,
            } => (
                format!(
                    "LogicalValues(rows={}, fields=[{}])",
                    rows.len(),
                    fields(output_schema)
                ),
                vec![],
            ),
            Self::LogicalCreateTable { table, definition } => (
                format!(
                    "LogicalCreateTable(table=[{}], fields=[{}])",
                    name(table),
                    fields(&definition.schema)
                ),
                vec![],
            ),
        })
    }
}

impl ExecNode {
    pub fn explain(&self) -> String {
        tree(self, |node| {
            match node {
            Self::StreamPhysicalJoin(n) => physical_join("StreamPhysicalJoin", n, ""),
            Self::StreamPhysicalIntervalJoin(n) =>
                physical_join("StreamPhysicalIntervalJoin", &n.join, &interval(&n.bounds)),
            Self::StreamPhysicalTemporalJoin(n) =>
                physical_join("StreamPhysicalTemporalJoin", &n.join, &temporal(&n.temporal)),
            Self::StreamPhysicalLookupJoin(n) =>
                physical_join("StreamPhysicalLookupJoin", &n.join, &lookup(&n.lookup, &n.join.spec)),
            Self::StreamExecTableSourceScan { table, schema, projected_columns, pushed_filters } =>
                (format!("StreamExecTableSourceScan({})", scan(table, schema, projected_columns, pushed_filters)), vec![]),
            Self::StreamExecCalc { input, predicate, expressions, output_schema } => {
                let condition = predicate.as_ref().map(|expr| format!("where=[{expr}], ")).unwrap_or_default();
                (format!("StreamExecCalc({condition}{})", project(expressions, output_schema)), vec![input])
            }
            Self::StreamExecGroupAggregate { input, group_keys, aggregates, output_schema } =>
                (format!("StreamExecGroupAggregate({})", group(group_keys, aggregates, output_schema)), vec![input]),
            Self::StreamExecWindowAggregate { input, time_col, window_size_ms, group_keys, aggregates, output_schema } =>
                (format!("StreamExecWindowAggregate(window=[TUMBLE({time_col}, {window_size_ms} ms)], {})",
                    group(group_keys, aggregates, output_schema)), vec![input]),
            Self::StreamExecSink { target_table, input } =>
                (format!("StreamExecSink(table=[{}])", name(target_table)), vec![input]),
            Self::StreamExecValues { rows, output_schema } =>
                (format!("StreamExecValues(rows={}, fields=[{}])", rows.len(), fields(output_schema)), vec![]),
            Self::CreateTable { table, definition } =>
                (format!("CreateTable(table=[{}], fields=[{}])", name(table), fields(&definition.schema)), vec![]),
        }
        })
    }
}
