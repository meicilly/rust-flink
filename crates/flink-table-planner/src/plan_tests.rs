use super::*;
use async_trait::async_trait;
use flink_table_common::{
    Catalog, CatalogTable, Column, FieldValue, LogicalType as L, ObjectIdentifier, Schema,
};
use rh_common_error::Result;

struct TestCatalog;

#[async_trait]
impl Catalog for TestCatalog {
    fn name(&self) -> &str {
        "local"
    }
    fn default_database(&self) -> &str {
        "db"
    }
    async fn get_table(&self, database: &str, table: &str) -> Result<Option<CatalogTable>> {
        let columns = match (database, table) {
            ("db", "events") => vec![
                Column::new("id", L::Int).not_null(),
                Column::new("amount", L::BigInt),
                Column::new("kind", L::VarChar),
                Column::new("active", L::Boolean),
                Column::new("ts", L::Timestamp { precision: 3 }),
                Column::new("unused", L::Double),
            ],
            ("db", "totals") => vec![
                Column::new("id", L::Int).not_null(),
                Column::new("total", L::BigInt),
            ],
            _ => return Ok(None),
        };
        Ok(Some(CatalogTable::new(
            Schema::new(columns),
            Default::default(),
        )))
    }
    async fn create_database(&self, _: &str, _: bool) -> Result<()> {
        unreachable!()
    }
    async fn list_databases(&self) -> Result<Vec<String>> {
        unreachable!()
    }
    async fn create_table(&self, _: &str, _: &str, _: CatalogTable, _: bool) -> Result<()> {
        unreachable!()
    }
    async fn drop_table(&self, _: &str, _: &str, _: bool) -> Result<()> {
        unreachable!()
    }
    async fn list_tables(&self, _: &str) -> Result<Vec<String>> {
        unreachable!()
    }
}

async fn plan(sql: &str) -> RelNode {
    Planner::new(&TestCatalog).plan_sql(sql).await.unwrap()
}

fn scan(node: &RelNode) -> (&[usize], &[Expr]) {
    match node {
        RelNode::LogicalTableScan {
            projected_columns,
            pushed_filters,
            ..
        } => (projected_columns, pushed_filters),
        RelNode::LogicalFilter { input, .. }
        | RelNode::LogicalProject { input, .. }
        | RelNode::LogicalAggregate { input, .. }
        | RelNode::LogicalWindowAggregate { input, .. }
        | RelNode::LogicalSink { input, .. } => scan(input),
        other => panic!("expected scan in {other:?}"),
    }
}

fn filter(input: RelNode, predicate: Expr) -> RelNode {
    RelNode::LogicalFilter {
        input: Box::new(input),
        predicate,
    }
}

fn positive(col: &str) -> Expr {
    Expr::column(col).binary(BinaryOp::Gt, Expr::Literal(FieldValue::Int(0)))
}

#[tokio::test]
async fn ddl_preserves_options_and_resolves_the_database_without_side_effects() {
    let ddl = plan("CREATE TABLE other.t (id INT NOT NULL) WITH ('connector'='print')").await;
    let ExecNode::CreateTable { table, definition } = ddl.to_exec() else {
        panic!()
    };
    assert_eq!(table, ObjectIdentifier::new("local", "other", "t"));
    assert_eq!(definition.options["connector"], "print");
    assert!(!definition.schema.columns[0].nullable);
}

#[tokio::test]
async fn qualified_refs_aliases_and_star_resolve_to_typed_columns() {
    let tree = plan(
        "SELECT events.id AS k, amount + 2 AS adjusted, NOT active AS off FROM local.db.events",
    )
    .await;
    assert_eq!(
        tree.output_schema().columns,
        [
            Column::new("k", L::Int).not_null(),
            Column::new("adjusted", L::BigInt),
            Column::new("off", L::Boolean),
        ]
    );
    let all = Optimizer::new().optimize(plan("SELECT * FROM db.events").await);
    assert_eq!(scan(&all).0, [0, 1, 2, 3, 4, 5]);
}

#[tokio::test]
async fn resolves_and_validates_all_column_contexts() {
    for sql in [
        "SELECT * FROM missing",
        "SELECT * FROM another.db.events",
        "SELECT other.id FROM events",
        "SELECT missing FROM events",
        "SELECT SUM(missing) FROM events",
        "SELECT id FROM events WHERE missing = 1",
        "SELECT COUNT(*) FROM events GROUP BY missing",
        "SELECT id FROM events WHERE id + 1",
        "SELECT COUNT(*) FROM events WHERE SUM(amount) > 0",
        "SELECT SUM(kind) FROM events",
        "SELECT SUM(MAX(id)) FROM events",
        "SELECT kind, SUM(amount) FROM events GROUP BY id",
        "SELECT COUNT(*) FROM events GROUP BY SUM(amount)",
        "SELECT COUNT(*) FROM events GROUP BY TUMBLE(id, INTERVAL '1' SECOND)",
        "SELECT TUMBLE(ts, INTERVAL '1' DAY) FROM events",
        "SELECT TUMBLE(ts, INTERVAL '1' DAY) FROM events GROUP BY TUMBLE(ts, INTERVAL '1' HOUR)",
        "INSERT INTO missing SELECT * FROM events",
        "INSERT INTO totals SELECT id FROM events",
        "INSERT INTO totals SELECT id, kind FROM events",
        "INSERT INTO totals VALUES (1, 2), (3)",
        "INSERT INTO totals VALUES (NULL, 2)",
        "INSERT INTO totals VALUES (id, 2)",
    ] {
        let err = Planner::new(&TestCatalog)
            .plan_sql(sql)
            .await
            .expect_err(sql);
        assert_eq!(err.code(), ErrorCode::Config, "{sql}");
    }
}

#[tokio::test]
async fn filter_and_projection_lower_to_one_calc_before_optimization() {
    let tree = plan("SELECT id AS k, amount + 1 AS n FROM events WHERE active").await;
    let exec = tree.to_exec();
    let ExecNode::StreamExecCalc {
        input,
        predicate,
        expressions,
        output_schema,
    } = &exec
    else {
        panic!()
    };
    assert!(matches!(
        **input,
        ExecNode::StreamExecTableSourceScan { .. }
    ));
    assert_eq!(*predicate, Some(Expr::column("active")));
    assert_eq!(expressions.len(), 2);
    assert_eq!(*output_schema, tree.output_schema());
    assert_eq!(exec.explain(),
        "StreamExecCalc(where=[active], select=[id AS k, (amount + 1) AS n])\n\
         +- StreamExecTableSourceScan(table=[local.db.events], fields=[id, amount, kind, active, ts, unused], pushedFilters=[])");
}

#[tokio::test]
async fn pushdown_retains_columns_used_only_by_filters_and_explains_the_scan() {
    let tree = plan("SELECT id AS k FROM events WHERE amount > 0 AND active").await;
    let pruned = PruneColumnsRule.apply(tree.clone());
    assert_eq!(scan(&pruned).0, [0, 1, 3]);
    assert!(pruned.explain().contains("LogicalFilter"));
    let optimized = Optimizer::default().optimize(tree);
    assert_eq!(optimized.explain(),
        "LogicalProject(select=[id AS k])\n\
         +- LogicalTableScan(table=[local.db.events], fields=[id, amount, active], pushedFilters=[((amount > 0) AND active)])");
    assert_eq!(scan(&optimized).1.len(), 1);
    assert_eq!(Optimizer::new().optimize(optimized.clone()), optimized);
    let ExecNode::StreamExecCalc {
        input,
        predicate: None,
        ..
    } = optimized.to_exec()
    else {
        panic!()
    };
    let ExecNode::StreamExecTableSourceScan {
        projected_columns,
        pushed_filters,
        ..
    } = *input
    else {
        panic!()
    };
    assert_eq!(projected_columns, [0, 1, 3]);
    assert_eq!(pushed_filters, scan(&optimized).1);
}

#[tokio::test]
async fn remaps_aliases_combines_existing_scan_filters_and_keeps_unsafe_conjuncts() {
    let inner = Optimizer::new()
        .optimize(plan("SELECT id AS k, amount + 1 AS adjusted FROM events WHERE active").await);
    let predicate = positive("k").binary(BinaryOp::And, positive("adjusted"));
    let tree = Optimizer::new().optimize(filter(inner, predicate));
    let RelNode::LogicalFilter { predicate, .. } = &tree else {
        panic!()
    };
    assert_eq!(*predicate, positive("adjusted"));
    assert_eq!(scan(&tree).0, [0, 1, 3]);
    assert_eq!(
        scan(&tree).1,
        [Expr::column("active").binary(BinaryOp::And, positive("id"))]
    );
}

#[tokio::test]
async fn keeps_disjunctions_intact_and_respects_aggregate_boundaries() {
    let expr = positive("k").binary(BinaryOp::Or, positive("adjusted"));
    let projected = plan("SELECT id AS k, amount + 1 AS adjusted FROM events").await;
    let aggregated = plan("SELECT id AS k, SUM(amount) AS adjusted FROM events GROUP BY id").await;
    for node in [projected, aggregated] {
        let filtered = filter(node, expr.clone());
        assert_eq!(
            PushFilterIntoTableScanRule.apply(filtered.clone()),
            filtered
        );
    }
}

#[tokio::test]
async fn top_down_pruning_skips_unused_projection_inputs() {
    let inner = plan("SELECT amount AS a, id AS k, kind FROM events").await;
    let outer = RelNode::LogicalProject {
        input: Box::new(filter(inner, positive("k"))),
        expressions: vec![Expr::column("a")],
        output_schema: Schema::new(vec![Column::new("a", L::BigInt)]),
    };
    let result = Optimizer::new().optimize(outer);
    assert_eq!(scan(&result), (&[0, 1][..], &[positive("id")][..]));
    assert!(!result.explain().contains("kind"));
}

#[tokio::test]
async fn count_star_does_not_require_a_value_column() {
    let tree = Optimizer::new().optimize(plan("SELECT COUNT(*) AS n FROM events").await);
    assert!(scan(&tree).0.is_empty());
    assert_eq!(
        tree.output_schema().columns,
        [Column::new("n", L::BigInt).not_null()]
    );
    assert!(matches!(
        tree.to_exec(),
        ExecNode::StreamExecGroupAggregate { .. }
    ));
}

#[tokio::test]
async fn grouping_preserves_computed_outputs_and_deduplicates_calls() {
    let tree = Optimizer::new().optimize(
        plan(
            "SELECT SUM(amount) + 1 AS increased, SUM(amount) AS total, id + 1 AS k
         FROM events GROUP BY id + 1",
        )
        .await,
    );
    let RelNode::LogicalProject {
        expressions, input, ..
    } = &tree
    else {
        panic!()
    };
    assert_eq!(expressions[0].to_string(), "($f1 + 1)");
    assert_eq!(expressions[1], Expr::column("$f1"));
    assert_eq!(expressions[2], Expr::column("$f0"));
    let RelNode::LogicalAggregate { aggregates, .. } = &**input else {
        panic!()
    };
    assert_eq!(aggregates.len(), 1);
    assert_eq!(scan(&tree).0, [0, 1]);
}

#[tokio::test]
async fn insert_select_window_lowers_with_time_key_and_pushed_filter() {
    let tree = Optimizer::default().optimize(
        plan(
            "INSERT INTO totals SELECT id, SUM(amount) AS total FROM events
        WHERE active GROUP BY id, TUMBLE(ts, INTERVAL '10' SECOND)",
        )
        .await,
    );
    assert_eq!(scan(&tree).0, [0, 1, 3, 4]);
    assert_eq!(scan(&tree).1, [Expr::column("active")]);
    assert!(tree
        .explain()
        .contains("LogicalWindowAggregate(window=[TUMBLE(ts, 10000 ms)]"));
    let exec = tree.to_exec();
    assert!(exec.explain().contains("\n   +- StreamExecTableSourceScan"));
    let ExecNode::StreamExecSink {
        target_table,
        input,
    } = exec
    else {
        panic!()
    };
    assert_eq!(target_table.object, "totals");
    let ExecNode::StreamExecWindowAggregate {
        time_col,
        window_size_ms,
        group_keys,
        aggregates,
        ..
    } = *input
    else {
        panic!()
    };
    assert_eq!(time_col, "ts");
    assert_eq!(window_size_ms, 10_000);
    assert_eq!(group_keys, [Expr::column("id")]);
    assert_eq!(aggregates[0].to_string(), "SUM(amount)");
}

#[tokio::test]
async fn selected_tumble_is_projected_in_select_order() {
    let tree = Optimizer::new().optimize(
        plan(
            "SELECT TUMBLE(ts, INTERVAL '1' MINUTE) AS w, COUNT(*) AS n
         FROM events GROUP BY TUMBLE(ts, INTERVAL '60' SECONDS)",
        )
        .await,
    );
    assert_eq!(
        tree.output_schema().columns[0],
        Column::new("w", L::Timestamp { precision: 3 })
    );
    assert_eq!(scan(&tree).0, [4]);
    assert!(tree
        .to_exec()
        .explain()
        .contains("StreamExecWindowAggregate"));
}

#[tokio::test]
async fn values_are_preserved_through_sink_lowering() {
    let tree = plan("INSERT INTO totals VALUES (1, NULL), (2, -3)").await;
    let ExecNode::StreamExecSink { input, .. } = Optimizer::new().optimize(tree).into() else {
        panic!()
    };
    let ExecNode::StreamExecValues {
        rows,
        output_schema,
    } = *input
    else {
        panic!()
    };
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1][1].to_string(), "-3");
    assert_eq!(output_schema.columns[1].data_type, L::BigInt);
}

#[tokio::test]
async fn physical_planning_applies_the_default_rules() -> Result<()> {
    let exec = Planner::new(&TestCatalog)
        .plan_exec("INSERT INTO totals SELECT id, SUM(amount) FROM events WHERE active GROUP BY id")
        .await?;
    let ExecNode::StreamExecSink { input, .. } = exec else {
        panic!()
    };
    let ExecNode::StreamExecGroupAggregate { input, .. } = *input else {
        panic!()
    };
    let ExecNode::StreamExecTableSourceScan {
        projected_columns,
        pushed_filters,
        ..
    } = *input
    else {
        panic!()
    };
    assert_eq!(projected_columns, [0, 1, 3]);
    assert_eq!(pushed_filters, [Expr::column("active")]);
    Ok(())
}

#[tokio::test]
async fn discarding_an_aggregate_preserves_time_and_unselected_group_keys() {
    let inner = plan(
        "SELECT id, MAX(unused) AS largest, COUNT(*) AS n FROM events
         GROUP BY id, TUMBLE(ts, INTERVAL '2' MINUTES)",
    )
    .await;
    let outer = RelNode::LogicalProject {
        input: Box::new(inner),
        expressions: vec![Expr::column("n")],
        output_schema: Schema::new(vec![Column::new("n", L::BigInt).not_null()]),
    };
    let result = Optimizer::default().optimize(outer);
    assert_eq!(scan(&result).0, [0, 4]);
    assert!(!result.explain().contains("MAX"));
    assert_eq!(Optimizer::default().optimize(result.clone()), result);
}
