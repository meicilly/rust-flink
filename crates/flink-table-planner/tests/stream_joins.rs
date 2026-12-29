//! Public SQL -> logical plan -> optimized physical plan, using catalog metadata.

use async_trait::async_trait;
use flink_table_common::{Catalog, CatalogTable, ChangelogMode, RowKind};
use flink_table_planner::*;
use rh_common_error::{ErrorCode, Result};

struct Tables;

#[async_trait]
impl Catalog for Tables {
    fn name(&self) -> &str {
        "local"
    }
    fn default_database(&self) -> &str {
        "db"
    }

    async fn get_table(&self, _: &str, name: &str) -> Result<Option<CatalogTable>> {
        let ddl = match name {
            "orders" => {
                "(id INT NOT NULL, region STRING, amount BIGINT, ts TIMESTAMP(3),
                pt AS PROCTIME(), unused DOUBLE, WATERMARK FOR ts AS ts)"
            }
            "payments" => {
                "(order_id INT NOT NULL, region STRING, cost BIGINT, ts TIMESTAMP(3),
                pt AS PROCTIME(), unused DOUBLE, WATERMARK FOR ts AS ts - INTERVAL '2' SECOND)"
            }
            "rates" => {
                "(id INT, region STRING, price BIGINT, changed TIMESTAMP(3), unused INT,
                WATERMARK FOR changed AS changed, PRIMARY KEY (region, id) NOT ENFORCED)
                WITH ('changelog-mode'='I,UB,UA,D')"
            }
            "dim" => "(id INT, region STRING, price BIGINT, unused INT) WITH ('connector'='jdbc')",
            "plain" => "(id INT, ts TIMESTAMP(3), PRIMARY KEY (id) NOT ENFORCED)",
            "precise" => "(ts TIMESTAMP(6), WATERMARK FOR ts AS ts)",
            "proc" => "(ts TIMESTAMP(3)) WITH ('proctime-column'='ts')",
            "changes" => {
                "(id INT, ts TIMESTAMP(3), WATERMARK FOR ts AS ts)
                WITH ('changelog-mode'='upsert')"
            }
            "bad_time" => "(ts INT) WITH ('proctime-column'='ts')",
            "bad_mode" => "(id INT) WITH ('changelog-mode'='anything')",
            "totals" => "(id INT, total BIGINT)",
            _ => return Ok(None),
        };
        let Statement::CreateTable {
            schema, options, ..
        } = parse_sql(&format!("CREATE TABLE {name} {ddl}"))?
        else {
            unreachable!()
        };
        Ok(Some(CatalogTable::new(schema, options)))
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

async fn plans(sql: &str) -> (RelNode, ExecNode) {
    let planner = Planner::new(&Tables);
    let logical = planner
        .plan_sql(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let optimized = Optimizer::new().optimize(logical.clone());
    assert_eq!(
        Optimizer::new().optimize(optimized.clone()),
        optimized,
        "{sql}"
    );
    let physical = planner.plan_exec(sql).await.unwrap();
    assert_eq!(optimized.to_exec(), physical);
    (logical, physical)
}

async fn invalid_sql(sql: &str, message: &str) {
    let err = Planner::new(&Tables).plan_sql(sql).await.expect_err(sql);
    assert_eq!(err.code(), ErrorCode::Config);
    assert!(
        err.message.contains(message),
        "{sql}: expected '{message}', got {err}"
    );
}

fn join_input(exec: &ExecNode) -> &ExecNode {
    let ExecNode::StreamExecCalc { input, .. } = exec else {
        panic!("{}", exec.explain())
    };
    input
}

fn key(left: &str, right: &str) -> JoinKey {
    JoinKey {
        left: left.into(),
        right: right.into(),
    }
}

#[tokio::test]
async fn regular_join_keys_residual_nullability_and_changelog() {
    for (syntax, kind, left_null, right_null) in [
        ("JOIN", JoinType::Inner, false, false),
        ("INNER JOIN", JoinType::Inner, false, false),
        ("LEFT JOIN", JoinType::Left, false, true),
        ("LEFT OUTER JOIN", JoinType::Left, false, true),
        ("RIGHT JOIN", JoinType::Right, true, false),
        ("RIGHT OUTER JOIN", JoinType::Right, true, false),
        ("FULL JOIN", JoinType::Full, true, true),
        ("FULL OUTER JOIN", JoinType::Full, true, true),
    ] {
        let sql = format!(
            "SELECT l.id, r.order_id FROM local.db.orders l {syntax} payments AS r
            ON r.order_id = l.id AND l.region = r.region AND l.amount > r.cost"
        );
        let (logical, exec) = plans(&sql).await;
        let schema = logical.output_schema();
        assert_eq!(schema.columns[0].nullable, left_null);
        assert_eq!(schema.columns[1].nullable, right_null);
        assert!(logical.explain().contains("LogicalJoin(strategy=[Regular]"));
        let ExecNode::StreamPhysicalJoin(join) = join_input(&exec) else {
            panic!()
        };
        assert_eq!(join.spec.join_type, kind);
        assert_eq!(
            join.spec.equi_keys,
            [key("l.id", "r.order_id"), key("l.region", "r.region")]
        );
        assert_eq!(
            join.spec.non_equi_condition.as_ref().unwrap().to_string(),
            "(l.amount > r.cost)"
        );
        assert_eq!(join.spec.changelog.left, ChangelogMode::insert_only());
        assert_eq!(join.spec.changelog.right, ChangelogMode::insert_only());
        assert_eq!(
            join.spec.changelog.produces_retractions(),
            kind != JoinType::Inner
        );
        let text = exec.explain();
        assert!(text.contains(&format!("StreamPhysicalJoin(joinType=[{kind}]")));
        assert!(text.contains("equiKeys=[l.id = r.order_id, l.region = r.region]"));
        assert!(text.contains("nonEquiCondition=[(l.amount > r.cost)]"));
        assert!(text.contains(":- StreamExecCalc"));
        assert!(text.contains("table=[local.db.orders], fields=[id, region, amount]"));
        assert!(text.contains("table=[local.db.payments], fields=[order_id, region, cost]"));
        if kind != JoinType::Inner {
            assert!(text.contains("outputChangelog=[+I, -U, +U, -D]"));
        }
    }
}

#[tokio::test]
async fn extracts_only_cross_input_equalities_outside_disjunctions() {
    let (_, exec) = plans(
        "SELECT l.id FROM orders l JOIN payments r
        ON (l.id = r.order_id OR l.amount < r.cost) AND l.id = l.amount AND r.cost = 5",
    )
    .await;
    let ExecNode::StreamPhysicalJoin(join) = join_input(&exec) else {
        panic!()
    };
    assert!(join.spec.equi_keys.is_empty());
    let residual = join.spec.non_equi_condition.as_ref().unwrap().to_string();
    assert!(residual.contains("((l.id = r.order_id) OR (l.amount < r.cost))"));
    assert!(residual.contains("(l.id = l.amount)"));
    assert!(residual.contains("(r.cost = 5)"));
}

#[tokio::test]
async fn regular_join_inherits_updates_and_nested_outer_retractions() {
    let (_, exec) = plans("SELECT o.id FROM orders o JOIN changes c ON c.id = o.id").await;
    let ExecNode::StreamPhysicalJoin(join) = join_input(&exec) else {
        panic!()
    };
    assert_eq!(join.spec.changelog.right, ChangelogMode::upsert());
    assert!(join.spec.changelog.output.contains(&RowKind::UpdateBefore));
    let (_, exec) = plans(
        "SELECT o.id FROM orders o LEFT JOIN payments p ON o.id = p.order_id
        INNER JOIN dim d ON d.region = p.region",
    )
    .await;
    let ExecNode::StreamPhysicalJoin(join) = join_input(&exec) else {
        panic!()
    };
    assert_eq!(join.spec.changelog.left, ChangelogMode::all());
    assert_eq!(join.spec.changelog.output, ChangelogMode::all());
    assert!(matches!(join.left, ExecNode::StreamPhysicalJoin(_)));
    assert!(exec.explain().contains("fields=[order_id, region]"));
}

#[tokio::test]
async fn where_pushdown_respects_null_extension_and_disjunctions() {
    for (join_type, left, right) in [
        ("INNER", true, true),
        ("LEFT", true, false),
        ("RIGHT", false, true),
        ("FULL", false, false),
    ] {
        let (_, exec) = plans(&format!("SELECT l.id FROM orders l {join_type} JOIN payments r
            ON l.id = r.order_id WHERE l.amount > 1 AND r.cost < 5 AND (l.id = 2 OR r.order_id = 3)")).await;
        let text = exec.explain();
        assert_eq!(
            text.contains("pushedFilters=[(amount > 1)]"),
            left,
            "{text}"
        );
        assert_eq!(text.contains("pushedFilters=[(cost < 5)]"), right, "{text}");
        assert!(text
            .lines()
            .next()
            .unwrap()
            .contains("((l.id = 2) OR (r.order_id = 3))"));
        assert!(!text.contains("unused"));
    }
}

#[tokio::test]
async fn aliases_scoped_wildcards_grouping_and_insert_share_resolution() {
    let (tree, _) =
        plans("SELECT o.*, p.cost FROM orders o JOIN payments p ON id = order_id").await;
    assert_eq!(tree.output_schema().columns.len(), 7);
    let (_, exec) = plans(
        "INSERT INTO totals SELECT o.id, SUM(p.cost) FROM orders o
        JOIN payments p ON o.id = p.order_id WHERE o.amount > 0 GROUP BY o.id",
    )
    .await;
    let ExecNode::StreamExecSink { input, .. } = exec else {
        panic!()
    };
    let ExecNode::StreamExecGroupAggregate {
        input, group_keys, ..
    } = *input
    else {
        panic!()
    };
    assert_eq!(group_keys, [Expr::column("o.id")]);
    assert!(matches!(*input, ExecNode::StreamPhysicalJoin(_)));
}

#[tokio::test]
async fn rejects_ambiguous_unbound_or_ill_typed_references() {
    for (sql, error) in [
        (
            "SELECT id FROM orders o JOIN dim d ON o.id=d.id",
            "ambiguous",
        ),
        ("SELECT * FROM orders o JOIN dim d ON id=d.id", "ambiguous"),
        (
            "SELECT orders.id FROM orders o JOIN dim d ON o.id=d.id",
            "unknown column",
        ),
        ("SELECT * FROM orders o JOIN dim o ON TRUE", "duplicate"),
        (
            "SELECT * FROM orders o JOIN dim d ON x.id=d.id",
            "unknown column",
        ),
        (
            "SELECT * FROM orders o JOIN dim d ON o.id=d.region",
            "cannot compare",
        ),
        ("SELECT * FROM orders o JOIN dim d ON o.id+d.id", "boolean"),
        (
            "SELECT * FROM orders o JOIN dim d ON SUM(o.id)=d.id",
            "aggregate",
        ),
        (
            "SELECT * FROM orders o JOIN bad_mode d ON TRUE",
            "changelog-mode",
        ),
        (
            "SELECT * FROM orders o JOIN bad_time d ON TRUE",
            "TIMESTAMP",
        ),
    ] {
        invalid_sql(sql, error).await;
    }
}

#[tokio::test]
async fn between_routes_all_join_types_to_bounded_event_time() {
    for kind in ["INNER", "LEFT OUTER", "RIGHT OUTER", "FULL OUTER"] {
        let (logical, exec) = plans(&format!("SELECT o.id FROM orders o {kind} JOIN payments p
            ON o.id = p.order_id AND o.ts BETWEEN p.ts - INTERVAL '5' SECOND AND p.ts + INTERVAL '2' MINUTE
            AND p.cost < o.amount")).await;
        let RelNode::LogicalProject { input, .. } = &logical else {
            panic!()
        };
        let RelNode::LogicalJoin(join) = &**input else {
            panic!()
        };
        let JoinStrategy::Interval(bounds) = &join.strategy else {
            panic!()
        };
        assert_eq!(
            bounds,
            &IntervalBounds {
                time_attribute: TimeAttribute::EventTime,
                left_time: "o.ts".to_owned(),
                right_time: "p.ts".to_owned(),
                lower_bound_ms: -5_000,
                upper_bound_ms: 120_000,
            }
        );
        assert!(logical
            .explain()
            .contains("LogicalJoin(strategy=[Interval]"));
        let ExecNode::StreamPhysicalIntervalJoin(n) = join_input(&exec) else {
            panic!()
        };
        assert_eq!(&n.bounds, bounds);
        assert_eq!(n.join.spec.equi_keys, [key("o.id", "p.order_id")]);
        assert_eq!(
            n.join.spec.non_equi_condition.as_ref().unwrap().to_string(),
            "(p.cost < o.amount)"
        );
        assert_eq!(n.join.spec.changelog.output, ChangelogMode::insert_only());
        let text = exec.explain();
        assert!(text.contains("StreamPhysicalIntervalJoin("));
        assert!(text.contains("timeAttribute=[EventTime], leftTime=[o.ts], rightTime=[p.ts]"));
        assert!(text.contains("lowerBound=[-5000 ms], upperBound=[120000 ms]"));
        assert!(text.contains("fields=[id, amount, ts]"));
        assert!(text.contains("fields=[order_id, cost, ts]"));
    }
}

#[tokio::test]
async fn reversed_strict_and_shifted_bounds_use_left_minus_right() {
    for (predicate, lo, hi) in [
        ("l.ts > r.ts - INTERVAL '5' SECOND AND l.ts < r.ts + INTERVAL '3' SECOND", -4999, 2999),
        ("r.ts - INTERVAL '5' SECOND < l.ts AND r.ts + INTERVAL '3' SECOND > l.ts", -4999, 2999),
        ("l.ts + INTERVAL '4' SECOND >= r.ts AND r.ts >= l.ts - INTERVAL '7' MILLISECONDS", -4000, 7),
        ("l.ts >= r.ts AND l.ts <= r.ts + INTERVAL '1' SECOND AND l.ts < r.ts + INTERVAL '3' MILLISECOND", 0, 2),
        ("r.ts BETWEEN l.ts - INTERVAL '2' SECOND AND l.ts + INTERVAL '4' SECOND", -4000, 2000),
        ("l.ts = r.ts", 0, 0),
        ("l.ts = r.ts + INTERVAL '-4' SECOND", -4000, -4000),
        ("l.ts + INTERVAL '1' SECOND > r.ts - INTERVAL '1' SECOND AND r.ts >= l.ts", -1999, 0),
    ] {
        let (_, exec) = plans(&format!("SELECT l.id FROM orders l JOIN payments r ON {predicate}")).await;
        let ExecNode::StreamPhysicalIntervalJoin(n) = join_input(&exec) else { panic!("{predicate}") };
        assert_eq!((n.bounds.lower_bound_ms, n.bounds.upper_bound_ms), (lo, hi), "{predicate}");
        assert!(n.join.spec.equi_keys.is_empty());
        assert!(n.join.spec.non_equi_condition.is_none());
    }
}

#[tokio::test]
async fn processing_time_requires_metadata_on_both_streams() {
    let (_, exec) = plans(
        "SELECT o.id FROM orders o JOIN proc p
        ON o.pt BETWEEN p.ts - INTERVAL '1' DAY AND p.ts",
    )
    .await;
    let ExecNode::StreamPhysicalIntervalJoin(node) = join_input(&exec) else {
        panic!()
    };
    assert_eq!(node.bounds.time_attribute, TimeAttribute::ProcessingTime);
    assert_eq!(node.bounds.lower_bound_ms, -86_400_000);
    assert_eq!(node.bounds.upper_bound_ms, 0);
    assert!(exec.explain().contains("fields=[id, pt]"));
}

#[tokio::test]
async fn invalid_time_predicates_cannot_fall_back_to_regular_join() {
    for (table, condition, error) in [
        (
            "payments",
            "l.ts >= r.ts - INTERVAL '2' SECOND",
            "both lower and upper",
        ),
        ("payments", "l.ts < r.ts AND l.ts >= r.ts", "exceeds"),
        (
            "payments",
            "l.ts BETWEEN r.ts + INTERVAL '2' SECOND AND r.ts - INTERVAL '1' SECOND",
            "exceeds",
        ),
        (
            "payments",
            "l.ts > r.ts + INTERVAL '9223372036854775807' MILLISECOND AND l.ts <= r.ts",
            "overflows",
        ),
        ("payments", "l.ts >= r.ts AND l.pt <= r.pt", "same pair"),
        (
            "payments",
            "l.ts >= l.ts - INTERVAL '1' SECOND AND l.ts <= r.ts",
            "opposite inputs",
        ),
        (
            "payments",
            "l.ts BETWEEN r.pt - INTERVAL '1' SECOND AND r.pt",
            "matching time",
        ),
        (
            "plain",
            "l.ts BETWEEN r.ts - INTERVAL '1' SECOND AND r.ts",
            "time attributes",
        ),
        (
            "precise",
            "l.ts BETWEEN r.ts - INTERVAL '1' SECOND AND r.ts",
            "TIMESTAMP types",
        ),
        (
            "changes",
            "l.ts BETWEEN r.ts - INTERVAL '1' SECOND AND r.ts",
            "insert-only",
        ),
        (
            "payments",
            "l.id BETWEEN r.order_id - INTERVAL '1' SECOND AND r.order_id",
            "time attributes",
        ),
    ] {
        invalid_sql(
            &format!("SELECT * FROM orders l JOIN {table} r ON {condition}"),
            error,
        )
        .await;
    }
}

#[tokio::test]
async fn temporal_join_validates_composite_key_and_keeps_both_watermarks() {
    let (logical, exec) = plans(
        "SELECT o.amount, v.price FROM orders o
        LEFT JOIN rates FOR SYSTEM_TIME AS OF o.ts AS v
        ON o.id = v.id AND v.region = o.region AND v.price <= o.amount
        WHERE v.price > 0",
    )
    .await;
    assert!(logical
        .explain()
        .contains("LogicalJoin(strategy=[Temporal]"));
    let ExecNode::StreamPhysicalTemporalJoin(n) = join_input(&exec) else {
        panic!()
    };
    assert_eq!(n.temporal.left_time, "o.ts");
    assert_eq!(n.temporal.right_time, "v.changed");
    assert_eq!(n.temporal.right_primary_key, ["v.region", "v.id"]);
    assert_eq!(
        n.join.spec.equi_keys,
        [key("o.id", "v.id"), key("o.region", "v.region")]
    );
    assert_eq!(n.join.spec.changelog.right, ChangelogMode::all());
    assert_eq!(n.join.spec.changelog.output, ChangelogMode::insert_only());
    let text = exec.explain();
    assert!(text.contains("StreamPhysicalTemporalJoin(joinType=[LEFT]"));
    assert!(text.contains("snapshot=[FOR SYSTEM_TIME AS OF o.ts], rightTime=[v.changed], rightPrimaryKey=[v.region, v.id]"));
    assert!(text.contains("fields=[id, region, amount, ts]"));
    assert!(text.contains("fields=[id, region, price, changed], pushedFilters=[]"));
    assert!(text.contains("where=[(v.price > 0)]"));
}

#[tokio::test]
async fn explicit_snapshot_wins_over_a_point_interval() {
    for (time, strategy) in [("ts", "Temporal"), ("pt", "Lookup")] {
        let (logical, exec) = plans(&format!(
            "SELECT o.id FROM orders o
            JOIN rates v FOR SYSTEM_TIME AS OF o.{time}
            ON o.id = v.id AND o.region = v.region AND o.ts = v.changed"
        ))
        .await;
        assert!(logical
            .explain()
            .contains(&format!("strategy=[{strategy}]")));
        assert!(exec
            .explain()
            .contains(&format!("StreamPhysical{strategy}Join(")));
        assert!(!exec.explain().contains("IntervalJoin"));
    }
}

#[tokio::test]
async fn rejects_invalid_snapshots_instead_of_falling_back() {
    for (tail, message) in [
        (
            "JOIN payments FOR SYSTEM_TIME AS OF o.ts p ON o.id=p.order_id",
            "PRIMARY KEY",
        ),
        (
            "JOIN plain FOR SYSTEM_TIME AS OF o.ts p ON o.id=p.id",
            "right EventTime",
        ),
        (
            "JOIN rates FOR SYSTEM_TIME AS OF o.amount v ON o.id=v.id",
            "left EventTime",
        ),
        (
            "JOIN rates FOR SYSTEM_TIME AS OF v.changed v ON o.id=v.id",
            "left time attribute",
        ),
        (
            "JOIN rates FOR SYSTEM_TIME AS OF o.ts v ON o.id=v.id",
            "PRIMARY KEY column v.region",
        ),
        (
            "JOIN rates FOR SYSTEM_TIME AS OF o.ts v ON o.id>v.id AND o.region=v.region",
            "PRIMARY KEY column v.id",
        ),
        (
            "JOIN rates FOR SYSTEM_TIME AS OF o.ts v ON o.id=v.id OR o.region=v.region",
            "equi-join",
        ),
        (
            "FULL JOIN rates FOR SYSTEM_TIME AS OF o.ts v ON o.id=v.id",
            "INNER and LEFT",
        ),
        (
            "RIGHT JOIN dim FOR SYSTEM_TIME AS OF o.pt d ON o.id=d.id",
            "INNER and LEFT",
        ),
        (
            "JOIN dim FOR SYSTEM_TIME AS OF o.pt d ON o.id>d.id",
            "lookup key",
        ),
        (
            "JOIN dim FOR SYSTEM_TIME AS OF o.pt d ON d.id=1",
            "lookup key",
        ),
    ] {
        invalid_sql(&format!("SELECT * FROM orders o {tail}"), message).await;
    }
    invalid_sql(
        "SELECT * FROM plain o JOIN rates FOR SYSTEM_TIME AS OF o.ts v
        ON o.id=v.id",
        "WATERMARK",
    )
    .await;
}

#[tokio::test]
async fn lookup_defaults_to_sync_and_requires_no_dimension_watermark_or_pk() {
    for hint in [
        "",
        "/*+ LOOKUP('table'='dim','async'='false','cache'='NONE') */",
    ] {
        let (logical, exec) = plans(&format!(
            "SELECT {hint} d.price FROM orders o
            JOIN dim FOR SYSTEM_TIME AS OF o.pt d ON d.id = o.id"
        ))
        .await;
        assert!(logical.explain().contains("strategy=[Lookup]"));
        let ExecNode::StreamPhysicalLookupJoin(n) = join_input(&exec) else {
            panic!()
        };
        assert_eq!(n.lookup.left_time, "o.pt");
        assert_eq!(n.lookup_keys(), [key("o.id", "d.id")]);
        assert_eq!(n.lookup.config, LookupConfig::default());
        assert!(exec
            .explain()
            .contains("mode=[Sync], cache=[NONE], retry=[NONE]"));
    }
}

#[tokio::test]
async fn async_lookup_keeps_query_keys_cache_retry_and_residual() {
    let (logical, exec) = plans(
        "SELECT /*+ LOOKUP('table'='d', 'async'='true',
            'retry-predicate'='lookup-miss', 'retry-strategy'='fixed_delay',
            'fixed-delay'='250 ms', 'max-attempts'='3',
            'cache'='PARTIAL', 'max-rows'='900', 'ttl'='1 h') */
        d.price FROM orders o LEFT JOIN dim FOR SYSTEM_TIME AS OF o.pt AS d
        ON o.id = d.id AND d.region = o.region AND d.price < o.amount",
    )
    .await;
    let ExecNode::StreamPhysicalLookupJoin(n) = join_input(&exec) else {
        panic!()
    };
    assert_eq!(
        n.lookup_keys(),
        [key("o.id", "d.id"), key("o.region", "d.region")]
    );
    assert_eq!(n.lookup.config.mode, LookupMode::Async);
    assert_eq!(
        n.lookup.config.cache,
        LookupCache::Partial {
            max_rows: 900,
            ttl_ms: 3_600_000
        }
    );
    assert_eq!(
        n.lookup.config.retry,
        Some(LookupRetry::LookupMiss {
            strategy: Some(FixedDelayRetry {
                delay_ms: 250,
                max_attempts: 3
            })
        })
    );
    assert!(exec
        .explain()
        .contains("StreamPhysicalLookupJoin(joinType=[LEFT]"));
    assert!(exec.explain().contains("fields=[id, region, amount, pt]"));
    for text in [logical.explain(), exec.explain()] {
        assert!(text.contains("nonEquiCondition=[(d.price < o.amount)]"));
        assert!(text.contains("lookupKeys=[d.id, d.region], mode=[Async]"));
        assert!(text.contains("cache=[PARTIAL, maxRows=900, ttl=3600000 ms]"));
        assert!(text.contains("retry=[lookup-miss, fixed-delay=250 ms, maxAttempts=3]"));
    }
}

#[tokio::test]
async fn lookup_hints_bind_to_exactly_one_processing_time_join() {
    for (hint, tail, message) in [
        ("'table'='typo'", "JOIN dim FOR SYSTEM_TIME AS OF o.pt d ON o.id=d.id", "unknown LOOKUP table"),
        ("'table'='d'", "JOIN dim d ON o.id=d.id", "requires FOR SYSTEM_TIME"),
        ("'table'='v'", "JOIN rates FOR SYSTEM_TIME AS OF o.ts v ON o.id=v.id AND o.region=v.region", "PROCTIME"),
        ("'table'='d'), LOOKUP('table'='dim'", "JOIN dim FOR SYSTEM_TIME AS OF o.pt d ON o.id=d.id", "duplicate LOOKUP"),
        ("'table'='dim'", "JOIN dim FOR SYSTEM_TIME AS OF o.pt d ON o.id=d.id JOIN dim FOR SYSTEM_TIME AS OF o.pt e ON e.id=o.id", "ambiguous"),
    ] {
        invalid_sql(&format!("SELECT /*+ LOOKUP({hint}) */ * FROM orders o {tail}"), message).await;
    }

    let (_, exec) = plans(
        "SELECT /*+ LOOKUP('table'='e','async'='true') */ e.price FROM orders o
        JOIN dim FOR SYSTEM_TIME AS OF o.pt d ON o.id=d.id
        JOIN dim FOR SYSTEM_TIME AS OF o.pt e ON e.id=d.id",
    )
    .await;
    let ExecNode::StreamPhysicalLookupJoin(outer) = join_input(&exec) else {
        panic!()
    };
    let ExecNode::StreamPhysicalLookupJoin(inner) = &outer.join.left else {
        panic!()
    };
    assert_eq!(outer.lookup.config.mode, LookupMode::Async);
    assert_eq!(inner.lookup.config.mode, LookupMode::Sync);
}
