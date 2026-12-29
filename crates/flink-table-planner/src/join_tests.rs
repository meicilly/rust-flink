use super::*;
use flink_table_common::{ChangelogMode, LogicalType, RowKind};

fn joined(sql: &str) -> JoinSelect {
    let Statement::JoinSelect(query) = parse_sql(sql).unwrap() else {
        panic!("expected a join query")
    };
    *query
}

#[test]
fn comments_hints_and_snapshot_tokens_keep_their_positions() {
    let tokens = Lexer::new(
        "/* regular\n comment */\n/*+ LOOKUP('table'='d') */\nFOR system_TIME AS of o.pt",
    )
    .tokenize()
    .unwrap();
    assert_eq!(
        tokens[0].kind,
        TokenKind::Hint(" LOOKUP('table'='d') ".into())
    );
    assert_eq!((tokens[0].line, tokens[0].column), (3, 1));
    assert_eq!(tokens[2].kind, TokenKind::Keyword(Keyword::SystemTime));
    assert_eq!((tokens[2].line, tokens[2].column), (4, 5));
    let err = parse_sql("SELECT *\n  /*+ LOOKUP(").unwrap_err();
    assert!(err
        .message
        .contains("line 2, column 3: unterminated block comment"));
}

#[test]
fn on_between_does_not_consume_surrounding_conjunctions_or_where() {
    let query = joined(
        "SELECT l.*, r.id AS other FROM db.a AS l LEFT OUTER JOIN db.b r
        ON l.id = r.id AND l.ts BETWEEN r.ts - INTERVAL '2' SECOND AND r.ts + INTERVAL '1' MINUTE
        AND l.n > r.n WHERE l.n > 1",
    );
    assert_eq!(query.from_alias.as_deref(), Some("l"));
    assert_eq!(query.select.items[0].expr.to_string(), "l.*");
    let join = &query.joins[0];
    assert_eq!(join.join_type, JoinType::Left);
    assert_eq!(join.right.to_string(), "db.b");
    assert_eq!(join.alias.as_deref(), Some("r"));
    let mut terms = Vec::new();
    optimizer::split_conjunction(join.condition.clone(), &mut terms);
    assert_eq!(
        terms.iter().map(ToString::to_string).collect::<Vec<_>>(),
        [
            "(l.id = r.id)",
            "(l.ts >= (r.ts - INTERVAL '2000' MILLISECOND))",
            "(l.ts <= (r.ts + INTERVAL '60000' MILLISECOND))",
            "(l.n > r.n)",
        ]
    );
    assert_eq!(query.select.selection.unwrap().to_string(), "(l.n > 1)");
}

#[test]
fn insert_select_parses_chained_and_correlated_joins() {
    let Statement::Insert {
        source: InsertSource::JoinSelect(q),
        ..
    } = parse_sql(
        "INSERT INTO sink SELECT a.id FROM a INNER JOIN b ON a.id = b.id
         LEFT JOIN c FOR SYSTEM_TIME AS OF a.ts AS v ON v.id = b.id",
    )
    .unwrap()
    else {
        panic!()
    };
    assert_eq!(q.joins.len(), 2);
    assert_eq!(q.joins[0].join_type, JoinType::Inner);
    assert_eq!(q.joins[1].as_of.as_ref().unwrap().to_string(), "a.ts");
    assert_eq!(q.joins[1].alias.as_deref(), Some("v"));
}

#[test]
fn ddl_exposes_primary_key_rowtime_and_computed_proctime() {
    let Statement::CreateTable {
        schema, options, ..
    } = parse_sql(
        "CREATE TABLE ticks (id INT, region STRING, ts TIMESTAMP(3), clock AS PROCTIME(),
         WATERMARK FOR ts AS ts - INTERVAL '2' SECOND, PRIMARY KEY (region, id) NOT ENFORCED)
         WITH ('connector'='test')",
    )
    .unwrap()
    else {
        panic!()
    };
    assert_eq!(schema.primary_key, ["region", "id"]);
    assert!(schema.columns[..2].iter().all(|c| !c.nullable));
    assert_eq!(schema.watermark_column.as_deref(), Some("ts"));
    assert_eq!(
        schema.columns[3].data_type,
        LogicalType::Timestamp { precision: 3 }
    );
    assert_eq!(options["proctime-column"], "clock");
    assert_eq!(options["connector"], "test");
    for sql in [
        "CREATE TABLE t (k INT, PRIMARY KEY (x) NOT ENFORCED)",
        "CREATE TABLE t (k INT, PRIMARY KEY (k,k) NOT ENFORCED)",
        "CREATE TABLE t (k INT, WATERMARK FOR k AS k)",
        "CREATE TABLE t (ts TIMESTAMP, WATERMARK FOR ts AS other)",
        "CREATE TABLE t (ts AS PROCTIME(), WATERMARK FOR ts AS ts)",
        "CREATE TABLE t (p AS PROCTIME(), q AS PROCTIME())",
        "CREATE TABLE t (ts TIMESTAMP, WATERMARK FOR ts AS ts - INTERVAL '-1' SECOND)",
    ] {
        assert!(parse_sql(sql).is_err(), "{sql}");
    }
}

#[test]
fn rejects_incomplete_or_malformed_join_syntax() {
    for sql in [
        "SELECT a FROM t RIGHT OUTER u ON t.a = u.a",
        "SELECT * FROM t INNER OUTER JOIN u ON TRUE",
        "SELECT * FROM t JOIN u",
        "SELECT * FROM t JOIN u ON t.a =",
        "SELECT * FROM t JOIN u FOR SYSTEM_TIME AS t.ts ON TRUE",
        "SELECT * FROM t JOIN u FOR SYSTEM_TIME AS OF 'yesterday' ON TRUE",
        "SELECT * FROM t JOIN u ON t.ts BETWEEN u.ts OR u.ts",
        "SELECT * FROM t JOIN u ON t.ts > u.ts + INTERVAL '1' MONTH",
        "SELECT * FROM t JOIN u ON t.ts > u.ts + INTERVAL 'bad' DAY",
        "SELECT * FROM t JOIN u ON t.ts > u.ts + INTERVAL '9223372036854775807' HOUR",
        "SELECT t.* AS x FROM t JOIN u ON TRUE",
    ] {
        let err = parse_sql(sql).expect_err(sql);
        assert!(err.message.contains("line 1, column"), "{sql}: {err}");
    }
}

#[test]
fn lookup_hint_parses_typed_options_and_doubled_quotes() {
    let q = joined(
        "SELECT /*+ lookup('table'='d''s', 'ASYNC'='TRUE',
        'retry-predicate'='LOOKUP_MISS', 'cache'='partial', 'max-rows'='40', 'ttl'='2 min') */
        * FROM t JOIN dim FOR SYSTEM_TIME AS OF t.pt AS `d's` ON TRUE",
    );
    let hint = &q.hints[0];
    assert_eq!(hint.table, "d's");
    assert_eq!(hint.config.mode, LookupMode::Async);
    assert_eq!(
        hint.config.cache,
        LookupCache::Partial {
            max_rows: 40,
            ttl_ms: 120_000
        }
    );
    assert_eq!(
        hint.config.retry,
        Some(LookupRetry::LookupMiss { strategy: None })
    );
}

#[test]
fn lookup_hint_validates_values_required_fields_and_combinations() {
    for (options, expected) in [
        ("'async'='false'", "table"),
        ("'table'=' '", "table"),
        ("'table'='d','TABLE'='x'", "duplicate"),
        ("'table'='d','async'='yes'", "async"),
        ("'table'='d','cache'='FULL'", "cache"),
        ("'table'='d','cache'='PARTIAL'", "max-rows"),
        ("'table'='d','cache'='PARTIAL','max-rows'='0','ttl'='1s'", "max-rows"),
        ("'table'='d','cache'='PARTIAL','max-rows'='2','ttl'='0'", "ttl"),
        ("'table'='d','cache'='PARTIAL','max-rows'='2','ttl'='1 month'", "ttl"),
        ("'table'='d','cache'='PARTIAL','max-rows'='2','ttl'='18446744073709551615h'", "overflows"),
        ("'table'='d','cache'='NONE','max-rows'='2'", "PARTIAL"),
        ("'table'='d','retry-predicate'='always'", "retry-predicate"),
        ("'table'='d','retry-strategy'='fixed-delay'", "fixed-delay"),
        ("'table'='d','retry-strategy'='fixed-delay','fixed-delay'='3ms','max-attempts'='2'", "retry-predicate"),
        ("'table'='d','retry-predicate'='lookup-miss','retry-strategy'='fixed-delay','fixed-delay'='0','max-attempts'='2'", "fixed-delay"),
        ("'table'='d','unknown'='x'", "unknown"),
    ] {
        let sql = format!("SELECT /*+ LOOKUP({options}) */ * FROM t JOIN d ON TRUE");
        let err = parse_sql(&sql).expect_err(&sql);
        assert!(err.message.contains(expected), "{sql}: {err}");
    }
}

#[test]
fn retraction_inference_includes_outer_and_updating_inputs() {
    let inserts = ChangelogMode::insert_only();
    for kind in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
    ] {
        let changes = JoinChangelog::regular(kind, inserts.clone(), inserts.clone());
        assert_eq!(changes.produces_retractions(), kind != JoinType::Inner);
        for (left, right) in [
            (ChangelogMode::upsert(), inserts.clone()),
            (inserts.clone(), ChangelogMode::all()),
        ] {
            let changes = JoinChangelog::regular(kind, left, right);
            assert!(changes.output.contains(&RowKind::UpdateBefore));
            assert!(changes.output.contains(&RowKind::Delete));
        }
    }
}
