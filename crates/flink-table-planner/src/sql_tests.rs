use super::*;
use flink_table_common::{Column, LogicalType};
use rh_common_error::Result;

fn select(sql: &str) -> Select {
    let Statement::Select(query) = parse_sql(sql).unwrap() else {
        panic!("expected SELECT")
    };
    query
}

#[test]
fn lexer_recognizes_keywords_delimiters_and_comments() -> Result<()> {
    use TokenKind as T;
    let tokens =
        Lexer::new("-- heading\n  seLect `AS`, \"a\"\"b\", `a``b`, 'it''s --', 3, .5, 2.1e-3;")
            .tokenize()?;
    assert_eq!((tokens[0].line, tokens[0].column), (2, 3));
    assert_eq!(
        tokens.into_iter().map(|t| t.kind).collect::<Vec<_>>(),
        [
            T::Keyword(Keyword::Select),
            T::Identifier("AS".into()),
            T::Comma,
            T::Identifier("a\"b".into()),
            T::Comma,
            T::Identifier("a`b".into()),
            T::Comma,
            T::String("it's --".into()),
            T::Comma,
            T::Integer(3),
            T::Comma,
            T::Float(0.5),
            T::Comma,
            T::Float(0.0021),
            T::Semicolon,
            T::Eof,
        ]
    );
    Ok(())
}

#[test]
fn lexer_distinguishes_operators_and_reserved_words() -> Result<()> {
    use TokenKind as T;
    let tokens =
        Lexer::new("= != <> < <= > >= + - * / ( ) . PRIMARY key Enforced watermark FOR from_id")
            .tokenize()?;
    assert_eq!(
        tokens.into_iter().map(|t| t.kind).collect::<Vec<_>>(),
        [
            T::Eq,
            T::NotEq,
            T::NotEq,
            T::Lt,
            T::LtEq,
            T::Gt,
            T::GtEq,
            T::Plus,
            T::Minus,
            T::Star,
            T::Slash,
            T::LParen,
            T::RParen,
            T::Dot,
            T::Keyword(Keyword::Primary),
            T::Keyword(Keyword::Key),
            T::Keyword(Keyword::Enforced),
            T::Keyword(Keyword::Watermark),
            T::Keyword(Keyword::For),
            T::Identifier("from_id".into()),
            T::Eof,
        ]
    );
    Ok(())
}

#[test]
fn create_uses_common_schema_and_connector_options() -> Result<()> {
    let Statement::CreateTable {
        name,
        schema,
        options,
    } = parse_sql(
        "CrEaTe TABLE sales.`order.lines` (`from` INTEGER NOT NULL, price DOUBLE,
        ts TIMESTAMP(3), title VARCHAR(16), active BOOLEAN, qty INT, n BIGINT, f FLOAT, s STRING)
        WITH ('connector'='kafka', 'topic' = 'it''s here'); -- end",
    )?
    else {
        panic!("expected CREATE")
    };
    assert_eq!(name.qualifiers, ["sales"]);
    assert_eq!(name.name, "order.lines");
    assert_eq!(schema.columns.len(), 9);
    assert_eq!(
        schema.columns[0],
        Column::new("from", LogicalType::Int).not_null()
    );
    assert_eq!(schema.columns[1], Column::new("price", LogicalType::Double));
    assert_eq!(
        schema.columns[2].data_type,
        LogicalType::Timestamp { precision: 3 }
    );
    assert_eq!(schema.columns[3].data_type, LogicalType::VarChar);
    assert_eq!(options["connector"], "kafka");
    assert_eq!(options["topic"], "it's here");
    Ok(())
}

#[test]
fn select_with_filter_grouping_and_all_aggregates() {
    let q = select(
        "SELECT k, SUM(n) AS total, Count(*), min(n), max(n), avg(n) FROM t
                     WHERE n > 0 AND active = true GROUP BY k",
    );
    assert_eq!(q.items.len(), 6);
    assert_eq!(q.items[1].alias.as_deref(), Some("total"));
    assert_eq!(q.items[2].expr.to_string(), "COUNT(*)");
    assert_eq!(
        q.selection.unwrap().to_string(),
        "((n > 0) AND (active = TRUE))"
    );
    assert_eq!(q.group_by, [Expr::column("k")]);
}

#[test]
fn precedence_includes_sql_not_and_left_associativity() {
    let q = select(
        "SELECT -a * +b - c - d, a + b / (c + d) FROM t
                    WHERE NOT a + b * 3 >= 4 AND b <> 2 OR FALSE",
    );
    assert_eq!(q.items[0].expr.to_string(), "(((-a * +b) - c) - d)");
    assert_eq!(q.items[1].expr.to_string(), "(a + (b / (c + d)))");
    assert_eq!(
        q.selection.unwrap().to_string(),
        "((NOT ((a + (b * 3)) >= 4) AND (b <> 2)) OR FALSE)"
    );
}

#[test]
fn intervals_normalize_to_milliseconds() {
    for (unit, ms) in [
        ("SECOND", 10_000),
        ("seconds", 10_000),
        ("MINUTE", 600_000),
        ("minutes", 600_000),
        ("hour", 36_000_000),
        ("HOURS", 36_000_000),
        ("day", 864_000_000),
        ("DAYS", 864_000_000),
    ] {
        let t = format!("TUMBLE(ts, INTERVAL '10' {unit})");
        let q = select(&format!("SELECT {t} AS w, COUNT(*) FROM t GROUP BY {t}"));
        assert_eq!(
            q.group_by,
            [Expr::Tumble {
                time_col: ObjectName::simple("ts"),
                window_size_ms: ms
            }]
        );
        assert_eq!(q.items[0].expr, q.group_by[0]);
    }
}

#[test]
fn inserts_parse_query_or_multiple_rows() -> Result<()> {
    let Statement::Insert {
        target_table,
        source: InsertSource::Select(query),
    } = parse_sql("insert into db.out select * from src;")?
    else {
        panic!("expected insert select")
    };
    assert_eq!(target_table.to_string(), "db.out");
    assert_eq!(query.items[0].expr, Expr::Wildcard);
    let Statement::Insert {
        source: InsertSource::Values(rows),
        ..
    } = parse_sql("INSERT INTO t VALUES (1, 'abc'), (-2, NULL)")?
    else {
        panic!("expected values")
    };
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1][0].to_string(), "-2");
    assert_eq!(rows[1][1].to_string(), "NULL");
    Ok(())
}

#[test]
fn errors_include_the_offending_position_even_at_eof() {
    for (sql, position) in [
        ("SELECT α,\n  @ FROM t", "line 2, column 3"),
        ("SELECT \n 'oops", "line 2, column 2"),
        ("SELECT \"oops", "line 1, column 8"),
        ("SELECT x,\nFROM t", "line 2, column 1"),
        ("SELECT x FROM t\nWHERE ", "line 2, column 7"),
        ("SELECT 2e+ FROM t", "line 1, column 8"),
    ] {
        let err = parse_sql(sql).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Config);
        assert!(err.message.contains(position), "{err}");
    }
}

#[test]
fn malformed_statements_are_rejected() {
    for sql in [
        "",
        "CREATE TABLE t ()",
        "CREATE TABLE t (k INT, k INT)",
        "CREATE TABLE t (k UNKNOWN)",
        "CREATE TABLE t (k TIMESTAMP(10))",
        "CREATE TABLE t (x BIGINT) WITH ('topic' = 1)",
        "SELECT a FROM t; SELECT b FROM t",
        "SELECT a + FROM t",
        "SELECT sum(*) FROM t",
        "SELECT a FROM t WHERE a < b < c",
        "SELECT * FROM t GROUP k",
        "INSERT INTO t VALUES (1,)",
        "SELECT TUMBLE(ts, INTERVAL '0' HOUR) FROM t",
        "SELECT TUMBLE(ts, INTERVAL '18446744073709551615' DAY) FROM t",
    ] {
        assert!(parse_sql(sql).is_err(), "{sql}");
    }
}

#[test]
fn syntax_errors_name_the_expected_sql_token() {
    let message = parse_sql("SELECT id\nWHERE active").unwrap_err().message;
    assert_eq!(message, "line 2, column 1: expected FROM, found WHERE");
    let message = parse_sql("SELECT id FROM").unwrap_err().message;
    assert!(message.ends_with("expected identifier, found end of input"));
}

#[test]
fn excessive_expression_depth_is_a_syntax_error() {
    for expr in ["(".repeat(500), "NOT ".repeat(500), "x + ".repeat(500)] {
        let err = parse_sql(&format!("SELECT {expr}x FROM t")).unwrap_err();
        assert!(err.message.contains("nested too deeply"), "{err}");
    }
}
