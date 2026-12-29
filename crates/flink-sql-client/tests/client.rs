use flink_sql_client::{CliClient, Configuration, Executor, Result, ResultMode, RESULT_MODE};
use flink_sql_gateway::{
    FieldValue::{Int, Null, VarChar},
    RowData, RowKind, SqlGatewayRestServer, SqlGatewayService,
};

async fn embedded() -> Result<CliClient> {
    CliClient::new(Executor::embedded(Configuration::new()).await?)
}

async fn script(client: &mut CliClient, sql: &str) -> Result<String> {
    let mut output = Vec::new();
    client.execute_script(sql, &mut output).await?;
    Ok(String::from_utf8(output).unwrap())
}

#[tokio::test]
async fn multiline_repl_local_commands_and_gateway_statements() -> Result<()> {
    let mut client = embedded().await?;
    let input = r#"-- a comment; QUIT;
    heLP; CLEAR;
    SET 'test.message' = 'a=b; it''s SQL'; SET;
    RESET 'test.message';
    SET sql-client.execution.result-mode = tableau;
    USE CATALOG `default_catalog`; USE default_catalog.default_database;
    SHOW CATALOGS; SHOW DATABASES;
    CREATE /* hidden ; QUIT;
    */ TABLE orders (
       id INT,
       "label;txt" STRING
    );
    INSERT INTO orders VALUES
      (1, 'East;--/*ok*/'), -- ';'
      (2, 'O''Reilly'), (3,NULL);
    SHOW TABLES; SHOW COLUMNS FROM orders;
    EXPLAIN PLAN FOR SELECT id FROM orders WHERE id > 1;
    SELECT id, `label;txt`
      FROM orders
      WHERE id > 0;
    RESET;
    QUIT; SELECT * FROM never_submitted;
"#;
    let mut output = Vec::new();
    client.run_repl(input.as_bytes(), &mut output).await?;
    let text = String::from_utf8(output).unwrap();
    for part in [
        "Flink SQL> ",
        "...> ",
        "Available commands",
        "\x1b[2J\x1b[H",
        "test.message",
        "a=b; it's SQL",
        "| default_catalog |",
        "| default_database |",
        "| orders ",
        "label;txt",
        "LogicalProject",
        "LogicalFilter(where=[id > 1])",
        "LogicalTableScan(table=[default_catalog.default_database.orders])",
        "East;--/*ok*/",
        "O'Reilly",
        "NULL",
        "3 rows in set",
        "Exiting",
    ] {
        assert!(text.contains(part), "missing {part:?} in {text}");
    }
    assert!(!text.contains("[ERROR]"), "{text}");
    assert!(!text.contains("never_submitted"));
    assert!(client.is_quit());
    assert_eq!(client.result_mode(), ResultMode::Table);
    assert!(client.executor().get_session_config().await?.is_empty());
    client.close().await
}

#[tokio::test]
async fn repl_recovers_and_batch_stops_without_silently_submitting_partial_sql() -> Result<()> {
    let mut client = embedded().await?;
    script(
        &mut client,
        "CREATE TABLE t (v INT); SET sql-client.execution.result-mode=changelog;",
    )
    .await?;
    let error = script(
        &mut client,
        "SELECT * FROM missing; INSERT INTO t VALUES (11);",
    )
    .await
    .unwrap_err();
    assert!(error.message.contains("unknown table missing"));
    assert!(script(&mut client, "INSERT INTO t VALUES (12) /*")
        .await
        .is_err());
    assert!(client
        .run_repl("INSERT INTO t VALUES (13)".as_bytes(), Vec::new())
        .await
        .is_err());

    let mut output = Vec::new();
    client.run_repl(&b"SET sql-client.execution.result-mode=csv; SELECT * FROM missing; SELECT COUNT(*) FROM t; EXIT;"[..], &mut output).await?;
    let text = String::from_utf8(output).unwrap();
    assert_eq!(text.matches("[ERROR]").count(), 2, "{text}");
    assert!(text.contains("+I[0]"), "{text}");
    assert_eq!(client.result_mode(), ResultMode::Changelog);
    assert_eq!(
        client.executor().get_session_config().await?[RESULT_MODE],
        "changelog"
    );
    client.close().await
}

#[tokio::test]
async fn real_changelog_rows_retract_update_and_delete_with_and_without_keys() -> Result<()> {
    use RowKind::*;
    let service = SqlGatewayService::new();
    let server = SqlGatewayRestServer::bind("127.0.0.1:0", service.clone()).await?;
    let executor = Executor::connect(
        &format!("http://{}", server.local_addr()),
        Configuration::new(),
    )
    .await?;
    let sid = executor.session_handle();
    let mut client = CliClient::new(executor)?;
    script(
        &mut client,
        "CREATE TABLE t (id INT, name STRING, PRIMARY KEY (id) NOT ENFORCED)",
    )
    .await?;
    let event = |kind, id, value| RowData::with_kind(kind, vec![Int(id), value]);
    service
        .insert_table_rows(
            sid,
            "t",
            vec![
                event(Insert, 1, VarChar("before".into())),
                event(UpdateBefore, 1, VarChar("before".into())),
                event(UpdateAfter, 1, VarChar("after".into())),
                event(Insert, 2, Null),
                event(Delete, 2, Null),
                event(Insert, 3, VarChar("old".into())),
                event(UpdateAfter, 3, Null),
            ],
        )
        .await?;
    let change = script(
        &mut client,
        "SET 'sql-client.execution.result-mode' = 'changelog'; SELECT * FROM t;",
    )
    .await?;
    assert_eq!(change, "OK\n+I[1, before]\n-U[1, before]\n+U[1, after]\n+I[2, NULL]\n-D[2, NULL]\n+I[3, old]\n+U[3, NULL]\n");
    let table = script(
        &mut client,
        "SET sql-client.execution.result-mode = table; SELECT name, id AS k FROM t;",
    )
    .await?;
    assert_eq!(table, "OK\n+-------+---+\n| name  | k |\n+-------+---+\n| after | 1 |\n| NULL  | 3 |\n+-------+---+\n2 rows\n");

    script(&mut client, "CREATE TABLE bag (n INT)").await?;
    service
        .insert_table_rows(
            sid,
            "bag",
            [Insert, Insert, Delete, Insert, UpdateBefore, UpdateAfter]
                .into_iter()
                .zip([1, 1, 1, 2, 2, 3])
                .map(|(kind, n)| RowData::with_kind(kind, vec![Int(n)]))
                .collect(),
        )
        .await?;
    assert_eq!(
        script(&mut client, "SELECT * FROM bag;").await?,
        "+---+\n| n |\n+---+\n| 1 |\n| 3 |\n+---+\n2 rows\n"
    );
    client.close().await?;
    server.shutdown().await
}

#[tokio::test]
async fn tableau_aligns_unicode_null_and_escaped_line_breaks_and_lists_empty_results() -> Result<()>
{
    let mut client = embedded().await?;
    script(
        &mut client,
        "SET 'sql-client.execution.result-mode' = 'tableau';
        CREATE TABLE cities (id INT, name STRING);
        INSERT INTO cities VALUES (1, '上海'), (2, NULL), (3, 'a
b');",
    )
    .await?;
    assert_eq!(script(&mut client, "SELECT * FROM cities;").await?,
        "+----+------+\n| id | name |\n+----+------+\n| 1  | 上海 |\n| 2  | NULL |\n| 3  | a\\nb |\n+----+------+\n3 rows in set\n");
    assert_eq!(
        script(&mut client, "SELECT id FROM cities WHERE id > 3;").await?,
        "+----+\n| id |\n+----+\n0 rows in set\n"
    );
    script(&mut client, "RESET 'sql-client.execution.result-mode';").await?;
    assert_eq!(client.result_mode(), ResultMode::Table);
    client.close().await
}

#[tokio::test]
async fn namespaces_drop_recreate_and_explain_leave_other_tables_unchanged() -> Result<()> {
    let mut client = embedded().await?;
    script(
        &mut client,
        "CREATE TABLE t (id INT); INSERT INTO t VALUES (1);
        CREATE CATALOG other; USE CATALOG other;
        CREATE DATABASE custom; USE custom; CREATE TABLE t (id INT);",
    )
    .await?;
    let inserted = script(&mut client, "INSERT INTO t VALUES (5)").await?;
    assert!(inserted.contains("other.custom.t"), "{inserted}");
    assert!(!inserted.contains("__flink"));
    assert!(script(&mut client, "SHOW CREATE TABLE t")
        .await?
        .contains("CREATE TABLE t (id INT)"));
    let plan = script(
        &mut client,
        "EXPLAIN INSERT INTO t SELECT id FROM default_catalog.default_database.t;",
    )
    .await?;
    assert!(plan.contains("LogicalSink(table=[other.custom.t])"));
    assert!(plan.contains("LogicalTableScan(table=[default_catalog.default_database.t])"));
    let selected = script(&mut client, "SELECT t.id FROM t").await?;
    assert!(
        selected.contains("| 5 ") && selected.ends_with("1 row\n"),
        "{selected}"
    );
    let dropped = script(
        &mut client,
        "DROP TABLE t; DROP TABLE IF EXISTS t; SHOW TABLES",
    )
    .await?;
    assert!(dropped.ends_with("0 rows in set\n"));
    assert!(script(&mut client, "SELECT * FROM t").await.is_err());
    let fresh = script(&mut client, "CREATE TABLE t (s STRING); SELECT * FROM t").await?;
    assert!(fresh.ends_with("0 rows\n"), "{fresh}");
    let old = script(&mut client, "USE CATALOG default_catalog; SELECT * FROM t").await?;
    assert!(old.contains("| 1 "), "{old}");
    script(
        &mut client,
        "DROP TABLE t; CREATE TABLE IF NOT EXISTS t (id INT); INSERT INTO t VALUES (9);",
    )
    .await?;
    let new = script(&mut client, "SELECT t.id FROM t").await?;
    assert!(new.contains("| 9 ") && new.ends_with("1 row\n"), "{new}");
    assert!(script(&mut client, "USE unknown_db").await.is_err());
    assert!(script(&mut client, "CREATE TABLE invalid_table (x bogus)")
        .await
        .is_err());
    assert!(!script(&mut client, "SHOW TABLES")
        .await?
        .contains("invalid_table"));
    client.close().await
}

#[tokio::test]
async fn changes_across_pages_and_aggregate_mode_switches_use_real_gateway_rows() -> Result<()> {
    let mut client = embedded().await?;
    script(
        &mut client,
        "CREATE TABLE generated (n INT) WITH ('connector'='datagen', 'number-of-rows'='505');",
    )
    .await?;
    let log = script(
        &mut client,
        "SET sql-client.execution.result-mode=changelog; SELECT COUNT(*) AS n FROM generated;",
    )
    .await?;
    assert_eq!(log.matches("+I[").count(), 1);
    assert_eq!(log.matches("-U[").count(), 504);
    assert_eq!(log.matches("+U[").count(), 504);
    assert!(log.ends_with("+U[505]\n"));
    let table = script(&mut client, "RESET; SELECT COUNT(*) AS n FROM generated;").await?;
    assert_eq!(
        table,
        "OK\n+-----+\n| n   |\n+-----+\n| 505 |\n+-----+\n1 row\n"
    );
    client.close().await
}
