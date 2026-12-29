use super::*;
use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
use FieldValue::*;
use OperationStatus::*;
use RowKind::*;

struct Client {
    service: SqlGatewayService,
    session: SessionHandle,
}

impl Client {
    async fn new() -> GatewayResult<Self> {
        let service = SqlGatewayService::new();
        let session = service.open_session(SessionEnvironment::default()).await?;
        Ok(Self { service, session })
    }

    async fn submit(&self, sql: &str) -> GatewayResult<OperationHandle> {
        self.service
            .execute_statement(self.session, sql, Configuration::new())
            .await
    }

    async fn query(&self, sql: &str) -> GatewayResult<ResultSet> {
        let op = self.submit(sql).await?;
        self.page(op).await
    }

    async fn page(&self, op: OperationHandle) -> GatewayResult<ResultSet> {
        self.service.wait_operation(self.session, op).await?;
        self.service
            .fetch_results(self.session, op, 0, usize::MAX)
            .await
    }

    async fn insert(&self, table: &str, rows: Vec<RowData>) -> GatewayResult<usize> {
        self.service
            .insert_table_rows(self.session, table, rows)
            .await
    }
}

fn mode(value: &str) -> Configuration {
    Configuration::from([("sql-client.execution.result-mode".into(), value.into())])
}

fn string(s: &str) -> FieldValue {
    VarChar(s.to_owned())
}

#[tokio::test]
async fn datagen_scan_returns_seeded_rows() -> GatewayResult<()> {
    let c = Client::new().await?;
    c.query(
        "CREATE TABLE generated (id INT, label STRING, active BOOLEAN)
         WITH ('connector' = 'datagen', 'number-of-rows' = '3', 'seed' = '7')",
    )
    .await?;
    assert_eq!(
        c.query("SELECT * FROM generated").await?.data,
        [
            RowData::insert(vec![Int(7), string("label-7"), Boolean(true)]),
            RowData::insert(vec![Int(8), string("label-8"), Boolean(false)]),
            RowData::insert(vec![Int(9), string("label-9"), Boolean(true)]),
        ]
    );
    Ok(())
}

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

// A sink may publish one file or a directory of part files.
fn read_output(path: &Path) -> std::io::Result<String> {
    if path.is_file() {
        return fs::read_to_string(path);
    }
    let mut output = String::new();
    for entry in fs::read_dir(path)? {
        let part = entry?.path();
        if part.is_file() {
            output.push_str(&fs::read_to_string(part)?);
        }
    }
    Ok(output)
}

#[tokio::test]
async fn filesystem_json_and_csv_round_trip_across_sessions() -> rh_common_error::Result<()> {
    let root = std::env::temp_dir().join(format!("flink-sql-gateway-{}", Uuid::new_v4()));
    fs::create_dir(&root)?;
    let dir = TempDir(root);

    for (format, encoded) in [
        ("json", r#""label":"north,west""#),
        ("csv", r#"1,"north,west""#),
    ] {
        let path = dir.0.join(format!("events.{format}"));
        let ddl = format!(
            "CREATE TABLE events (id INT, label STRING)
             WITH ('connector' = 'filesystem', 'path' = '{}', 'format' = '{format}')",
            path.display().to_string().replace('\'', "''")
        );
        let writer = Client::new().await?;
        writer.query(&ddl).await?;
        let insert = writer
            .query("INSERT INTO events VALUES (1, 'north,west'), (2, '南')")
            .await?;
        assert_eq!(insert.data, [RowData::insert(vec![BigInt(2)])]);
        writer.service.close_session(writer.session).await?;

        assert!(
            read_output(&path)?.contains(encoded),
            "missing {format} record in {path:?}"
        );

        let reader = Client::new().await?;
        reader.query(&ddl).await?;
        assert_eq!(
            reader.query("SELECT * FROM events").await?.data,
            [
                RowData::insert(vec![Int(1), string("north,west")]),
                RowData::insert(vec![Int(2), string("南")]),
            ],
            "{format}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn create_table_validates_builtin_connector_and_format_options() -> GatewayResult<()> {
    let c = Client::new().await?;
    for (options, diagnostic) in [
        (
            "'connector' = 'kafka'",
            "missing required options for 'kafka'",
        ),
        (
            "'connector' = 'datagen', 'rows' = '3'",
            "unsupported options for 'datagen': rows",
        ),
        (
            "'connector' = 'filesystem', 'path' = 'unused', 'format' = 'unknown_format'",
            "unknown decoding format 'unknown_format'",
        ),
        (
            "'connector' = 'filesystem', 'path' = 'unused', 'format' = 'json',
             'json.ignore-parse-errors' = 'sometimes'",
            "'ignore-parse-errors' must be true or false",
        ),
    ] {
        let sql = format!("CREATE TABLE events (id INT) WITH ({options})");
        let err = c.query(&sql).await.unwrap_err();
        assert!(
            matches!(&err, GatewayError::Execution(e) if e.code() == ErrorCode::Config
                && e.message.contains(diagnostic)),
            "{sql}: {err}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn sessions_isolate_catalog_data_config_and_operation_handles() -> GatewayResult<()> {
    let c = Client::new().await?;
    let service = &c.service;
    let other = service
        .open_session(SessionEnvironment {
            session_name: Some("other".into()),
            properties: Configuration::from([("parallelism.default".into(), "2".into())]),
        })
        .await?;
    assert_ne!(other, c.session);
    assert_eq!(other.to_string().parse::<SessionHandle>().unwrap(), other);
    service.configure_session(other, mode("changelog")).await?;
    let config = service.get_session_config(other).await?;
    assert_eq!(config["parallelism.default"], "2");
    assert_eq!(config["sql-client.execution.result-mode"], "changelog");
    assert!(service.get_session_config(c.session).await?.is_empty());

    let ddl = c.submit("CREATE TABLE src (id INT NOT NULL)").await?;
    // Queued insertion observes the DDL even before its result has been fetched.
    assert_eq!(
        c.insert("src", vec![RowData::insert(vec![Int(9)])]).await?,
        1
    );
    assert_eq!(c.page(ddl).await?.result_kind, ResultKind::Success);
    assert!(matches!(
        service.get_operation_status(other, ddl).await,
        Err(GatewayError::NotFound(_))
    ));
    assert!(service
        .insert_table_rows(other, "src", vec![])
        .await
        .is_err());
    let second = Client {
        service: service.clone(),
        session: other,
    };
    second.query("CREATE TABLE src (name STRING)").await?;
    assert_eq!(
        second.query("SELECT * FROM src").await?.result_type,
        ResultType::Eos
    );
    assert_eq!(
        c.query("SELECT * FROM src").await?.data,
        [RowData::insert(vec![Int(9)])]
    );
    service.close_session(c.session).await?;
    assert!(service.close_session(c.session).await.is_err());
    assert!(c.page(ddl).await.is_err());
    assert!(c.submit("SELECT * FROM src").await.is_err());
    second
        .query("INSERT INTO src VALUES ('still here')")
        .await?;
    assert_eq!(
        second.query("SELECT name FROM src").await?.data[0].fields,
        [string("still here")]
    );
    Ok(())
}

#[tokio::test]
async fn scan_pushdown_pruning_and_calc_use_the_right_field_indices() -> GatewayResult<()> {
    let c = Client::new().await?;
    c.query(
        "CREATE TABLE events (unused DOUBLE, customer STRING, amount INT, active BOOLEAN)
        WITH ('connector'='memory')",
    )
    .await?;
    let row = |customer: &str, amount, active| {
        RowData::insert(vec![Double(2.5), string(customer), amount, active])
    };
    c.insert(
        "events",
        vec![
            row("西", Int(3), Boolean(true)),
            row("east", Int(8), Boolean(false)),
            row("north", Null, Boolean(true)),
            row("south", Int(2), Boolean(true)),
            row("invisible", Int(4), Null),
        ],
    )
    .await?;
    let page = c
        .query(
            "SELECT -amount * 2 AS delta, events.customer AS region
        FROM default_catalog.default_database.events
        WHERE active AND NOT (amount <= 2 OR customer = 'east')",
        )
        .await?;
    assert!(page.is_query_result);
    assert_eq!(
        page.schema.columns,
        [
            Column::new("delta", LogicalType::Int),
            Column::new("region", LogicalType::VarChar)
        ]
    );
    assert_eq!(page.data, [RowData::insert(vec![Int(-6), string("西")])]);
    assert_eq!(
        c.query("SELECT COUNT(*) FROM events").await?.data,
        [RowData::insert(vec![BigInt(5)])]
    );
    Ok(())
}

#[tokio::test]
async fn grouped_changes_retract_and_materialize_including_null_keys() -> GatewayResult<()> {
    let c = Client::new().await?;
    c.query("CREATE TABLE sales (region STRING, amount INT)")
        .await?;
    c.query("INSERT INTO sales VALUES ('a', 6), ('a', 2), (NULL, 8), ('a', NULL)")
        .await?;
    let sql = "SELECT region, SUM(amount) AS total, COUNT(*) AS n, COUNT(amount) AS nn,
        MIN(amount) AS lo, MAX(amount) AS hi FROM sales GROUP BY region";
    let op = c
        .service
        .execute_statement(c.session, sql, mode("changelog"))
        .await?;
    let changes = c.page(op).await?;
    let first = vec![string("a"), Int(6), BigInt(1), BigInt(1), Int(6), Int(6)];
    let second = vec![string("a"), Int(8), BigInt(2), BigInt(2), Int(2), Int(6)];
    let third = vec![Null, Int(8), BigInt(1), BigInt(1), Int(8), Int(8)];
    let last = vec![string("a"), Int(8), BigInt(3), BigInt(2), Int(2), Int(6)];
    assert_eq!(
        changes.data,
        [
            RowData::insert(first.clone()),
            RowData::with_kind(UpdateBefore, first),
            RowData::with_kind(UpdateAfter, second.clone()),
            RowData::insert(third.clone()),
            RowData::with_kind(UpdateBefore, second),
            RowData::with_kind(UpdateAfter, last.clone()),
        ]
    );
    assert!(c.service.get_session_config(c.session).await?.is_empty());
    let view = c.query(sql).await?;
    assert_eq!(
        view.schema.columns[1],
        Column::new("total", LogicalType::Int)
    );
    assert_eq!(
        view.schema.columns[2],
        Column::new("n", LogicalType::BigInt).not_null()
    );
    assert_eq!(view.data, [RowData::insert(third), RowData::insert(last)]);
    c.service
        .configure_session(c.session, mode("changelog"))
        .await?;
    assert_eq!(c.query(sql).await?, changes);
    let op = c
        .service
        .execute_statement(c.session, sql, mode("table"))
        .await?;
    assert_eq!(c.page(op).await?, view);
    Ok(())
}

#[tokio::test]
async fn source_changes_remove_extrema_and_delete_the_last_group() -> GatewayResult<()> {
    let c = Client::new().await?;
    c.query("CREATE TABLE t (k INT, v BIGINT)").await?;
    let row = |kind, k, v| RowData::with_kind(kind, vec![Int(k), BigInt(v)]);
    c.insert(
        "t",
        vec![
            row(Insert, 1, 4),
            row(Insert, 1, 11),
            row(Insert, 2, 7),
            row(UpdateBefore, 1, 11),
            row(UpdateAfter, 1, 6),
            row(Delete, 2, 7),
        ],
    )
    .await?;
    let view = c
        .query(
            "SELECT MAX(v), SUM(v * 2) + 1, k + 3, MIN(v), AVG(v)
        FROM t GROUP BY k + 3",
        )
        .await?;
    assert_eq!(
        view.data,
        [RowData::insert(vec![
            BigInt(6),
            BigInt(21),
            Int(4),
            BigInt(4),
            BigInt(5)
        ])]
    );
    let empty = c
        .query("SELECT COUNT(*), SUM(v), MIN(v), AVG(v) FROM t WHERE k < 0")
        .await?;
    assert_eq!(
        empty.data,
        [RowData::insert(vec![BigInt(0), Null, Null, Null])]
    );
    Ok(())
}

#[tokio::test]
async fn tumble_fires_in_event_time_order_at_end_of_input() -> GatewayResult<()> {
    let c = Client::new().await?;
    c.query("CREATE TABLE clicks (k STRING, ts TIMESTAMP(3), v INT)")
        .await?;
    let row = |k, ts, v| RowData::insert(vec![string(k), Timestamp(ts), Int(v)]);
    c.insert(
        "clicks",
        vec![
            row("a", 10000, 3),
            row("a", 9999, 4),
            row("a", 0, 1),
            row("b", 221, 8),
            row("a", -1, 9),
            row("b", 222, -10),
        ],
    )
    .await?;
    let page = c
        .query(
            "SELECT TUMBLE(ts, INTERVAL '10' SECOND) AS w, k, SUM(v) AS total, COUNT(*) AS n
        FROM clicks WHERE v > 0 GROUP BY k, TUMBLE(ts, INTERVAL '10' SECOND)",
        )
        .await?;
    let window =
        |ts, k, total, n| RowData::insert(vec![Timestamp(ts), string(k), Int(total), BigInt(n)]);
    assert_eq!(
        page.schema.columns[0],
        Column::new("w", LogicalType::Timestamp { precision: 3 })
    );
    assert_eq!(
        page.data,
        [
            window(-10000, "a", 9, 1),
            window(0, "a", 5, 2),
            window(0, "b", 8, 1),
            window(10000, "a", 3, 1),
        ]
    );
    let hidden = c
        .query("SELECT SUM(v) FROM clicks GROUP BY TUMBLE(ts, INTERVAL '10' SECOND)")
        .await?;
    assert_eq!(
        hidden.data,
        [9, 3, 3].map(|n| RowData::insert(vec![Int(n)]))
    );
    Ok(())
}

#[tokio::test]
async fn insert_select_publishes_only_final_rows_and_casts_numeric_targets() -> GatewayResult<()> {
    let c = Client::new().await?;
    c.query("CREATE TABLE src (id INT, amount INT)").await?;
    c.query("CREATE TABLE dst (customer INT NOT NULL, total BIGINT)")
        .await?;
    c.query("INSERT INTO src VALUES (1, 7), (1, 8), (2, 12), (3, -2)")
        .await?;
    c.service
        .configure_session(c.session, mode("changelog"))
        .await?;
    let insert = c
        .query("INSERT INTO dst SELECT id, SUM(amount) FROM src WHERE amount > 0 GROUP BY id")
        .await?;
    assert!(!insert.is_query_result);
    assert_eq!(insert.data, [RowData::insert(vec![BigInt(2)])]);
    c.query("INSERT INTO dst SELECT id + 10, amount * 2 FROM src WHERE amount = 12")
        .await?;
    let result = c.query("SELECT * FROM dst").await?;
    let row = |k, sum| RowData::insert(vec![Int(k), BigInt(sum)]);
    assert_eq!(result.data, [row(1, 15), row(2, 12), row(12, 24)]);
    Ok(())
}

#[tokio::test]
async fn failed_statements_preserve_diagnostics_and_never_partially_write() -> GatewayResult<()> {
    let c = Client::new().await?;
    c.query("CREATE TABLE dst (n INT NOT NULL)").await?;
    for (sql, message) in [
        ("CREATE TABLE dst (n BIGINT)", "already exists"),
        ("SELECT * FROM missing", "unknown table"),
        ("INSERT INTO dst VALUES (1), (5 / 0)", "division by zero"),
        ("INSERT INTO dst VALUES (1), (2147483648)", "overflow"),
        ("INSERT INTO dst VALUES (1), (NULL)", "incompatible"),
        ("SELECT FROM", "line 1"),
    ] {
        let id = c.submit(sql).await?;
        assert_eq!(c.service.wait_operation(c.session, id).await?, Error);
        let err = c.page(id).await.unwrap_err();
        assert!(err.to_string().contains(message), "{sql}: {err}");
        assert_eq!(c.service.cancel_operation(c.session, id).await?, Error);
        assert_eq!(c.service.close_operation(c.session, id).await?, Closed);
    }
    assert!(c
        .insert(
            "dst",
            vec![RowData::insert(vec![Int(1)]), RowData::insert(vec![Null])]
        )
        .await
        .is_err());
    let page = c.query("SELECT * FROM dst").await?;
    assert_eq!(page.result_type, ResultType::Eos);
    assert!(page.data.is_empty());
    assert_eq!(
        page.schema.columns,
        [Column::new("n", LogicalType::Int).not_null()]
    );
    Ok(())
}

#[tokio::test]
async fn paging_retries_and_eos_obey_page_tokens() -> GatewayResult<()> {
    let c = Client::new().await?;
    c.query("CREATE TABLE nums (v INT)").await?;
    c.query("INSERT INTO nums VALUES (1), (2), (3), (4), (5)")
        .await?;
    let id = c.submit("SELECT * FROM nums").await?;
    assert_eq!(c.service.wait_operation(c.session, id).await?, Finished);
    let fetch = |token, max| c.service.fetch_results(c.session, id, token, max);
    assert!(fetch(0, 0).await.is_err());
    assert!(fetch(1, 2).await.is_err());
    let first = fetch(0, 2).await?;
    assert_eq!(first.result_type, ResultType::Payload);
    assert_eq!(first.next_token, Some(1));
    assert_eq!(first.data, [1, 2].map(|i| RowData::insert(vec![Int(i)])));
    assert_eq!(first, fetch(0, 100).await?);
    assert!(fetch(0, 1).await.is_err());
    assert_eq!(fetch(1, 1).await?.data, [RowData::insert(vec![Int(3)])]);
    assert!(fetch(0, 2).await.is_err());
    let last = fetch(2, 3).await?;
    assert_eq!(last.data, [4, 5].map(|i| RowData::insert(vec![Int(i)])));
    let end = fetch(last.next_token.unwrap(), 1).await?;
    assert_eq!(end.result_type, ResultType::Eos);
    assert_eq!(end.next_token, None);
    assert_eq!(end.schema, first.schema);
    assert!(end.data.is_empty());
    assert_eq!(end, fetch(3, 1).await?);
    assert_eq!(c.service.cancel_operation(c.session, id).await?, Finished);
    assert_eq!(c.service.close_operation(c.session, id).await?, Closed);
    assert!(matches!(fetch(3, 1).await, Err(GatewayError::NotFound(_))));
    Ok(())
}

#[tokio::test]
async fn pending_operation_returns_not_ready_and_can_be_canceled_or_closed() -> GatewayResult<()> {
    let c = Client::new().await?;
    let service = &c.service;
    // No yield to the worker between submission and cancellation on this runtime.
    let id = c.submit("CREATE TABLE skipped (n INT)").await?;
    assert_eq!(service.get_operation_status(c.session, id).await?, Pending);
    let page = service.fetch_results(c.session, id, 0, 1).await?;
    assert_eq!(page.result_type, ResultType::NotReady);
    assert_eq!(page.next_token, Some(0));
    assert_eq!(service.cancel_operation(c.session, id).await?, Canceled);
    assert_eq!(service.wait_operation(c.session, id).await?, Canceled);
    assert!(c.page(id).await.is_err());
    assert_eq!(service.close_operation(c.session, id).await?, Closed);
    assert!(service.get_operation_status(c.session, id).await.is_err());
    let id = c.submit("CREATE TABLE skipped (n INT)").await?;
    assert_eq!(service.close_operation(c.session, id).await?, Closed);
    c.query("CREATE TABLE skipped (n INT)").await?;
    Ok(())
}

#[tokio::test]
async fn cancel_running_insert_does_not_publish_rows() -> GatewayResult<()> {
    let c = Client::new().await?;
    c.query("CREATE TABLE src (v INT)").await?;
    c.query("CREATE TABLE dst (v INT)").await?;
    c.insert("src", vec![RowData::insert(vec![Int(1)]); 8192])
        .await?;
    let id = c.submit("INSERT INTO dst SELECT v FROM src").await?;
    tokio::time::timeout(Duration::from_secs(2), async {
        while c.service.get_operation_status(c.session, id).await.unwrap() == Pending {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        c.service.get_operation_status(c.session, id).await?,
        Running
    );
    assert_eq!(c.service.cancel_operation(c.session, id).await?, Canceled);
    assert_eq!(
        c.query("SELECT * FROM dst").await?.result_type,
        ResultType::Eos
    );
    assert_eq!(
        c.service.get_operation_status(c.session, id).await?,
        Canceled
    );
    Ok(())
}

#[tokio::test]
async fn closing_session_releases_operations_and_wakes_waiters() -> rh_common_error::Result<()> {
    let c = Client::new().await?;
    let op = c.submit("CREATE TABLE events (x INT)").await?;
    let (status, closed) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(
            biased;
            c.service.wait_operation(c.session, op),
            c.service.close_session(c.session)
        )
    })
    .await
    .unwrap();
    closed?;
    assert_eq!(status?, Closed);
    assert!(matches!(
        c.service.get_operation_status(c.session, op).await,
        Err(GatewayError::NotFound(_))
    ));
    Ok(())
}
