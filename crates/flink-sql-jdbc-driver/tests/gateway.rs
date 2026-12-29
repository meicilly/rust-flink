use flink_sql_gateway::{OperationHandle, SessionHandle, SqlGatewayRestServer, SqlGatewayService};
use flink_sql_jdbc_driver::{
    ErrorCode, FieldValue, FlinkDriver, LogicalType, OperationStatus, Properties, RestClient,
    Result, RowData, RowKind, SqlType,
};
use std::future::Future;

// Join the server even when assertions inside the client task panic.
async fn with_gateway<F>(test: impl FnOnce(String, SqlGatewayService) -> F) -> Result<()>
where
    F: Future<Output = Result<()>> + Send + 'static,
{
    let service = SqlGatewayService::new();
    let server = SqlGatewayRestServer::bind("127.0.0.1:0", service.clone()).await?;
    let url = format!("jdbc:flink://{}", server.local_addr());
    let outcome = tokio::spawn(test(url, service)).await;
    server.shutdown().await?;
    outcome.unwrap()
}

#[tokio::test]
async fn session_and_statement_lifetimes() -> Result<()> {
    with_gateway(|url, service| async move {
        let client = RestClient::new(&FlinkDriver::parse_url(&url)?);
        let info = client.info().await?;
        assert_eq!(info.product_name, "Apache Flink");
        assert_eq!(info.version, "2.0.0");
        assert_eq!(client.api_versions().await?, ["V2"]);

        let url = format!("{url}/sales%20team/reports?source=a%26b");
        let properties = Properties::from([("parallelism.default".into(), "2".into())]);
        let connection = FlinkDriver::connect(&url, properties).await?;
        let session = SessionHandle(connection.session_handle());
        let opened = service.get_session_config(session).await?;
        assert_eq!(opened["source"], "a&b");
        assert_eq!(opened["parallelism.default"], "2");
        assert_eq!(opened["table.builtin-catalog-name"], "sales team");
        assert_eq!(opened["table.builtin-database-name"], "reports");
        assert!(!connection.is_closed());
        assert!(connection.is_valid().await?);
        assert_eq!(connection.get_catalog().await?, "sales team");
        assert_eq!(connection.get_schema().await?, "reports");
        assert_eq!(
            connection.get_client_info("source").await?.as_deref(),
            Some("a&b")
        );
        assert_eq!(connection.get_client_info("absent").await?, None);
        connection.set_catalog("default_catalog").await?;
        connection.set_schema("default_database").await?;
        assert_eq!(connection.get_catalog().await?, "default_catalog");
        assert_eq!(connection.get_schema().await?, "default_database");
        assert!(connection.set_schema("").await.is_err());
        assert!(connection.set_catalog(" ").await.is_err());

        let statement = connection.create_statement()?;
        let prepared = connection.prepare_statement("SELECT * FROM visits")?;
        statement
            .execute_update("CREATE TABLE visits (region STRING, n INT)")
            .await?;
        statement
            .execute_update("INSERT INTO visits VALUES ('east', 1), ('east', 2)")
            .await?;
        let sql = "SELECT region, SUM(n) AS total FROM visits GROUP BY region";
        let table = statement.execute_query(sql).await?;
        assert!(table.next().await?);
        assert_eq!(table.get_i32("total")?, 3);
        assert!(!table.next().await?);

        // The same statement must pick up changes made after it was created.
        let mode = "sql-client.execution.result-mode";
        connection.set_client_info(mode, "changelog").await?;
        assert_eq!(
            connection.get_client_info(mode).await?.as_deref(),
            Some("changelog")
        );
        statement.set_fetch_size(1)?;
        let changes = statement.execute_query(sql).await?;
        assert!(table.is_closed());
        for (kind, total) in [
            (RowKind::Insert, 1),
            (RowKind::UpdateBefore, 1),
            (RowKind::UpdateAfter, 3),
        ] {
            assert!(changes.next().await?);
            assert_eq!(changes.row_kind(), Some(kind));
            assert_eq!(changes.get_i32(2)?, total);
        }
        assert!(!changes.next().await?);
        let live = prepared.execute_query().await?;
        assert!(live.next().await?);
        connection.close().await?;
        connection.close().await?;
        assert!(connection.is_closed());
        assert!(!connection.is_valid().await?);
        assert!(service.get_session_config(session).await.is_err());
        assert!(
            statement.is_closed()
                && prepared.is_closed()
                && changes.is_closed()
                && live.is_closed()
        );
        assert!(live.get_string(1).is_err());
        assert!(live.next().await.is_err());
        assert!(statement.execute(sql).await.is_err());
        assert!(prepared.execute().await.is_err());
        assert!(connection.create_statement().is_err());
        assert!(connection.prepare_statement(sql).is_err());
        assert!(connection.get_catalog().await.is_err());
        assert!(connection.set_client_info("p", "v").await.is_err());
        statement.close().await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn validity_detects_external_session_expiry() -> Result<()> {
    with_gateway(|url, service| async move {
        let connection = FlinkDriver::connect(&url, Properties::new()).await?;
        assert_eq!(connection.get_catalog().await?, "default_catalog");
        assert_eq!(connection.get_schema().await?, "default_database");
        service
            .close_session(SessionHandle(connection.session_handle()))
            .await?;
        assert!(!connection.is_valid().await?);
        let error = connection
            .create_statement()?
            .execute("CREATE TABLE x (n INT)")
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::State);
        assert!(error.message.contains("Unknown session"));
        connection.close().await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn ddl_insert_paging_metadata_and_limits() -> Result<()> {
    with_gateway(|url, service| async move {
        let connection = FlinkDriver::connect(&url, Properties::new()).await?;
        let session = SessionHandle(connection.session_handle());
        let client = RestClient::new(&FlinkDriver::parse_url(&url)?);
        let stmt = connection.create_statement()?;
        assert!(
            !stmt
                .execute("CREATE TABLE events (id INT NOT NULL, label STRING, active BOOLEAN)")
                .await?
        );
        assert_eq!(stmt.get_update_count()?, 0);
        assert!(stmt.get_result_set().is_err());

        // execute exposes INSERT's SUCCESS_WITH_CONTENT, just as in Flink JDBC.
        assert!(
            stmt.execute("INSERT INTO events VALUES (1, 'one', TRUE)")
                .await?
        );
        let insert = stmt.get_result_set()?;
        assert!(insert.next().await?);
        assert_eq!(insert.get_i64(1)?, 1);
        assert!(stmt.get_update_count().is_err());
        assert_eq!(
            stmt.execute_update(
                "INSERT INTO events VALUES
            (2, NULL, FALSE), (3, '三', NULL), (4, 'four', TRUE), (5, 'five', TRUE)"
            )
            .await?,
            4
        );
        assert!(insert.is_closed());
        assert_eq!(stmt.get_update_count()?, 4);
        assert_eq!(stmt.get_max_rows(), 0);
        stmt.set_fetch_size(2)?;
        assert_eq!(stmt.get_fetch_size(), 2);
        let sql = "SELECT * FROM default_catalog.default_database.events";
        assert!(stmt.execute(sql).await?);
        let rows = stmt.get_result_set()?;
        let op = OperationHandle(rows.operation_handle());
        assert_eq!(
            client.operation_status(session.0, op.0).await?,
            OperationStatus::Finished
        );
        // Only the most recent payload can be replayed. The driver has not
        // prefetched the second page, and the server honored maxRows=2.
        let replay = service.fetch_results(session, op, 0, 2).await?;
        assert_eq!(replay.data.len(), 2);
        assert_eq!(replay.next_token, Some(1));
        let meta = rows.meta_data();
        assert_eq!(meta.get_column_count(), 3);
        assert_eq!(meta.get_column_name(1)?, "id");
        assert_eq!(meta.get_column_label(2)?, "label");
        assert_eq!(meta.logical_type(1)?, &LogicalType::Int);
        assert_eq!(meta.get_column_type(1)?, SqlType::Integer);
        assert_eq!(meta.get_column_type_name(1)?, "INT NOT NULL");
        assert_eq!(meta.get_column_type(2)?, SqlType::VarChar);
        assert_eq!(meta.get_column_type(3)?, SqlType::Boolean);
        assert!(!meta.is_nullable(1)?);
        assert!(meta.is_nullable(2)?);
        assert!(meta.is_signed(1)?);
        assert_eq!(meta.get_column_display_size(1)?, 11);
        assert_eq!(meta.get_precision(1)?, 10);
        assert_eq!(meta.get_scale(1)?, 0);
        assert_eq!(rows.row_kind(), None);
        assert!(rows.get_value(1).is_err());
        for (id, expected) in [Some("one"), None, Some("三"), Some("four"), Some("five")]
            .into_iter()
            .enumerate()
        {
            assert!(rows.next().await?);
            assert_eq!(rows.row_kind(), Some(RowKind::Insert));
            assert_eq!(rows.get_i32(1)?, id as i32 + 1);
            assert!(!rows.was_null());
            assert_eq!(rows.get_string("label")?.as_deref(), expected);
            assert_eq!(rows.was_null(), expected.is_none());
            assert_eq!(rows.get_bool(3)?, matches!(id, 0 | 3 | 4));
            assert_eq!(rows.was_null(), id == 2);
            assert_eq!(stmt.get_result_set()?.get_i64("id")?, id as i64 + 1);
            assert!(rows.get_value(0).is_err());
            assert!(rows.get_value(4).is_err());
            assert!(rows.get_value("unknown").is_err());
            assert!(rows.get_bool(1).is_err());
        }
        assert!(!rows.next().await?);
        assert!(!rows.next().await?);
        assert_eq!(rows.row_kind(), None);
        assert!(rows.get_i32(1).is_err());
        rows.close().await?;
        rows.close().await?;
        assert!(rows.next().await.is_err());
        assert!(service.get_operation_status(session, op).await.is_err());

        stmt.set_max_rows(3)?;
        assert_eq!(stmt.get_max_rows(), 3);
        let limited = stmt.execute_query(sql).await?;
        for id in 1..=3 {
            assert!(limited.next().await?);
            assert_eq!(limited.get_i32("id")?, id);
        }
        assert!(!limited.next().await?);
        let tail = service
            .fetch_results(session, OperationHandle(limited.operation_handle()), 1, 1)
            .await?;
        assert_eq!(tail.data.len(), 1);
        let empty = stmt
            .execute_query("SELECT id AS number FROM events WHERE id < 0")
            .await?;
        assert!(limited.is_closed());
        assert_eq!(empty.meta_data().get_column_label(1)?, "number");
        assert!(!empty.next().await?);
        stmt.close().await?;
        stmt.close().await?;
        assert!(empty.is_closed());
        assert!(stmt.execute_query(sql).await.is_err());
        assert!(stmt.set_fetch_size(5).is_err());
        connection.close().await
    })
    .await
}
#[tokio::test]
async fn reusable_prepared_statements_and_nulls() -> Result<()> {
    with_gateway(|url, _| async move {
        let conn = FlinkDriver::connect(&url, Properties::new()).await?;
        let ddl = conn.create_statement()?;
        ddl.execute_update(
            "CREATE TABLE purchases (
            id INT, note STRING, enabled BOOLEAN, code BIGINT, rate FLOAT, amount DOUBLE
        )",
        )
        .await?;
        let mut insert =
            conn.prepare_statement("INSERT INTO purchases VALUES (?, ?, ?, ?, ?, ?)")?;
        assert_eq!(insert.parameter_count(), 6);
        assert!(insert.set_i32(0, 0).is_err());
        assert!(insert.set_i32(7, 0).is_err());
        assert!(insert.execute_update().await.is_err());
        let text = "O'Brien ?'); DELETE FROM purchases; -- 南";
        insert.set_i32(1, 8)?;
        insert.set_string(2, text)?;
        insert.set_bool(3, true)?;
        insert.set_i64(4, 9_007_199_254_740_993)?;
        insert.set_f32(5, 0.25)?;
        insert.set_f64(6, -1.75)?;
        assert_eq!(insert.execute_update().await?, 1);
        assert_eq!(insert.get_update_count()?, 1);
        insert.clear_parameters()?;
        for index in 1..=6 {
            insert.set_null(index)?;
        }
        assert_eq!(insert.execute_update().await?, 1);
        insert.close().await?;
        assert!(insert.set_bool(3, false).is_err());

        let mut select = conn.prepare_statement(
            "SELECT * FROM purchases
            WHERE note = ? AND enabled = ? AND id = ? -- ignored ?",
        )?;
        assert_eq!(select.parameter_count(), 3);
        select.set_value(1, FieldValue::VarChar(text.to_owned()))?;
        select.set_bool(2, true)?;
        select.set_i32(3, 8)?;
        let rows = select.execute_query().await?;
        assert!(rows.next().await?);
        assert_eq!(rows.get_i32("id")?, 8);
        assert_eq!(rows.get_string(2)?.as_deref(), Some(text));
        assert!(rows.get_bool("enabled")?);
        assert_eq!(rows.get_i64("code")?, 9_007_199_254_740_993);
        assert!(rows.get_i32(4).is_err());
        assert_eq!(rows.get_f32("rate")?, 0.25);
        assert_eq!(rows.get_f64(6)?, -1.75);
        assert!(!rows.next().await?);
        select.set_i32(3, 9)?;
        assert!(select.execute().await?);
        assert!(rows.is_closed());
        assert!(!select.get_result_set()?.next().await?);
        select.cancel().await?;
        select.close().await?;

        let rows = ddl.execute_query("SELECT * FROM purchases").await?;
        assert!(rows.next().await?);
        assert!(rows.next().await?);
        assert_eq!(rows.get_value("id")?, FieldValue::Null);
        assert_eq!(rows.get_i32(1)?, 0);
        assert!(rows.was_null());
        assert_eq!(rows.get_string(2)?, None);
        assert!(rows.was_null());
        assert!(!rows.get_bool(3)?);
        assert!(rows.was_null());
        assert_eq!(rows.get_f64(6)?, 0.0);
        assert!(rows.was_null());
        assert!(!rows.next().await?);
        ddl.close().await?;
        conn.close().await
    })
    .await
}

#[tokio::test]
async fn temporal_values_and_extended_bindings() -> Result<()> {
    with_gateway(|url, service| async move {
        let conn = FlinkDriver::connect(&url, Properties::new()).await?;
        let mut types = conn.prepare_statement("INSERT INTO t VALUES (?, ?, ?, ?, ?)")?;
        types.set_date(1, "2024-02-29")?;
        types.set_time(2, "10:11:12.345")?;
        types.set_timestamp(3, "2024-02-29T10:11:12.123456")?;
        types.set_bytes(4, [0,255,16])?;
        types.set_decimal(5, "-42.10")?;
        assert_eq!(types.render_sql()?, "INSERT INTO t VALUES (DATE '2024-02-29', TIME '10:11:12.345', TIMESTAMP '2024-02-29 10:11:12.123456', X'00FF10', -42.10)");
        assert!(types.set_decimal(5, "1; DROP TABLE t").is_err());
        assert!(types.set_date(1, "2025-02-29").is_err());
        assert!(types.set_time(2, "24:01:00").is_err());
        assert!(types.set_timestamp(3, "2024-02-29 10:11:12' --").is_err());
        types.close().await?;

        // The bounded planner has no TIMESTAMP literal in VALUES. Seed its
        // actual table with the gateway's typed row API and read via REST.
        let stmt = conn.create_statement()?;
        stmt.execute_update("CREATE TABLE moments (ts TIMESTAMP(3))").await?;
        service.insert_table_rows(SessionHandle(conn.session_handle()), "moments",
            [-1, 0, 951_782_400_120].map(|ms| RowData::insert(vec![FieldValue::Timestamp(ms)])).to_vec()
        ).await?;
        stmt.set_fetch_size(1)?;
        let rows = stmt.execute_query("SELECT ts FROM moments").await?;
        assert_eq!(rows.meta_data().get_column_type(1)?, SqlType::Timestamp);
        for ms in [-1, 0, 951_782_400_120] {
            assert!(rows.next().await?);
            assert_eq!(rows.get_timestamp("ts")?, Some(ms));
        }
        assert!(!rows.next().await?);
        stmt.close().await?;
        conn.close().await
    }).await
}

#[tokio::test]
async fn cancel_during_execution_and_after_first_page() -> Result<()> {
    with_gateway(|url, service| async move {
        let conn = FlinkDriver::connect(&url, Properties::new()).await?;
        let stmt = conn.create_statement()?;
        stmt.execute_update(
            "CREATE TABLE src (n INT) WITH (
            'connector' = 'datagen', 'number-of-rows' = '32768', 'seed' = '1'
        )",
        )
        .await?;
        stmt.execute_update("CREATE TABLE dst (n INT)").await?;
        stmt.set_fetch_size(1)?;
        // Poll execution first. cancel queues behind the submission lock, so
        // no timing sleeps or assumptions about the server's port are needed.
        let (query, canceled) = tokio::join!(biased;
            stmt.execute_query("SELECT n FROM src"),
            stmt.cancel()
        );
        canceled?;
        assert_eq!(query.unwrap_err().code(), ErrorCode::Cancelled);
        assert!(!stmt.is_closed());
        let (write, canceled) = tokio::join!(biased;
            stmt.execute_update("INSERT INTO dst SELECT n FROM src"),
            stmt.cancel()
        );
        canceled?;
        assert_eq!(write.unwrap_err().code(), ErrorCode::Cancelled);
        let empty = stmt.execute_query("SELECT * FROM dst").await?;
        assert!(!empty.next().await?, "canceled INSERT was committed");

        stmt.execute_update("INSERT INTO dst VALUES (1), (2)")
            .await?;
        let rows = stmt.execute_query("SELECT * FROM dst").await?;
        assert!(rows.next().await?);
        stmt.cancel().await?;
        assert!(rows.is_closed());
        assert_eq!(rows.next().await.unwrap_err().code(), ErrorCode::Cancelled);
        assert!(service
            .get_operation_status(
                SessionHandle(conn.session_handle()),
                OperationHandle(rows.operation_handle())
            )
            .await
            .is_err());
        stmt.cancel().await?;
        stmt.close().await?;
        conn.close().await
    })
    .await
}

#[tokio::test]
async fn sql_diagnostics_survive_http_and_statement_reuse() -> Result<()> {
    with_gateway(|url, _| async move {
        let conn = FlinkDriver::connect(&url, Properties::new()).await?;
        let stmt = conn.create_statement()?;
        stmt.execute_update("CREATE TABLE t (n INT NOT NULL)")
            .await?;
        for (sql, diagnostic) in [
            ("SELECT * FROM missing_table", "unknown table"),
            ("SELECT FROM", "line 1"),
            ("INSERT INTO t VALUES (1), (1 / 0)", "division by zero"),
            ("INSERT INTO t VALUES (NULL)", "incompatible"),
            ("", "Missing SQL statement"),
        ] {
            let error = stmt.execute(sql).await.unwrap_err();
            assert_eq!(error.code(), ErrorCode::Config, "{error}");
            assert!(error.message.contains(diagnostic), "{sql} returned {error}");
            assert!(stmt.get_result_set().is_err());
        }
        assert!(stmt.execute_update("SELECT * FROM t").await.is_err());
        assert!(stmt
            .execute_query("CREATE TABLE other (n INT)")
            .await
            .is_err());
        let rows = stmt
            .execute_query("SELECT COUNT(*) AS count_rows FROM t")
            .await?;
        assert!(rows.next().await?);
        assert_eq!(rows.get_i64("count_rows")?, 0);
        stmt.close().await?;
        conn.close().await
    })
    .await
}
