use flink_end_to_end_tests::{gateway::with_gateway, TestResult};
use flink_sql_client::{CliClient, Executor, OperationStatus, ResultKind, RowKind};
use flink_sql_gateway::{GatewayError, OperationHandle, ResultType, SessionHandle};
use flink_sql_jdbc_driver::{FlinkDriver, SqlType};
use flink_test_utils::TempDirGuard;
use serde_json::json;

#[tokio::test]
async fn cli_writes_and_jdbc_reads_shared_files_through_isolated_sessions() -> TestResult {
    with_gateway(|gateway| async move {
        let workspace = TempDirGuard::new("flink_e2e_sql")?;
        let jdbc = format!("{}?source=reporting", gateway.jdbc_url);
        let (executor, connection) = tokio::try_join!(
            Executor::connect(&gateway.endpoint, Default::default()),
            FlinkDriver::connect(&jdbc, Default::default())
        )?;
        let cli_id = executor.session_handle();
        let jdbc_id = SessionHandle(connection.session_handle());
        assert_ne!(cli_id, jdbc_id);
        assert_eq!(
            gateway.service.get_session_config(jdbc_id).await?["source"],
            "reporting"
        );
        let mut cli = CliClient::new(executor)?;
        let ddl = format!(
            "CREATE TABLE events (id INT NOT NULL, label STRING) WITH
            ('connector'='filesystem', 'path'='file://{}', 'format'='json')",
            workspace.path().join("events").display()
        );
        let mut output = Vec::new();
        cli.execute_script(
            &format!(
                "{ddl}; INSERT INTO events VALUES (1,'east;west'),(2,'南'),(3,NULL);
                      SELECT label FROM events WHERE id = 1;"
            ),
            &mut output,
        )
        .await?;
        assert!(String::from_utf8(output)?.contains("east;west"));

        let statement = connection.create_statement()?;
        let query = "SELECT id, label FROM events";
        let error = statement.execute(query).await.unwrap_err();
        assert!(error.message.contains("unknown table events"), "{error}");
        assert_eq!(statement.execute_update(&ddl).await?, 0);
        cli.close().await?;
        assert!(matches!(
            gateway.service.get_session_config(cli_id).await,
            Err(GatewayError::NotFound(_))
        ));
        assert!(connection.is_valid().await?);

        statement.set_fetch_size(1)?;
        let rows = statement.execute_query(query).await?;
        let meta = rows.meta_data();
        assert_eq!(meta.get_column_count(), 2);
        assert_eq!(meta.get_column_type(1)?, SqlType::Integer);
        assert!(!meta.is_nullable(1)?);
        assert_eq!(meta.get_column_label(2)?, "label");
        let op = OperationHandle(rows.operation_handle());
        let first = gateway.service.fetch_results(jdbc_id, op, 0, 1).await?;
        assert_eq!(first.result_type, ResultType::Payload);
        assert_eq!(first.next_token, Some(1));
        let mut actual = Vec::new();
        while rows.next().await? {
            let id = rows.get_i32("id")?;
            let label = rows.get_string(2)?;
            assert_eq!(rows.was_null(), label.is_none());
            actual.push((id, label));
        }
        actual.sort();
        assert_eq!(
            actual,
            [
                (1, Some("east;west".into())),
                (2, Some("南".into())),
                (3, None)
            ]
        );
        rows.close().await?;
        assert!(matches!(
            gateway.service.get_operation_status(jdbc_id, op).await,
            Err(GatewayError::NotFound(_))
        ));
        statement.close().await?;
        connection.close().await?;
        assert!(matches!(
            gateway.service.get_session_config(jdbc_id).await,
            Err(GatewayError::NotFound(_))
        ));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn executor_fetches_every_page_and_recovers_after_a_failed_operation() -> TestResult {
    with_gateway(|gateway| async move {
        let client = Executor::connect(&gateway.endpoint, Default::default()).await?;
        let session = client.session_handle();
        let ddl = client
            .execute("CREATE TABLE sales (units INT NOT NULL)")
            .await?;
        assert_eq!(ddl.result_kind, ResultKind::Success);
        let inserted = client
            .execute("INSERT INTO sales VALUES (2),(4),(8)")
            .await?;
        assert_eq!(inserted.data[0].fields, [json!(3)]);
        let failed = client
            .execute_statement("SELECT * FROM missing", Default::default())
            .await?;
        assert_eq!(client.wait_operation(failed).await?, OperationStatus::Error);
        let error = client.fetch_results(failed, 1).await.unwrap_err();
        assert!(error.message.contains("unknown table missing"), "{error}");
        assert_eq!(
            client.close_operation(failed).await?,
            OperationStatus::Closed
        );
        assert!(matches!(
            gateway.service.get_operation_status(session, failed).await,
            Err(GatewayError::NotFound(_))
        ));

        let op = client
            .execute_statement("SELECT units FROM sales", Default::default())
            .await?;
        assert_eq!(client.wait_operation(op).await?, OperationStatus::Finished);
        assert!(matches!(
            gateway.service.fetch_results(session, op, 9, 1).await,
            Err(GatewayError::InvalidRequest(_))
        ));
        let result = client.fetch_results(op, 1).await?;
        assert!(result.is_query_result);
        assert_eq!(result.columns[0].name, "units");
        assert_eq!(result.data.len(), 3);
        for (row, units) in result.data.iter().zip([2, 4, 8]) {
            assert_eq!(row.kind, RowKind::Insert);
            assert_eq!(row.fields, [json!(units)]);
        }
        let end = gateway.service.fetch_results(session, op, 3, 1).await?;
        assert_eq!(end.result_type, ResultType::Eos);
        assert_eq!(end.next_token, None);
        client.close_operation(op).await?;
        let total = client
            .execute("SELECT SUM(units) AS total FROM sales")
            .await?;
        assert_eq!(total.data[0].fields, [json!(14)]);
        client.close_session().await?;
        assert!(matches!(
            gateway.service.get_session_config(session).await,
            Err(GatewayError::NotFound(_))
        ));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn jdbc_binds_parameters_and_closing_the_connection_invalidates_open_results() -> TestResult {
    with_gateway(|gateway| async move {
        let connection = FlinkDriver::connect(&gateway.jdbc_url, Default::default()).await?;
        let session = SessionHandle(connection.session_handle());
        let statement = connection.create_statement()?;
        statement
            .execute_update("CREATE TABLE notes (id INT, body STRING)")
            .await?;
        let mut insert = connection.prepare_statement("INSERT INTO notes VALUES (?, ?)")?;
        insert.set_i32(1, 7)?;
        assert!(insert.execute_update().await.is_err());
        insert.set_string(2, "O'Brien?")?;
        assert_eq!(insert.execute_update().await?, 1);
        insert.clear_parameters()?;
        insert.set_i32(1, 8)?;
        insert.set_null(2)?;
        assert_eq!(insert.execute_update().await?, 1);
        insert.close().await?;
        let rows = statement.execute_query("SELECT * FROM notes").await?;
        assert!(rows.next().await?);
        assert_eq!(rows.get_i32(1)?, 7);
        assert_eq!(rows.get_string("body")?.as_deref(), Some("O'Brien?"));
        assert!(rows.get_i32(0).is_err());
        let op = OperationHandle(rows.operation_handle());
        connection.close().await?;
        assert!(connection.is_closed() && statement.is_closed() && rows.is_closed());
        assert!(rows.next().await.is_err());
        assert!(connection.create_statement().is_err());
        assert!(matches!(
            gateway.service.get_operation_status(session, op).await,
            Err(GatewayError::NotFound(_))
        ));
        assert!(matches!(
            gateway.service.get_session_config(session).await,
            Err(GatewayError::NotFound(_))
        ));
        Ok(())
    })
    .await
}
