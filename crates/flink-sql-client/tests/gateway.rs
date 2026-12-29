use flink_sql_client::{
    Configuration, Executor, OperationStatus, Result, ResultKind, RowKind, SessionEnvironment,
    RESULT_MODE,
};
use flink_sql_gateway::{FieldValue, RowData, SqlGatewayRestServer, SqlGatewayService};
use serde_json::json;
use std::time::Duration;
use tokio::{net::TcpStream, time::timeout};

fn mode(value: &str) -> Configuration {
    Configuration::from([(RESULT_MODE.into(), value.into())])
}

#[tokio::test]
async fn embedded_empty_schema_paging_diagnostics_and_shutdown() -> Result<()> {
    let mut executor = Executor::embedded(mode("tableau")).await?;
    let endpoint = executor.endpoint();
    assert!(endpoint.starts_with("http://127.0.0.1:"));
    assert_eq!(executor.get_session_config().await?, mode("tableau"));
    let ddl = executor
        .execute("CREATE TABLE t (n INT NOT NULL, s STRING)")
        .await?;
    assert_eq!(ddl.result_kind, ResultKind::Success);
    assert!(!ddl.is_query_result);
    let empty = executor.execute("SELECT * FROM t").await?;
    assert!(empty.data.is_empty());
    assert_eq!(
        empty.columns[0].logical_type,
        json!({"type":"INTEGER","nullable":false})
    );

    let insert = executor
        .execute("INSERT INTO t VALUES (1,'a'),(2,NULL),(3,'汉字'),(4,'d'),(5,'e')")
        .await?;
    assert!(!insert.is_query_result);
    assert_eq!(insert.data[0].fields, [json!(5)]);

    let op = executor
        .execute_statement("SELECT * FROM t", Configuration::new())
        .await?;
    assert_eq!(
        executor.wait_operation(op).await?,
        OperationStatus::Finished
    );
    assert!(executor.fetch_results(op, 0).await.is_err());
    let page = executor.fetch_results(op, 2).await?;
    assert_eq!(page.columns[1].name, "s");
    assert_eq!(
        page.data.iter().map(|r| &r.fields[0]).collect::<Vec<_>>(),
        [&json!(1), &json!(2), &json!(3), &json!(4), &json!(5)]
    );
    assert!(page.data[1].fields[1].is_null());
    assert_eq!(page.data[2].fields[1], "汉字");
    assert_eq!(
        executor.cancel_operation(op).await?,
        OperationStatus::Finished
    );
    assert_eq!(executor.close_operation(op).await?, OperationStatus::Closed);
    assert!(executor
        .get_operation_status(op)
        .await
        .unwrap_err()
        .message
        .contains("404"));

    let error = executor.execute("SELECT * FROM missing").await.unwrap_err();
    assert!(error.message.contains("unknown table missing"), "{error}");
    executor.configure_session(mode("changelog")).await?;
    assert_eq!(executor.get_session_config().await?, mode("changelog"));
    assert_eq!(
        executor
            .execute("SELECT COUNT(*) AS n FROM t")
            .await?
            .data
            .len(),
        9
    );
    executor.reset_session(Some(RESULT_MODE)).await?;
    assert!(executor.get_session_config().await?.is_empty());
    assert_eq!(
        executor
            .execute("SELECT COUNT(*) AS n FROM t")
            .await?
            .data
            .len(),
        1
    );
    executor.close_session().await?;
    assert!(TcpStream::connect(endpoint.trim_start_matches("http://"))
        .await
        .is_err());
    Ok(())
}

#[tokio::test]
async fn remote_session_overrides_keep_the_same_tables_and_handles() -> Result<()> {
    let service = SqlGatewayService::new();
    let server = SqlGatewayRestServer::bind("127.0.0.1:0", service.clone()).await?;
    let endpoint = format!("http://{}/", server.local_addr());
    let mut executor = Executor::open_session(
        &endpoint,
        SessionEnvironment {
            session_name: Some("测试".into()),
            properties: mode("changelog"),
        },
    )
    .await?;
    let sid = executor.session_handle();
    assert_eq!(service.get_session_config(sid).await?, mode("changelog"));
    executor.execute("CREATE TABLE t (n INT)").await?;
    executor.execute("INSERT INTO t VALUES (1),(2),(3)").await?;
    let query = "SELECT SUM(n) AS total FROM t";
    let changes = executor.execute(query).await?;
    assert_eq!(changes.data[1].kind, RowKind::UpdateBefore);
    assert_eq!(changes.data.last().unwrap().fields, [json!(6)]);

    executor.reset_session(None).await?;
    assert!(executor.get_session_config().await?.is_empty());
    assert_eq!(executor.execute(query).await?.data.len(), 1);
    executor.configure_session(mode("changelog")).await?;
    assert_eq!(executor.get_session_config().await?, mode("changelog"));
    let op = executor.execute_statement(query, mode("table")).await?;
    assert_eq!(executor.fetch_results(op, 1).await?.data.len(), 1);
    executor.close_operation(op).await?;
    assert!(service.get_operation_status(sid, op).await.is_err());
    assert_eq!(executor.execute(query).await?, changes);
    assert_eq!(executor.session_handle(), sid);

    executor.close_session().await?;
    assert!(service.get_session_config(sid).await.is_err());
    let other = Executor::connect(&endpoint, Configuration::new()).await?;
    assert!(other.execute(query).await.is_err());
    other.close_session().await?;
    server.shutdown().await
}

#[tokio::test]
async fn cancel_in_flight_then_drop_remote_session_and_embedded_server() -> Result<()> {
    let service = SqlGatewayService::new();
    let server = SqlGatewayRestServer::bind("127.0.0.1:0", service.clone()).await?;
    let endpoint = format!("http://{}", server.local_addr());
    let executor = Executor::connect(&endpoint, Configuration::new()).await?;
    let sid = executor.session_handle();
    executor.execute("CREATE TABLE t (v INT)").await?;
    service
        .insert_table_rows(
            sid,
            "t",
            vec![RowData::insert(vec![FieldValue::Int(7)]); 32_768],
        )
        .await?;
    let op = executor
        .execute_statement(
            "SELECT v, SUM(v), COUNT(*) FROM t GROUP BY v",
            Configuration::new(),
        )
        .await?;
    assert_eq!(
        executor.cancel_operation(op).await?,
        OperationStatus::Canceled
    );
    assert_eq!(
        executor.get_operation_status(op).await?,
        OperationStatus::Canceled
    );
    assert!(executor
        .fetch_results(op, 2)
        .await
        .unwrap_err()
        .message
        .contains("Canceled"));
    assert_eq!(executor.close_operation(op).await?, OperationStatus::Closed);
    drop(executor);
    timeout(Duration::from_secs(3), async {
        while service.get_session_config(sid).await.is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("Drop did not close the remote session");
    server.shutdown().await?;

    let embedded = Executor::embedded(Configuration::new()).await?;
    let endpoint = embedded.endpoint();
    drop(embedded);
    timeout(Duration::from_secs(3), async {
        while TcpStream::connect(endpoint.trim_start_matches("http://"))
            .await
            .is_ok()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("Drop did not shut down the embedded gateway");
    Ok(())
}
