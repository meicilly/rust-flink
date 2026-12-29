use flink_sql_gateway::{
    FieldValue, RowData, SessionHandle, SqlGatewayRestServer, SqlGatewayService,
};
use serde_json::{json, Value};
use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

struct Http(SocketAddr);

impl Http {
    async fn exchange(&self, request: &str, expected: u16) -> Value {
        timeout(Duration::from_secs(5), async {
            let mut client = TcpStream::connect(self.0).await.unwrap();
            client.write_all(request.as_bytes()).await.unwrap();
            let mut response = String::new();
            client.read_to_string(&mut response).await.unwrap();
            let (head, body) = response.split_once("\r\n\r\n").unwrap();
            assert!(
                head.starts_with(&format!("HTTP/1.1 {expected} ")),
                "{response}"
            );
            assert!(head.contains("Content-Type: application/json"));
            assert!(head.contains(&format!("Content-Length: {}\r\n", body.len())));
            let value: Value = serde_json::from_str(body).unwrap();
            if expected >= 400 {
                assert!(
                    value["errors"][0].as_str().is_some_and(|s| !s.is_empty()),
                    "{body}"
                );
            }
            value
        })
        .await
        .expect("HTTP request timed out")
    }

    async fn request(&self, method: &str, path: &str, body: &str, expected: u16) -> Value {
        self.exchange(&format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
            self.0, body.len()
        ), expected).await
    }

    async fn get(&self, path: &str) -> Value {
        self.request("GET", path, "", 200).await
    }

    async fn session(&self) -> String {
        let result = self
            .request(
                "POST",
                "/v2/sessions",
                r#"{"sessionName":"网关","properties":{"parallelism.default":"2"}}"#,
                200,
            )
            .await;
        format!("/v2/sessions/{}", result["sessionHandle"].as_str().unwrap())
    }

    async fn submit(&self, session: &str, statement: &str, config: Value) -> String {
        let body = json!({"statement":statement, "executionConfig":config});
        let received = self
            .request(
                "POST",
                &format!("{session}/statements"),
                &body.to_string(),
                200,
            )
            .await;
        format!(
            "{session}/operations/{}",
            received["operationHandle"].as_str().unwrap()
        )
    }

    async fn finished(&self, operation: &str) {
        self.await_status(operation, "FINISHED").await;
    }

    async fn await_status(&self, operation: &str, expected: &str) {
        timeout(Duration::from_secs(3), async {
            loop {
                let status = self.get(&format!("{operation}/status")).await;
                match status["status"].as_str().unwrap() {
                    state if state == expected => break,
                    "INITIALIZED" | "PENDING" | "RUNNING" => tokio::task::yield_now().await,
                    other => panic!("unexpected operation status {other}"),
                }
            }
        })
        .await
        .unwrap();
    }
}

async fn server(service: &SqlGatewayService) -> (SqlGatewayRestServer, Http) {
    let server = SqlGatewayRestServer::bind("127.0.0.1:0", service.clone())
        .await
        .unwrap();
    let http = Http(server.local_addr());
    (server, http)
}

#[tokio::test]
async fn v2_statements_status_paging_cancel_and_close_over_tcp() {
    let service = SqlGatewayService::new();
    let (server, http) = server(&service).await;
    assert_eq!(
        http.get("/v2/info").await,
        json!({"productName":"Apache Flink","version":"2.0.0"})
    );
    let session = http.session().await;
    let sid = session.rsplit('/').next().unwrap().parse().unwrap();
    assert_eq!(
        service.get_session_config(sid).await.unwrap()["parallelism.default"],
        "2"
    );

    let ddl = http
        .submit(
            &session,
            "CREATE TABLE src (id INT NOT NULL, label STRING)",
            json!({}),
        )
        .await;
    let dml = http
        .submit(
            &session,
            "INSERT INTO src VALUES (1, '上海'), (2, NULL), (3, '東京')",
            json!({}),
        )
        .await;
    http.finished(&ddl).await;
    http.finished(&dml).await;
    assert_eq!(
        http.get(&format!("{ddl}/result/0")).await["resultKind"],
        "SUCCESS"
    );
    let inserted = http.get(&format!("{dml}/result/0")).await;
    assert_eq!(inserted["results"]["data"][0]["fields"], json!([3]));
    assert_eq!(inserted["isQueryResult"], false);

    let op = http
        .submit(
            &session,
            "SELECT label, id * 2 AS n FROM src WHERE id > 0",
            json!({"parallelism.default":"1"}),
        )
        .await;
    http.finished(&op).await;
    let first = http.get(&format!("{op}/result/0?maxRows=2")).await;
    assert_eq!(first["resultType"], "PAYLOAD");
    assert_eq!(first["isQueryResult"], true);
    assert_eq!(
        first["results"]["columns"][1],
        json!({
            "name":"n","logicalType":{"type":"INTEGER","nullable":false},"comment":null
        })
    );
    assert_eq!(
        first["results"]["data"],
        json!([
            {"kind":"INSERT","fields":["上海",2]},
            {"kind":"INSERT","fields":[null,4]}
        ])
    );
    assert_eq!(
        first["nextResultUri"],
        format!("{op}/result/1?rowFormat=JSON&maxRows=2")
    );
    let second = http.get(first["nextResultUri"].as_str().unwrap()).await;
    assert_eq!(
        second["results"]["data"],
        json!([{"kind":"INSERT","fields":["東京",6]}])
    );
    let eos = http.get(second["nextResultUri"].as_str().unwrap()).await;
    assert_eq!(eos["resultType"], "EOS");
    assert_eq!(eos["results"]["columns"], first["results"]["columns"]);
    assert_eq!(eos["results"]["data"], json!([]));
    assert!(eos["nextResultUri"].is_null());

    // A late cancel cannot change the terminal state or undo a committed write.
    let cancel = http.request("POST", &format!("{op}/cancel"), "", 200).await;
    assert_eq!(cancel["status"], "FINISHED");
    let close = http
        .request("DELETE", &format!("{op}/close"), "", 200)
        .await;
    assert_eq!(close["status"], "CLOSED");
    http.request("GET", &format!("{op}/status"), "", 404).await;

    let agg = http
        .submit(
            &session,
            "SELECT COUNT(*) FROM src",
            json!({"sql-client.execution.result-mode":"changelog"}),
        )
        .await;
    http.finished(&agg).await;
    let result = http
        .get(&format!("{agg}/result/0?rowFormat=PLAIN_TEXT"))
        .await;
    assert_eq!(
        result["results"]["data"][1],
        json!({"kind":"UPDATE_BEFORE","fields":["1"]})
    );
    assert_eq!(
        result["results"]["data"][4],
        json!({"kind":"UPDATE_AFTER","fields":["3"]})
    );
    assert_eq!(
        http.request("DELETE", &session, "", 200).await["status"],
        "CLOSED"
    );
    http.request("GET", &format!("{ddl}/status"), "", 404).await;
    http.request("DELETE", &session, "", 404).await;
    server.shutdown().await.unwrap();
    assert!(TcpStream::connect(http.0).await.is_err());
}

#[tokio::test]
async fn invalid_requests_missing_handles_and_sql_diagnostics_are_json() {
    let (server, http) = server(&SqlGatewayService::new()).await;
    for invalid in ["{", "[]", r#"{"properties":{"k":1}}"#] {
        http.request("POST", "/v2/sessions", invalid, 400).await;
    }
    let session = http.session().await;
    let statements = format!("{session}/statements");
    for bad in [
        "",
        "{bad}",
        "null",
        "{}",
        r#"{"statement":" "}"#,
        r#"{"statement":"SELECT","executionConfig":[]}"#,
    ] {
        http.request("POST", &statements, bad, 400).await;
    }
    let missing = "00000000-0000-0000-0000-000000000000";
    http.request(
        "POST",
        &format!("/v2/sessions/{missing}/statements"),
        r#"{"statement":"SELECT * FROM t"}"#,
        404,
    )
    .await;
    let absent = format!("{session}/operations/{missing}");
    for (method, suffix) in [
        ("GET", "status"),
        ("GET", "result/0"),
        ("DELETE", "close"),
        ("POST", "cancel"),
    ] {
        http.request(method, &format!("{absent}/{suffix}"), "", 404)
            .await;
    }
    let bad_sql = http
        .submit(&session, "SELECT * FROM unknown", json!({}))
        .await;
    http.await_status(&bad_sql, "ERROR").await;
    let result = http
        .request("GET", &format!("{bad_sql}/result/0"), "", 400)
        .await;
    assert!(result["errors"][0]
        .as_str()
        .unwrap()
        .contains("unknown table"));
    assert_eq!(
        http.get(&format!("{bad_sql}/status")).await["status"],
        "ERROR"
    );
    let op = http
        .submit(&session, "CREATE TABLE t (n INT)", json!({}))
        .await;
    http.finished(&op).await;
    http.request("POST", &format!("{op}/cancel"), "{", 400)
        .await;
    http.request("DELETE", &session, "[]", 400).await;
    for suffix in ["-1", "0?maxRows=0", "0?maxRows=bad", "0?rowFormat=XML", "2"] {
        http.request("GET", &format!("{op}/result/{suffix}"), "", 400)
            .await;
    }
    http.request("GET", "/v1/info", "", 404).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancel_in_flight_over_tcp_and_shutdown_with_idle_client() {
    let service = SqlGatewayService::new();
    let (server, http) = server(&service).await;
    let session = http.session().await;
    let sid: SessionHandle = session.rsplit('/').next().unwrap().parse().unwrap();
    let ddl = http
        .submit(&session, "CREATE TABLE t (n INT)", json!({}))
        .await;
    http.finished(&ddl).await;
    service
        .insert_table_rows(
            sid,
            "t",
            vec![RowData::insert(vec![FieldValue::Int(7)]); 32_768],
        )
        .await
        .unwrap();
    let op = http
        .submit(
            &session,
            "SELECT n, SUM(n), COUNT(*) FROM t GROUP BY n",
            json!({}),
        )
        .await;
    let early = http.get(&format!("{op}/result/0")).await;
    assert_eq!(early["resultType"], "NOT_READY");
    assert_eq!(
        early["nextResultUri"],
        format!("{op}/result/0?rowFormat=JSON")
    );
    let cancel = http.request("POST", &format!("{op}/cancel"), "", 200).await;
    assert_eq!(cancel["status"], "CANCELED");
    assert_eq!(
        http.get(&format!("{op}/status")).await["status"],
        "CANCELED"
    );
    http.request("GET", &format!("{op}/result/0"), "", 400)
        .await;
    http.request("DELETE", &session, "", 200).await;
    let mut idle = TcpStream::connect(http.0).await.unwrap();
    idle.write_all(b"GET /v2/").await.unwrap();
    tokio::task::yield_now().await;
    timeout(Duration::from_secs(2), server.shutdown())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn chunked_json_is_supported_and_ambiguous_http_framing_rejected() {
    let (server, http) = server(&SqlGatewayService::new()).await;
    let header = "POST /v2/sessions HTTP/1.1\r\nHost: localhost\r\n";
    let response = http
        .exchange(
            &format!("{header}Transfer-Encoding: chunked\r\n\r\n1\r\n{{\r\n1\r\n}}\r\n0\r\n\r\n"),
            200,
        )
        .await;
    assert!(response["sessionHandle"].is_string());
    for invalid in [
        "Content-Length: 0\r\nContent-Length: 1",
        "Content-Length: 0\r\nTransfer-Encoding: chunked",
        "Content-Length: -1",
    ] {
        http.exchange(&format!("{header}{invalid}\r\n\r\n"), 400)
            .await;
    }
    http.exchange(&format!("{header}Content-Length: 2000000\r\n\r\n"), 413)
        .await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn timestamp_schema_and_tumble_values_follow_v2_json_format() {
    let service = SqlGatewayService::new();
    let (server, http) = server(&service).await;
    let opened = http
        .request("POST", "/v2/sessions", r#"{"properties":null}"#, 200)
        .await;
    let handle = opened["sessionHandle"].as_str().unwrap();
    let session = format!("/v2/sessions/{handle}");
    let ddl = http
        .submit(&session, "CREATE TABLE dates (ts TIMESTAMP(3))", json!({}))
        .await;
    http.finished(&ddl).await;
    let rows = [-1, 0, 951_782_400_120].map(|ms| RowData::insert(vec![FieldValue::Timestamp(ms)]));
    service
        .insert_table_rows(handle.parse().unwrap(), "dates", rows.into())
        .await
        .unwrap();
    let source = http
        .submit(&session, "SELECT ts FROM dates", json!({}))
        .await;
    http.finished(&source).await;
    let result = http.get(&format!("{source}/result/0")).await;
    assert_eq!(
        result["results"]["data"][0]["fields"][0],
        "1969-12-31T23:59:59.999"
    );
    assert_eq!(
        result["results"]["data"][2]["fields"][0],
        "2000-02-29T00:00:00.12"
    );
    let windows = http.submit(&session,
        "SELECT TUMBLE(ts, INTERVAL '1' DAY) AS w, COUNT(*) FROM dates GROUP BY TUMBLE(ts, INTERVAL '1' DAY)",
        json!({})).await;
    http.finished(&windows).await;
    let result = http.get(&format!("{windows}/result/0")).await;
    assert_eq!(
        result["results"]["columns"][0]["logicalType"],
        json!({"type":"TIMESTAMP_WITHOUT_TIME_ZONE", "nullable":true, "precision":3})
    );
    assert_eq!(
        result["results"]["data"][1]["fields"],
        json!(["1970-01-01T00:00:00", 1])
    );
    server.shutdown().await.unwrap();
}
