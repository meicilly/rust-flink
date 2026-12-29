use flink_sql_gateway::{SqlGatewayRestServer, SqlGatewayService};
use std::{
    io::Write,
    process::{Command, Output, Stdio},
    time::Duration,
};

const INIT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/init.sql");
const FILE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/query.sql");

fn child(args: &[&str], input: &str) -> Output {
    let mut process = Command::new(env!("CARGO_BIN_EXE_flink-sql-client"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    process
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    process.wait_with_output().unwrap()
}

fn success(args: &[&str], input: &str) -> String {
    let output = child(args, input);
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn init_file_and_inline_sql_in_embedded_child() {
    let output = success(
        &[
            "embedded",
            "-D",
            "sql-client.execution.result-mode=tableau",
            "-i",
            INIT,
            "-f",
            FILE,
        ],
        "",
    );
    assert!(
        output.contains("上海;浦东") && output.contains("O'Brien") && output.contains("NULL"),
        "{output}"
    );
    assert!(output.ends_with("3 rows in set\n"));
    assert!(!output.contains("Flink SQL>"));

    let inline = success(
        &[
            "--init",
            INIT,
            "-Dsql-client.execution.result-mode=changelog",
            "-e",
            "INSERT INTO sales VALUES (1, 'a'), (2, 'b'); SELECT COUNT(*) FROM sales",
        ],
        "",
    );
    assert!(inline.ends_with("+I[1]\n-U[1]\n+U[2]\n"), "{inline}");
    let constant = success(
        &["--execute", "SELECT 'a;''b' AS txt; SELECT 2+3 AS n;"],
        "",
    );
    assert!(
        constant.contains("a;'b") && constant.contains("| 5 |"),
        "{constant}"
    );
}

#[test]
fn init_precedes_repl_and_exit_stops_queued_statements() {
    let text = success(&["-i", INIT], "SET;\nINSERT INTO sales\n VALUES (7, '西');\nSELECT * FROM sales; EXIT; SELECT * FROM missing;");
    for part in ["Flink SQL>", "...>", "ready; yes", "| 7 ", "西", "Exiting"] {
        assert!(text.contains(part), "missing {part:?} in {text}");
    }
    assert!(!text.contains("[ERROR]"));
}

#[tokio::test]
async fn binary_connects_to_an_independent_rest_server_with_or_without_subcommand() {
    let server = SqlGatewayRestServer::bind("127.0.0.1:0", SqlGatewayService::new())
        .await
        .unwrap();
    let url = format!("http://{}", server.local_addr());
    let run = tokio::task::spawn_blocking(move || {
        let first = success(
            &["gateway", "--endpoint", &url, "-i", INIT, "--file", FILE],
            "",
        );
        assert!(
            first.contains("上海;浦东") && first.ends_with("3 rows\n"),
            "{first}"
        );
        let second = success(
            &[
                "--endpoint",
                &url,
                "-e",
                "CREATE TABLE t (n INT); INSERT INTO t VALUES (1), (2);
            SET sql-client.execution.result-mode = changelog; SELECT SUM(n) FROM t;",
            ],
            "",
        );
        assert!(second.ends_with("+I[1]\n-U[1]\n+U[3]\n"), "{second}");
    });
    tokio::time::timeout(Duration::from_secs(15), run)
        .await
        .unwrap()
        .unwrap();
    server.shutdown().await.unwrap();
}

#[test]
fn help_version_and_batch_failures_have_correct_exit_status() {
    for flag in ["-h", "--help"] {
        assert!(success(&[flag], "").contains("--endpoint"));
    }
    for flag in ["-V", "--version"] {
        assert!(success(&[flag], "").contains(env!("CARGO_PKG_VERSION")));
    }
    for (args, message) in [
        (vec!["gateway"], "--endpoint"),
        (vec!["-f", "missing-file.sql"], "missing-file.sql"),
        (
            vec!["-i", FILE, "-e", "SELECT 'never';"],
            "unknown table sales",
        ),
        (
            vec!["-e", "SELECT * FROM x; SELECT 'never';"],
            "unknown table x",
        ),
        (vec!["-e", "SELECT 'never"], "Unterminated"),
    ] {
        let output = child(&args, "");
        assert!(!output.status.success(), "{args:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(message),
            "{output:?}"
        );
        assert!(!String::from_utf8_lossy(&output.stdout).contains("never"));
    }
}
