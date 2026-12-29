//! Assemble self-contained launchers from shared Bash fragments.
pub(crate) const SCRIPTS: [&str; 7] = [
    "start-cluster.sh",
    "stop-cluster.sh",
    "jobmanager.sh",
    "taskmanager.sh",
    "flink",
    "sql-client.sh",
    "sql-gateway.sh",
];

pub(crate) fn render(name: &str) -> String {
    let mut script = String::from(include_str!("scripts/common.sh"));
    script.push('\n');
    let program = match name {
        "start-cluster.sh" => return script + include_str!("scripts/start-cluster.sh"),
        "stop-cluster.sh" => return script + include_str!("scripts/stop-cluster.sh"),
        "jobmanager.sh" => "flink-jobmanager",
        "taskmanager.sh" => "flink-taskmanager",
        "flink" => "flink",
        "sql-client.sh" => "flink-sql-client",
        "sql-gateway.sh" => "flink-sql-gateway",
        _ => unreachable!("unknown distribution launcher"),
    };
    script.push_str(&format!("program={program}\n"));
    script.push_str(include_str!("scripts/resolve.sh"));
    script.push('\n');
    if matches!(name, "jobmanager.sh" | "taskmanager.sh") {
        script.push_str(include_str!("scripts/manager.sh"));
    } else {
        script.push_str("resolve_binary\nexec \"$binary\" \"$@\"\n");
    }
    script
}
