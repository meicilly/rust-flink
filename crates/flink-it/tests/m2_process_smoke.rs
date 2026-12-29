use flink_it::cluster_harness::{
    allocate_free_ports, resolve_cluster_binary, resolve_workspace_binary, ProcessClusterHarness,
};
use rh_common_config::Configuration;
use rh_common_error::Result;
use std::{process::Command, time::Duration};

#[test]
fn existing_executable_cannot_mask_a_failed_build() -> Result<()> {
    let name = "flink-jobmanager";
    let binary = resolve_cluster_binary(name)?;
    let test = std::env::current_exe()?;
    assert_eq!(
        binary.parent(),
        test.parent().and_then(std::path::Path::parent)
    );
    assert!(binary.is_file());
    // Same output path, different package. Cargo must reject this target
    // even when another test already resolved the cluster's executable.
    let error = resolve_workspace_binary("flink-it", name).unwrap_err();
    assert!(error.to_string().contains("cargo build"), "{error}");
    Ok(())
}

#[test]
fn jobmanager_and_taskmanager_bootstrap_from_toml() -> Result<()> {
    let mut harness = ProcessClusterHarness::new()?;
    let dir = harness.temp_dir().to_owned();
    let ports = allocate_free_ports(2)?;
    assert_ne!(ports[0], ports[1]);
    assert!(!ports.contains(&0));
    let config = harness.write_config(
        "flink.toml",
        &format!(
            r#"
[log]
level = "info"
[jobmanager.rpc]
address = "127.0.0.1"
port = {}
[taskmanager.rpc]
port = {}
"#,
            ports[0], ports[1]
        ),
    )?;
    let settings = Configuration::load_toml(&config)?;
    assert_eq!(
        settings.get_u64("jobmanager.rpc.port")?,
        Some(ports[0].into())
    );
    assert_eq!(
        settings.get_u64("taskmanager.rpc.port")?,
        Some(ports[1].into())
    );

    let roles = [
        ("flink-jobmanager", "JobManager"),
        ("flink-taskmanager", "TaskManager"),
    ];
    for (name, _) in roles {
        let binary = resolve_cluster_binary(name)?;
        harness.spawn(
            name,
            Command::new(binary).arg(&config).env_remove("RUST_LOG"),
        )?;
    }
    for (name, role) in roles {
        let process = harness.process_mut(name)?;
        let status = process.wait_with_timeout(Duration::from_secs(10))?;
        let logs = process.combined_logs()?;
        assert!(
            status.is_some_and(|exit| exit.success()),
            "{name} did not exit successfully ({status:?})\n{logs}"
        );
        assert!(
            logs.contains(role) && logs.contains("Flink M0 bootstrap complete"),
            "missing bootstrap message for {role}\n{logs}"
        );
    }

    drop(harness);
    assert!(!dir.try_exists()?);
    Ok(())
}

#[cfg(unix)]
#[test]
fn sigkill_and_drop_reap_children() -> Result<()> {
    use std::os::unix::process::ExitStatusExt;

    let mut harness = ProcessClusterHarness::new()?;
    let dir = harness.temp_dir().to_owned();
    let victim = harness.spawn("victim", Command::new("sleep").arg("60"))?;
    let victim_pid = victim.id();
    assert_eq!(victim.wait_with_timeout(Duration::from_millis(10))?, None);
    let survivor = harness.spawn("survivor", Command::new("sleep").arg("60"))?;
    let survivor_pid = survivor.id();
    assert_ne!(victim_pid, survivor_pid);

    let status = harness.sigkill_process("victim")?;
    assert_eq!(status.signal(), Some(9));
    #[cfg(target_os = "linux")]
    assert!(!std::path::Path::new(&format!("/proc/{victim_pid}")).try_exists()?);
    assert_eq!(harness.process_mut("victim")?.try_wait()?, Some(status));
    assert_eq!(harness.process_mut("survivor")?.try_wait()?, None);

    drop(harness);
    #[cfg(target_os = "linux")]
    assert!(!std::path::Path::new(&format!("/proc/{survivor_pid}")).try_exists()?);
    assert!(!dir.try_exists()?);
    Ok(())
}
