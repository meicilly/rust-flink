use super::*;
use flink_state::{CompletedCheckpointPayload, FsCompletedCheckpointStore};
use std::sync::Arc;

struct Directory(PathBuf);

impl Directory {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("flink-ha-{}", JobID::new())))
    }

    fn ha(&self) -> Result<FileSystemHa> {
        let mut config = Configuration::default();
        config.set("high-availability.storageDir", self.0.display());
        config.set("high-availability.lease-ttl-ms", 60_000);
        Ok(FileSystemHa::configured(&config)?.unwrap())
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn publish(election: Election) -> Result<ActiveLease> {
    election.publish(
        JobID::new(),
        "127.0.0.1:6123".parse().unwrap(),
        "127.0.0.1:8081".parse().unwrap(),
    )
}

#[test]
fn expired_lease_fences_a_live_predecessor() -> Result<()> {
    let tmp = Directory::new();
    let ha = tmp.ha()?;
    let contender = ha.try_elect()?.unwrap();
    assert!(ha.try_elect()?.is_none(), "listener bind must be exclusive");
    let first = publish(contender)?;
    assert!(ha.try_elect()?.is_none());
    let mut lease = ha.leader()?.unwrap();
    assert_eq!(lease.pid, std::process::id());
    assert_eq!(lease.leader_id, format!("jm-{}", lease.pid));
    lease.updated_at_ms -= lease.lease_ttl_ms;
    write_json(&ha.dir.join("leader.json"), &lease)?;
    let second = publish(ha.try_elect()?.unwrap())?;
    assert_ne!(first.session.id, second.session.id);
    assert_eq!(
        first.session.renew().unwrap_err().code(),
        ErrorCode::Fencing
    );
    assert_eq!(
        first.session.remove(JobID::new()).unwrap_err().code(),
        ErrorCode::Fencing
    );
    drop(first);
    assert_eq!(ha.leader()?.unwrap().session_id, second.session.id);
    drop(second);
    assert!(ha.leader()?.is_none());
    Ok(())
}

#[test]
fn persisted_graph_round_trips_generated_ids_and_execution_settings() -> Result<()> {
    let tmp = Directory::new();
    let ha = tmp.ha()?;
    let active = publish(ha.try_elect()?.unwrap())?;
    let session = &active.session;
    let file = JobGraphLoader::from_json(
        r#"{
        "schema_version":1,"job_name":"persistent", "parallelism":2,
        "vertices":[
            {"id":"src","name":"source","values":[7,12,42],"slot_sharing_group":"inputs"},
            {"id":"out","name":"output","parallelism":1,"operator":"max"}
        ],
        "edges":[{"source":"src","target":"out"}],
        "checkpoint":{"interval_ms":250},"restore_savepoint_path":"original",
        "allow_non_restored_state":true
    }"#,
    )?;
    let plan = JobGraphExecution::new(file, 50, 20)?;
    let id = plan.graph.job_id;
    session.save(&plan)?;
    assert!(session.save(&plan).is_err(), "cannot replace a pending job");
    let path = ha.dir.join("jobs").join(format!("{id}.json"));
    assert_eq!(session.jobs()?, std::slice::from_ref(&path));
    let file = session.load(&path)?;
    assert_eq!(file.job_id, Some(id));
    let graph = file.to_job_graph()?;
    assert_eq!(graph.vertices[0].id, plan.graph.vertices[0].id);
    assert_eq!(graph.vertices[1].id, plan.graph.vertices[1].id);
    assert_eq!(
        graph.vertices[0].results[0].id,
        plan.graph.vertices[0].results[0].id
    );
    assert_eq!(
        file.vertices[0].values.as_deref(),
        Some([7, 12, 42].as_slice())
    );
    assert_eq!(
        file.vertices[0].slot_sharing_group.as_deref(),
        Some("inputs")
    );
    assert_eq!(file.vertices[1].operator, crate::VertexOperator::Max);
    assert_eq!(file.checkpoint, plan.checkpoint);
    assert_eq!(file.restore_savepoint_path, plan.restore_savepoint_path);
    assert!(file.allow_non_restored_state);
    let recovered = JobGraphExecution::new(file, 999, 999)?;
    assert_eq!(recovered.spec, plan.spec);
    assert_eq!(recovered.required_slots(), 3);
    assert_eq!(recovered.counter_target, 50);

    // Once a periodic checkpoint has committed, recovery must no longer
    // require the original explicit savepoint to exist.
    let store = FsCompletedCheckpointStore::new(
        Arc::new(LocalFileSystem),
        FsPath::new(ha.checkpoints.join(id.to_string())),
        id,
        2,
    )?;
    store.add_checkpoint_and_subsume_oldest_one(CompletedCheckpointPayload {
        job_id: id,
        checkpoint_id: 4,
        timestamp: 1,
        completion_timestamp: 2,
        operator_states: Default::default(),
    })?;
    assert!(session.load(&path)?.restore_savepoint_path.is_none());
    session.remove(id)?;
    session.remove(id)?;
    assert!(!path.exists());
    assert!(session.jobs()?.is_empty());
    Ok(())
}

#[test]
fn filesystem_config_defaults_and_checkpoint_precedence() -> Result<()> {
    let mut config = Configuration::new();
    assert!(FileSystemHa::configured(&config)?.is_none());
    config.set("high-availability.type", "filesystem");
    let ha = FileSystemHa::configured(&config)?.unwrap();
    assert_eq!(ha.ttl_ms, 2000);
    assert_eq!(ha.checkpoint_dir(), ha.dir.join("checkpoints"));
    config.set("state.checkpoints.dir", "file:///shared/checkpoints");
    assert_eq!(
        checkpoint_dir(&config)?.unwrap(),
        Path::new("/shared/checkpoints")
    );
    config.set("checkpoint.dir", "/preferred");
    assert_eq!(checkpoint_dir(&config)?.unwrap(), Path::new("/preferred"));
    config.set("high-availability.lease-ttl-ms", 0);
    assert!(FileSystemHa::configured(&config).is_err());
    Ok(())
}
