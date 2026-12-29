//! Exercise real file-backed checkpoints and recovery after process loss.
#[path = "persistence/cases.rs"]
mod cases;

use cases::Fixture;
use flink_core::OperatorID;
use flink_state::{FsCheckpointStorageAccess, StateBackend};
use flink_state_forst::{ForStStateBackend, ForStStorage, LocalForStFactory};
use flink_state_rocksdb::{RocksDBOptions, RocksDBStateBackend};
use flink_statebackend_changelog::AsyncStateBackendAdapter;
use rh_common_error::Result;
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
};

fn run_fixture<S: StateBackend<i32>>(
    root: PathBuf,
    case: &str,
    factory: impl Fn(&Path) -> S,
) -> Result<()>
where
    S::Keyed: Send + 'static,
{
    let fixture = Fixture {
        storage: Arc::new(FsCheckpointStorageAccess::new(
            Arc::new(LocalFileSystem),
            FsPath::new(root.join("remote")),
            None,
            4096,
            0,
        )),
        factory,
        root,
        incremental: case != "full",
    };
    match case {
        "full" | "incremental" => fixture.materialize_and_rescale(),
        "crc" | "torn" => fixture.damage_tail_and_exit(case == "crc"),
        "recover" => fixture.recover_tail(),
        "verify" => fixture.verify_second_boot(),
        _ => panic!("unknown scenario"),
    }
}

fn run_phase(root: PathBuf, backend: &str, case: &str) -> Result<()> {
    let incremental = case != "full";
    if backend == "rocksdb" {
        run_fixture(root, case, |local| {
            RocksDBStateBackend::embedded(RocksDBOptions {
                local_db_paths: vec![local.to_owned()],
                incremental_checkpoints: incremental,
                ..Default::default()
            })
        })
    } else {
        assert_eq!(backend, "forst");
        let remote = FsPath::new(root.join("remote"));
        run_fixture(root, case, |local| {
            AsyncStateBackendAdapter(
                ForStStateBackend {
                    storage: ForStStorage {
                        local_base_path: FsPath::new(local),
                        remote_base_path: remote.clone(),
                        remote_fs: Arc::new(LocalFileSystem),
                    },
                    memory: Default::default(),
                    factory: LocalForStFactory,
                }
                .with_incremental_checkpoints(incremental),
            )
        })
    }
}

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn run(backend: &str, case: &str) {
    const ROOT: &str = "FLINK_CHANGELOG_TEST_ROOT";
    const PHASE: &str = "FLINK_CHANGELOG_TEST_PHASE";

    if let Some(root) = env::var_os(ROOT) {
        return run_phase(root.into(), backend, &env::var(PHASE).unwrap()).unwrap();
    }

    let path = env::temp_dir().join(format!("flink-changelog-{}", OperatorID::new()));
    fs::create_dir(&path).unwrap();
    let root = TempDir(path);
    if matches!(case, "full" | "incremental") {
        return run_phase(root.0.clone(), backend, case).unwrap();
    }

    // The damage phase exits without running destructors. Only the parent
    // owns the temporary directory, which must survive both restarts.
    let executable = env::current_exe().unwrap();
    let test = std::thread::current();
    for phase in [case, "recover", "verify"] {
        let status = Command::new(&executable)
            .args(["--exact", test.name().unwrap(), "--nocapture"])
            .stdout(Stdio::null())
            .env(ROOT, &root.0)
            .env(PHASE, phase)
            .status()
            .unwrap();
        assert!(status.success(), "{backend} {phase} failed: {status}");
    }
}

#[test]
fn rocksdb_full_materialization_gc_restart_and_rescale() {
    run("rocksdb", "full");
}

#[test]
fn rocksdb_incremental_materialization_gc_restart_and_rescale() {
    run("rocksdb", "incremental");
}

#[test]
fn forst_full_materialization_gc_restart_and_rescale() {
    run("forst", "full");
}

#[test]
fn forst_incremental_materialization_gc_restart_and_rescale() {
    run("forst", "incremental");
}

#[test]
fn rocksdb_torn_delta_after_materialization_survives_two_restarts() {
    run("rocksdb", "torn");
}

#[test]
fn forst_corrupt_delta_crc_after_materialization_survives_two_restarts() {
    run("forst", "crc");
}
