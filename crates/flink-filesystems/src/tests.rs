use super::*;
use rh_common_error::ErrorCode;
use std::{
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Barrier,
    },
    thread,
};
use WriteMode::{NoOverwrite, Overwrite};

struct TempDir(PathBuf);

impl TempDir {
    fn create() -> Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("flink-fs-test-{}-{id}", std::process::id()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }

    fn uri(&self) -> String {
        #[cfg(windows)]
        return format!(
            "file:///{}",
            self.0.display().to_string().replace('\\', "/")
        );
        #[cfg(not(windows))]
        format!("file://{}", self.0.display())
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn both(check: impl Fn(&dyn FileSystem, &Path) -> Result<()>) -> Result<()> {
    let temp = TempDir::create()?;
    let registry = FileSystemRegistry::new();
    for uri in [temp.uri(), "mem://bucket/test".into()] {
        let (fs, root) = registry.resolve(&uri)?;
        fs.mkdirs(&root)?;
        check(fs.as_ref(), &root)?;
    }
    Ok(())
}

#[test]
fn parse_paths_and_authorities() -> Result<()> {
    for (uri, scheme, authority, path) in [
        ("relative file", "file", None, "relative file"),
        ("/var/log/flink", "file", None, "/var/log/flink"),
        (r"C:\work\log", "file", None, r"C:\work\log"),
        ("file:///tmp/x", "file", None, "/tmp/x"),
        ("file:/tmp/x", "file", None, "/tmp/x"),
        ("FILE://localhost/tmp/x", "file", None, "/tmp/x"),
        ("mem:///x", "mem", None, "/x"),
        (
            "HDFS://NameNode:8020/a",
            "hdfs",
            Some("NameNode:8020"),
            "/a",
        ),
        ("s3://bucket", "s3", Some("bucket"), "/"),
        ("oss://b/a//B", "oss", Some("b"), "/a//B"),
        ("my.fs+v-1://a/b", "my.fs+v-1", Some("a"), "/b"),
    ] {
        let parsed: Path = uri.parse()?;
        assert_eq!(
            (parsed.scheme(), parsed.authority(), parsed.path()),
            (scheme, authority, path)
        );
        assert_eq!(Path::parse(&parsed.to_string())?, parsed);
    }
    Ok(())
}

#[test]
fn reject_invalid_paths_and_scheme_mismatches() -> Result<()> {
    for input in [
        "",
        "a\0b",
        "://host",
        "1x://bad",
        "s_3://bad",
        "file://remote/tmp",
        "s3://bad host/x",
    ] {
        assert_eq!(Path::parse(input).unwrap_err().code, ErrorCode::Config);
    }
    let remote = Path::parse("mem:///file")?;
    let local = Path::parse("relative")?;
    let mem = MemoryFileSystem::default();
    assert!(LocalFileSystem.exists(&remote).is_err());
    assert!(mem.read(&local).is_err());
    assert!(mem.rename_atomic(&remote, &local, Overwrite).is_err());
    assert!(remote.to_local().is_err());
    Ok(())
}

#[test]
fn bare_and_qualified_local_paths_share_the_stream_backend() -> Result<()> {
    use rh_common_fs::FileSystem as _;
    let tmp = TempDir::create()?;
    let registry = FileSystemRegistry::default();
    let bare = tmp.0.join("bytes").display().to_string();
    let (local, path) = registry.resolve(&bare)?;
    assert_eq!(local.scheme(), "file");
    local.write(&path, &[0, 255], NoOverwrite)?;
    let qualified = Path::parse(&tmp.uri())?.join("bytes")?;
    assert_eq!(local.read(&qualified)?, [0, 255]);
    assert!(rh_common_fs::LocalFileSystem.exists(&qualified.to_local()?)?);
    Ok(())
}

#[test]
fn crud_and_file_status() -> Result<()> {
    both(|fs, root| {
        let file = root.join("new/bytes")?;
        assert!(!fs.exists(&file)?);
        assert!(fs.read(&file).is_err());
        assert!(fs.stat(&file).is_err());
        assert!(fs.list_status(&file).is_err());
        fs.write(&file, &[0, 255, 3], NoOverwrite)?;
        assert!(fs.exists(&file)?);
        let status = fs.stat(&file)?;
        assert_eq!(status.path, file);
        assert_eq!(status.len, 3);
        assert!(!status.is_dir);
        assert!(status.modified_time_ms > 0);
        assert_eq!(fs.list_status(&file)?, [status]);
        assert!(fs.write(&file, b"lost", NoOverwrite).is_err());
        assert_eq!(fs.read(&file)?, [0, 255, 3]);
        fs.write(&file, b"", Overwrite)?;
        assert_eq!(fs.stat(&file)?.len, 0);
        fs.delete(&file, false)?;
        assert!(!fs.exists(&file)?);
        assert!(fs.delete(&file, false).is_err());
        Ok(())
    })
}

#[test]
fn lists_immediate_children_and_deletes_only_the_requested_tree() -> Result<()> {
    both(|fs, root| {
        let dir = root.join("nested")?;
        let sub = dir.join("a/sub")?;
        fs.mkdirs(&sub)?;
        fs.mkdirs(&sub)?;
        let child = dir.join("b")?;
        let sibling = root.join("nested-other")?;
        fs.write(&child, b"hello", NoOverwrite)?;
        fs.write(&sibling, b"keep", NoOverwrite)?;
        let listing = fs.list_status(&dir)?;
        assert_eq!(listing, [fs.stat(&dir.join("a")?)?, fs.stat(&child)?]);
        assert!(listing[0].is_dir);
        assert_eq!(listing[0].len, 0);
        assert!(fs.list_status(&sub)?.is_empty());
        fs.delete(&sub, false)?;
        assert!(fs.delete(&dir, false).is_err());
        assert!(fs.exists(&child)?);
        fs.delete(&dir, true)?;
        assert!(!fs.exists(&child)?);
        assert_eq!(fs.list_status(root)?, [fs.stat(&sibling)?]);
        Ok(())
    })
}

#[test]
fn directory_file_conflicts_preserve_data() -> Result<()> {
    both(|fs, root| {
        let file = root.join("file")?;
        fs.write(&file, b"keep", NoOverwrite)?;
        assert!(fs.mkdirs(&file).is_err());
        assert!(fs.write(&file.join("nested")?, b"", Overwrite).is_err());
        assert!(fs.write(root, b"", Overwrite).is_err());
        assert!(fs.write_atomic(root, b"", Overwrite).is_err());
        assert!(fs.read(root).is_err());
        assert!(fs.rename_atomic(&file, root, Overwrite).is_err());
        assert_eq!(fs.read(&file)?, b"keep");
        Ok(())
    })
}

#[test]
fn atomic_publication_and_conflict_leave_no_temporary_files() -> Result<()> {
    both(|fs, root| {
        let parent = root.join("missing")?;
        let path = parent.join("checkpoint")?;
        fs.write_atomic(&path, b"original", NoOverwrite)?;
        assert!(fs.write_atomic(&path, b"conflict", NoOverwrite).is_err());
        assert_eq!(fs.read(&path)?, b"original");
        fs.write_atomic(&path, b"new", Overwrite)?;
        assert_eq!(fs.read(&path)?, b"new");
        assert_eq!(fs.list_status(&parent)?, [fs.stat(&path)?]);
        Ok(())
    })
}

#[test]
fn atomic_replace_keeps_an_open_checkpoint_reader_on_the_previous_file() -> Result<()> {
    use rh_common_fs::FileSystem as _;
    use std::io::Read;

    let temp = TempDir::create()?;
    let path = Path::parse(&temp.uri())?.join("checkpoint")?;
    LocalFileSystem.write_atomic(&path, b"first version", NoOverwrite)?;
    let mut before = rh_common_fs::LocalFileSystem.open(&path.to_local()?)?;
    LocalFileSystem.write_atomic(&path, b"second", Overwrite)?;
    let mut bytes = Vec::new();
    before.read_to_end(&mut bytes)?;
    assert_eq!(bytes, b"first version");
    assert_eq!(LocalFileSystem.read(&path)?, b"second");
    Ok(())
}

#[test]
fn concurrent_atomic_creates_have_one_winner() -> Result<()> {
    both(|fs, root| {
        let dst = root.join("target")?;
        let barrier = Barrier::new(8);
        let winners = thread::scope(|scope| {
            let tasks: Vec<_> = (0u8..8)
                .map(|id| {
                    let (barrier, dst) = (&barrier, &dst);
                    scope.spawn(move || {
                        barrier.wait();
                        fs.write_atomic(dst, &[id; 1024], NoOverwrite).map(|()| id)
                    })
                })
                .collect();
            tasks
                .into_iter()
                .filter_map(|task| task.join().unwrap().ok())
                .collect::<Vec<_>>()
        });
        assert_eq!(winners.len(), 1);
        assert_eq!(fs.read(&dst)?, [winners[0]; 1024]);
        assert_eq!(fs.list_status(root)?.len(), 1);
        Ok(())
    })
}

#[test]
fn atomic_rename_collision_overwrite_and_missing_source() -> Result<()> {
    both(|fs, root| {
        let src = root.join("src")?;
        let dst = root.join("dst")?;
        fs.write(&src, b"original", NoOverwrite)?;
        fs.rename_atomic(&src, &dst, NoOverwrite)?;
        assert!(!fs.exists(&src)?);
        fs.write(&src, b"replacement", NoOverwrite)?;
        assert!(fs.rename_atomic(&src, &dst, NoOverwrite).is_err());
        assert_eq!(fs.read(&src)?, b"replacement");
        assert_eq!(fs.read(&dst)?, b"original");
        fs.rename_atomic(&src, &dst, Overwrite)?;
        assert!(!fs.exists(&src)?);
        assert_eq!(fs.read(&dst)?, b"replacement");
        for mode in [NoOverwrite, Overwrite] {
            assert_eq!(
                fs.rename_atomic(&src, &dst, mode).unwrap_err().code,
                ErrorCode::Io
            );
            assert!(fs.rename_atomic(&src, &src, mode).is_err());
        }
        assert_eq!(fs.read(&dst)?, b"replacement");
        assert!(fs
            .rename_atomic(&dst, &root.join("missing/file")?, Overwrite)
            .is_err());
        assert!(fs.exists(&dst)?);
        Ok(())
    })
}

#[test]
fn directory_moves_keep_descendants_and_reject_cycles() -> Result<()> {
    both(|fs, root| {
        let dir = root.join("dir")?;
        let dst = root.join("other")?;
        fs.write(&dir.join("a/file")?, b"data", NoOverwrite)?;
        assert!(fs
            .rename_atomic(&dir, &dir.join("a/moved")?, Overwrite)
            .is_err());
        fs.rename_atomic(&dir, &dst, NoOverwrite)?;
        assert!(!fs.exists(&dir)?);
        assert_eq!(fs.read(&dst.join("a/file")?)?, b"data");
        fs.mkdirs(&dir)?;
        assert!(fs.rename_atomic(&dir, &dst, Overwrite).is_err());
        assert!(fs.exists(&dir)?);
        Ok(())
    })
}

#[test]
fn memory_is_shared_per_registry_and_separates_authorities() -> Result<()> {
    let registry = FileSystemRegistry::new();
    let (fs, path) = registry.resolve("mem://one/dir/file")?;
    fs.write(&path, b"data", Overwrite)?;
    let (again, alias) = registry.resolve("MEM://one//./dir/sub/../file")?;
    assert_eq!(again.read(&alias)?, b"data");
    let other = Path::parse("mem://two/dir/file")?;
    assert!(!again.exists(&other)?);
    assert!(fs.rename_atomic(&path, &other, Overwrite).is_err());
    assert!(fs.exists(&path)?);
    assert!(fs.mkdirs(&Path::parse("mem://one/../escape")?).is_err());
    let isolated = FileSystemRegistry::new().get_for_uri("mem://one")?;
    assert!(!isolated.exists(&path)?);
    Ok(())
}

struct MockFactory {
    backend: Arc<MemoryFileSystem>,
    authority: &'static str,
}

impl MockFactory {
    fn new(scheme: &str, authority: &'static str) -> Result<Self> {
        Ok(Self {
            backend: Arc::new(MemoryFileSystem::with_scheme(scheme)?),
            authority,
        })
    }
}

impl FileSystemFactory for MockFactory {
    fn create(&self, path: &Path) -> Result<Arc<dyn FileSystem>> {
        if path.authority() != Some(self.authority) {
            return Err(RhError::new(ErrorCode::Config, "unrecognized authority"));
        }
        Ok(self.backend.clone())
    }
}

#[test]
fn routes_registered_storage_plugins_and_reports_missing_factories() -> Result<()> {
    let registry = FileSystemRegistry::new();
    for (scheme, authority) in [
        ("hdfs", "namenode:8020"),
        ("s3", "bucket"),
        ("oss", "bucket"),
        ("custom+fs", "host"),
    ] {
        let uri = format!("{scheme}://{authority}/key");
        let missing = registry.get_for_uri(&uri).err().unwrap();
        assert_eq!(missing.code, ErrorCode::Config);
        assert!(missing.message.contains(&format!("{scheme}://")));
        let factory = Arc::new(MockFactory::new(scheme, authority)?);
        assert!(registry
            .register_factory(&scheme.to_uppercase(), factory)?
            .is_none());
        let (fs, path) = registry.resolve(&uri)?;
        assert_eq!(fs.scheme(), scheme);
        fs.write(&path, scheme.as_bytes(), NoOverwrite)?;
        assert_eq!(registry.get_for_uri(&uri)?.read(&path)?, scheme.as_bytes());
        assert!(registry
            .get_for_uri(&format!("{scheme}://wrong/key"))
            .is_err());
        assert!(registry.unregister_factory(scheme)?.is_some());
        assert!(registry.get_for_uri(&uri).is_err());
    }
    Ok(())
}

#[test]
fn override_restore_and_reject_invalid_or_misrouted_factories() -> Result<()> {
    let registry = FileSystemRegistry::new();
    let (old, path) = registry.resolve("mem://bucket/file")?;
    old.write(&path, b"old", NoOverwrite)?;
    let replacement = Arc::new(MockFactory::new("mem", "bucket")?);
    assert!(registry
        .register_factory("bad_scheme", replacement.clone())
        .is_err());
    let builtin = registry
        .register_factory("mem", replacement.clone())?
        .unwrap();
    assert!(!registry.get_for_uri("mem://bucket/file")?.exists(&path)?);
    registry.register_factory("MEM", builtin)?;
    assert_eq!(
        registry.get_for_uri("mem://bucket/file")?.read(&path)?,
        b"old"
    );
    registry.register_factory("s3", replacement)?;
    assert!(registry.get_for_uri("s3://bucket/file").is_err());
    Ok(())
}
