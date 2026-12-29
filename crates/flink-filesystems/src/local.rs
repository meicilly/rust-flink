use crate::{millis, FileStatus, FileSystem, Path, WriteMode};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem as _, FsPath, LocalFileSystem as Local};
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::Path as NativePath,
    sync::atomic::{AtomicU64, Ordering},
};

/// Local I/O uses the same streams and atomic replacement as checkpoint storage.
#[derive(Debug, Default, Clone, Copy)]
pub struct LocalFileSystem;

fn writable_path(path: &Path) -> Result<FsPath> {
    let local = path.to_local()?;
    if let Some(parent) = local.as_path().parent() {
        Local.mkdirs(&FsPath::new(parent))?;
    }
    Ok(local)
}

// A separate exists check followed by rename could overwrite another writer.
// std::fs does not expose the native conditional rename operations.
#[cfg(any(target_os = "linux", target_vendor = "apple"))]
fn rename_new(src: &NativePath, dst: &NativePath) -> io::Result<()> {
    use std::{
        ffi::{c_char, CString},
        os::unix::ffi::OsStrExt,
    };

    unsafe extern "C" {
        #[cfg(target_os = "linux")]
        fn renameat2(
            olddirfd: i32,
            oldpath: *const c_char,
            newdirfd: i32,
            newpath: *const c_char,
            flags: u32,
        ) -> i32;
        #[cfg(target_vendor = "apple")]
        fn renamex_np(oldpath: *const c_char, newpath: *const c_char, flags: u32) -> i32;
    }
    let src = CString::new(src.as_os_str().as_bytes())?;
    let dst = CString::new(dst.as_os_str().as_bytes())?;
    // SAFETY: both NUL-terminated buffers remain live for the duration of the call.
    #[cfg(target_os = "linux")]
    let rc = unsafe {
        const AT_FDCWD: i32 = -100;
        const RENAME_NOREPLACE: u32 = 1;
        renameat2(
            AT_FDCWD,
            src.as_ptr(),
            AT_FDCWD,
            dst.as_ptr(),
            RENAME_NOREPLACE,
        )
    };
    #[cfg(target_vendor = "apple")]
    let rc = unsafe {
        const RENAME_EXCL: u32 = 0x4;
        renamex_np(src.as_ptr(), dst.as_ptr(), RENAME_EXCL)
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(windows)]
fn rename_new(src: &NativePath, dst: &NativePath) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn MoveFileExW(src: *const u16, dst: *const u16, flags: u32) -> i32;
    }
    let wide = |p: &NativePath| p.as_os_str().encode_wide().chain([0]).collect::<Vec<_>>();
    let (from, to) = (wide(src), wide(dst));
    // SAFETY: Path rejects embedded NULs and both UTF-16 buffers live through
    // the call. Zero flags disallow replacement and cross-volume copying.
    if unsafe { MoveFileExW(from.as_ptr(), to.as_ptr(), 0) } == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(not(any(target_os = "linux", target_vendor = "apple", windows)))]
fn rename_new(_: &NativePath, _: &NativePath) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "atomic no-overwrite rename is unavailable on this platform",
    ))
}

fn publish_new(dst: &NativePath, data: &[u8]) -> io::Result<()> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let parent = dst
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(NativePath::new("."));
    let (temp, mut file) = loop {
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let temp = parent.join(format!(".flink-{}-{id}.tmp", std::process::id()));
        if temp.file_name() == dst.file_name() {
            continue;
        }
        match File::create_new(&temp) {
            Ok(file) => break (temp, file),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    };
    let written = file.write_all(data).and_then(|()| file.sync_all());
    drop(file);
    if let Err(e) = written.and_then(|()| rename_new(&temp, dst)) {
        let _ = fs::remove_file(temp);
        return Err(e);
    }
    #[cfg(unix)]
    File::open(parent)?.sync_all()?;
    Ok(())
}

impl FileSystem for LocalFileSystem {
    fn scheme(&self) -> &str {
        "file"
    }

    fn exists(&self, path: &Path) -> Result<bool> {
        Local.exists(&path.to_local()?)
    }

    fn stat(&self, path: &Path) -> Result<FileStatus> {
        let metadata = fs::metadata(path.to_local()?.as_path())?;
        Ok(FileStatus {
            path: path.clone(),
            len: if metadata.is_dir() { 0 } else { metadata.len() },
            is_dir: metadata.is_dir(),
            modified_time_ms: millis(metadata.modified()?),
        })
    }

    fn read(&self, path: &Path) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        Local.open(&path.to_local()?)?.read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    fn write(&self, path: &Path, data: &[u8], mode: WriteMode) -> Result<()> {
        let mut out = Local.create(&writable_path(path)?, mode == WriteMode::Overwrite)?;
        out.write_all(data)?;
        out.flush()?;
        Ok(())
    }

    fn write_atomic(&self, path: &Path, data: &[u8], mode: WriteMode) -> Result<()> {
        let dst = writable_path(path)?;
        match mode {
            WriteMode::Overwrite => Local.atomic_write(&dst, data),
            WriteMode::NoOverwrite => Ok(publish_new(dst.as_path(), data)?),
        }
    }

    fn rename_atomic(&self, src: &Path, dst: &Path, mode: WriteMode) -> Result<()> {
        let (src, dst) = (src.to_local()?, dst.to_local()?);
        match mode {
            WriteMode::Overwrite => Local.rename(&src, &dst),
            WriteMode::NoOverwrite => Ok(rename_new(src.as_path(), dst.as_path())?),
        }
    }

    fn delete(&self, path: &Path, recursive: bool) -> Result<()> {
        Local.delete(&path.to_local()?, recursive)
    }

    fn mkdirs(&self, path: &Path) -> Result<()> {
        Local.mkdirs(&path.to_local()?)
    }

    fn list_status(&self, path: &Path) -> Result<Vec<FileStatus>> {
        let status = self.stat(path)?;
        if !status.is_dir {
            return Ok(vec![status]);
        }
        let mut children = Vec::new();
        for entry in fs::read_dir(path.to_local()?.as_path())? {
            let name = entry?.file_name().into_string().map_err(|_| {
                RhError::new(ErrorCode::Io, format!("non-UTF-8 entry under {path}"))
            })?;
            children.push(self.stat(&path.join(&name)?)?);
        }
        children.sort_unstable_by(|a, b| a.path.cmp(&b.path));
        Ok(children)
    }
}
