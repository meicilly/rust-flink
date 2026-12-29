use flink_core::OperatorID;
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};

pub struct Directory(pub FsPath);

impl Directory {
    pub fn new() -> Self {
        Self(FsPath::new(env!("CARGO_MANIFEST_DIR")).join(format!(".test-{}", OperatorID::new())))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = LocalFileSystem.delete(&self.0, true);
    }
}
