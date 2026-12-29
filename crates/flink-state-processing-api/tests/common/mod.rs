use flink_core::{IntSerializer, JobID, Serializer};
use rh_common_error::Result;
use rh_common_fs::FsPath;
use std::{fs, sync::Arc};

pub struct Directory(pub FsPath);

impl Directory {
    pub fn new() -> Result<Self> {
        let path = FsPath::new(env!("CARGO_MANIFEST_DIR")).join(format!(".test-{}", JobID::new()));
        fs::create_dir(path.as_path())?;
        Ok(Self(path))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(self.0.as_path());
    }
}

pub fn int() -> Serializer<i32> {
    Arc::new(IntSerializer)
}
