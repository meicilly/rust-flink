//! HDFS access through the WebHDFS REST API.
pub mod hadoop_file_system;

pub use crate::http::TlsConfig;
pub use hadoop_file_system::{HadoopFileSystem, WebHdfsConfig, WebHdfsFileSystemFactory};
pub use WebHdfsFileSystemFactory as HadoopFileSystemFactory;
