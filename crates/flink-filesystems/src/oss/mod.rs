//! Aliyun Object Storage Service over HTTP.
pub mod oss_file_system;

pub use oss_file_system::{OssConfig, OssFileSystem, OssFileSystemFactory, OssSignatureVersion};
