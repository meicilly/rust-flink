//! S3 and S3A support for HTTP endpoints, including MinIO.
pub mod s3_file_system;

pub use s3_file_system::{S3Config, S3FileSystem, S3FileSystemFactory};
