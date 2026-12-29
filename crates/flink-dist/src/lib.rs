//! Assemble, package and verify standalone Rust-Flink distributions.
//!
//! The target itself is the distribution root. Launchers look for native
//! executables in `FLINK_BIN_DIR` or the bundled `lib/` directory. Both Flink's
//! `config.yaml` and the native cluster's `config.toml` are rendered at assembly
//! time from the same settings.
//!
//! ```no_run
//! use flink_dist::{DistributionArchive, DistributionBuilder, DistributionConfig};
//!
//! let config = DistributionConfig {
//!     binary_source_dir: Some("target/release".into()),
//!     required_binaries: vec!["flink-jobmanager".into(), "flink-taskmanager".into()],
//!     ..Default::default()
//! };
//! let dist = DistributionBuilder::new(config).assemble("rust-flink-2.0.0")?;
//! let archive = DistributionArchive::pack_tar_gz(&dist.root_dir, "rust-flink.tar.gz")?;
//! let root = DistributionArchive::extract_tar_gz(archive.archive_path, "unpacked")?;
//! assert_eq!(DistributionArchive::verify_extracted(root)?, dist.manifest);
//! # Ok::<(), rh_common_error::RhError>(())
//! ```

mod archive;
mod builder;
mod checksum;
mod config;
mod manifest;
mod paths;
mod scripts;

pub use archive::{ArchiveInfo, DistributionArchive};
pub use builder::{AssembledDistribution, DistributionBuilder};
pub use config::DistributionConfig;
pub use manifest::{DistributionManifest, ManifestFileEntry};

use rh_common_error::{ErrorCode, RhError};

const DIRECTORIES: [&str; 5] = ["bin", "conf", "lib", "examples", "log"];
const MANIFEST: &str = "manifest.json";

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

fn io_error(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Io, message)
}
