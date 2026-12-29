//! Generate a standalone Rust-Flink job or preview its files in memory.
//!
//! ```
//! use flink_quickstart::{QuickstartConfig, QuickstartGenerator, QuickstartTemplate};
//!
//! let config = QuickstartConfig::new("fruit-sales", QuickstartTemplate::DataStreamV2)
//!     .with_rust_flink_workspace("../rust-flink");
//! let files = QuickstartGenerator::render_files(&config)?;
//! assert!(files["src/main.rs"].contains("ExecutionEnvironment::new()"));
//! # Ok::<(), rh_common_error::RhError>(())
//! ```

mod config;
mod generator;
mod template;

pub use config::QuickstartConfig;
pub use generator::{GeneratedProject, QuickstartGenerator};
pub use template::QuickstartTemplate;

use rh_common_error::{ErrorCode, RhError};

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}
