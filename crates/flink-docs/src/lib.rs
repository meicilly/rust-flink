//! Generate reproducible configuration tables and a connector and format index.
//!
//! Generation reads the public factory registries and runs entirely in memory.
//! [`DocsBundle::write_to`] is the explicit file-writing step. [`check_drift`]
//! and [`verify_repo_docs`] only read files.
//!
//! ```
//! use flink_docs::{generate_docs, DocsFormat, GenerateOptions};
//!
//! let docs = generate_docs(&GenerateOptions { format: DocsFormat::Markdown })?;
//! assert_eq!(docs.artifacts.len(), 2);
//! assert!(docs.artifacts.iter().any(|a| a.content.contains("jobmanager.rpc.port")));
//! # Ok::<(), flink_docs::DocsError>(())
//! ```
//!
//! ```
//! use flink_docs::{ConfigOptionsDocGenerator, ConnectorFormatDocGenerator};
//!
//! let catalog = ConnectorFormatDocGenerator::new().build_index()?;
//! assert!(catalog.formats.iter().any(|f| f.identifier == "json"));
//! let options = ConfigOptionsDocGenerator::from_index(&catalog);
//! options.validate_defaults("[heartbeat]\ninterval = 250")?;
//! assert!(options.validate_defaults("[heartbeat]\ninterval = 200").is_err());
//! # Ok::<(), flink_docs::DocsError>(())
//! ```

pub mod catalog;
pub mod configuration;
pub mod drift;
pub mod generator;

pub use catalog::{
    ConnectorDocEntry, ConnectorFormatDocGenerator, ConnectorFormatIndex, FormatDocEntry,
};
pub use configuration::{
    scan_config_keys, ConfigOptionMeta, ConfigOptionSection, ConfigOptionType,
    ConfigOptionsDocGenerator,
};
pub use drift::{check_drift, verify_repo_docs, DriftIssue, DriftKind, DriftReport};
pub use generator::{
    generate_docs, DocsBundle, DocsFormat, DocsGenerator, GenerateOptions, GeneratedArtifact,
};
pub use rh_common_error::{ErrorCode, Result, RhError as DocsError};

fn invalid(message: impl Into<String>) -> DocsError {
    DocsError::new(ErrorCode::Config, message)
}

fn canonical_json(value: &impl serde::Serialize) -> Result<String> {
    let error = |e: serde_json::Error| DocsError::new(ErrorCode::Serialization, e.to_string());
    let mut value = serde_json::to_value(value).map_err(error)?;
    value.sort_all_objects();
    let mut text = serde_json::to_string_pretty(&value).map_err(error)?;
    text.push('\n');
    Ok(text)
}

fn cell(text: &str) -> String {
    text.replace('|', "\\|")
        .replace('\r', "\\r")
        .replace('\n', "\\n")
        .replace('\t', "\\t")
}

fn code(text: &str) -> String {
    let text = cell(text);
    if text.contains('`') {
        let width = text.split(|c| c != '`').map(str::len).max().unwrap_or(0) + 1;
        let fence = "`".repeat(width);
        format!("{fence} {text} {fence}")
    } else if text.is_empty() {
        "`\"\"`".into()
    } else {
        format!("`{text}`")
    }
}
