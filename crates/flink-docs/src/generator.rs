//! Assemble all reference documents from a single registry snapshot.

use crate::{
    canonical_json, invalid, ConfigOptionsDocGenerator, ConnectorFormatDocGenerator, DocsError,
    ErrorCode, Result,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    path::{Component, Path, PathBuf},
    str::FromStr,
};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DocsFormat {
    Markdown,
    Json,
    #[default]
    All,
}

impl FromStr for DocsFormat {
    type Err = DocsError;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "markdown" => Ok(Self::Markdown),
            "json" => Ok(Self::Json),
            "all" => Ok(Self::All),
            _ => Err(invalid(format!(
                "unknown format {value:?}, expected markdown, json or all"
            ))),
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerateOptions {
    pub format: DocsFormat,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GeneratedArtifact {
    /// A single filename relative to the output directory.
    pub path: PathBuf,
    pub content: String,
}

impl GeneratedArtifact {
    pub(crate) fn destination(&self, directory: &Path) -> Result<PathBuf> {
        let mut components = self.path.components();
        if !matches!(components.next(), Some(Component::Normal(_))) || components.next().is_some() {
            return Err(invalid(format!(
                "invalid artifact path {}",
                self.path.display()
            )));
        }
        Ok(directory.join(&self.path))
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocsBundle {
    pub artifacts: Vec<GeneratedArtifact>,
}

impl DocsBundle {
    fn add(&mut self, path: &str, content: String) {
        self.artifacts.push(GeneratedArtifact {
            path: path.into(),
            content,
        });
    }

    /// Create the output directory and replace only the requested artifacts.
    pub fn write_to(&self, directory: &Path) -> Result<()> {
        let io_error = |path: &Path, error: std::io::Error| {
            DocsError::new(ErrorCode::Io, format!("{}: {error}", path.display()))
        };
        fs::create_dir_all(directory).map_err(|e| io_error(directory, e))?;
        for artifact in &self.artifacts {
            let path = artifact.destination(directory)?;
            if fs::symlink_metadata(&path).is_ok_and(|m| !m.is_file()) {
                return Err(invalid(format!(
                    "expected a regular file at {}",
                    path.display()
                )));
            }
            fs::write(&path, &artifact.content).map_err(|e| io_error(&path, e))?;
        }
        Ok(())
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocsGenerator;

impl DocsGenerator {
    pub fn new() -> Self {
        Self
    }

    /// Markdown emits two tables. JSON emits both structured documents and
    /// `metadata.json`. All emits the union, with no timestamps or local paths.
    pub fn generate(&self, options: &GenerateOptions) -> Result<DocsBundle> {
        let index = ConnectorFormatDocGenerator::new().build_index()?;
        let config = ConfigOptionsDocGenerator::from_index(&index);
        let mut bundle = DocsBundle::default();
        if matches!(options.format, DocsFormat::Markdown | DocsFormat::All) {
            bundle.add("configuration.md", config.to_markdown());
            bundle.add("connectors-formats.md", index.to_markdown());
        }
        if matches!(options.format, DocsFormat::Json | DocsFormat::All) {
            let counts: BTreeMap<_, _> = config
                .sections
                .iter()
                .map(|s| (&s.name, s.options.len()))
                .collect();
            let summary = serde_json::json!({
                "schema_version": 1,
                "section_count": counts.len(),
                "option_count": counts.values().sum::<usize>(),
                "options_by_section": counts,
                "connector_count": index.connectors.len(),
                "connectors": index.connectors.iter().map(|c| &c.identifier).collect::<Vec<_>>(),
                "format_count": index.formats.len(),
                "formats": index.formats.iter().map(|f| &f.identifier).collect::<Vec<_>>(),
            });
            bundle.add("configuration.json", config.to_json()?);
            bundle.add("connectors-formats.json", index.to_json()?);
            bundle.add("metadata.json", canonical_json(&summary)?);
        }
        bundle.artifacts.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(bundle)
    }
}

pub fn generate_docs(options: &GenerateOptions) -> Result<DocsBundle> {
    DocsGenerator::new().generate(options)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_is_the_disjoint_union_of_markdown_and_json() -> Result<()> {
        let all = generate_docs(&GenerateOptions::default())?;
        let mut parts = Vec::new();
        for format in [DocsFormat::Json, DocsFormat::Markdown] {
            let bundle = generate_docs(&GenerateOptions { format })?;
            let extension = if format == DocsFormat::Json {
                "json"
            } else {
                "md"
            };
            for file in &bundle.artifacts {
                assert_eq!(file.path.extension().unwrap(), extension);
                assert!(file.content.ends_with('\n'));
                assert!(!file.content.contains('\r'));
            }
            parts.extend(bundle.artifacts);
        }
        parts.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(all.artifacts, parts);
        assert_eq!(all.artifacts.len(), 5);
        Ok(())
    }
}
