//! Read-only checks for generated files and repository reference pages.

mod repository;

use crate::{DocsBundle, Result};
pub use repository::verify_repo_docs;
use serde::{Deserialize, Serialize};
use std::{
    fmt, fs, io,
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DriftKind {
    MissingFile,
    Unreadable,
    InvalidJson,
    InvalidFormat,
    ContentMismatch,
    MetadataMismatch,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct DriftIssue {
    pub path: PathBuf,
    pub kind: DriftKind,
    pub message: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriftReport {
    pub checked_files: usize,
    pub issues: Vec<DriftIssue>,
}

impl DriftReport {
    pub fn is_clean(&self) -> bool {
        self.issues.is_empty()
    }

    pub fn merge(&mut self, other: Self) {
        self.checked_files += other.checked_files;
        self.issues.extend(other.issues);
        self.issues.sort();
    }

    fn issue(&mut self, path: &Path, kind: DriftKind, message: impl Into<String>) {
        self.issues.push(DriftIssue {
            path: path.into(),
            kind,
            message: message.into(),
        });
    }

    fn read(&mut self, root: &Path, path: &Path) -> Option<String> {
        self.checked_files += 1;
        match fs::read_to_string(root.join(path)) {
            Ok(text) => Some(text),
            Err(e) => {
                let (kind, message) = match e.kind() {
                    io::ErrorKind::NotFound => (DriftKind::MissingFile, "missing file".to_owned()),
                    io::ErrorKind::InvalidData => {
                        (DriftKind::InvalidFormat, "invalid UTF-8".to_owned())
                    }
                    _ => (DriftKind::Unreadable, e.to_string()),
                };
                self.issue(path, kind, message);
                None
            }
        }
    }
}

impl fmt::Display for DriftReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "{} file(s) checked, {} drift issue(s)",
            self.checked_files,
            self.issues.len()
        )?;
        for issue in &self.issues {
            writeln!(
                f,
                "- {} [{:?}] {}",
                issue.path.display(),
                issue.kind,
                issue.message
            )?;
        }
        Ok(())
    }
}

fn first_difference(expected: &str, actual: &str) -> String {
    fn preview(line: Option<&str>) -> String {
        match line {
            None => "<EOF>".into(),
            Some(line) => {
                let mut chars = line.chars();
                let mut sample = chars.by_ref().take(120).collect::<String>();
                if chars.next().is_some() {
                    sample.push('…');
                }
                format!("{sample:?}")
            }
        }
    }
    let mut left = expected.split_inclusive('\n');
    let mut right = actual.split_inclusive('\n');
    for line in 1.. {
        let pair = (left.next(), right.next());
        if pair.0 != pair.1 {
            return format!(
                "line {line}, expected {}, found {}",
                preview(pair.0),
                preview(pair.1)
            );
        }
        if pair == (None, None) {
            break;
        }
    }
    String::new()
}

/// Compare exact UTF-8 contents, including whitespace and the final newline.
/// Only files in the selected bundle are checked. Unrelated files are ignored.
/// A missing or malformed file is reported alongside the other differences.
pub fn check_drift(expected: &DocsBundle, output_dir: &Path) -> Result<DriftReport> {
    let mut report = DriftReport::default();
    for artifact in &expected.artifacts {
        artifact.destination(output_dir)?;
        let path = &artifact.path;
        let Some(actual) = report.read(output_dir, path) else {
            continue;
        };
        match path.extension().and_then(|s| s.to_str()) {
            Some("json") => match serde_json::from_str::<serde_json::Value>(&actual) {
                Err(e) => {
                    report.issue(path, DriftKind::InvalidJson, format!("invalid JSON at {e}"));
                    continue;
                }
                Ok(value) if !value.is_object() => {
                    report.issue(path, DriftKind::InvalidFormat, "expected a JSON object");
                    continue;
                }
                _ => {}
            },
            Some("md")
                if !actual.starts_with("# ")
                    || !actual.lines().any(|l| l.starts_with("| --- |")) =>
            {
                report.issue(
                    path,
                    DriftKind::InvalidFormat,
                    "expected a Markdown heading and table",
                );
                continue;
            }
            _ => {}
        }
        if actual != artifact.content {
            report.issue(
                path,
                DriftKind::ContentMismatch,
                first_difference(&artifact.content, &actual),
            );
        }
    }
    report.issues.sort();
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn differences_include_line_endings_and_eof() {
        assert!(first_difference("one\ntwo\n", "one\ntwo").contains("line 2"));
        assert!(first_difference("one\n", "one\ntwo\n").contains("<EOF>"));
        assert!(first_difference("a\r\n", "a\n").contains("\\r"));
    }
}
