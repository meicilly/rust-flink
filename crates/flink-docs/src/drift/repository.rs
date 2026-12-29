use super::{DriftKind, DriftReport};
use crate::{
    scan_config_keys, ConfigOptionMeta, ConfigOptionsDocGenerator, ConnectorFormatDocGenerator,
    ConnectorFormatIndex, Result,
};
use std::{collections::BTreeSet, path::Path};

const CONFIG: &str = "docs/deployment/config.md";
const CONNECTORS: &str = "docs/connectors/table/overview.md";
const FORMATS: &str = "docs/connectors/table/formats/overview.md";

// This page describes the original table connectors plus the SQL Gateway's
// own memory table. DataStream-only sources and later registrations are still
// included in the generated index. Validate additional tables when present.
const TABLE_CONNECTORS: &[&str] = &["datagen", "filesystem", "hbase", "jdbc", "kafka"];

/// Check the reference tables, factory bindings and the introductory TOML
/// example. When a checkout includes `crates/`, also check the process and
/// state keys against the Rust consumers. A docs-only copy is sufficient for
/// checking edited pages in isolation.
pub fn verify_repo_docs(repo_root: &Path) -> Result<DriftReport> {
    let index = ConnectorFormatDocGenerator::new().build_index()?;
    let config = ConfigOptionsDocGenerator::from_index(&index);
    let mut report = DriftReport::default();
    for file in [CONFIG, CONNECTORS, FORMATS] {
        let path = Path::new(file);
        let Some(doc) = report.read(repo_root, path) else {
            continue;
        };
        let mut page = Page {
            path,
            doc: &doc,
            report: &mut report,
        };
        match file {
            CONFIG => page.configuration(&config),
            CONNECTORS => page.connectors(&index),
            FORMATS => page.formats(&index),
            _ => unreachable!(),
        }
    }
    if repo_root.join("crates").is_dir() {
        for (name, file) in [
            ("core", "crates/flink-cluster/src/lib.rs"),
            (
                "state.backend.spillable",
                "crates/flink-statebackend-heap-spillable/src/config.rs",
            ),
            (
                "state.backend.rocksdb",
                "crates/flink-state-rocksdb/src/rocksdb_configurable_options.rs",
            ),
            (
                "state.backend.forst",
                "crates/flink-state-forst/src/forst_configurable_options.rs",
            ),
        ] {
            let path = Path::new(file);
            report.checked_files += 1;
            let keys = match scan_config_keys(&repo_root.join(path)) {
                Ok(keys) => keys,
                Err(error) => {
                    let kind = if repo_root.join(path).exists() {
                        DriftKind::Unreadable
                    } else {
                        DriftKind::MissingFile
                    };
                    report.issue(path, kind, error.message);
                    continue;
                }
            };
            for section in &config.sections {
                if section.name == name
                    || (section.name == "state.backend"
                        && matches!(name, "state.backend.rocksdb" | "state.backend.forst"))
                {
                    for key in section.options.iter().flat_map(ConfigOptionMeta::keys) {
                        if !keys.contains(key) {
                            report.issue(
                                path,
                                DriftKind::MetadataMismatch,
                                format!("missing source key {key}"),
                            );
                        }
                    }
                }
            }
        }
    }
    report.issues.sort();
    Ok(report)
}

fn spans(line: &str) -> impl Iterator<Item = &str> {
    line.split('`').skip(1).step_by(2)
}

fn rows(text: &str) -> impl Iterator<Item = Vec<&str>> {
    let mut fenced = false;
    text.lines().filter_map(move |line| {
        let line = line.trim();
        if line.starts_with("```") {
            fenced = !fenced;
        }
        if fenced {
            return None;
        }
        let body = line.strip_prefix('|')?.strip_suffix('|')?;
        Some(body.split('|').map(str::trim).collect())
    })
}

fn key_cell(cell: &str) -> Option<&str> {
    cell.strip_prefix('`')?.strip_suffix('`')
}

fn default_matches(option: &ConfigOptionMeta, cell: &str) -> bool {
    match option.default_value.as_deref() {
        None => match option.key.as_str() {
            "scan.startup.mode" => spans(cell).eq(["group-offsets", "earliest-offset"]),
            "sink.delivery-guarantee" => cell.starts_with("未设置"),
            "taskmanager.resource-id" => cell == "自动生成",
            "state.backend.spillable.spill-dir" => cell == "系统临时目录",
            "projection" => cell == "全部列",
            _ => matches!(cell, "无" | "未设置"),
        },
        Some("") => cell == "空字符串",
        Some(expected) => {
            let value = cell.strip_suffix(" ms").unwrap_or(cell);
            let value = key_cell(value).unwrap_or(value);
            let value = value
                .strip_prefix('"')
                .and_then(|v| v.strip_suffix('"'))
                .unwrap_or(value);
            value == expected.replace('\r', "\\r").replace('\n', "\\n")
        }
    }
}

struct Page<'a> {
    path: &'a Path,
    doc: &'a str,
    report: &'a mut DriftReport,
}

impl Page<'_> {
    fn mismatch(&mut self, message: impl Into<String>) {
        self.report
            .issue(self.path, DriftKind::MetadataMismatch, message);
    }

    fn check_default(&mut self, group: &str, option: &ConfigOptionMeta, cell: &str) {
        if !default_matches(option, cell) {
            self.mismatch(format!(
                "{group} default for {} expected {:?}, found {cell:?}",
                option.key,
                option.default_value.as_deref().unwrap_or("(none)")
            ));
        }
    }

    fn configuration(&mut self, config: &ConfigOptionsDocGenerator) {
        // Later fenced blocks include an intentionally ambiguous TOML example.
        let example = self
            .doc
            .split_once("```toml")
            .and_then(|(_, s)| s.split_once("```"));
        match example {
            Some((input, _)) => {
                if let Err(error) = config.validate_sample(input) {
                    self.mismatch(format!("invalid introductory TOML example, {error}"));
                }
            }
            None => self.mismatch("missing introductory TOML example"),
        }
        let table: Vec<_> = rows(self.doc).collect();
        for group in &config.sections {
            if group.name != "core" && !group.name.starts_with("state.backend") {
                continue;
            }
            for option in &group.options {
                let key = option.key.as_str();
                // REST and the shared incremental flag are documented in prose.
                if key.starts_with("rest.") || group.name == "state.backend" {
                    if !self.doc.lines().any(|line| {
                        option
                            .keys()
                            .chain(option.default_value.as_deref())
                            .all(|value| spans(line).any(|s| s == value))
                    }) {
                        self.mismatch(format!("missing key, alias or default for {key}"));
                    }
                    continue;
                }
                let mut matches = table.iter().filter(|row| {
                    let key_columns = if row.len() == 4 && key.starts_with("state.backend.") {
                        2
                    } else {
                        1
                    };
                    row.iter()
                        .take(key_columns)
                        .any(|cell| spans(cell).eq(option.keys()))
                });
                let Some(row) = matches.next() else {
                    self.mismatch(format!("missing configuration row for {key}"));
                    continue;
                };
                if matches.next().is_some() {
                    self.mismatch(format!("duplicate configuration row for {key}"));
                }
                let default = match row.as_slice() {
                    [_, ty, default, _, _] if group.name == "core" => {
                        let actual = key_cell(ty).unwrap_or(ty);
                        let ty = match actual {
                            "字符串" | "路径字符串" => "string",
                            other => other,
                        };
                        if ty != option.option_type.as_str() {
                            self.mismatch(format!("incorrect type for {key}, found {actual}"));
                        }
                        default
                    }
                    [_, _, default, _] | [_, default, _] if group.name != "core" => default,
                    _ => {
                        self.mismatch(format!("malformed configuration row for {key}"));
                        continue;
                    }
                };
                self.check_default(&group.name, option, default);
            }
        }
    }

    fn connectors(&mut self, index: &ConnectorFormatIndex) {
        let mut seen = BTreeSet::new();
        for section in self.doc.split("\n### ") {
            let table: Vec<_> = rows(section)
                .filter(|row| row.len() == 4 && key_cell(row[0]).is_some())
                .collect();
            let Some(selector) = table.iter().find(|r| key_cell(r[0]) == Some("connector")) else {
                continue;
            };
            let Some(id) = spans(selector[3]).next() else {
                self.mismatch("missing connector identifier in WITH table");
                continue;
            };
            if id == "memory" {
                continue;
            }
            let Some(entry) = index
                .connectors
                .iter()
                .find(|c| c.identifier == id && (c.table_source || c.table_sink))
            else {
                self.mismatch(format!("unknown table connector {id}"));
                continue;
            };
            if !seen.insert(id) {
                self.mismatch(format!("duplicate connector table for {id}"));
            }
            if let Some(factory) = &entry.factory {
                if !spans(section).any(|s| s == factory) {
                    self.mismatch(format!("missing factory {factory} for {id}"));
                }
            }
            if selector[1] != "是" || selector[2] != "无" {
                self.mismatch(format!("invalid connector selector for {id}"));
            }
            for option in &entry.options {
                let mut matching = table.iter().filter(|r| key_cell(r[0]) == Some(&option.key));
                let Some(row) = matching.next() else {
                    // Lookup options are an extension to the original scan tables.
                    if !option.key.starts_with("lookup.") {
                        self.mismatch(format!("missing {id} option {}", option.key));
                    }
                    continue;
                };
                if matching.next().is_some() {
                    self.mismatch(format!("duplicate {id} option {}", option.key));
                }
                if (row[1] == "是") != option.required {
                    self.mismatch(format!(
                        "incorrect required flag for {id} option {}",
                        option.key
                    ));
                }
                self.check_default(id, option, row[2]);
            }
            for key in table.iter().filter_map(|row| key_cell(row[0])) {
                if key != "connector" && !entry.options.iter().any(|o| o.key == key) {
                    self.mismatch(format!("unknown {id} option {key}"));
                }
            }
        }
        for &id in TABLE_CONNECTORS {
            if !seen.contains(id) {
                self.mismatch(format!("missing connector table for {id}"));
            }
        }
    }

    fn formats(&mut self, index: &ConnectorFormatIndex) {
        let table: Vec<_> = rows(self.doc)
            .filter(|row| row.len() == 3 && key_cell(row[0]).is_some())
            .collect();
        let mut expected = BTreeSet::new();
        for format in &index.formats {
            let id = &format.identifier;
            expected.insert(id.clone());
            let mut bindings = table.iter().filter(|r| key_cell(r[0]) == Some(id));
            let binding = bindings.next();
            if binding.is_none()
                || bindings.next().is_some()
                || format.factory.as_ref().is_some_and(|factory| {
                    !binding.is_some_and(|r| spans(r[1]).any(|s| s == factory))
                })
            {
                self.mismatch(format!("missing or invalid format factory for {id}"));
            }
            for option in &format.options {
                let key = format!("{id}.{}", option.key);
                let mut matching = table.iter().filter(|r| key_cell(r[0]) == Some(&key));
                if let Some(row) = matching.next() {
                    self.check_default(id, option, row[1]);
                    if matching.next().is_some() {
                        self.mismatch(format!("duplicate format option {key}"));
                    }
                } else {
                    self.mismatch(format!("missing format option {key}"));
                }
                expected.insert(key);
            }
        }
        for key in table.iter().filter_map(|row| key_cell(row[0])) {
            if key != "format" && !expected.contains(key) {
                self.mismatch(format!("unknown format identifier or option {key}"));
            }
        }
    }
}
