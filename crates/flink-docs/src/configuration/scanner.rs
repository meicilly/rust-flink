use crate::{invalid, DocsError, ErrorCode, Result};
use std::{collections::BTreeSet, fs, path::Path};

/// Find literal settings in Rust configuration reads, factory declarations
/// TOML files and Markdown code spans. This is a source cross-check, not a Rust parser.
/// Scan a file or a tree. Ignore symlinks, build output and the generator's
/// own crate so its metadata cannot satisfy a source check.
pub fn scan_config_keys(path: &Path) -> Result<BTreeSet<String>> {
    fn visit(path: &Path, keys: &mut BTreeSet<String>) -> Result<()> {
        let metadata = fs::symlink_metadata(path)?;
        if metadata.is_dir() {
            for entry in fs::read_dir(path)? {
                let entry = entry?;
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if !name.starts_with('.') && !matches!(&*name, "target" | "flink-docs") {
                    visit(&entry.path(), keys)?;
                }
            }
        } else if metadata.is_file() {
            let extension = path.extension().and_then(|s| s.to_str());
            if matches!(extension, Some("rs" | "md" | "toml"))
                && path.file_name().is_some_and(|name| name != "Cargo.toml")
            {
                let text = fs::read_to_string(path).map_err(|e| {
                    DocsError::new(ErrorCode::Io, format!("{}: {e}", path.display()))
                })?;
                if extension == Some("rs") {
                    rust_keys(&text, keys);
                } else if extension == Some("toml") {
                    keys.extend(toml_keys(&text)?);
                } else {
                    for line in text.lines() {
                        for key in line.split('`').skip(1).step_by(2) {
                            if is_key(key)
                                && (key.contains('.') || line.trim_start().starts_with('|'))
                            {
                                keys.insert(key.to_owned());
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    let mut keys = BTreeSet::new();
    visit(path, &mut keys)?;
    Ok(keys)
}

// Configuration intentionally exposes getters but no iterator. Enumerate
// TOML leaf names only. The runtime loader still handles values and conflicts.
pub(super) fn toml_keys(input: &str) -> Result<BTreeSet<String>> {
    fn visit(prefix: &str, table: toml::Table, keys: &mut BTreeSet<String>) {
        for (name, value) in table {
            let key = format!("{prefix}{name}");
            if let toml::Value::Table(children) = value {
                visit(&format!("{key}."), children, keys);
            } else {
                keys.insert(key);
            }
        }
    }
    let mut keys = BTreeSet::new();
    let table = input
        .parse::<toml::Table>()
        .map_err(|error| invalid(error.to_string()))?;
    visit("", table, &mut keys);
    Ok(keys)
}

fn is_key(text: &str) -> bool {
    text.split('.').all(|part| {
        !part.is_empty()
            && part.as_bytes()[0].is_ascii_alphabetic()
            && part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    })
}

fn literal(input: &str) -> Option<&str> {
    input
        .trim_start()
        .strip_prefix('"')?
        .split_once('"')
        .map(|(s, _)| s)
}

fn rust_keys(text: &str, keys: &mut BTreeSet<String>) {
    let source = text
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");
    // The generated SQL key uses the format identifier, whereas ConfigOption
    // in the factory only declares the local suffix.
    let format = source
        .split_once("impl_format_factory!(")
        .and_then(|(_, s)| s.split_once(','))
        .and_then(|(_, s)| literal(s));
    for call in [
        ".get_string(",
        ".get_u64(",
        ".get_usize(",
        ".get_bool(",
        "port(config,",
        "ConfigOption::new(",
    ] {
        for tail in source.split(call).skip(1) {
            if let Some(key) = literal(tail).filter(|k| is_key(k)) {
                if let Some(id) = format {
                    keys.insert(format!("{id}.{key}"));
                } else {
                    keys.insert(key.into());
                }
            }
        }
    }
    // Connectors either use factory!(...) or map arrays to ConfigOption.
    if format.is_none() {
        let mut add_literals = |options: &str| {
            for key in options.split('"').skip(1).step_by(2).filter(|k| is_key(k)) {
                keys.insert(key.to_owned());
            }
        };
        for declaration in source.split("factory!(").skip(1) {
            let body = declaration.split(");").next().unwrap_or_default();
            if let Some((_, arrays)) = body.split_once('[') {
                add_literals(arrays);
            }
        }
        for method in ["fn required_options(", "fn optional_options("] {
            for tail in source.split(method).skip(1) {
                let body = tail.split('}').next().unwrap_or_default();
                if body.contains(".map(ConfigOption::new)") {
                    add_literals(body);
                }
            }
        }
    }

    let prefix = source.lines().find_map(|line| {
        let declaration = line.trim_start().strip_prefix("const PREFIX:")?;
        literal(declaration.split_once('=')?.1).filter(|s| s.starts_with("state.backend."))
    });
    for line in source
        .lines()
        .take_while(|line| line.trim() != "#[cfg(test)]")
    {
        let line = line.trim();
        if line.contains("const ") && line.contains("str =") {
            if let Some(key) = line.split_once('=').and_then(|(_, s)| literal(s)) {
                if is_key(key) && key.contains('.') {
                    keys.insert(key.into());
                }
            }
        }
        let Some(prefix) = prefix else { continue };
        // State parsers match suffixes after stripping their module prefix.
        // Spillable settings also occur in lookup calls and (key, field) pairs.
        for (n, key) in line.split('"').skip(1).step_by(2).enumerate() {
            if !is_key(key) || !key.as_bytes()[0].is_ascii_lowercase() {
                continue;
            }
            if key.contains('.')
                && (key.starts_with("execution.") || key.starts_with("state.backend."))
                && line.contains("\" =>")
            {
                keys.insert(key.into());
            } else if (n == 0 && line.starts_with('"') && line.contains("\" =>"))
                || (prefix.ends_with(".spillable.") && key.contains('-') && !key.contains('.'))
            {
                keys.insert(format!("{prefix}{key}"));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_literals_and_prefixes_without_substring_matches() {
        let mut keys = BTreeSet::new();
        rust_keys(
            r#"
            // config.get_u64("ignored.setting")
            config.get_bool(
                "cluster.serve"
            );
            const PREFIX: &str = "state.backend.forst.";
            "block.cache-size" => options.cache = bytes(key, value)?,
        "#,
            &mut keys,
        );
        assert_eq!(
            keys,
            BTreeSet::from([
                "cluster.serve".into(),
                "state.backend.forst.block.cache-size".into()
            ])
        );
    }
}
