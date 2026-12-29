use crate::{invalid, QuickstartConfig, QuickstartTemplate};
use rh_common_error::Result;
use rh_common_fs::{FsPath, LocalFileSystem};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

const MANIFEST: &str = "Cargo.toml";
const MAIN_RS: &str = "src/main.rs";
const CONFIG_YAML: &str = "conf/config.yaml";
const README: &str = "README.md";
const SUBDIRECTORIES: [&str; 2] = ["src", "conf"];

/// A successfully generated project. All entries in `files` are relative to `root_dir`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GeneratedProject {
    pub root_dir: PathBuf,
    pub package_name: String,
    pub version: String,
    pub template: QuickstartTemplate,
    pub files: Vec<PathBuf>,
}

impl GeneratedProject {
    pub fn manifest_path(&self) -> PathBuf {
        self.root_dir.join(MANIFEST)
    }

    pub fn main_rs_path(&self) -> PathBuf {
        self.root_dir.join(MAIN_RS)
    }

    pub fn config_yaml_path(&self) -> PathBuf {
        self.root_dir.join(CONFIG_YAML)
    }

    pub fn readme_path(&self) -> PathBuf {
        self.root_dir.join(README)
    }
}

pub struct QuickstartGenerator;

impl QuickstartGenerator {
    /// Render the exact output by relative path without accessing the filesystem.
    pub fn render_files(config: &QuickstartConfig) -> Result<BTreeMap<&'static str, String>> {
        config.validate()?;
        Ok(BTreeMap::from([
            (MANIFEST, manifest(config)?),
            (MAIN_RS, config.template.main_rs().to_owned()),
            (CONFIG_YAML, config_yaml(config)),
            (README, readme(config)),
        ]))
    }

    /// Generate directly in a local directory. By default it must be new or empty.
    /// With overwrite enabled, each template file is replaced atomically.
    pub fn generate(
        config: &QuickstartConfig,
        target_dir: impl AsRef<Path>,
    ) -> Result<GeneratedProject> {
        let root = target_dir.as_ref().components().as_path();
        let files = Self::render_files(config)?;
        check_target(root, config.overwrite, files.keys().copied())?;
        for dir in SUBDIRECTORIES {
            fs::create_dir_all(root.join(dir))?;
        }

        for (name, contents) in &files {
            let path = root.join(name);
            if config.overwrite {
                LocalFileSystem.atomic_write(&FsPath::new(path), contents.as_bytes())?;
            } else {
                // A file created after the directory check must also be protected.
                fs::File::create_new(path)?.write_all(contents.as_bytes())?;
            }
        }
        Ok(GeneratedProject {
            root_dir: root.to_owned(),
            package_name: config.package_name.clone(),
            version: config.version.clone(),
            template: config.template,
            files: files.into_keys().map(PathBuf::from).collect(),
        })
    }
}

// Inspect links themselves so that an existing src/ or conf/ link cannot
// redirect an overwrite outside the project.
fn entry_type(path: &Path) -> Result<Option<fs::FileType>> {
    match path.symlink_metadata() {
        Ok(meta) => Ok(Some(meta.file_type())),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

fn check_target(
    root: &Path,
    overwrite: bool,
    files: impl Iterator<Item = &'static str>,
) -> Result<()> {
    // FsPath interprets file:// as a URI, whereas std::fs treats it as a relative path.
    if root.as_os_str().is_empty() || root.to_str().is_some_and(|s| s.contains("://")) {
        return Err(invalid("target directory must be a nonempty local path"));
    }
    let Some(kind) = entry_type(root)? else {
        return Ok(());
    };
    if !kind.is_dir() {
        return Err(invalid(format!("{} is not a directory", root.display())));
    }
    if !overwrite {
        if fs::read_dir(root)?.next().transpose()?.is_some() {
            return Err(invalid(format!(
                "target directory {} is not empty and overwrite is disabled",
                root.display()
            )));
        }
        return Ok(());
    }

    // Check the full layout before replacing any existing file.
    for dir in SUBDIRECTORIES {
        let path = root.join(dir);
        if entry_type(&path)?.is_some_and(|kind| !kind.is_dir()) {
            return Err(invalid(format!("{} is not a directory", path.display())));
        }
    }
    for name in files {
        let path = root.join(name);
        if entry_type(&path)?.is_some_and(|kind| !kind.is_file()) {
            return Err(invalid(format!("{} is not a regular file", path.display())));
        }
    }
    Ok(())
}

fn manifest(config: &QuickstartConfig) -> Result<String> {
    let mut text = format!(
        r#"[package]
name = {}
version = {}
edition = "2021"
description = {}

[dependencies]
"#,
        toml::Value::from(config.package_name.as_str()),
        toml::Value::from(config.version.as_str()),
        toml::Value::from(config.template.description()),
    );
    for &name in config.template.dependencies() {
        let source = if let Some(workspace) = &config.rust_flink_workspace {
            let path = toml::Value::try_from(workspace.join("crates").join(name))
                .map_err(|err| invalid(format!("invalid workspace path for {name}: {err}")))?;
            format!("{{ path = {path} }}")
        } else {
            toml::Value::from(env!("CARGO_PKG_VERSION")).to_string()
        };
        text.push_str(&format!("{name} = {source}\n"));
    }
    // Allow the project to live inside another checkout without editing its workspace.
    text.push_str("\n[workspace]\n");
    Ok(text)
}

fn config_yaml(config: &QuickstartConfig) -> String {
    format!(
        r#"# Flink 2.0 configuration for the {template} template
# {description}
pipeline.name: "{name}"
jobmanager.rpc.address: localhost
rest.port: 8081
parallelism.default: 1
execution.checkpointing.interval: 30s
"#,
        template = config.template,
        description = config.template.description(),
        name = config.package_name,
    )
}

fn readme(config: &QuickstartConfig) -> String {
    let dependencies = if config.rust_flink_workspace.is_some() {
        "Cargo uses the local Rust-Flink checkout referenced by the paths in `Cargo.toml`."
    } else {
        "Your Cargo registry must provide the Rust-Flink crates listed in `Cargo.toml`.
For a local checkout, generate the project with `with_rust_flink_workspace`."
    };
    let example = match config.template {
        QuickstartTemplate::DataStreamV2 => {
            "Each sale updates one fruit's total. Expect `apple: 2`, `pear: 1`, then `apple: 5`."
        }
        QuickstartTemplate::TableSql => {
            "The query keeps sales of more than one unit and prints two apple rows with revenue 4 and 6."
        }
    };
    format!(
        r#"# {name}

{description} (`{template}`).

## Project layout

- `Cargo.toml` defines the package and its Rust-Flink dependencies.
- `src/main.rs` contains the job and sample input.
- `conf/config.yaml` sets the job name, JobManager address, REST port, parallelism and checkpoint interval for deployment.
- `README.md` explains how to run the example.

## Build and run

{dependencies}
From the project root, run

```sh
cargo build
cargo run
```

{example}

The example runs locally on bounded input. It does not load `conf/config.yaml` or require a cluster.
"#,
        name = config.package_name,
        description = config.template.description(),
        template = config.template,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rh_common_error::ErrorCode;

    #[test]
    fn target_must_have_unambiguous_local_path_semantics() {
        for path in ["", "file:///tmp/example", "s3://bucket/example"] {
            let error = check_target(Path::new(path), true, std::iter::empty()).unwrap_err();
            assert_eq!(error.code(), ErrorCode::Config);
            assert!(error.message.contains("local path"));
        }
    }
}
