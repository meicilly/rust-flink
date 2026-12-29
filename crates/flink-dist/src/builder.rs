use crate::{
    config::yaml,
    invalid, io_error,
    paths::{basename, check_target, output_path, regular_file, StagingDir},
    scripts::{self, SCRIPTS},
    DistributionConfig, DistributionManifest, DIRECTORIES,
};
use rh_common_error::Result;
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

const PROGRAMS: [&str; 6] = [
    "flink",
    "flink-jobmanager",
    "flink-taskmanager",
    "flink-yarn-am",
    "flink-sql-client",
    "flink-sql-gateway",
];

const LIB_README: &str = "\
Native binaries and additional libraries are staged here.
Set FLINK_BIN_DIR to use an external directory of Rust-Flink binaries.
The standalone SQL gateway launcher requires a supplied flink-sql-gateway.
";

const EXAMPLES_README: &str = "\
From the distribution root, run the SQL example in embedded mode:

    bin/sql-client.sh -f examples/hello.sql

To start a local session cluster and list its jobs:

    bin/start-cluster.sh
    bin/flink list
    bin/stop-cluster.sh

For a custom REST address use bin/flink -m HOST:PORT list.
The native managers read conf/config.toml. Assembly generates it alongside
Flink's conf/config.yaml. Keep both files in sync when editing them by hand.
";

/// The installed directory and the same manifest written to manifest.json.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AssembledDistribution {
    pub root_dir: PathBuf,
    pub manifest: DistributionManifest,
}

/// Reusable builder for one release configuration.
#[derive(Clone, Debug, Default)]
pub struct DistributionBuilder {
    config: DistributionConfig,
}

impl DistributionBuilder {
    pub fn new(config: DistributionConfig) -> Self {
        Self { config }
    }

    /// Build directly at target_dir, with its basename as the archive root.
    /// An existing release remains intact if staging fails.
    pub fn assemble(&self, target_dir: impl AsRef<Path>) -> Result<AssembledDistribution> {
        self.config.validate()?;
        let root_dir = output_path(target_dir.as_ref())?;
        check_target(&root_dir, self.config.overwrite)?;
        let stage = StagingDir::beside(&root_dir)?;
        let root = stage.path.join("release");
        fs::create_dir(&root)?;
        for dir in DIRECTORIES {
            fs::create_dir(root.join(dir))?;
        }
        for name in SCRIPTS {
            let path = root.join("bin").join(name);
            fs::write(&path, scripts::render(name))?;
            set_permissions(&path, true)?;
        }
        let settings = self.config.settings();
        fs::write(root.join("conf/config.yaml"), yaml(&settings)?)?;
        let toml =
            toml::to_string(&settings).map_err(|e| invalid(format!("native config: {e}")))?;
        fs::write(root.join("conf/config.toml"), toml)?;
        fs::write(root.join("lib/README.txt"), LIB_README)?;
        fs::write(root.join("examples/README.txt"), EXAMPLES_README)?;
        fs::write(root.join("examples/hello.sql"), "SELECT 1;\n")?;
        fs::write(root.join("VERSION"), format!("{}\n", self.config.version))?;

        let binaries = self.stage_binaries(&root.join("lib"))?;
        for (dir, files) in [
            ("lib", &self.config.extra_lib_files),
            ("examples", &self.config.extra_example_files),
        ] {
            for file in files {
                let name = basename(file)?;
                if dir == "lib" && PROGRAMS.contains(&name) {
                    return Err(invalid(format!("reserved binary name: {name}")));
                }
                copy_file(file, &root.join(dir).join(name), false)?;
            }
        }
        let manifest =
            DistributionManifest::build(&root, basename(&root_dir)?, &self.config, binaries)?;
        manifest.write_to(&root)?;
        stage.publish(&root, &root_dir, self.config.overwrite)?;
        Ok(AssembledDistribution { root_dir, manifest })
    }

    fn stage_binaries(&self, lib: &Path) -> Result<Vec<String>> {
        let Some(source) = &self.config.binary_source_dir else {
            return Ok(Vec::new());
        };
        let mut names: BTreeSet<_> = self
            .config
            .required_binaries
            .iter()
            .map(String::as_str)
            .collect();
        for name in PROGRAMS {
            if source.join(name).try_exists()? {
                names.insert(name);
            }
        }
        let mut binaries = Vec::new();
        for name in names {
            copy_file(&source.join(name), &lib.join(name), true)?;
            binaries.push(name.to_owned());
        }
        Ok(binaries)
    }
}

fn copy_file(source: &Path, dest: &Path, executable: bool) -> Result<()> {
    regular_file(source)?;
    if dest.try_exists()? {
        return Err(invalid(format!(
            "duplicate distribution file: {}",
            dest.display()
        )));
    }
    fs::copy(source, dest)
        .map_err(|e| io_error(format!("cannot copy {}: {e}", source.display())))?;
    set_permissions(dest, executable)
}

#[cfg(unix)]
fn set_permissions(path: &Path, executable: bool) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mode = if executable { 0o755 } else { 0o644 };
    fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    Ok(())
}

#[cfg(not(unix))]
fn set_permissions(_path: &Path, _executable: bool) -> Result<()> {
    Ok(())
}
