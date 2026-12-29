//! Local dependency staging for a Python process. `open` only stages inputs.
//! `prepare` also validates the interpreter and materializes requirements.

use crate::{config_error, PythonConfigOptions};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::BTreeMap,
    env, fs, io,
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PythonEnvironmentSpec {
    pub executable: PathBuf,
    pub working_dir: PathBuf,
    pub env_vars: BTreeMap<String, String>,
    pub python_path: Vec<PathBuf>,
}

/// Owns exactly one private directory, including on partial setup failure.
#[derive(Debug)]
pub struct PythonEnvManager {
    spec: PythonEnvironmentSpec,
    closed: bool,
}

impl PythonEnvManager {
    pub fn open(options: &PythonConfigOptions) -> Result<Self> {
        Self::open_in(options, env::temp_dir())
    }

    /// Prepare an executable environment. A supplied wheelhouse or local
    /// dependency path selects offline installation. The worker gets a private
    /// copy of cached packages, never write access through a shared import path.
    pub fn prepare(options: &PythonConfigOptions) -> Result<Self> {
        Self::prepare_in(options, env::temp_dir())
    }

    pub fn prepare_in(options: &PythonConfigOptions, parent: impl AsRef<Path>) -> Result<Self> {
        let mut manager = Self::open_in(options, parent)?;
        manager.spec.check_executable()?;
        if let Some(value) = &options.requirements {
            manager.spec.install_requirements(split_spec(value).0)?;
        }
        Ok(manager)
    }

    /// Create a new child of an existing directory. The parent and all
    /// original dependencies remain owned by the caller.
    pub fn open_in(options: &PythonConfigOptions, parent: impl AsRef<Path>) -> Result<Self> {
        options.validate()?;
        let mut manager = Self {
            spec: PythonEnvironmentSpec {
                working_dir: private_dir(&parent.as_ref().canonicalize()?)?,
                executable: options.executable.clone().into(),
                env_vars: options.env.clone(),
                python_path: Vec::new(),
            },
            closed: false,
        };
        manager.spec.stage(options)?;
        Ok(manager)
    }

    pub fn spec(&self) -> &PythonEnvironmentSpec {
        &self.spec
    }

    pub fn close(&mut self) -> Result<()> {
        if !self.closed {
            match fs::remove_dir_all(&self.spec.working_dir) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
            self.closed = true;
        }
        Ok(())
    }
}

impl Drop for PythonEnvManager {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

fn private_dir(parent: &Path) -> Result<PathBuf> {
    static NEXT_ID: AtomicU64 = AtomicU64::new(0);
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    loop {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path = parent.join(format!("flink-python-{}-{id}", std::process::id()));
        match builder.create(&path) {
            Ok(()) => return Ok(path),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        }
    }
}

impl PythonEnvironmentSpec {
    fn stage(&mut self, options: &PythonConfigOptions) -> Result<()> {
        let root = &self.working_dir;
        for (index, file) in options.files.iter().enumerate() {
            let source = Path::new(file);
            let parent = root.join("python-files").join(index.to_string());
            fs::create_dir_all(&parent)?;
            let target = parent.join(
                source
                    .file_name()
                    .ok_or_else(|| config_error("missing file name"))?,
            );
            let extension = source.extension().and_then(|s| s.to_str());
            let entry = if source.is_dir() {
                copy_tree(source, &target)?;
                target
            } else if extension == Some("zip") {
                unpack(options, source, &target)?;
                target
            } else {
                copy_file(source, &target)?;
                match extension {
                    Some("egg" | "whl") => target,
                    _ => parent,
                }
            };
            self.python_path.push(entry);
            if source.is_dir() && source.join("__init__.py").is_file() {
                self.python_path
                    .push(root.join("python-files").join(index.to_string()));
            }
        }

        if let Some(value) = &options.requirements {
            let (file, cache) = split_spec(value);
            let dir = root.join("python-requirements");
            fs::create_dir(&dir)?;
            let staged = dir.join("requirements.txt");
            copy_file(Path::new(file), &staged)?;
            self.env_vars
                .insert("_PYTHON_REQUIREMENTS_FILE".into(), path_string(&staged)?);
            if let Some(cache) = cache {
                let target = dir.join("cache");
                copy_tree(Path::new(cache), &target)?;
                self.env_vars
                    .insert("_PYTHON_REQUIREMENTS_CACHE".into(), path_string(&target)?);
            }
            let install = dir.join("installed");
            fs::create_dir(&install)?;
            self.env_vars.insert(
                "_PYTHON_REQUIREMENTS_INSTALL_DIR".into(),
                path_string(&install)?,
            );
            self.python_path.push(install);
        }

        let mut environments = Vec::new();
        for archive in &options.archives {
            let target = stage_archive(options, root, archive)?;
            if target.join("conda-meta").is_dir() {
                environments.push(("CONDA_PREFIX", target));
            } else if target.join("pyvenv.cfg").is_file() {
                environments.push(("VIRTUAL_ENV", target));
            }
        }
        if let [(name, prefix)] = environments.as_slice() {
            if !self.env_vars.contains_key("VIRTUAL_ENV")
                && !self.env_vars.contains_key("CONDA_PREFIX")
                && (self.executable.components().count() == 1
                    || root.join(&self.executable).starts_with(prefix))
            {
                self.env_vars.insert((*name).into(), path_string(prefix)?);
            }
        }

        self.env_vars
            .insert("_PYTHON_WORKING_DIR".into(), path_string(root)?);
        self.python_path.push(root.clone());
        self.resolve_executable(options)?;
        if let Some(existing) = self.env_vars.get("PYTHONPATH") {
            self.python_path
                .extend(env::split_paths(existing).filter(|p| !p.as_os_str().is_empty()));
        }
        self.env_vars
            .insert("PYTHONPATH".into(), join_paths(&self.python_path)?);
        Ok(())
    }

    // Explicit paths take priority. Bare command names use the virtual
    // environment when supplied, otherwise PATH at worker launch time.
    fn resolve_executable(&mut self, options: &PythonConfigOptions) -> Result<()> {
        let explicit = self.executable.components().count() > 1;
        if explicit {
            self.executable = self.working_dir.join(&self.executable);
        }
        for name in ["VIRTUAL_ENV", "CONDA_PREFIX"] {
            let Some(value) = self.env_vars.get(name) else {
                continue;
            };
            if value.trim().is_empty() {
                return Err(config_error(format!("empty {name}")));
            }
            let (source, alias) = split_spec(value);
            let staged = self.working_dir.join(source);
            let prefix = if staged.is_dir() && alias.is_none() {
                staged
            } else if Path::new(source).is_dir() && alias.is_none() {
                Path::new(source).canonicalize()?
            } else if Path::new(source).is_file() {
                let target = stage_archive(options, &self.working_dir, value)?;
                environment_root(target)?
            } else {
                return Err(config_error(format!(
                    "{name} directory or archive missing: {value}"
                )));
            };
            let bin = prefix.join(if cfg!(windows) { "Scripts" } else { "bin" });
            if !explicit {
                let mut candidate = bin.join(&self.executable);
                if !candidate.is_file() && self.executable == Path::new("python3") {
                    candidate = bin.join(if cfg!(windows) {
                        "python.exe"
                    } else {
                        "python"
                    });
                }
                if !candidate.is_file() {
                    return Err(config_error(format!(
                        "Python executable missing from {name}: {}",
                        bin.display()
                    )));
                }
                self.executable = candidate;
            }
            self.python_path.extend(site_packages(&prefix)?);
            let path = self
                .env_vars
                .get("PATH")
                .map(Into::into)
                .or_else(|| env::var_os("PATH"));
            let mut paths = vec![bin];
            if let Some(path) = path {
                paths.extend(env::split_paths(&path));
            }
            self.env_vars.insert("PATH".into(), join_paths(&paths)?);
            self.env_vars.insert(name.into(), path_string(&prefix)?);
            break;
        }
        Ok(())
    }

    fn check_executable(&mut self) -> Result<()> {
        let executable = &self.executable;
        let resolved = if executable.components().count() == 1 {
            let path = self
                .env_vars
                .get("PATH")
                .map(Into::into)
                .or_else(|| env::var_os("PATH"))
                .unwrap_or_default();
            env::split_paths(&path)
                .map(|dir| self.working_dir.join(dir).join(executable))
                .find(|file| is_executable(file))
        } else {
            is_executable(executable).then(|| executable.clone())
        };
        // Do not canonicalize the final symlink. Python uses its location
        // to locate pyvenv.cfg and determine sys.prefix.
        self.executable = resolved.ok_or_else(|| {
            config_error(format!(
                "Python executable missing or not executable: {}",
                executable.display()
            ))
        })?;
        Ok(())
    }

    fn install_requirements(&mut self, file: &str) -> Result<()> {
        let dir = self.working_dir.join("python-requirements");
        let base = Path::new(file).canonicalize()?;
        let result = Command::new(&self.executable)
            .args(["-I", "-B", "-c", include_str!("requirements.py")])
            .arg(&dir)
            .arg(
                base.parent()
                    .ok_or_else(|| config_error("invalid requirements path"))?,
            )
            .envs(&self.env_vars)
            .output()
            .map_err(|e| dependency_error(&self.executable, e))?;
        if !result.status.success() {
            return Err(config_error(format!(
                "cannot prepare requirements {file}: {}",
                String::from_utf8_lossy(&result.stderr).trim()
            )));
        }
        let cache = dir.join("cache-path");
        if cache.exists() {
            self.env_vars.insert(
                "_PYTHON_REQUIREMENTS_CACHE_PATH".into(),
                fs::read_to_string(cache)?,
            );
        }
        Ok(())
    }
}

fn stage_archive(options: &PythonConfigOptions, root: &Path, archive: &str) -> Result<PathBuf> {
    let (source, alias) = split_spec(archive);
    let source = Path::new(source);
    let name = alias
        .map(Path::new)
        .or_else(|| source.file_name().map(Path::new))
        .ok_or_else(|| config_error("missing archive name"))?;
    if name.file_name() != Some(name.as_os_str()) || name.as_os_str().is_empty() {
        return Err(config_error("archive target must be one directory name"));
    }
    let target = root.join(name);
    if source.is_dir() {
        copy_tree(source, &target)?;
    } else {
        unpack(options, source, &target)?;
    }
    Ok(target)
}

// Some packers include one outer directory, others archive its contents.
fn environment_root(root: PathBuf) -> Result<PathBuf> {
    if !root.join("bin").is_dir() {
        let mut entries = fs::read_dir(&root)?;
        if let Some(entry) = entries.next().transpose()? {
            if entries.next().is_none() && entry.path().is_dir() {
                return Ok(entry.path());
            }
        }
    }
    Ok(root)
}

fn site_packages(prefix: &Path) -> Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    for lib in ["lib", "lib64", "Lib"] {
        let lib = prefix.join(lib);
        if !lib.is_dir() {
            continue;
        }
        paths.push(lib.join("site-packages"));
        for entry in fs::read_dir(lib)? {
            let entry = entry?;
            if entry.file_name().to_string_lossy().starts_with("python") {
                paths.push(entry.path().join("site-packages"));
            }
        }
    }
    paths.retain(|path| path.is_dir());
    paths.sort();
    Ok(paths)
}

fn is_executable(path: &Path) -> bool {
    let Ok(meta) = path.metadata() else {
        return false;
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o111 == 0 {
            return false;
        }
    }
    meta.is_file()
}

fn dependency_error(path: &Path, error: io::Error) -> RhError {
    RhError::new(
        ErrorCode::Io,
        format!("Python dependency {}: {error}", path.display()),
    )
}

fn copy_file(source: &Path, target: &Path) -> Result<()> {
    fs::copy(source, target).map_err(|e| dependency_error(source, e))?;
    Ok(())
}

fn path_string(path: &Path) -> Result<String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| config_error("non-UTF-8 Python path"))
}

fn join_paths(paths: &[PathBuf]) -> Result<String> {
    let joined = env::join_paths(paths).map_err(|e| config_error(e.to_string()))?;
    joined
        .into_string()
        .map_err(|_| config_error("non-UTF-8 search path"))
}

fn split_spec(spec: &str) -> (&str, Option<&str>) {
    spec.split_once('#')
        .map_or((spec, None), |(path, target)| (path, Some(target)))
}

fn copy_tree(source: &Path, target: &Path) -> Result<()> {
    let real = source
        .canonicalize()
        .map_err(|e| dependency_error(source, e))?;
    if !real.is_dir() {
        return Err(config_error(format!(
            "expected dependency directory: {}",
            source.display()
        )));
    }
    if target.starts_with(real) {
        return Err(config_error("cannot stage a directory inside itself"));
    }
    fs::create_dir(target)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let dest = target.join(entry.file_name());
        if kind.is_dir() {
            copy_tree(&entry.path(), &dest)?;
        } else if kind.is_file() {
            copy_file(&entry.path(), &dest)?;
        } else {
            return Err(config_error(
                "unsupported link or special file in dependency",
            ));
        }
    }
    Ok(())
}

// Use the configured client interpreter's standard library in isolated mode.
// Paths are arguments, never interpolated into a shell or Python source.
fn unpack(options: &PythonConfigOptions, source: &Path, target: &Path) -> Result<()> {
    fs::create_dir(target)?;
    let result = Command::new(&options.client_executable)
        .args(["-I", "-S", "-B", "-c", include_str!("unpack.py")])
        .arg(source)
        .arg(target)
        .output()
        .map_err(|e| dependency_error(Path::new(&options.client_executable), e))?;
    if !result.status.success() {
        return Err(RhError::new(
            ErrorCode::Io,
            format!(
                "cannot unpack {}: {}",
                source.display(),
                String::from_utf8_lossy(&result.stderr).trim()
            ),
        ));
    }
    Ok(())
}
