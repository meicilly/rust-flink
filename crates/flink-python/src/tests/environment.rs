use crate::{PythonConfigOptions as Options, PythonEnvManager};
use rh_common_error::{ErrorCode, Result};
use std::{collections::BTreeMap, env, fs, path::Path, process::Command};

#[test]
fn files_paths_and_cached_requirements_are_staged_in_order() -> Result<()> {
    let fixture = PythonEnvManager::open(&Options::default())?;
    let source = &fixture.spec().working_dir;
    let module = source.join("udf.py");
    let lib = source.join("lib");
    let requirements = source.join("deps.txt");
    let cache = source.join("wheels");
    fs::write(&module, "def apply(x): return x")?;
    fs::create_dir(&lib)?;
    fs::write(lib.join("helper.py"), "x = 1")?;
    fs::write(&requirements, "fake==1")?;
    fs::create_dir(&cache)?;
    fs::write(cache.join("fake.whl"), b"package")?;
    let options = Options {
        files: vec![module.display().to_string(), lib.display().to_string()],
        requirements: Some(format!("{}#{}", requirements.display(), cache.display())),
        env: BTreeMap::from([
            ("LABEL".into(), "worker".into()),
            ("PYTHONPATH".into(), source.display().to_string()),
        ]),
        ..Options::default()
    };
    let mut manager = PythonEnvManager::open_in(&options, source)?;
    let spec = manager.spec();
    let work = spec.working_dir.clone();
    assert_eq!(spec.executable, Path::new("python3"));
    assert_eq!(spec.env_vars["LABEL"], "worker");
    assert_eq!(
        env::split_paths(&spec.env_vars["PYTHONPATH"]).collect::<Vec<_>>(),
        spec.python_path
    );
    assert_eq!(spec.python_path.last(), Some(source));
    assert_eq!(
        fs::read(spec.python_path[0].join("udf.py"))?,
        fs::read(&module)?
    );
    assert!(spec.python_path[1].join("helper.py").is_file());
    assert_eq!(
        fs::read_to_string(&spec.env_vars["_PYTHON_REQUIREMENTS_FILE"])?,
        "fake==1"
    );
    assert!(Path::new(&spec.env_vars["_PYTHON_REQUIREMENTS_CACHE"])
        .join("fake.whl")
        .is_file());
    assert!(Path::new(&spec.env_vars["_PYTHON_REQUIREMENTS_INSTALL_DIR"]).is_dir());
    assert_eq!(Path::new(&spec.env_vars["_PYTHON_WORKING_DIR"]), work);
    manager.close()?;
    manager.close()?;
    assert!(!work.exists());
    assert!(module.is_file() && cache.is_dir() && requirements.is_file());
    Ok(())
}

#[test]
fn virtual_environment_and_explicit_executable_resolution() -> Result<()> {
    let fixture = PythonEnvManager::open(&Options::default())?;
    let source = &fixture.spec().working_dir;
    let venv = source.join("source");
    let bin = if cfg!(windows) { "Scripts" } else { "bin" };
    let exe = if cfg!(windows) {
        "python.exe"
    } else {
        "python"
    };
    fs::create_dir_all(venv.join(bin))?;
    fs::write(venv.join(bin).join(exe), "fixture")?;
    let mut options = Options {
        archives: vec![format!("{}#env", venv.display())],
        env: BTreeMap::from([
            ("VIRTUAL_ENV".into(), "env".into()),
            ("PATH".into(), "tools".into()),
        ]),
        ..Options::default()
    };
    let manager = PythonEnvManager::open(&options)?;
    let spec = manager.spec();
    let staged = spec.working_dir.join("env");
    assert_eq!(spec.executable, staged.join(bin).join(exe));
    assert_eq!(Path::new(&spec.env_vars["VIRTUAL_ENV"]), staged);
    assert_eq!(
        env::split_paths(&spec.env_vars["PATH"]).next(),
        Some(staged.join(bin))
    );
    options.executable = "env/custom/python".into();
    let other = PythonEnvManager::open(&options)?;
    assert_eq!(
        other.spec().executable,
        other.spec().working_dir.join(&options.executable)
    );
    assert_ne!(spec.working_dir, other.spec().working_dir);
    Ok(())
}

#[test]
fn drop_and_partial_setup_failure_remove_only_owned_children() -> Result<()> {
    let fixture = PythonEnvManager::open(&Options::default())?;
    let parent = &fixture.spec().working_dir;
    let staged = {
        let manager = PythonEnvManager::open_in(&Options::default(), parent)?;
        manager.spec().working_dir.clone()
    };
    assert!(!staged.exists());
    let options = Options {
        files: vec![parent.join("missing.py").display().to_string()],
        ..Options::default()
    };
    assert_eq!(
        PythonEnvManager::open_in(&options, parent)
            .unwrap_err()
            .code,
        ErrorCode::Io
    );
    assert_eq!(fs::read_dir(parent)?.count(), 0);
    Ok(())
}

#[test]
fn archive_aliases_cannot_escape_the_private_directory() -> Result<()> {
    let fixture = PythonEnvManager::open(&Options::default())?;
    let parent = &fixture.spec().working_dir;
    for alias in ["../outside", "..", ".", "/absolute", "a/b"] {
        let options = Options {
            archives: vec![format!("archive.zip#{alias}")],
            ..Options::default()
        };
        assert_eq!(
            PythonEnvManager::open_in(&options, parent)
                .unwrap_err()
                .code,
            ErrorCode::Config
        );
    }
    assert_eq!(fs::read_dir(parent)?.count(), 0);
    Ok(())
}

#[test]
fn zip_and_tar_extract_regular_files_and_reject_unsafe_members() -> Result<()> {
    let fixture = PythonEnvManager::open(&Options::default())?;
    let source = &fixture.spec().working_dir;
    let status = Command::new("python3")
        .args([
            "-I",
            "-S",
            "-B",
            "-c",
            r#"
import io, tarfile, zipfile
with zipfile.ZipFile("files.zip", "w") as z:
    z.writestr("pkg/udf.py", "pass")
with zipfile.ZipFile("bad.zip", "w") as z:
    z.writestr("../../escaped", "bad")
with tarfile.open("data.tar.gz", "w:gz") as tar:
    info = tarfile.TarInfo("data.txt")
    info.size = 4
    tar.addfile(info, io.BytesIO(b"test"))
"#,
        ])
        .current_dir(source)
        .status()?;
    assert!(status.success());
    let options = Options {
        files: vec![source.join("files.zip").display().to_string()],
        archives: vec![format!("{}#data", source.join("data.tar.gz").display())],
        ..Options::default()
    };
    let manager = PythonEnvManager::open_in(&options, source)?;
    assert!(manager.spec().python_path[0].join("pkg/udf.py").is_file());
    assert_eq!(
        fs::read(manager.spec().working_dir.join("data/data.txt"))?,
        b"test"
    );
    let bad = Options {
        archives: vec![source.join("bad.zip").display().to_string()],
        ..Options::default()
    };
    let count = fs::read_dir(source)?.count();
    assert!(PythonEnvManager::open_in(&bad, source).is_err());
    assert_eq!(fs::read_dir(source)?.count(), count);
    assert!(!source.join("escaped").exists());
    Ok(())
}
