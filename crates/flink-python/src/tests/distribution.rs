use crate::{
    PythonConfigOptions as Options, PythonEnvManager, PythonFunctionKind, PythonFunctionRunner,
    PythonUdfDescriptor,
};
use flink_table_common::{FieldValue, LogicalType, RowData};
use rh_common_error::{ErrorCode, Result};
use std::{collections::BTreeMap, env, fs, path::Path, process::Command};

fn python(dir: &Path, source: &str) -> Result<()> {
    let output = Command::new("python3")
        .args(["-I", "-B", "-c", source])
        .current_dir(dir)
        .output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

fn options(entries: &[(&str, String)]) -> Result<Options> {
    Options::from_map(
        &entries
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect::<BTreeMap<_, _>>(),
    )
}

async fn import_value(options: Options, module: &str) -> Result<String> {
    let udf = PythonUdfDescriptor::new(
        "import",
        module,
        "value",
        PythonFunctionKind::ScalarFunction,
        vec![],
        LogicalType::VarChar,
    );
    let mut runner = PythonFunctionRunner::process(options, udf).await?;
    runner.open().await?;
    runner.process_row(&RowData::insert(vec![])).await?;
    let rows = runner.finish_rows().await?;
    runner.close().await?;
    assert_eq!(rows.len(), 1);
    let FieldValue::VarChar(value) = &rows[0].fields[0] else {
        panic!("expected string")
    };
    Ok(value.clone())
}

fn environments(root: &Path) -> Result<()> {
    python(
        root,
        r#"
import os, shutil, sys, tarfile, venv, zipfile
from pathlib import Path
venv.EnvBuilder(symlinks=True, with_pip=False).create('venv')
for name in ('venv', 'conda'):
    prefix = Path(name)
    site = prefix / 'lib' / ('python%d.%d' % sys.version_info[:2]) / 'site-packages'
    site.mkdir(parents=True, exist_ok=True)
    (site / 'env_lib.py').write_text('name = ' + repr(name))
    if name == 'conda':
        (prefix / 'conda-meta').mkdir()
        (prefix / 'bin').mkdir()
        shutil.copy2(sys.executable, prefix / 'bin/python')
        os.symlink('python', prefix / 'bin/python3')
with tarfile.open('conda.tar.gz', 'w:gz') as archive:
    archive.add('conda', arcname='.')
with zipfile.ZipFile('venv.zip', 'w', zipfile.ZIP_DEFLATED) as z:
    z.write(sys.executable, 'outer/bin/python3')
    z.writestr('outer/pyvenv.cfg', Path('venv/pyvenv.cfg').read_text())
    z.writestr('outer/lib/python3/site-packages/env_lib.py', "name = 'venv'")
with zipfile.ZipFile('code.zip', 'w') as z:
    z.writestr('from_zip.py', 'number = 6')
with zipfile.ZipFile('resources.zip', 'w') as z:
    z.writestr('name.txt', 'archive')
"#,
    )?;
    fs::create_dir(root.join("extra"))?;
    fs::write(root.join("extra/injected.py"), "value = 'extra'")?;
    fs::write(
        root.join("check_env.py"),
        r#"
import os
from pathlib import Path
import env_lib, injected, from_zip
def value():
    prefix = Path(os.environ['CONDA_PREFIX' if env_lib.name == 'conda' else 'VIRTUAL_ENV'])
    assert Path(os.environ['PATH'].split(os.pathsep)[0]) == prefix / 'bin'
    assert Path.cwd() == Path(os.environ['_PYTHON_WORKING_DIR'])
    assert any(p.startswith(str(prefix)) and p.endswith('site-packages')
               for p in os.environ['PYTHONPATH'].split(os.pathsep))
    return '-'.join([env_lib.name, injected.value, str(from_zip.number),
                     Path('data/name.txt').read_text(), os.environ['LABEL']])
"#,
    )?;
    Ok(())
}

#[tokio::test]
async fn existing_and_packed_venv_and_conda_import_staged_dependencies() -> Result<()> {
    let fixture = PythonEnvManager::open(&Options::default())?;
    let root = &fixture.spec().working_dir;
    environments(root)?;
    for (key, source, expected) in [
        (Options::VENV, "venv", "venv"),
        (Options::CONDA, "conda", "conda"),
        (Options::VENV, "venv.zip#runtime", "venv"),
        (Options::CONDA, "conda.tar.gz#runtime", "conda"),
    ] {
        let config = options(&[
            (key, root.join(source).display().to_string()),
            (
                Options::FILES,
                format!(
                    "{}/check_env.py,{}/code.zip",
                    root.display(),
                    root.display()
                ),
            ),
            (
                Options::ARCHIVES,
                format!("{}/resources.zip#data", root.display()),
            ),
            (Options::ENV, "LABEL=config".into()),
            (
                Options::PYTHON_PATH,
                root.join("extra").display().to_string(),
            ),
        ])?;
        assert_eq!(
            import_value(config, "check_env").await?,
            format!("{expected}-extra-6-archive-config")
        );
    }
    assert!(root.join("venv/bin/python3").is_file());
    assert!(root.join("conda/bin/python").is_file());
    let config = options(&[(
        Options::ARCHIVES,
        format!("{}/conda.tar.gz#packed", root.display()),
    )])?;
    let prepared = PythonEnvManager::prepare(&config)?;
    let spec = prepared.spec();
    assert_eq!(spec.executable, spec.working_dir.join("packed/bin/python3"));
    assert_eq!(
        Path::new(&spec.env_vars["CONDA_PREFIX"]),
        spec.working_dir.join("packed")
    );
    Ok(())
}

const CREATE_WHEEL: &str = r#"
import hashlib, zipfile
from pathlib import Path
wheelhouse = Path("wheels")
wheelhouse.mkdir()
wheel = wheelhouse / "demo_pkg-1.0-py3-none-any.whl"
metadata = "demo_pkg-1.0.dist-info/"
with zipfile.ZipFile(wheel, "w") as z:
    z.writestr("demo_pkg/__init__.py", "answer = 40")
    z.writestr(metadata + "METADATA", "Metadata-Version: 2.1\nName: demo-pkg\nVersion: 1.0\n")
    z.writestr(metadata + "WHEEL", "Wheel-Version: 1.0\nGenerator: fixture\nRoot-Is-Purelib: true\nTag: py3-none-any\n")
    z.writestr(metadata + "RECORD", "".join(name + ",,\n" for name in z.namelist() + [metadata + "RECORD"]))
digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
Path("requirements.txt").write_text("demo-pkg==1.0 --hash=sha256:" + digest + "\n./support\n")
Path("support").mkdir()
Path("support/local_lib.py").write_text("increment = 2")
Path("combine.py").write_text("import demo_pkg, local_lib\ndef value(): return str(demo_pkg.answer + local_lib.increment)")
"#;

fn wheel_options(root: &Path, wheelhouse: bool) -> Result<Options> {
    let requirements = root.join("requirements.txt");
    let spec = if wheelhouse {
        format!(
            "{}#{}",
            requirements.display(),
            root.join("wheels").display()
        )
    } else {
        requirements.display().to_string()
    };
    options(&[
        (
            Options::FILES,
            root.join("combine.py").display().to_string(),
        ),
        (Options::REQUIREMENTS, spec),
        (
            Options::REQUIREMENTS_CACHE_DIR,
            root.join("content-cache").display().to_string(),
        ),
    ])
}

#[tokio::test]
async fn offline_hashed_wheelhouse_and_local_directory_reuse_verified_cache() -> Result<()> {
    let fixture = PythonEnvManager::open(&Options::default())?;
    let root = &fixture.spec().working_dir;
    python(root, CREATE_WHEEL)?;
    let options = wheel_options(root, true)?;
    let cache_path = {
        let manager = PythonEnvManager::prepare(&options)?;
        let spec = manager.spec();
        let installed = Path::new(&spec.env_vars["_PYTHON_REQUIREMENTS_INSTALL_DIR"]);
        let cached = Path::new(&spec.env_vars["_PYTHON_REQUIREMENTS_CACHE_PATH"]);
        assert!(installed.starts_with(&spec.working_dir));
        assert!(cached.starts_with(root.join("content-cache")));
        assert_eq!(cached.file_name().unwrap().len(), 64);
        assert!(cached.join("installed/demo_pkg/__init__.py").is_file());
        fs::write(installed.join("demo_pkg/__init__.py"), "answer = 0")?;
        cached.to_owned()
    };
    let metadata = fs::metadata(cache_path.join("sha256"))?.modified()?;
    assert_eq!(import_value(options.clone(), "combine").await?, "42");
    assert_eq!(
        fs::metadata(cache_path.join("sha256"))?.modified()?,
        metadata
    );
    assert_eq!(fs::read_dir(root.join("content-cache"))?.count(), 1);
    fs::write(root.join("support/local_lib.py"), "increment = 3")?;
    assert_eq!(import_value(options.clone(), "combine").await?, "43");
    assert_eq!(fs::read_dir(root.join("content-cache"))?.count(), 2);
    fs::write(root.join("support/local_lib.py"), "increment = 2")?;
    fs::write(cache_path.join("installed/local_lib.py"), "increment = 9")?;
    let err = PythonEnvManager::prepare(&options).unwrap_err();
    assert!(err.message.contains("cache checksum mismatch"), "{err}");
    Ok(())
}

#[tokio::test]
async fn direct_wheel_and_package_directory_require_no_index() -> Result<()> {
    let fixture = PythonEnvManager::open(&Options::default())?;
    let root = &fixture.spec().working_dir;
    python(root, CREATE_WHEEL)?;
    fs::create_dir(root.join("local_lib"))?;
    fs::write(root.join("local_lib/__init__.py"), "increment = 5")?;
    fs::write(
        root.join("requirements.txt"),
        "# offline\n./wheels/demo_pkg-1.0-py3-none-any.whl\n./local_lib\n",
    )?;
    assert_eq!(
        import_value(wheel_options(root, false)?, "combine").await?,
        "45"
    );
    Ok(())
}

#[test]
fn invalid_requirements_never_publish_partial_packages_or_leak_staging() -> Result<()> {
    let fixture = PythonEnvManager::open(&Options::default())?;
    let root = &fixture.spec().working_dir;
    python(root, CREATE_WHEEL)?;
    let parent = root.join("runs");
    fs::create_dir(&parent)?;
    let config = wheel_options(root, true)?;
    for (line, expected) in [
        ("demo-pkg==1.0 --hash=sha256:0000000000000000000000000000000000000000000000000000000000000000", "HASHES"),
        ("unavailable-flink-package==7", "unavailable-flink-package"),
        ("./missing.whl", "missing.whl"),
    ] {
        fs::write(root.join("requirements.txt"), line)?;
        let err = PythonEnvManager::prepare_in(&config, &parent).unwrap_err();
        assert!(err.message.contains(expected), "{err}");
        assert_eq!(fs::read_dir(&parent)?.count(), 0);
        assert_eq!(fs::read_dir(root.join("content-cache"))?.count(), 0);
    }
    Ok(())
}

#[test]
fn environment_config_preserves_existing_pythonpath_and_rejects_conflicts() -> Result<()> {
    let config = options(&[
        (Options::PYTHON_PATH, "preferred".into()),
        (Options::ENV, "PYTHONPATH=existing".into()),
    ])?;
    let manager = PythonEnvManager::open(&config)?;
    let path = &manager.spec().env_vars["PYTHONPATH"];
    assert_eq!(
        env::split_paths(path).skip(1).collect::<Vec<_>>(),
        [Path::new("preferred"), Path::new("existing")]
    );
    assert!(options(&[(Options::VENV, "a".into()), (Options::CONDA, "b".into())]).is_err());
    for key in [
        Options::VENV,
        Options::CONDA,
        Options::REQUIREMENTS_CACHE_DIR,
    ] {
        assert!(options(&[(key, "".into())]).is_err());
    }
    Ok(())
}

#[test]
fn invalid_interpreters_and_corrupt_archives_have_path_diagnostics() -> Result<()> {
    let fixture = PythonEnvManager::open(&Options::default())?;
    let root = &fixture.spec().working_dir;
    fs::write(root.join("bad.zip"), "not an archive")?;
    fs::write(root.join("nonexec"), "not an executable")?;
    fs::create_dir(root.join("empty"))?;
    let parent = root.join("staging");
    fs::create_dir(&parent)?;
    for (key, name, expected) in [
        (Options::EXECUTABLE, "missing", "missing"),
        (Options::EXECUTABLE, "nonexec", "nonexec"),
        (Options::EXECUTABLE, "empty", "empty"),
        (Options::CONDA, "empty", "CONDA_PREFIX"),
        (Options::VENV, "missing", "VIRTUAL_ENV"),
        (Options::VENV, "bad.zip", "bad.zip"),
        (Options::ARCHIVES, "bad.zip", "cannot unpack"),
        (Options::FILES, "missing.py", "missing.py"),
        (Options::REQUIREMENTS, "missing.txt", "missing.txt"),
    ] {
        let config = options(&[(key, root.join(name).display().to_string())])?;
        let err = PythonEnvManager::prepare_in(&config, &parent).unwrap_err();
        assert!(matches!(err.code, ErrorCode::Config | ErrorCode::Io));
        assert!(err.message.contains(expected), "{err}");
        assert_eq!(fs::read_dir(&parent)?.count(), 0);
    }
    Ok(())
}

#[test]
fn archive_links_cannot_escape_or_redirect_extraction() -> Result<()> {
    let fixture = PythonEnvManager::open(&Options::default())?;
    let root = &fixture.spec().working_dir;
    python(
        root,
        r#"
import tarfile, zipfile, stat
with tarfile.open("escape.tar", "w") as archive:
    link = tarfile.TarInfo("redirect")
    link.type = tarfile.SYMTYPE
    link.linkname = "../.."
    archive.addfile(link)
    archive.addfile(tarfile.TarInfo("redirect/escaped"))
with zipfile.ZipFile("escape.zip", "w") as archive:
    link = zipfile.ZipInfo("python")
    link.external_attr = (stat.S_IFLNK | 0o777) << 16
    archive.writestr(link, "/usr/bin/python3")
"#,
    )?;
    for name in ["escape.tar", "escape.zip"] {
        let config = options(&[(Options::ARCHIVES, root.join(name).display().to_string())])?;
        assert!(PythonEnvManager::open_in(&config, root).is_err());
        assert!(!root.join("escaped").exists());
        assert_eq!(fs::read_dir(root)?.count(), 2);
    }
    Ok(())
}
