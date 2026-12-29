"""Prepare a private import tree. Local inputs never require an index."""

import hashlib
import importlib.util
import os
import re
import runpy
import shutil
import sys
import sysconfig
import tempfile
from pathlib import Path
from urllib.parse import unquote

root, base = map(Path, sys.argv[1:])
requirements = root / "requirements.txt"
wheelhouse = root / "cache"
installed = root / "installed"
inputs = root / "inputs"
inputs.mkdir()


def digest(path):
    """Length-delimited names and content digests, independent of mtimes."""
    result = hashlib.sha256()
    for item in [path] + sorted(path.rglob("*")):
        if item.is_symlink() or not (item.is_file() or item.is_dir()):
            raise ValueError(f"unsupported link or special file in dependency: {item}")
        result.update(os.fsencode(item.relative_to(path)) + b"\0")
        if item.is_dir():
            result.update(b"D")
        else:
            content = hashlib.sha256()
            with item.open("rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    content.update(block)
            result.update(b"F" + content.digest())
    return result.hexdigest()


def prepare_inputs():
    # Resolve relative paths next to the original requirements.txt, even
    # though pip and the worker will only see our private copies.
    packages, directories = [], []
    lines = re.sub(r"\\\r?\n", " ", requirements.read_text(encoding="utf-8-sig"))
    for index, line in enumerate(lines.splitlines()):
        line = re.sub(r"(^|\s)#.*", "", line).strip()
        if not line:
            continue
        name, _, hashes = line.partition(" --hash=")
        name = name.strip()
        if name.startswith("file://"):
            name = unquote(name[7:])
        path = base / name
        if name.startswith((".", "/")) or name.endswith(".whl") or path.is_dir():
            if not path.exists() and wheelhouse.is_dir() and Path(name).name == name:
                path = wheelhouse / name
            if path.is_symlink() or not path.exists():
                raise ValueError(f"missing or linked local requirement: {path}")
            folder = inputs / str(index)
            folder.mkdir()
            target = folder / path.name
            if path.is_dir():
                if hashes:
                    raise ValueError("wheel hashes cannot be applied to a directory")
                if path.resolve() in root.parents:
                    raise ValueError(f"cannot stage requirements inside {path}")
                shutil.copytree(path, target, symlinks=True)
                directories.append(target)
            elif path.suffix == ".whl":
                shutil.copyfile(path, target)
                packages.append(target.as_uri() + (" --hash=" + hashes if hashes else ""))
            else:
                raise ValueError(f"expected local directory or wheel: {path}")
        else:
            packages.append(line)
    return packages, directories


def run_pip(packages, target, offline):
    if importlib.util.find_spec("pip") is None:
        # Use the interpreter's bundled pip in place, without modifying it.
        import ensurepip
        wheels = Path(sysconfig.get_config_var("WHEEL_PKG_DIR") or
                      Path(ensurepip.__file__).parent / "_bundled")
        bundled = sorted(wheels.glob("pip-*.whl"))
        if not bundled:
            raise RuntimeError("install pip or provide the ensurepip wheel")
        sys.path.insert(0, str(bundled[-1]))
    args = ["pip", "--disable-pip-version-check", "--no-input", "--no-cache-dir",
            "install", "--ignore-installed", "--no-compile", "--target", str(target)]
    if offline:
        # --no-index alone does not exclude direct URLs in dependency metadata.
        def deny_network(event, _args):
            if event in ("socket.connect", "socket.getaddrinfo"):
                raise ValueError("network access disabled for offline requirements")
        sys.addaudithook(deny_network)
        for key in list(os.environ):
            if key.startswith("PIP_"):
                del os.environ[key]
        os.environ["PIP_CONFIG_FILE"] = os.devnull
        args.extend(["--no-index", "--only-binary=:all:"])
        if wheelhouse.is_dir():
            args.extend(["--find-links", str(wheelhouse)])
    spec = root / "resolved.txt"
    spec.write_text("\n".join(packages) + "\n", encoding="utf-8")
    sys.argv = args + ["-r", str(spec)]
    try:
        runpy.run_module("pip", run_name="__main__")
    except SystemExit as exit_status:
        if exit_status.code:
            raise


def populate(target):
    if packages:
        run_pip(packages, target, offline)
    for directory in directories:
        if (directory / "__init__.py").is_file():
            shutil.copytree(directory, target / directory.name)
        else:
            shutil.copytree(directory, target, dirs_exist_ok=True)


def prepare_cached():
    # Hash exactly the staged inputs and the target interpreter ABI. Never
    # publish a failed installation or serve a partially written cache tree.
    key = hashlib.sha256()
    for value in ("v1", sys.version, sysconfig.get_platform(), sys.implementation.cache_tag,
                  digest(requirements), digest(inputs), digest(wheelhouse) if wheelhouse.is_dir() else ""):
        key.update(value.encode() + b"\0")
    default = Path(os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache")) / "flink-python"
    cache = Path(os.environ.get("_PYTHON_REQUIREMENTS_CACHE_DIR", default)).resolve()
    cache.mkdir(mode=0o700, parents=True, exist_ok=True)
    entry = cache / key.hexdigest()
    if not entry.exists():
        with tempfile.TemporaryDirectory(dir=cache) as tmp:
            pending = Path(tmp) / "entry"
            tree = pending / "installed"
            tree.mkdir(parents=True)
            populate(tree)
            (pending / "sha256").write_text(digest(tree))
            try:
                pending.rename(entry)
            except OSError:
                if not entry.is_dir():  # Another worker may have published first.
                    raise
    tree = entry / "installed"
    if entry.is_symlink() or digest(tree) != (entry / "sha256").read_text():
        raise ValueError(f"requirements cache checksum mismatch: {entry}")
    shutil.copytree(tree, installed, dirs_exist_ok=True)
    (root / "cache-path").write_text(str(entry), encoding="utf-8")


packages, directories = prepare_inputs()
offline = (wheelhouse.is_dir() or any(inputs.iterdir()) or "--no-index" in packages
           or os.environ.get("PIP_NO_INDEX", "").lower() in ("1", "true", "yes"))
if offline:
    prepare_cached()
else:
    # Index results can change independently of requirements.txt.
    populate(installed)
