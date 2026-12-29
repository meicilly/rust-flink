"""Extract into an empty directory, deferring internal environment links."""

import os
import shutil
import stat
import sys
import tarfile
import zipfile
from pathlib import Path

source, root = map(Path, sys.argv[1:])
links = []


def destination(name):
    if Path(name).anchor or ".." in Path(name).parts:
        raise ValueError("archive entry outside working directory")
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def stage(name, directory, mode, reader):
    path = destination(name)
    if directory:
        path.mkdir(parents=True, exist_ok=True)
        return
    with reader() as src, path.open("xb") as dst:
        shutil.copyfileobj(src, dst)
    if mode & 0o111:
        path.chmod(0o700)


if zipfile.is_zipfile(source):
    with zipfile.ZipFile(source) as archive:
        for entry in archive.infolist():
            mode = entry.external_attr >> 16
            if stat.S_ISLNK(mode):
                links.append((destination(entry.filename), archive.read(entry).decode(), False))
                continue
            if stat.S_IFMT(mode) not in (0, stat.S_IFREG, stat.S_IFDIR):
                raise ValueError("unsupported zip entry")
            stage(entry.filename, entry.is_dir(), mode, lambda: archive.open(entry))
else:
    with tarfile.open(source) as archive:
        for entry in archive:
            if entry.issym() or entry.islnk():
                links.append((destination(entry.name), entry.linkname, entry.islnk()))
                continue
            if not (entry.isdir() or entry.isfile()):
                raise ValueError("unsupported tar entry")
            stage(entry.name, entry.isdir(), entry.mode, lambda: archive.extractfile(entry))

# conda-pack commonly uses relative links such as bin/python -> python3.
# All parent directories already exist. No writes follow a symlink, even
# when archive members are deliberately ordered to redirect later entries.
for path, target, hard in links:
    if hard:
        original = destination(target)
        if not original.is_file():
            raise ValueError("invalid archive hard link")
        os.link(original, path)
for path, target, hard in links:
    if not hard:
        if Path(target).anchor:
            raise ValueError("absolute archive link")
        path.symlink_to(target)
for path, _, _ in links:
    path.resolve(strict=True).relative_to(root)
