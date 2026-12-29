use crate::{millis, path::scheme_name, poisoned, FileStatus, FileSystem, Path, WriteMode};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{collections::BTreeMap, sync::RwLock, time::SystemTime};

fn now() -> i64 {
    millis(SystemTime::now())
}

fn error(path: &Path, reason: &str) -> RhError {
    RhError::new(ErrorCode::Io, format!("{path}: {reason}"))
}

#[derive(Debug)]
enum Node {
    File { bytes: Vec<u8>, modified: i64 },
    Dir(Directory),
}

impl Node {
    fn status(&self, path: Path) -> FileStatus {
        let (len, modified_time_ms) = match self {
            Self::File { bytes, modified } => (bytes.len() as u64, *modified),
            Self::Dir(dir) => (0, dir.modified),
        };
        FileStatus {
            path,
            len,
            is_dir: matches!(self, Self::Dir(_)),
            modified_time_ms,
        }
    }
}

#[derive(Debug)]
struct Directory {
    children: BTreeMap<String, Node>,
    modified: i64,
}

impl Directory {
    fn new() -> Self {
        Self {
            children: BTreeMap::new(),
            modified: now(),
        }
    }

    fn lookup(&self, parts: &[&str]) -> Option<&Node> {
        let (name, parents) = parts.split_last()?;
        let mut dir = self;
        for &part in parents {
            let Node::Dir(child) = dir.children.get(part)? else {
                return None;
            };
            dir = child;
        }
        dir.children.get(*name)
    }

    fn require(&self, parts: &[&str], path: &Path) -> Result<&Node> {
        self.lookup(parts).ok_or_else(|| error(path, "not found"))
    }

    fn mkdirs(&mut self, parts: &[&str], path: &Path) -> Result<&mut Self> {
        let mut dir = self;
        for &part in parts {
            let node = dir.children.entry(part.into()).or_insert_with(|| {
                dir.modified = now();
                Node::Dir(Directory::new())
            });
            let Node::Dir(child) = node else {
                return Err(error(path, "not a directory"));
            };
            dir = child;
        }
        Ok(dir)
    }

    // Only called for parents validated under the same exclusive tree lock.
    fn existing_dir(&mut self, parts: &[&str]) -> &mut Self {
        let mut dir = self;
        for &part in parts {
            let Some(Node::Dir(child)) = dir.children.get_mut(part) else {
                unreachable!("validated directory disappeared under write lock")
            };
            dir = child;
        }
        dir
    }

    fn insert(&mut self, name: &str, node: Node) {
        self.children.insert(name.to_owned(), node);
        self.modified = now();
    }

    fn remove(&mut self, name: &str) -> Node {
        self.modified = now();
        self.children
            .remove(name)
            .expect("checked under write lock")
    }
}

/// A registry-local directory tree. Each authority gets a distinct root.
/// Reads hold a shared lock, while publication and moves take one exclusive lock.
#[derive(Debug)]
pub struct MemoryFileSystem {
    scheme: String,
    root: RwLock<Directory>,
}

impl Default for MemoryFileSystem {
    fn default() -> Self {
        let mut root = Directory::new();
        root.insert("", Node::Dir(Directory::new()));
        Self {
            scheme: "mem".into(),
            root: RwLock::new(root),
        }
    }
}

impl MemoryFileSystem {
    /// An isolated in-memory backend for a plugin scheme, useful for tests.
    pub fn with_scheme(scheme: &str) -> Result<Self> {
        Ok(Self {
            scheme: scheme_name(scheme)?,
            ..Self::default()
        })
    }

    fn parts<'a>(&self, path: &'a Path) -> Result<Vec<&'a str>> {
        path.ensure_scheme(self.scheme())?;
        let mut parts = vec![path.authority().unwrap_or("")];
        for part in path.path().split('/') {
            match part {
                "" | "." => continue,
                ".." if parts.len() == 1 => return Err(error(path, "path escapes its root")),
                ".." => {
                    parts.pop();
                }
                name => parts.push(name),
            }
        }
        Ok(parts)
    }
}

impl FileSystem for MemoryFileSystem {
    fn scheme(&self) -> &str {
        &self.scheme
    }

    fn exists(&self, path: &Path) -> Result<bool> {
        let parts = self.parts(path)?;
        Ok(self.root.read().map_err(poisoned)?.lookup(&parts).is_some())
    }

    fn stat(&self, path: &Path) -> Result<FileStatus> {
        let parts = self.parts(path)?;
        let tree = self.root.read().map_err(poisoned)?;
        Ok(tree.require(&parts, path)?.status(path.clone()))
    }

    fn read(&self, path: &Path) -> Result<Vec<u8>> {
        let parts = self.parts(path)?;
        let tree = self.root.read().map_err(poisoned)?;
        match tree.require(&parts, path)? {
            Node::File { bytes, .. } => Ok(bytes.clone()),
            Node::Dir(_) => Err(error(path, "is a directory")),
        }
    }

    fn write(&self, path: &Path, data: &[u8], mode: WriteMode) -> Result<()> {
        self.write_atomic(path, data, mode)
    }

    fn write_atomic(&self, path: &Path, data: &[u8], mode: WriteMode) -> Result<()> {
        let parts = self.parts(path)?;
        let (name, parents) = parts.split_last().unwrap();
        if parents.is_empty() {
            return Err(error(path, "cannot write to a filesystem root"));
        }
        let bytes = data.to_vec();
        let mut tree = self.root.write().map_err(poisoned)?;
        let dir = tree.mkdirs(parents, path)?;
        match dir.children.get(*name) {
            Some(Node::Dir(_)) => return Err(error(path, "is a directory")),
            Some(_) if mode == WriteMode::NoOverwrite => return Err(error(path, "already exists")),
            _ => {}
        }
        dir.insert(
            name,
            Node::File {
                bytes,
                modified: now(),
            },
        );
        Ok(())
    }

    fn rename_atomic(&self, src: &Path, dst: &Path, mode: WriteMode) -> Result<()> {
        let from = self.parts(src)?;
        let to = self.parts(dst)?;
        if from[0] != to[0] || from.len() == 1 || to.len() == 1 {
            return Err(error(
                dst,
                "cannot rename across or replace filesystem roots",
            ));
        }
        let (old_name, old_parent) = from.split_last().unwrap();
        let (new_name, new_parent) = to.split_last().unwrap();
        let mut tree = self.root.write().map_err(poisoned)?;
        let source = tree.require(&from, src)?;
        if from == to && mode == WriteMode::Overwrite {
            return Ok(());
        }
        if new_parent.starts_with(&from) {
            return Err(error(dst, "cannot move a directory into itself"));
        }
        let Node::Dir(parent) = tree.require(new_parent, dst)? else {
            return Err(error(dst, "destination parent is not a directory"));
        };
        if let Some(existing) = parent.children.get(*new_name) {
            if mode == WriteMode::NoOverwrite {
                return Err(error(dst, "already exists"));
            }
            match (source, existing) {
                (Node::File { .. }, Node::File { .. }) => {}
                (Node::Dir(_), Node::Dir(dir)) if dir.children.is_empty() => {}
                _ => return Err(error(dst, "incompatible type or non-empty directory")),
            }
        }
        // Both parents exist and the destination parent cannot be in the moved
        // subtree. No lookup can fail or observe the intermediate state.
        let node = tree.existing_dir(old_parent).remove(old_name);
        tree.existing_dir(new_parent).insert(new_name, node);
        Ok(())
    }

    fn delete(&self, path: &Path, recursive: bool) -> Result<()> {
        let parts = self.parts(path)?;
        let (name, parents) = parts.split_last().unwrap();
        let mut tree = self.root.write().map_err(poisoned)?;
        if let Node::Dir(dir) = tree.require(&parts, path)? {
            if !recursive && !dir.children.is_empty() {
                return Err(error(path, "directory not empty"));
            }
        }
        tree.existing_dir(parents).remove(name);
        Ok(())
    }

    fn mkdirs(&self, path: &Path) -> Result<()> {
        let parts = self.parts(path)?;
        self.root.write().map_err(poisoned)?.mkdirs(&parts, path)?;
        Ok(())
    }

    fn list_status(&self, path: &Path) -> Result<Vec<FileStatus>> {
        let parts = self.parts(path)?;
        let tree = self.root.read().map_err(poisoned)?;
        match tree.require(&parts, path)? {
            file @ Node::File { .. } => Ok(vec![file.status(path.clone())]),
            Node::Dir(dir) => dir
                .children
                .iter()
                .map(|(name, node)| Ok(node.status(path.join(name)?)))
                .collect(),
        }
    }
}
