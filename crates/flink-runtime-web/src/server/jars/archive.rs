//! Only generated paths are ever written. Info-ZIP checks the entire archive
//! (including CRCs) and streams the manifest without unpacking member paths.
use super::{query::invalid, wait_for};
use crate::JobID;
use rh_common_error::Result;
use std::{
    env, fs,
    io::{self, Read},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};

const FILENAME: &str = "upload.jar";
const MANIFEST_LIMIT: u64 = 1024 * 1024;

pub(super) struct TempDir(pub(super) PathBuf);

impl TempDir {
    pub(super) fn create(root: &Path) -> Result<Self> {
        let path = root
            .canonicalize()?
            .join(format!("flink-web-jar-{}", JobID::new()));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub(super) struct Archive {
    directory: TempDir,
    pub(super) entry: Option<String>,
}

impl Archive {
    pub(super) async fn store(bytes: &[u8]) -> Result<Self> {
        let bytes = bytes.to_owned();
        tokio::task::spawn_blocking(move || {
            let root = env::var_os("FLINK_WEB_JAR_DIR")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(env::temp_dir);
            fs::create_dir_all(&root)?;
            let directory = TempDir::create(&root)?;
            fs::write(directory.0.join(FILENAME), bytes)?;
            let entry = inspect(&directory.0)?;
            Ok(Self { directory, entry })
        })
        .await
        .map_err(|e| invalid(format!("JAR upload task: {e}")))?
    }

    pub(super) fn path(&self) -> PathBuf {
        self.directory.0.join(FILENAME)
    }

    // DELETE must unlink the archive even if a listing still holds an Arc.
    pub(super) fn delete(&self) -> Result<()> {
        match fs::remove_file(self.path()) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e.into()),
            _ => Ok(()),
        }
    }
}

fn unzip(directory: &Path) -> Command {
    let mut command = Command::new("unzip");
    command
        .current_dir(directory)
        .env_remove("UNZIP")
        .env_remove("UNZIPOPT")
        .stdin(Stdio::null())
        .stderr(Stdio::null());
    command
}

fn inspect(directory: &Path) -> Result<Option<String>> {
    let check = unzip(directory)
        .stdout(Stdio::null())
        .args(["-tqq", FILENAME])
        .spawn()
        .map_err(|e| invalid(format!("Cannot validate JAR with unzip: {e}")))?;
    if !wait_for(check, "JAR/ZIP validation", Duration::from_secs(10))?.success() {
        return Err(invalid("Invalid or corrupt JAR/ZIP archive"));
    }

    let mut child = unzip(directory)
        .stdout(Stdio::piped())
        .args(["-pC", FILENAME, "META-INF/MANIFEST.MF"])
        .spawn()?;
    let mut manifest = Vec::new();
    let read = child
        .stdout
        .take()
        .ok_or_else(|| invalid("Missing unzip output for JAR manifest"))?
        .take(MANIFEST_LIMIT + 1)
        .read_to_end(&mut manifest);
    if read.is_err() || manifest.len() as u64 > MANIFEST_LIMIT {
        let _ = child.kill();
        let _ = child.wait();
        return Err(invalid("Unreadable or oversized JAR manifest"));
    }
    match child.wait()?.code() {
        Some(0) => main_class(&manifest),
        Some(11) => Ok(None), // No matching entry in a valid archive.
        _ => Err(invalid("Cannot read META-INF/MANIFEST.MF from JAR/ZIP")),
    }
}

fn main_class(manifest: &[u8]) -> Result<Option<String>> {
    // Lines can fold in the middle of a UTF-8 character. Unfold bytes before
    // decoding, and ignore per-entry attributes after the first blank line.
    let mut unfolded = Vec::with_capacity(manifest.len());
    for line in manifest.split(|&byte| byte == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.is_empty() {
            break;
        }
        if let Some(rest) = line.strip_prefix(b" ") {
            unfolded.extend_from_slice(rest);
        } else {
            unfolded.push(b'\n');
            unfolded.extend_from_slice(line);
        }
    }
    let text =
        std::str::from_utf8(&unfolded).map_err(|_| invalid("Invalid UTF-8 in MANIFEST.MF"))?;
    let mut main = None;
    let mut program = None;
    for (key, value) in text.lines().filter_map(|line| line.split_once(':')) {
        let value = value.trim();
        if value.is_empty() {
            continue;
        }
        if key.eq_ignore_ascii_case("program-class") {
            program = Some(value);
        } else if key.eq_ignore_ascii_case("Main-Class") {
            main = Some(value);
        }
    }
    Ok(program.or(main).map(str::to_owned))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_uses_the_bridges_entry_precedence_and_only_main_attributes() -> Result<()> {
        let manifest =
            b"Manifest-Version: 1.0\nProgram-Class: web.\n Jo\n b\nMAIN-CLASS: other.Job\n\n";
        assert_eq!(main_class(manifest)?.as_deref(), Some("web.Job"));
        let section = b"Manifest-Version: 1.0\r\n\r\nName: lib/x\r\nMain-Class: other.Job\r\n";
        assert_eq!(main_class(section)?, None);
        let folded = b"Main-Class: example.\xe4\r\n \xba\x8c\r\n";
        assert_eq!(main_class(folded)?.as_deref(), Some("example.二"));
        Ok(())
    }
}
