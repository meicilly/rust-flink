//! Locate the dashboard once per monitor and open only the requested asset.

use crate::http::ResponseBody;
use std::{
    env,
    fs::File,
    io,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::task::spawn_blocking;

const INDEX: &str = "index.html";
const IMMUTABLE: &str = "public, max-age=31536000, immutable";

/// Dashboard settings for [`crate::WebMonitorServer::bind_with_config`].
#[derive(Clone, Debug, Default)]
pub struct WebUiConfig {
    /// Directory containing `index.html`. A nonempty `FLINK_WEB_UI_DIR` takes
    /// precedence. If neither directory is usable, the monitor searches beside
    /// the executable, in the working directory and in the source tree.
    pub web_ui_dir: Option<PathBuf>,
}

impl WebUiConfig {
    /// Probe only the candidate roots and their entry points at startup.
    pub(crate) async fn discover(self) -> io::Result<StaticAssets> {
        let assets = spawn_blocking(move || {
            let override_dir = env::var_os("FLINK_WEB_UI_DIR")
                .filter(|dir| !dir.is_empty())
                .map(PathBuf::from);
            let exe_dir = env::current_exe()
                .ok()
                .and_then(|exe| exe.parent().map(|dir| dir.join("web-dashboard")));
            StaticAssets::from_directories(
                override_dir
                    .into_iter()
                    .chain(self.web_ui_dir)
                    .chain(exe_dir)
                    .chain([
                        PathBuf::from("web-dashboard"),
                        PathBuf::from("crates/flink-runtime-web/web-dashboard"),
                        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/web-dashboard")),
                    ]),
            )
        })
        .await?;
        Ok(assets)
    }
}

/// The selected canonical directory, or the embedded dashboard if none matched.
#[derive(Clone)]
pub(crate) struct StaticAssets {
    root: Option<Arc<Path>>,
}

/// A dashboard response prepared without reading the file contents.
pub(crate) struct Asset {
    /// MIME type of the resolved asset, including the charset for text.
    pub(crate) content_type: &'static str,
    /// Cache policy for the resolved asset.
    pub(crate) cache_control: &'static str,
    /// File handle or embedded bytes to send for GET.
    pub(crate) body: ResponseBody,
}

impl StaticAssets {
    /// Select the first directory with an entry point confined to that root.
    pub(crate) fn from_directories(dirs: impl IntoIterator<Item = PathBuf>) -> Self {
        let root = dirs.into_iter().find_map(|dir| {
            let root = dir.canonicalize().ok()?;
            resolve_file(&root, INDEX).ok()??;
            Some(Arc::from(root))
        });
        Self { root }
    }

    /// Look up a validated path, falling back to the entry point for SPA routes.
    pub(crate) async fn get(&self, AssetPath(name): AssetPath<'_>) -> io::Result<Option<Asset>> {
        let Some(root) = self.root.clone() else {
            return Ok(embedded(name));
        };
        let name = name.to_owned();
        // Never expose filesystem errors or treat a denied lookup as a missing SPA route.
        Ok(spawn_blocking(move || disk_asset(&root, &name).ok()).await?)
    }
}

/// A relative dashboard path validated after URL decoding.
pub(crate) struct AssetPath<'a>(&'a str);

impl<'a> AssetPath<'a> {
    /// Reject absolute paths, nested escapes and traversal before any fallback.
    pub(crate) fn parse(path: &'a str) -> Option<Self> {
        let name = path.strip_prefix('/')?;
        if path.contains("//")
            || name.contains(['\\', '\0', ':', '%'])
            || name.split('/').any(|part| matches!(part, "." | ".."))
        {
            return None;
        }
        Some(Self(if name.is_empty() { INDEX } else { name }))
    }
}

fn canonical_path(root: &Path, path: &Path) -> io::Result<PathBuf> {
    let canonical = path.canonicalize()?;
    if !canonical.starts_with(root) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(canonical)
}

fn resolve_file(root: &Path, name: &str) -> io::Result<Option<PathBuf>> {
    let mut path = root.to_path_buf();
    // Check links as we descend. A missing leaf under an escaping or dangling
    // link must be rejected even though canonicalizing the whole path would fail.
    for part in name.split('/') {
        path.push(part);
        match path.symlink_metadata() {
            Ok(meta) if meta.is_symlink() => path = canonical_path(root, &path)?,
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(err),
        }
    }
    let path = canonical_path(root, &path)?;
    Ok(path.is_file().then_some(path))
}

fn disk_asset(root: &Path, name: &str) -> io::Result<Asset> {
    let (name, path) = match resolve_file(root, name)? {
        Some(path) => (name, path),
        None if is_spa_route(name) => (
            INDEX,
            resolve_file(root, INDEX)?.ok_or(io::ErrorKind::NotFound)?,
        ),
        None => return Err(io::ErrorKind::NotFound.into()),
    };
    let file = File::open(&path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(io::ErrorKind::NotFound.into());
    }
    // On Linux also check the actual handle in case a path component was
    // replaced by a symlink between canonicalization and open.
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let opened = match std::fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd())) {
            Ok(opened) => opened,
            // Minimal installations can run without procfs.
            Err(err) if err.kind() == io::ErrorKind::NotFound => path.canonicalize()?,
            Err(err) => return Err(err),
        };
        if !opened.starts_with(root) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
    }
    Ok(asset(name, ResponseBody::File(file, metadata.len())))
}

fn embedded(name: &str) -> Option<Asset> {
    let (name, source) = match name {
        "assets/app.css" => (name, include_str!("assets/app.css")),
        "assets/app.js" => (name, include_str!("assets/app.js")),
        _ if name == INDEX || is_spa_route(name) => (INDEX, include_str!("dashboard.html")),
        _ => return None,
    };
    Some(asset(name, ResponseBody::Bytes(source.as_bytes().into())))
}

fn is_spa_route(name: &str) -> bool {
    !name
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap()
        .contains('.')
}

fn asset(name: &str, body: ResponseBody) -> Asset {
    let path = Path::new(name);
    // Short hexadecimal components can also be locale names, e.g. editor.main.nls.de.js.
    let hashed = path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .is_some_and(|stem| {
            stem.split('.')
                .skip(1)
                .any(|part| part.len() >= 8 && part.bytes().all(|byte| byte.is_ascii_hexdigit()))
        });
    Asset {
        content_type: mime_type(path),
        cache_control: if hashed { IMMUTABLE } else { "no-cache" },
        body,
    }
}

fn mime_type(path: &Path) -> &'static str {
    match path
        .extension()
        .and_then(|ext| ext.to_str())
        .unwrap_or("")
        .to_ascii_lowercase()
        .as_str()
    {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "application/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" | "map" => "application/json; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "ico" => "image/x-icon",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "ttf" => "font/ttf",
        "eot" => "application/vnd.ms-fontobject",
        "txt" => "text/plain; charset=utf-8",
        "wasm" => "application/wasm",
        _ => "application/octet-stream",
    }
}
