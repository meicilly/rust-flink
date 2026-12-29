use super::{request, CSS, HTML, JS};
use crate::{static_assets::StaticAssets, InMemoryBackend, JobID, WebMonitorServer, WebUiConfig};
use rh_common_error::Result;
use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

const HTML_TYPE: &str = "text/html; charset=utf-8";
const JS_TYPE: &str = "application/javascript; charset=utf-8";
const CSS_TYPE: &str = "text/css; charset=utf-8";
const IMMUTABLE: &str = "public, max-age=31536000, immutable";

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Result<Self> {
        let path = std::env::temp_dir().join(format!("flink-web-{}", JobID::new()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

async fn serve_dir(root: &Path) -> Result<WebMonitorServer> {
    WebMonitorServer::bind_with_config(
        "127.0.0.1:0",
        InMemoryBackend::new(1, 2),
        WebUiConfig {
            web_ui_dir: Some(root.to_owned()),
        },
    )
    .await
}

// Compare the raw response through EOF, including binary assets and the empty HEAD body.
async fn check_asset(
    server: &WebMonitorServer,
    path: &str,
    mime: &str,
    cache: &str,
    expected: &[u8],
) -> Result<()> {
    let mut get_headers = String::new();
    for method in ["GET", "HEAD"] {
        let mut stream = TcpStream::connect(server.local_addr()).await?;
        let raw = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\n\r\n");
        stream.write_all(raw.as_bytes()).await?;
        let mut reply = Vec::new();
        timeout(Duration::from_secs(5), stream.read_to_end(&mut reply))
            .await
            .expect("asset response stalled")?;
        let end = reply.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let headers = std::str::from_utf8(&reply[..end]).unwrap();
        let body = &reply[end + 4..];
        assert_eq!(headers.lines().next(), Some("HTTP/1.1 200 OK"), "{path}");
        for header in [
            format!("Content-Type: {mime}"),
            format!("Content-Length: {}", expected.len()),
            format!("Cache-Control: {cache}"),
        ] {
            assert!(
                headers.lines().any(|line| line == header),
                "{path}: {headers}"
            );
        }
        if method == "HEAD" {
            assert_eq!(headers, get_headers, "{path}");
            assert!(body.is_empty(), "{path}");
        } else {
            get_headers = headers.to_owned();
            assert!(body == expected, "incorrect response bytes for {path}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn discovers_and_streams_the_official_dashboard() -> Result<()> {
    let server = WebMonitorServer::bind("127.0.0.1:0", InMemoryBackend::new(1, 2)).await?;
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("web-dashboard");
    let index = fs::read(dir.join("index.html"))?;
    for path in [
        "/",
        "/index.html",
        "/index.html?reload=1",
        "/overview-page",
        "/job/running",
        "/job/running/?q=x.js",
    ] {
        check_asset(&server, path, HTML_TYPE, "no-cache", &index).await?;
    }
    for (prefix, mime) in [
        ("main.", JS_TYPE),
        ("styles.", CSS_TYPE),
        ("1076.", JS_TYPE),
    ] {
        let file = fs::read_dir(&dir)?
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .find(|name| name.starts_with(prefix))
            .unwrap();
        let bytes = fs::read(dir.join(&file))?;
        check_asset(&server, &format!("/{file}?v=2"), mime, IMMUTABLE, &bytes).await?;
    }
    for (name, mime) in [
        ("assets/favicon/flink-logo.png", "image/png"),
        ("assets/images/flink.svg", "image/svg+xml"),
        ("assets/favicon/favicon.ico", "image/x-icon"),
        (
            "assets/favicon/manifest.json",
            "application/json; charset=utf-8",
        ),
        (
            "assets/vs/base/browser/ui/codicons/codicon/codicon.ttf",
            "font/ttf",
        ),
    ] {
        let bytes = fs::read(dir.join(name))?;
        check_asset(&server, &format!("/{name}"), mime, "no-cache", &bytes).await?;
    }
    for path in [
        "/missing.js",
        "/assets/app.js",
        "/job/missing.css?download",
        "/missing%2ejs",
    ] {
        request(&server, "GET", path, "", "404 Not Found").await?;
    }
    request(
        &server,
        "POST",
        "/job/running",
        "",
        "405 Method Not Allowed",
    )
    .await?;
    server.shutdown().await
}

#[tokio::test]
async fn external_directory_overrides_discovery_and_is_read_on_demand() -> Result<()> {
    let dir = TestDir::new()?;
    fs::write(dir.0.join("index.html"), "外部 UI")?;
    let server = serve_dir(&dir.0).await?;
    check_asset(&server, "/", HTML_TYPE, "no-cache", "外部 UI".as_bytes()).await?;
    fs::write(dir.0.join("index.html"), "updated")?;
    check_asset(&server, "/job/new", HTML_TYPE, "no-cache", b"updated").await?;

    // The distribution ships TTF. Supply WOFF2 and the other absent formats here.
    let binary = b"wOF2\0\xff\x01\x02";
    for (file, mime) in [
        ("font.woff2", "font/woff2"),
        ("font.woff", "font/woff"),
        ("font.eot", "application/vnd.ms-fontobject"),
        ("module.mjs", JS_TYPE),
        ("app.js.map", "application/json; charset=utf-8"),
        ("message.txt", "text/plain; charset=utf-8"),
        ("module.wasm", "application/wasm"),
        ("unknown.bin", "application/octet-stream"),
        ("VERSION", "application/octet-stream"),
    ] {
        fs::write(dir.0.join(file), binary)?;
        check_asset(&server, &format!("/{file}"), mime, "no-cache", binary).await?;
    }
    fs::create_dir(dir.0.join("assets"))?;
    fs::write(dir.0.join("assets/app.js"), "custom")?;
    check_asset(&server, "/assets/app.js", JS_TYPE, "no-cache", b"custom").await?;
    request(&server, "GET", "/assets/app.css", "", "404 Not Found").await?;
    server.shutdown().await
}

#[tokio::test]
async fn absent_directories_and_missing_indexes_use_the_embedded_dashboard() -> Result<()> {
    let dir = TestDir::new()?;
    let missing = dir.0.join("absent");
    // A missing explicit override still permits normal discovery.
    let server = serve_dir(&missing).await?;
    let index = fs::read(Path::new(env!("CARGO_MANIFEST_DIR")).join("web-dashboard/index.html"))?;
    check_asset(&server, "/", HTML_TYPE, "no-cache", &index).await?;
    server.shutdown().await?;

    // Model an installation without any of the automatic directories. No process-wide
    // environment changes or renaming the real dashboard during parallel tests.
    let assets = StaticAssets::from_directories([missing, dir.0.clone()]);
    let server =
        WebMonitorServer::bind_with_assets("127.0.0.1:0", InMemoryBackend::new(1, 2), assets)
            .await?;
    for (path, mime, source) in [
        ("/", HTML_TYPE, HTML),
        ("/index.html", HTML_TYPE, HTML),
        ("/job/running", HTML_TYPE, HTML),
        ("/assets/app.css", CSS_TYPE, CSS),
        ("/assets/app.js", JS_TYPE, JS),
    ] {
        check_asset(&server, path, mime, "no-cache", source.as_bytes()).await?;
        request(&server, "POST", path, "", "405 Method Not Allowed").await?;
    }
    for path in ["/assets/missing.js", "/../private", "/v1/index.html"] {
        request(&server, "GET", path, "", "404 Not Found").await?;
    }
    server.shutdown().await
}

#[tokio::test]
async fn traversal_and_invalid_escapes_never_fall_back_to_html() -> Result<()> {
    let dir = TestDir::new()?;
    let root = dir.0.join("ui");
    fs::create_dir(&root)?;
    fs::write(root.join("index.html"), "dashboard")?;
    fs::write(dir.0.join("secret"), "private")?;
    let server = serve_dir(&root).await?;
    for path in [
        "/../Cargo.toml",
        "/%2e%2e/Cargo.toml",
        "/%2E%2e%2fCargo.toml",
        "/../secret",
        "/%2e./secret",
        "/assets/../../secret",
        "/assets%2f..%2f..%2fsecret",
        "/%252e%252e%252fsecret",
        "/..\\secret",
        "/..%5Csecret",
        "/escape%00",
        "//etc/passwd",
        "/%2Fetc/passwd",
        "/C%3A/Windows",
        "/./jobs",
    ] {
        request(&server, "GET", path, "", "404 Not Found").await?;
    }
    for path in ["/%ff", "/bad%", "/%xx"] {
        request(&server, "GET", path, "", "400 Bad Request").await?;
    }
    request(&server, "POST", "/../secret", "", "404 Not Found").await?;
    server.shutdown().await
}

#[cfg(unix)]
#[tokio::test]
async fn symlinks_cannot_escape_even_for_missing_leaves_or_spa_index() -> Result<()> {
    use std::os::unix::fs::symlink;

    let dir = TestDir::new()?;
    let root = dir.0.join("ui");
    let outside = dir.0.join("ui-private");
    fs::create_dir(&root)?;
    fs::create_dir(&outside)?;
    fs::write(root.join("index.html"), "dashboard")?;
    fs::write(outside.join("secret"), "private")?;
    symlink(outside.join("secret"), root.join("leak"))?;
    symlink(&outside, root.join("escape"))?;
    symlink(outside.join("absent"), root.join("dangling"))?;
    symlink("index.html", root.join("alias.html"))?;
    let server = serve_dir(&root).await?;
    check_asset(&server, "/alias.html", HTML_TYPE, "no-cache", b"dashboard").await?;
    for path in ["/leak", "/escape/secret", "/escape/missing", "/dangling"] {
        request(&server, "GET", path, "", "404 Not Found").await?;
    }
    fs::remove_file(root.join("index.html"))?;
    symlink(outside.join("secret"), root.join("index.html"))?;
    for path in ["/", "/index.html", "/job/running"] {
        request(&server, "GET", path, "", "404 Not Found").await?;
    }
    server.shutdown().await
}

#[tokio::test]
async fn api_namespaces_always_win_over_files_and_spa_routes() -> Result<()> {
    let dir = TestDir::new()?;
    fs::write(dir.0.join("index.html"), "dashboard")?;
    let server = serve_dir(&dir.0).await?;
    for prefix in [
        "config",
        "overview",
        "jobs",
        "taskmanagers",
        "jobmanager",
        "jars",
        "v1",
    ] {
        let subdir = dir.0.join(prefix);
        fs::create_dir(&subdir)?;
        fs::write(subdir.join("existing.js"), "file")?;
        for suffix in ["", "missing", "missing/child", "existing.js"] {
            let path = format!("/{prefix}/{suffix}");
            request(&server, "GET", &path, "", "404 Not Found").await?;
        }
        let path = format!("/{prefix}");
        if matches!(
            prefix,
            "config" | "overview" | "jobs" | "taskmanagers" | "jars"
        ) {
            request(&server, "GET", &path, "", "200 OK").await?;
            request(&server, "PUT", &path, "", "405 Method Not Allowed").await?;
        } else {
            request(&server, "GET", &path, "", "404 Not Found").await?;
        }
    }
    for path in [
        "/v1/index.html",
        "/v1/job/running",
        "/%6aobs/missing",
        "/config%2funknown",
    ] {
        request(&server, "GET", path, "", "404 Not Found").await?;
    }
    for path in ["/overview-page", "/job/running", "/configurator"] {
        check_asset(&server, path, HTML_TYPE, "no-cache", b"dashboard").await?;
    }
    server.shutdown().await
}
