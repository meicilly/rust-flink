#!/usr/bin/env python3
"""
Build the offline CHM help documentation for Rust-Flink.

Usage:
    python3 scripts/build_chm.py
    python3 scripts/build_chm.py --output docs/reports/rust-flink-docs.chm

Automatically discovers:
- README.md (mapped to index.html as CHM default topic)
- All Markdown files under docs/ (product docs, architecture, compatibility,
  reference, M14/M15/M16/M17+ official reports, and m*-evidence reports)
- All image assets under docs/ (.png/.jpg/.jpeg/.svg/.gif)
- All evidence .log files under docs/reports/ (rendered as UTF-8 HTML pages)
"""

import argparse
import html
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import urllib.parse

import markdown


def github_slug(value: str, separator: str = "-") -> str:
    """Generate GitHub-style heading anchors compatible with existing docs links."""
    s = re.sub(r"`([^`]*)`", r"\1", value)
    s = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", s)
    s = re.sub(r"[*_~]", "", s)
    s = s.strip().lower()
    out = []
    for ch in s:
        if ch.isalnum() or ch in ("-", "_", " ") or ("\u4e00" <= ch <= "\u9fff"):
            out.append(separator if ch == " " else ch)
    return "".join(out) or "section"


def extract_h1(md_text: str, fallback: str) -> str:
    for line in md_text.splitlines():
        m = re.match(r"^#\s+(.+?)\s*#*\s*$", line)
        if m:
            title = re.sub(r"`([^`]*)`", r"\1", m.group(1)).strip()
            title = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", title)
            return title
    return fallback


def extract_h2s(md_text: str) -> list[tuple[str, str]]:
    """Return list of (heading_text, anchor_slug) for H2 headings outside code fences."""
    res = []
    seen: dict[str, int] = {}
    in_fence = False
    for line in md_text.splitlines():
        if re.match(r"^\s*(`{3,}|~{3,})", line):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        m = re.match(r"^##\s+(.+?)\s*#*\s*$", line)
        if m:
            raw = m.group(1).strip()
            clean = re.sub(r"`([^`]*)`", r"\1", raw)
            clean = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", clean)
            base = github_slug(raw)
            if base in seen:
                seen[base] += 1
                slug = f"{base}-{seen[base]}"
            else:
                seen[base] = 0
                slug = base
            res.append((clean, slug))
    return res


def map_repo_path_to_chm_rel(repo_rel: pathlib.PurePosixPath) -> str | None:
    """Map a repo-relative path to its CHM-internal relative path."""
    s = repo_rel.as_posix()
    if s == "README.md":
        return "index.html"
    if s.startswith("docs/") and s.endswith(".md"):
        return s[:-3] + ".html"
    if s.startswith("docs/") and s.endswith((".log", ".csv")):
        return s + ".html"
    if s.startswith("docs/") and repo_rel.suffix.lower() in (".png", ".jpg", ".jpeg", ".svg", ".gif"):
        return s
    return None


def rewrite_links_in_html(
    html_body: str,
    src_repo_rel: pathlib.PurePosixPath,
    chm_rel_path: str,
    known_chm_paths: set[str],
    repo_root: pathlib.Path,
) -> tuple[str, int]:
    """Rewrite relative href/src attributes to CHM-internal paths."""
    chm_dir = pathlib.PurePosixPath(chm_rel_path).parent
    broken_count = 0

    def resolve_target(raw_url: str, is_img: bool) -> str | None:
        nonlocal broken_count
        url = html.unescape(raw_url).strip()
        if not url or url.startswith(("#", "http://", "https://", "mailto:", "tel:", "data:", "javascript:")):
            return raw_url

        if "#" in url:
            path_part, anchor = url.split("#", 1)
        else:
            path_part, anchor = url, None

        decoded_path = urllib.parse.unquote(path_part)
        # Resolve relative to source markdown location in repo
        src_dir = (repo_root / src_repo_rel.as_posix()).parent
        target_abs = (src_dir / decoded_path).resolve()
        try:
            target_repo_rel = pathlib.PurePosixPath(target_abs.relative_to(repo_root.resolve()).as_posix())
        except ValueError:
            return None

        mapped = map_repo_path_to_chm_rel(target_repo_rel)
        if mapped and mapped in known_chm_paths:
            rel_out = os.path.relpath(mapped, start=chm_dir.as_posix()).replace(os.sep, "/")
            if anchor:
                return f"{rel_out}#{anchor}"
            return rel_out

        # Non-doc repo files (e.g. crates/*.rs, tools/*, examples/*)
        if not is_img:
            return None
        broken_count += 1
        return raw_url

    # Rewrite <img ... src="...">
    def repl_img(m: re.Match) -> str:
        prefix, url, suffix = m.group(1), m.group(2), m.group(3)
        new_url = resolve_target(url, is_img=True)
        if new_url is None:
            return m.group(0)
        return f'{prefix}{html.escape(new_url, quote=True)}{suffix}'

    html_body = re.sub(r'(<img\b[^>]*?\bsrc=")([^"]+)(")', repl_img, html_body)

    # Rewrite <a ... href="...">text</a>; convert links to source code files into inline code spans
    def repl_anchor(m: re.Match) -> str:
        before_href, url, after_href, inner = m.group(1), m.group(2), m.group(3), m.group(4)
        new_url = resolve_target(url, is_img=False)
        if new_url is None:
            # Render source-code / non-CHM repo link as styled inline reference instead of dead link
            clean_url = html.unescape(url)
            return f'<span class="repo-ref" title="源码路径：{html.escape(clean_url, quote=True)}">{inner}</span>'
        return f'<a{before_href}href="{html.escape(new_url, quote=True)}"{after_href}>{inner}</a>'

    html_body = re.sub(
        r'<a\b([^>]*?)\bhref="([^"]+)"([^>]*)>(.*?)</a>',
        repl_anchor,
        html_body,
        flags=re.S,
    )

    return html_body, broken_count


STYLE_CSS = """/* Rust-Flink Offline CHM Stylesheet */
* { box-sizing: border-box; }
body {
  margin: 0;
  padding: 20px 28px 44px;
  background: #ffffff;
  color: #1e293b;
  font-family: "Microsoft YaHei", "PingFang SC", "Segoe UI", -apple-system, BlinkMacSystemFont, sans-serif;
  font-size: 14.5px;
  line-height: 1.72;
}
.page-wrap {
  max-width: 1020px;
  margin: 0 auto;
}
.breadcrumb {
  font-size: 12.5px;
  color: #64748b;
  padding-bottom: 10px;
  margin-bottom: 18px;
  border-bottom: 1px solid #e2e8f0;
}
.breadcrumb a {
  color: #1d4ed8;
  text-decoration: none;
}
.breadcrumb a:hover { text-decoration: underline; }
h1 {
  font-size: 24px;
  line-height: 1.35;
  color: #0f172a;
  margin: 0 0 16px;
  padding-bottom: 10px;
  border-bottom: 2px solid #1d4ed8;
}
h2 {
  font-size: 19px;
  color: #0f172a;
  margin: 28px 0 12px;
  padding-bottom: 6px;
  border-bottom: 1px solid #e2e8f0;
}
h3 {
  font-size: 16px;
  color: #1e293b;
  margin: 22px 0 8px;
}
h4 {
  font-size: 14.5px;
  color: #334155;
  margin: 16px 0 6px;
}
p { margin: 0 0 12px; }
ul, ol { margin: 0 0 14px; padding-left: 22px; }
li { margin-bottom: 5px; }
a { color: #1d4ed8; text-decoration: none; }
a:hover { text-decoration: underline; }
.repo-ref {
  color: #334155;
  border-bottom: 1px dashed #94a3b8;
  cursor: default;
}
code {
  font-family: Consolas, "Courier New", Menlo, Monaco, monospace;
  font-size: 13px;
  background: #f1f5f9;
  color: #0f172a;
  padding: 1px 5px;
  border-radius: 4px;
  border: 1px solid #e2e8f0;
}
pre {
  background: #0f172a;
  color: #e2e8f0;
  padding: 14px 16px;
  border-radius: 8px;
  overflow-x: auto;
  line-height: 1.55;
  margin: 12px 0 18px;
}
pre code {
  background: transparent;
  color: #e2e8f0;
  border: none;
  padding: 0;
  font-size: 12.8px;
}
blockquote {
  margin: 12px 0 16px;
  padding: 10px 14px;
  background: #eff6ff;
  border-left: 4px solid #1d4ed8;
  color: #1e293b;
}
table {
  width: 100%;
  border-collapse: collapse;
  margin: 12px 0 18px;
  font-size: 13.5px;
}
th, td {
  border: 1px solid #cbd5e1;
  padding: 8px 10px;
  text-align: left;
  vertical-align: top;
}
th {
  background: #f1f5f9;
  color: #0f172a;
  font-weight: 700;
}
tbody tr:nth-child(even) { background: #f8fafc; }
img {
  max-width: 100%;
  height: auto;
  display: block;
  margin: 14px auto;
  border: 1px solid #cbd5e1;
  border-radius: 6px;
  background: #0f172a;
}
hr {
  border: none;
  border-top: 1px solid #e2e8f0;
  margin: 22px 0;
}
.qs-banner {
  background: #eff6ff;
  border: 1px solid #93c5fd;
  border-left: 5px solid #1d4ed8;
  border-radius: 8px;
  padding: 14px 18px;
  margin: 0 0 20px;
}
.qs-banner-title {
  font-size: 15.5px;
  font-weight: 700;
  color: #1e3a8a;
  margin: 0 0 6px;
}
.qs-banner-desc {
  font-size: 13.5px;
  color: #334155;
  margin: 0 0 10px;
}
.qs-banner-btn {
  display: inline-block;
  background: #1d4ed8;
  color: #ffffff !important;
  font-weight: 600;
  font-size: 13.5px;
  padding: 6px 14px;
  border-radius: 6px;
  text-decoration: none !important;
}
.qs-banner-btn:hover { background: #1e40af; }
.footer {
  margin-top: 32px;
  padding-top: 12px;
  border-top: 1px solid #e2e8f0;
  font-size: 12px;
  color: #64748b;
  text-align: center;
}
"""


def render_page_html(title: str, body_html: str, chm_rel_path: str, group_name: str) -> str:
    chm_dir = pathlib.PurePosixPath(chm_rel_path).parent.as_posix()
    css_rel = os.path.relpath("assets/style.css", start=chm_dir).replace(os.sep, "/")
    home_rel = os.path.relpath("index.html", start=chm_dir).replace(os.sep, "/")
    qs_banner = ""
    if chm_rel_path == "index.html":
        qs_banner = (
            '<div class="qs-banner">'
            '<div class="qs-banner-title">新手使用入门推荐入口</div>'
            '<div class="qs-banner-desc">照着命令 5 分钟完成编译/打包、启动本地 Standalone 集群、访问官方 Apache Flink 2.0.0 Web UI，并跑通 SQL / Rust 原生 / 存量 Java JAR 三种作业与 6 类外部系统连接。</div>'
            '<a class="qs-banner-btn" href="docs/try-flink/quickstart.html">立即阅读《Rust-Flink 使用入门指南》 &rarr;</a>'
            '</div>'
        )
    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="UTF-8" />
  <meta http-equiv="Content-Type" content="text/html; charset=utf-8" />
  <title>{html.escape(title)} - Rust-Flink 官方文档</title>
  <link rel="stylesheet" href="{css_rel}" />
</head>
<body>
  <div class="page-wrap">
    <div class="breadcrumb">
      <a href="{home_rel}">Rust-Flink 文档首页</a> &rsaquo; {html.escape(group_name)} &rsaquo; {html.escape(title)}
    </div>
    {qs_banner}{body_html}
    <div class="footer">Rust-Flink 官方离线帮助文档（CHM） · Apache Flink 2.0.0 Rust 原生重构</div>
  </div>
</body>
</html>
"""


def classify_doc(repo_rel: str) -> tuple[str, int]:
    """Return (group_name, group_order) for TOC grouping."""
    if repo_rel == "README.md":
        return ("项目总览与快速入门", 10)
    if repo_rel == "docs/README.md" or repo_rel.startswith("docs/try-flink/"):
        return ("项目总览与快速入门", 10)
    if repo_rel.startswith(("docs/concepts/", "docs/adr/")) or repo_rel == "docs/M0-ARCHITECTURE.md":
        return ("核心概念与架构设计", 20)
    if repo_rel.startswith(("docs/dev/", "docs/libs/")):
        return ("应用开发与扩展库", 30)
    if repo_rel.startswith("docs/connectors/"):
        return ("连接器与数据格式", 40)
    if repo_rel.startswith("docs/deployment/"):
        return ("集群部署、CLI 与配置", 50)
    if repo_rel.startswith("docs/ops/"):
        return ("运维、状态管理与压测基准", 60)
    if repo_rel.startswith(("docs/compatibility/", "docs/internals/", "docs/release-notes/")) or repo_rel == "docs/GAP-CLOSURE-ROADMAP.md":
        return ("兼容性、Crate 手册与发布说明", 70)
    if re.match(r"^docs/reports/M\d+.*\.md$", repo_rel):
        return ("正式里程碑验收与对比压测报告", 80)
    if repo_rel.startswith("docs/reports/"):
        return ("原始实测证据分报告", 90)
    return ("其他文档", 95)


def doc_sort_key(repo_rel: str) -> tuple[int, str]:
    priority = {
        "docs/try-flink/quickstart.md": 0,
        "README.md": 1,
        "docs/README.md": 2,
        "docs/try-flink/local_installation.md": 3,
        "docs/concepts/flink-architecture.md": 1,
        "docs/M0-ARCHITECTURE.md": 2,
        "docs/compatibility/flink-2.0-compatibility.md": 1,
        "docs/compatibility/flink-2.0-feature-test-report.md": 2,
        "docs/internals/crates-reference.md": 3,
        "docs/GAP-CLOSURE-ROADMAP.md": 4,
        "docs/release-notes/changelog.md": 5,
    }
    return (priority.get(repo_rel, 50), repo_rel)


def build_hhc(groups: dict[str, list[tuple[str, str, str]]], group_orders: dict[str, int]) -> str:
    lines = [
        '<!DOCTYPE HTML PUBLIC "-//IETF//DTD HTML//EN">',
        "<HTML>",
        "<HEAD>",
        '<meta http-equiv="Content-Type" content="text/html; charset=utf-8">',
        '<meta name="GENERATOR" content="Rust-Flink build_chm.py">',
        "</HEAD>",
        "<BODY>",
        '<OBJECT type="text/site properties">',
        '  <param name="ImageType" value="Folder">',
        "</OBJECT>",
        "<UL>",
    ]
    for grp in sorted(groups.keys(), key=lambda g: group_orders[g]):
        items = groups[grp]
        lines.append("  <LI> <OBJECT type=\"text/sitemap\">")
        lines.append(f'    <param name="Name" value="{html.escape(grp, quote=True)}">')
        lines.append("  </OBJECT>")
        lines.append("  <UL>")
        for title, chm_rel, _repo_rel in items:
            lines.append("    <LI> <OBJECT type=\"text/sitemap\">")
            lines.append(f'      <param name="Name" value="{html.escape(title, quote=True)}">')
            lines.append(f'      <param name="Local" value="{chm_rel}">')
            lines.append("    </OBJECT>")
        lines.append("  </UL>")
    lines.append("</UL>")
    lines.append("</BODY>")
    lines.append("</HTML>")
    return "\n".join(lines) + "\n"


def build_hhk(keywords: list[tuple[str, str]]) -> str:
    lines = [
        '<!DOCTYPE HTML PUBLIC "-//IETF//DTD HTML//EN">',
        "<HTML>",
        "<HEAD>",
        '<meta http-equiv="Content-Type" content="text/html; charset=utf-8">',
        '<meta name="GENERATOR" content="Rust-Flink build_chm.py">',
        "</HEAD>",
        "<BODY>",
        "<UL>",
    ]
    seen = set()
    for kw, target in sorted(keywords, key=lambda x: (x[0].lower(), x[1])):
        key = (kw, target)
        if key in seen:
            continue
        seen.add(key)
        lines.append("  <LI> <OBJECT type=\"text/sitemap\">")
        lines.append(f'    <param name="Name" value="{html.escape(kw, quote=True)}">')
        lines.append(f'    <param name="Local" value="{target}">')
        lines.append("  </OBJECT>")
    lines.append("</UL>")
    lines.append("</BODY>")
    lines.append("</HTML>")
    return "\n".join(lines) + "\n"


def build_hhp(chm_filename: str, all_files: list[str]) -> str:
    lines = [
        "[OPTIONS]",
        "Compatibility=1.1 or later",
        f"Compiled file={chm_filename}",
        "Contents file=toc.hhc",
        "Index file=index.hhk",
        "Default topic=index.html",
        "Display compile progress=No",
        "Full-text search=Yes",
        "Binary TOC=Yes",
        "Binary Index=Yes",
        "Language=0x804 Chinese (PRC)",
        "Title=Rust-Flink 官方离线帮助文档",
        "",
        "[FILES]",
    ]
    for f in sorted(all_files):
        lines.append(f)
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Build Rust-Flink offline CHM documentation")
    parser.add_argument(
        "--repo-root",
        default=str(pathlib.Path(__file__).resolve().parent.parent),
        help="Path to rust-flink repository root",
    )
    parser.add_argument(
        "--output",
        default="docs/reports/rust-flink-docs.chm",
        help="Output .chm path (relative to repo root or absolute)",
    )
    args = parser.parse_args()

    repo_root = pathlib.Path(args.repo_root).resolve()
    out_path = pathlib.Path(args.output)
    if not out_path.is_absolute():
        out_path = (repo_root / out_path).resolve()

    if not shutil.which("chmcmd"):
        print("ERROR: chmcmd not found. Install fp-utils first.", file=sys.stderr)
        return 1

    # 1. Discover all Markdown docs, images, and log files
    md_files: list[pathlib.PurePosixPath] = []
    if (repo_root / "README.md").is_file():
        md_files.append(pathlib.PurePosixPath("README.md"))
    for p in sorted((repo_root / "docs").rglob("*.md")):
        md_files.append(pathlib.PurePosixPath(p.relative_to(repo_root).as_posix()))

    img_files: list[pathlib.PurePosixPath] = []
    for ext in ("*.png", "*.jpg", "*.jpeg", "*.svg", "*.gif"):
        for p in sorted((repo_root / "docs").rglob(ext)):
            img_files.append(pathlib.PurePosixPath(p.relative_to(repo_root).as_posix()))

    log_files: list[pathlib.PurePosixPath] = []
    if (repo_root / "docs/reports").is_dir():
        for p in sorted(list((repo_root / "docs/reports").rglob("*.log")) + list((repo_root / "docs/reports").rglob("*.csv"))):
            log_files.append(pathlib.PurePosixPath(p.relative_to(repo_root).as_posix()))

    # Build known CHM internal path set
    known_chm_paths: set[str] = {"assets/style.css"}
    for m in md_files:
        mapped = map_repo_path_to_chm_rel(m)
        if mapped:
            known_chm_paths.add(mapped)
    for im in img_files:
        mapped = map_repo_path_to_chm_rel(im)
        if mapped:
            known_chm_paths.add(mapped)
    for lf in log_files:
        mapped = map_repo_path_to_chm_rel(lf)
        if mapped:
            known_chm_paths.add(mapped)

    with tempfile.TemporaryDirectory(prefix="rust-flink-chm-") as tmp:
        stage = pathlib.Path(tmp)
        (stage / "assets").mkdir(parents=True, exist_ok=True)
        (stage / "assets/style.css").write_text(STYLE_CSS, encoding="utf-8")

        # Copy all images
        for im in img_files:
            dst = stage / im.as_posix()
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(repo_root / im.as_posix(), dst)

        # Render log files as clean UTF-8 HTML
        for lf in log_files:
            chm_rel = map_repo_path_to_chm_rel(lf)
            assert chm_rel is not None
            raw_log = (repo_root / lf.as_posix()).read_text(encoding="utf-8", errors="replace")
            body = f"<h1>原始审计日志：{html.escape(lf.name)}</h1><pre><code>{html.escape(raw_log)}</code></pre>"
            page = render_page_html(lf.name, body, chm_rel, "原始审计日志")
            dst = stage / chm_rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_text(page, encoding="utf-8")

        # Render all Markdown documents
        groups: dict[str, list[tuple[str, str, str]]] = {}
        group_orders: dict[str, int] = {}
        keywords: list[tuple[str, str]] = []
        broken_imgs = 0

        md_converter = markdown.Markdown(
            extensions=["tables", "fenced_code", "toc", "sane_lists"],
            extension_configs={
                "toc": {
                    "slugify": github_slug,
                    "permalink": False,
                }
            },
        )

        for m in md_files:
            repo_rel_str = m.as_posix()
            chm_rel = map_repo_path_to_chm_rel(m)
            assert chm_rel is not None
            raw_md = (repo_root / repo_rel_str).read_text(encoding="utf-8")
            title = extract_h1(raw_md, m.stem)
            grp_name, grp_order = classify_doc(repo_rel_str)
            group_orders[grp_name] = grp_order
            groups.setdefault(grp_name, []).append((title, chm_rel, repo_rel_str))

            keywords.append((title, chm_rel))
            for h2_title, h2_slug in extract_h2s(raw_md):
                keywords.append((h2_title, f"{chm_rel}#{h2_slug}"))

            md_converter.reset()
            body_html = md_converter.convert(raw_md)
            body_html, bi = rewrite_links_in_html(body_html, m, chm_rel, known_chm_paths, repo_root)
            broken_imgs += bi

            page_html = render_page_html(title, body_html, chm_rel, grp_name)
            dst = stage / chm_rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_text(page_html, encoding="utf-8")

        for grp in groups:
            groups[grp].sort(key=lambda item: doc_sort_key(item[2]))

        (stage / "toc.hhc").write_text(build_hhc(groups, group_orders), encoding="utf-8")
        (stage / "index.hhk").write_text(build_hhk(keywords), encoding="utf-8")
        (stage / "project.hhp").write_text(
            build_hhp("rust-flink-docs.chm", sorted(known_chm_paths)),
            encoding="utf-8",
        )

        # Compile with chmcmd
        proc = subprocess.run(
            ["chmcmd", "--no-html-scan", "project.hhp"],
            cwd=stage,
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            print("chmcmd STDOUT:\n", proc.stdout, file=sys.stderr)
            print("chmcmd STDERR:\n", proc.stderr, file=sys.stderr)
            return proc.returncode

        compiled = stage / "rust-flink-docs.chm"
        if not compiled.is_file():
            print("ERROR: chmcmd did not produce rust-flink-docs.chm", file=sys.stderr)
            return 1

        out_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(compiled, out_path)

    official_reports = [m.as_posix() for m in md_files if re.match(r"^docs/reports/M\d+.*\.md$", m.as_posix())]
    evidence_reports = [m.as_posix() for m in md_files if m.as_posix().startswith("docs/reports/") and m.as_posix() not in official_reports]
    print(f"CHM_BUILT={out_path}")
    print(f"CHM_SIZE_BYTES={out_path.stat().st_size}")
    print(
        f"DOCS_TOTAL={len(md_files)} (core_docs={len(md_files)-len(official_reports)-len(evidence_reports)}, "
        f"official_reports={len(official_reports)}, evidence_reports={len(evidence_reports)})"
    )
    print(f"IMAGES_TOTAL={len(img_files)} LOGS_TOTAL={len(log_files)} KEYWORDS_TOTAL={len(keywords)} BROKEN_IMGS={broken_imgs}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
