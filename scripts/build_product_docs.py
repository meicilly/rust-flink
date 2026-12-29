#!/usr/bin/env python3
"""
Build Rust-Flink pure user-facing product documentation deliverables:
  1. Offline CHM help file:    docs/reports/rust-flink-product-docs.chm
  2. Single-file offline HTML: docs/reports/rust-flink-product-docs.html

Reads EXCLUSIVELY from /workspace/rust-flink/docs-product/ (completely isolated from docs/).
"""

from __future__ import annotations

import argparse
import base64
import html
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

import markdown

SECTIONS: list[tuple[str, str, list[str]]] = [
    ("1. 体验 Rust-Flink", "try-flink", [
        "try-flink/local_installation.md",
        "try-flink/index.md",
    ]),
    ("2. Flink 实战教程", "learn-flink", [
        "learn-flink/overview.md",
        "learn-flink/datastream_api.md",
        "learn-flink/etl.md",
        "learn-flink/streaming_analytics.md",
        "learn-flink/fault_tolerance.md",
    ]),
    ("3. 核心概念", "concepts", [
        "concepts/overview.md",
        "concepts/stateful-stream-processing.md",
        "concepts/time.md",
        "concepts/flink-architecture.md",
    ]),
    ("4. 应用开发", "dev", [
        "dev/datastream/overview.md",
        "dev/datastream-v2/overview.md",
        "dev/table/overview.md",
        "dev/table/sql.md",
        "dev/java-jar/overview.md",
        "dev/python/overview.md",
    ]),
    ("5. 连接器与数据格式", "connectors", [
        "connectors/overview.md",
        "connectors/datastream/kafka.md",
        "connectors/datastream/jdbc.md",
        "connectors/datastream/cdc.md",
        "connectors/datastream/mongodb.md",
        "connectors/datastream/elasticsearch.md",
        "connectors/datastream/pulsar.md",
        "connectors/datastream/filesystem.md",
        "connectors/datastream/datagen.md",
        "connectors/datastream/socket.md",
        "connectors/datastream/lookup.md",
        "connectors/datastream/hbase.md",
        "connectors/table/formats.md",
    ]),
    ("6. 部署与运维配置", "deployment", [
        "deployment/resource-providers/standalone.md",
        "deployment/resource-providers/yarn.md",
        "deployment/resource-providers/kubernetes.md",
        "deployment/memory/setup_mem.md",
        "deployment/memory/setup_tm_mem.md",
        "deployment/memory/setup_jm_mem.md",
        "deployment/memory/mem_tuning.md",
        "deployment/config.md",
        "deployment/ha/overview.md",
        "deployment/security/overview.md",
    ]),
    ("7. 生产运维", "ops", [
        "ops/state/checkpoints.md",
        "ops/state/savepoints.md",
        "ops/state/state_backends.md",
        "ops/upgrading.md",
        "ops/monitoring/metrics.md",
        "ops/debugging/troubleshooting.md",
    ]),
    ("8. 内核架构参考", "internals", [
        "internals/overview.md",
    ]),
]


IMAGE_MIME_MAP: dict[str, str] = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".svg": "image/svg+xml",
    ".gif": "image/gif",
    ".webp": "image/webp",
}

def wrap_figures(html_body: str) -> str:
    def repl(m: re.Match[str]) -> str:
        img_tag = m.group(1)
        alt_m = re.search(r'alt="([^"]*)"', img_tag)
        alt_txt = alt_m.group(1).strip() if alt_m else ""
        cap = f"<figcaption>{alt_txt}</figcaption>" if alt_txt else ""
        return f'<figure class="doc-figure">{img_tag}{cap}</figure>'
    return re.sub(r"<p>\s*(<img\b[^>]*>)\s*</p>", repl, html_body, flags=re.I)

def normalize_img_src_for_chm(html_body: str, rel_md: str, docs_root: pathlib.Path) -> str:
    base_dir = pathlib.PurePosixPath(rel_md).parent
    def repl(m: re.Match[str]) -> str:
        prefix, img_src, suffix = m.group(1), m.group(2), m.group(3)
        if img_src.startswith(("http://", "https://", "data:")):
            return m.group(0)
        resolved = os.path.normpath(str(base_dir / img_src)).replace("\\", "/")
        if resolved.startswith("./"):
            resolved = resolved[2:]
        disk_path = (docs_root / resolved).resolve()
        if not disk_path.is_file():
            raise FileNotFoundError(f"CHM image not found: {img_src} (resolved={resolved}) referenced by {rel_md}")
        rel_from_page = os.path.relpath(resolved, str(base_dir)).replace("\\", "/")
        if rel_from_page.startswith("./"):
            rel_from_page = rel_from_page[2:]
        return f"{prefix}{rel_from_page}{suffix}"
    return re.sub(r'(<img\b[^>]*\bsrc=")([^"]+)(")', repl, html_body, flags=re.I)

def inline_images_for_spa(html_body: str, rel_md: str, docs_root: pathlib.Path) -> tuple[str, int]:
    base_dir = pathlib.PurePosixPath(rel_md).parent
    count = 0
    def repl(m: re.Match[str]) -> str:
        nonlocal count
        prefix, img_src, suffix = m.group(1), m.group(2), m.group(3)
        if img_src.startswith(("http://", "https://", "data:")):
            return m.group(0)
        resolved = os.path.normpath(str(base_dir / img_src)).replace("\\", "/")
        if resolved.startswith("./"):
            resolved = resolved[2:]
        disk_path = (docs_root / resolved).resolve()
        if not disk_path.is_file():
            raise FileNotFoundError(f"SPA image not found: {img_src} (resolved={resolved}) referenced by {rel_md}")
        mime = IMAGE_MIME_MAP.get(disk_path.suffix.lower(), "application/octet-stream")
        b64 = base64.b64encode(disk_path.read_bytes()).decode("ascii")
        count += 1
        return f"{prefix}data:{mime};base64,{b64}{suffix}"
    out = re.sub(r'(<img\b[^>]*\bsrc=")([^"]+)(")', repl, html_body, flags=re.I)
    return out, count

def github_slug(value: str, separator: str = "-") -> str:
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
            t = re.sub(r"`([^`]*)`", r"\1", m.group(1)).strip()
            t = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", t)
            return t
    return fallback

def extract_headings(md_text: str) -> list[tuple[int, str, str]]:
    res: list[tuple[int, str, str]] = []
    seen: dict[str, int] = {}
    in_fence = False
    for line in md_text.splitlines():
        if re.match(r"^\s*(`{3,}|~{3,})", line):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        m = re.match(r"^(#{2,3})\s+(.+?)\s*#*\s*$", line)
        if m:
            level = len(m.group(1))
            raw = m.group(2).strip()
            clean = re.sub(r"`([^`]*)`", r"\1", raw)
            clean = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", clean)
            slug = github_slug(clean)
            if slug in seen:
                seen[slug] += 1
                slug = f"{slug}-{seen[slug]}"
            else:
                seen[slug] = 0
            res.append((level, clean, slug))
    return res

def render_markdown(md_text: str) -> str:
    md = markdown.Markdown(
        extensions=["tables", "fenced_code", "toc", "sane_lists"],
        extension_configs={"toc": {"slugify": github_slug}},
    )
    html_body = md.convert(md_text)
    html_body = re.sub(
        r"(<table\b[^>]*>.*?</table>)",
        r'<div class="table-wrap">\1</div>',
        html_body,
        flags=re.S,
    )
    html_body = wrap_figures(html_body)
    return html_body

def rewrite_links_for_chm(html_body: str, rel_md: str, known_md_set: set[str]) -> str:
    base_dir = pathlib.PurePosixPath(rel_md).parent
    def repl(match: re.Match[str]) -> str:
        prefix, href, suffix = match.group(1), match.group(2), match.group(3)
        if href.startswith(("http://", "https://", "mailto:", "#", "javascript:")):
            return match.group(0)
        path_part, frag = (href.split("#", 1) + [""])[:2]
        if not path_part.endswith(".md"):
            return match.group(0)
        resolved = os.path.normpath(str(base_dir / path_part)).replace("\\", "/")
        if resolved in known_md_set:
            target_html = path_part[:-3] + ".html"
            if frag:
                target_html = f"{target_html}#{frag}"
            return f"{prefix}{target_html}{suffix}"
        return match.group(0)
    return re.sub(r'(href=")([^"]+)(")', repl, html_body)

def rewrite_links_for_spa(html_body: str, rel_md: str, known_md_set: set[str]) -> str:
    base_dir = pathlib.PurePosixPath(rel_md).parent
    def repl(match: re.Match[str]) -> str:
        prefix, href, suffix = match.group(1), match.group(2), match.group(3)
        if href.startswith(("http://", "https://", "mailto:", "javascript:")):
            return prefix + href + '" target="_blank" rel="noopener' + suffix
        if href.startswith("#"):
            return match.group(0)
        path_part, frag = (href.split("#", 1) + [""])[:2]
        if path_part.endswith(".md"):
            resolved = os.path.normpath(str(base_dir / path_part)).replace("\\", "/")
            if resolved in known_md_set:
                target_id = resolved[:-3]
                data_frag = html.escape(frag, quote=True)
                tid_esc = html.escape(target_id, quote=True)
                return f'href="#{tid_esc}" data-doc-target="{tid_esc}" data-doc-frag="{data_frag}"'
        return match.group(0)
    return re.sub(r'(href=")([^"]+)(")', repl, html_body)

def strip_html_to_text(html_body: str) -> str:
    txt = re.sub(r"<script\b[^>]*>.*?</script>", " ", html_body, flags=re.S | re.I)
    txt = re.sub(r"<style\b[^>]*>.*?</style>", " ", txt, flags=re.S | re.I)
    txt = re.sub(r"<[^>]+>", " ", txt)
    txt = html.unescape(txt)
    return re.sub(r"\s+", " ", txt).strip()

CHM_CSS = """/* Rust-Flink Product Docs CHM Stylesheet */
body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Microsoft YaHei", "Noto Sans CJK SC", sans-serif; line-height: 1.72; color: #1f2937; background: #ffffff; margin: 0; padding: 24px 32px 48px 32px; max-width: 980px; }
.crumb { font-size: 12px; color: #6b7280; margin-bottom: 14px; padding-bottom: 8px; border-bottom: 1px solid #e5e7eb; }
.crumb a { color: #b91c1c; text-decoration: none; }
.crumb a:hover { text-decoration: underline; }
h1 { font-size: 26px; color: #111827; border-bottom: 2px solid #dc2626; padding-bottom: 8px; margin-top: 0; }
h2 { font-size: 20px; color: #111827; margin-top: 28px; border-bottom: 1px solid #e5e7eb; padding-bottom: 4px; }
h3 { font-size: 16px; color: #1f2937; margin-top: 20px; }
a { color: #b91c1c; text-decoration: none; }
a:hover { text-decoration: underline; }
p { margin: 10px 0; }
ul, ol { padding-left: 24px; }
li { margin: 4px 0; }
code { font-family: Consolas, "Courier New", monospace; font-size: 0.9em; background: #f3f4f6; color: #991b1b; padding: 2px 5px; border-radius: 4px; }
pre { background: #111827; color: #f9fafb; padding: 14px 16px; border-radius: 6px; overflow-x: auto; line-height: 1.5; }
pre code { background: transparent; color: inherit; padding: 0; font-size: 13px; }
blockquote { margin: 14px 0; padding: 10px 16px; background: #fef2f2; border-left: 4px solid #dc2626; color: #374151; border-radius: 0 6px 6px 0; }
.table-wrap { overflow-x: auto; margin: 14px 0; }
table { border-collapse: collapse; width: 100%; font-size: 14px; }
th, td { border: 1px solid #d1d5db; padding: 8px 12px; text-align: left; vertical-align: top; }
th { background: #f9fafb; font-weight: 600; color: #111827; }
tr:nth-child(even) td { background: #fcfcfd; }
hr { border: 0; border-top: 1px solid #e5e7eb; margin: 22px 0; }
.doc-figure { margin: 20px 0; text-align: center; }
.doc-figure img { max-width: 100%; height: auto; border-radius: 10px; border: 1px solid #e5e7eb; box-shadow: 0 2px 10px rgba(15, 23, 42, 0.08); display: inline-block; }
.doc-figure figcaption { margin-top: 8px; font-size: 12.5px; color: #6b7280; }
.evidence-note { font-size: 13px; color: #4b5563; background: #f8fafc; border: 1px solid #e5e7eb; border-radius: 6px; padding: 8px 12px; }
pre.evidence-raw { white-space: pre-wrap; word-break: break-word; }
"""


REPORT_SECTION_TITLE = "9. 测试与压测报告"
REPORT_SECTION_KEY = "reports"

# (TOC 显示名, 报告文件名) —— 按最新优先
FORMAL_REPORTS: list[tuple[str, str]] = [
    ("M18 严格同口径分布式对比压测与内存上限报告", "M18-APPLES-TO-APPLES-BENCH-AND-MEMORY-REPORT.md"),
    ("M17 生产准入评估与压测报告", "M17-PRODUCTION-READINESS-REPORT.md"),
    ("M16 Java Flink JAR 兼容与进程外 JVM Worker 实测报告", "M16-JAVA-JAR-COMPATIBILITY-REPORT.md"),
    ("M15 原版 Apache Flink 2.0.0 Web UI 联调集成报告", "M15-OFFICIAL-WEBUI-INTEGRATION-REPORT.md"),
    ("M14 真实外部环境集成测试与基准报告", "M14-REAL-ENV-INTEGRATION-REPORT.md"),
]

TEXT_EVIDENCE_SUFFIXES = {".log", ".csv", ".json", ".txt", ".sh", ".out"}
ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07]*\x07|\x1b[@-Z\\-_]")


def _is_within(path: pathlib.Path, root: pathlib.Path) -> bool:
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


def _split_href(href: str) -> tuple[str, str]:
    from urllib.parse import unquote
    raw = html.unescape(href)
    path_part, frag = (raw.split("#", 1) + [""])[:2]
    return unquote(path_part), frag


class ReportBundle:
    """Collects the formal reports plus every evidence file they reference."""

    def __init__(self, reports_root: pathlib.Path, repo_root: pathlib.Path) -> None:
        self.reports_root = reports_root.resolve()
        self.repo_root = repo_root.resolve()
        self.pages: dict[str, dict] = {}          # logical md/text key -> page info
        self.images: dict[str, pathlib.Path] = {}  # logical "reports/..." -> disk path
        self.order: list[str] = []                 # logical keys in discovery order
        self.children: dict[str, list[str]] = {}   # report logical key -> descendant keys
        self.outside_links: list[tuple[str, str]] = []
        self.missing_links: list[tuple[str, str]] = []

    def logical_for(self, disk: pathlib.Path) -> str:
        return "reports/" + disk.resolve().relative_to(self.reports_root).as_posix()

    @staticmethod
    def out_html_for(logical_key: str) -> str:
        if logical_key.endswith(".md"):
            return logical_key[:-3] + ".html"
        return logical_key + ".html"

    @staticmethod
    def spa_id_for(logical_key: str) -> str:
        if logical_key.endswith(".md"):
            return logical_key[:-3]
        return logical_key

    def collect(self) -> None:
        for _title, fname in FORMAL_REPORTS:
            src = self.reports_root / fname
            if not src.is_file():
                raise FileNotFoundError(f"formal report missing: {src}")
            self._visit_md(src, owner=None, toc_title=_title)
        # stable order: reports first in FORMAL order, then their descendants
        ordered: list[str] = []
        for _title, fname in FORMAL_REPORTS:
            key = "reports/" + fname
            ordered.append(key)
            ordered.extend(self.children.get(key, []))
        self.order = ordered

    def _visit_md(self, src: pathlib.Path, owner: str | None, toc_title: str | None = None) -> str:
        key = self.logical_for(src)
        if key in self.pages:
            return key
        raw = src.read_text(encoding="utf-8")
        self.pages[key] = {
            "title": toc_title or extract_h1(raw, src.name),
            "section": REPORT_SECTION_TITLE,
            "headings": extract_headings(raw),
            "html": render_markdown(raw),
            "kind": "report-md",
            "disk": src,
            "logical": key,
            "out_html": self.out_html_for(key),
            "spa_id": self.spa_id_for(key),
            "is_formal": owner is None,
        }
        report_key = key if owner is None else owner
        if owner is not None:
            self.children.setdefault(owner, []).append(key)
        body = self.pages[key]["html"]
        refs = re.findall(r'(?:href|src)="([^"]+)"', body)
        for href in refs:
            if href.startswith(("http://", "https://", "mailto:", "#", "javascript:", "data:")):
                continue
            path_part, _frag = _split_href(href)
            if not path_part:
                continue
            target = (src.parent / path_part).resolve()
            if not target.exists():
                self.missing_links.append((key, href))
                continue
            if not _is_within(target, self.reports_root):
                self.outside_links.append((key, href))
                continue
            if target.is_dir():
                self.outside_links.append((key, href))
                continue
            suffix = target.suffix.lower()
            if suffix in IMAGE_MIME_MAP:
                self.images[self.logical_for(target)] = target
            elif suffix == ".md":
                self._visit_md(target, owner=report_key)
            elif suffix in TEXT_EVIDENCE_SUFFIXES:
                self._add_text(target, report_key)
            else:
                self.outside_links.append((key, href))
        return key

    def _add_text(self, src: pathlib.Path, owner: str) -> None:
        key = self.logical_for(src)
        if key in self.pages:
            return
        raw = src.read_text(encoding="utf-8", errors="replace")
        raw = ANSI_ESCAPE_RE.sub("", raw).replace("\r\n", "\n").replace("\r", "\n")
        rel_disp = key
        size = src.stat().st_size
        lines = raw.count("\n") + (0 if raw.endswith("\n") or raw == "" else 1)
        note = (
            f'<p class="evidence-note">原始证据文件：<code>{html.escape(rel_disp)}</code>'
            f"（{size:,} 字节，{lines:,} 行，UTF-8 原文完整收录）</p>"
        )
        body = note + f'<pre class="evidence-raw"><code>{html.escape(raw)}</code></pre>'
        self.pages[key] = {
            "title": f"原始证据：{src.name}",
            "section": REPORT_SECTION_TITLE,
            "headings": [],
            "html": body,
            "kind": "report-text",
            "disk": src,
            "logical": key,
            "out_html": self.out_html_for(key),
            "spa_id": self.spa_id_for(key),
            "is_formal": False,
        }
        self.children.setdefault(owner, []).append(key)

    def resolve_target(self, page: dict, href: str) -> tuple[str, pathlib.Path | None, str]:
        """Return (status, disk target, fragment). status: skip|inside|outside|missing."""
        if href.startswith(("http://", "https://", "mailto:", "#", "javascript:", "data:")):
            return "skip", None, ""
        path_part, frag = _split_href(href)
        if not path_part:
            return "skip", None, frag
        target = (page["disk"].parent / path_part).resolve()
        if not target.exists():
            return "missing", target, frag
        if not _is_within(target, self.reports_root) or target.is_dir():
            return "outside", target, frag
        return "inside", target, frag


def rewrite_report_links(html_body: str, page: dict, bundle: ReportBundle, mode: str) -> str:
    """Rewrite href/src of a report or evidence page. mode: 'chm' | 'spa'."""
    current_out = pathlib.PurePosixPath(page["out_html"])
    current_dir = current_out.parent

    def target_out_html(target: pathlib.Path) -> str:
        logical = bundle.logical_for(target)
        return bundle.out_html_for(logical)

    def repl_href(m: re.Match[str]) -> str:
        prefix, href, suffix = m.group(1), m.group(2), m.group(3)
        status, target, frag = bundle.resolve_target(page, href)
        if status == "skip":
            if mode == "spa" and href.startswith(("http://", "https://", "mailto:")):
                return prefix + href + '" target="_blank" rel="noopener' + suffix
            return m.group(0)
        if status in ("outside", "missing"):
            # handled by anchor replacement below
            return m.group(0)
        assert target is not None
        suffix_l = target.suffix.lower()
        if suffix_l in IMAGE_MIME_MAP:
            logical = bundle.logical_for(target)
            if mode == "chm":
                rel = os.path.relpath(logical, str(current_dir)).replace("\\", "/")
                return f"{prefix}{rel}{suffix}"
            mime = IMAGE_MIME_MAP.get(suffix_l, "application/octet-stream")
            b64 = base64.b64encode(target.read_bytes()).decode("ascii")
            return f"{prefix}data:{mime};base64,{b64}{suffix}"
        logical = bundle.logical_for(target)
        if logical not in bundle.pages:
            raise RuntimeError(f"unbundled report target {logical} referenced by {page['logical']}")
        if mode == "chm":
            rel = os.path.relpath(bundle.out_html_for(logical), str(current_dir)).replace("\\", "/")
            if frag:
                rel = f"{rel}#{frag}"
            return f"{prefix}{rel}{suffix}"
        tid = bundle.spa_id_for(logical)
        tid_esc = html.escape(tid, quote=True)
        data_frag = html.escape(frag, quote=True)
        return f'href="#{tid_esc}" data-doc-target="{tid_esc}" data-doc-frag="{data_frag}"'

    def repl_src(m: re.Match[str]) -> str:
        prefix, src, suffix = m.group(1), m.group(2), m.group(3)
        status, target, _frag = bundle.resolve_target(page, src)
        if status == "skip":
            return m.group(0)
        if status != "inside" or target is None:
            raise FileNotFoundError(f"report image not bundleable: {src} referenced by {page['logical']} ({status})")
        logical = bundle.logical_for(target)
        if mode == "chm":
            rel = os.path.relpath(logical, str(current_dir)).replace("\\", "/")
            return f"{prefix}{rel}{suffix}"
        mime = IMAGE_MIME_MAP.get(target.suffix.lower(), "application/octet-stream")
        b64 = base64.b64encode(target.read_bytes()).decode("ascii")
        return f"{prefix}data:{mime};base64,{b64}{suffix}"

    def repl_anchor(m: re.Match[str]) -> str:
        open_tag, inner, close = m.group(1), m.group(2), m.group(3)
        hm = re.search(r'href="([^"]+)"', open_tag)
        if not hm:
            return m.group(0)
        status, target, _frag = bundle.resolve_target(page, hm.group(1))
        if status not in ("outside", "missing"):
            return m.group(0)
        path_part, _f = _split_href(hm.group(1))
        if target is not None and _is_within(target, bundle.repo_root):
            shown = target.relative_to(bundle.repo_root).as_posix()
        else:
            shown = path_part
        note = "仓库源码路径，未随文档包收录" if status == "outside" else "目标文件不存在"
        return f'<code>{inner}</code>（<code>{html.escape(shown)}</code>，{note}）'

    out = re.sub(r"(<a\b[^>]*>)(.*?)(</a>)", repl_anchor, html_body, flags=re.S | re.I)
    out = re.sub(r'(href=")([^"]+)(")', repl_href, out)
    out = re.sub(r'(<img\b[^>]*\bsrc=")([^"]+)(")', repl_src, out, flags=re.I)
    return out


def build_chm(out_chm: pathlib.Path, docs_root: pathlib.Path, pages: dict[str, dict], ordered_sections: list[tuple[str, str, list[str]]], bundle: "ReportBundle | None" = None) -> dict:
    if not shutil.which("chmcmd"):
        raise RuntimeError("chmcmd not found in PATH")
    with tempfile.TemporaryDirectory(prefix="rust-flink-product-chm-") as tmpdir:
        tmp = pathlib.Path(tmpdir)
        (tmp / "assets").mkdir(parents=True, exist_ok=True)
        (tmp / "assets" / "style.css").write_text(CHM_CSS, encoding="utf-8")
        html_files: list[str] = ["assets/style.css"]
        image_count = 0
        assets_src = docs_root / "assets"
        if assets_src.is_dir():
            for asset_path in sorted(assets_src.rglob("*")):
                if asset_path.is_file() and asset_path.suffix.lower() in IMAGE_MIME_MAP:
                    rel_asset = asset_path.relative_to(docs_root).as_posix()
                    dst_asset = tmp / rel_asset
                    dst_asset.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(asset_path, dst_asset)
                    html_files.append(rel_asset)
                    image_count += 1
        known_md_set = set(pages.keys())
        for rel_md, info in pages.items():
            rel_html = rel_md[:-3] + ".html"
            depth = len(pathlib.PurePosixPath(rel_html).parts) - 1
            css_rel = ("../" * depth) + "assets/style.css"
            home_rel = ("../" * depth) + "index.html"
            qs_rel = ("../" * depth) + "try-flink/local_installation.html"
            chm_body = rewrite_links_for_chm(info["html"], rel_md, known_md_set)
            chm_body = normalize_img_src_for_chm(chm_body, rel_md, docs_root)
            title_esc = html.escape(info["title"])
            sec_esc = html.escape(info["section"])
            full_html = (
                "<!DOCTYPE html>\n<html lang=\"zh-CN\">\n<head>\n"
                "<meta charset=\"UTF-8\">\n"
                f"<title>{title_esc} - Rust-Flink 产品文档</title>\n"
                f"<link rel=\"stylesheet\" href=\"{css_rel}\">\n"
                "</head>\n<body>\n"
                f"<div class=\"crumb\"><a href=\"{home_rel}\">Rust-Flink 产品文档首页</a> &rsaquo; <a href=\"{qs_rel}\">快速入门</a> &rsaquo; {sec_esc} &rsaquo; {title_esc}</div>\n"
                f"{chm_body}\n</body>\n</html>\n"
            )
            dst = tmp / rel_html
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_text(full_html, encoding="utf-8")
            html_files.append(rel_html)
        report_html_count = 0
        report_image_count = 0
        if bundle is not None:
            for logical_img, disk_img in sorted(bundle.images.items()):
                dst_img = tmp / logical_img
                dst_img.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(disk_img, dst_img)
                html_files.append(logical_img)
                report_image_count += 1
            for key in bundle.order:
                info = bundle.pages[key]
                rel_html = info["out_html"]
                depth = len(pathlib.PurePosixPath(rel_html).parts) - 1
                css_rel = ("../" * depth) + "assets/style.css"
                home_rel = ("../" * depth) + "index.html"
                qs_rel = ("../" * depth) + "try-flink/local_installation.html"
                chm_body = rewrite_report_links(info["html"], info, bundle, "chm")
                title_esc = html.escape(info["title"])
                sec_esc = html.escape(info["section"])
                full_html = (
                    "<!DOCTYPE html>\n<html lang=\"zh-CN\">\n<head>\n"
                    "<meta charset=\"UTF-8\">\n"
                    f"<title>{title_esc} - Rust-Flink 产品文档</title>\n"
                    f"<link rel=\"stylesheet\" href=\"{css_rel}\">\n"
                    "</head>\n<body>\n"
                    f"<div class=\"crumb\"><a href=\"{home_rel}\">Rust-Flink 产品文档首页</a> &rsaquo; <a href=\"{qs_rel}\">快速入门</a> &rsaquo; {sec_esc} &rsaquo; {title_esc}</div>\n"
                    f"{chm_body}\n</body>\n</html>\n"
                )
                dst = tmp / rel_html
                dst.parent.mkdir(parents=True, exist_ok=True)
                dst.write_text(full_html, encoding="utf-8")
                html_files.append(rel_html)
                report_html_count += 1
        hhc_lines = [
            '<!DOCTYPE HTML PUBLIC "-//IETF//DTD HTML//EN">',
            "<HTML><HEAD></HEAD><BODY>",
            '<OBJECT type="text/site properties"><param name="Window Styles" value="0x800025"></OBJECT>',
            "<UL>",
            '  <LI><OBJECT type="text/sitemap"><param name="Name" value="快速入门（本地安装与首个作业）"><param name="Local" value="try-flink/local_installation.html"></OBJECT>',
            '  <LI><OBJECT type="text/sitemap"><param name="Name" value="Rust-Flink 产品文档首页"><param name="Local" value="index.html"></OBJECT>',
        ]
        for sec_title, _sec_key, md_list in ordered_sections:
            hhc_lines.append(f'  <LI><OBJECT type="text/sitemap"><param name="Name" value="{html.escape(sec_title, quote=True)}"></OBJECT>')
            hhc_lines.append("  <UL>")
            for rel_md in md_list:
                if rel_md not in pages:
                    continue
                rel_html = rel_md[:-3] + ".html"
                t = html.escape(pages[rel_md]["title"], quote=True)
                hhc_lines.append(f'    <LI><OBJECT type="text/sitemap"><param name="Name" value="{t}"><param name="Local" value="{rel_html}"></OBJECT>')
            hhc_lines.append("  </UL>")
        if bundle is not None:
            hhc_lines.append(f'  <LI><OBJECT type="text/sitemap"><param name="Name" value="{html.escape(REPORT_SECTION_TITLE, quote=True)}"></OBJECT>')
            hhc_lines.append("  <UL>")
            for toc_title, fname in FORMAL_REPORTS:
                key = "reports/" + fname
                info = bundle.pages[key]
                hhc_lines.append(f'    <LI><OBJECT type="text/sitemap"><param name="Name" value="{html.escape(toc_title, quote=True)}"><param name="Local" value="{html.escape(info["out_html"], quote=True)}"></OBJECT>')
                kids = bundle.children.get(key, [])
                if kids:
                    hhc_lines.append("    <UL>")
                    for child in kids:
                        cinfo = bundle.pages[child]
                        ct = html.escape(cinfo["title"], quote=True)
                        hhc_lines.append(f'      <LI><OBJECT type="text/sitemap"><param name="Name" value="{ct}"><param name="Local" value="{html.escape(cinfo["out_html"], quote=True)}"></OBJECT>')
                    hhc_lines.append("    </UL>")
            hhc_lines.append("  </UL>")
        hhc_lines.extend(["</UL>", "</BODY></HTML>"])
        (tmp / "toc.hhc").write_text("\n".join(hhc_lines), encoding="utf-8")
        keywords: list[tuple[str, str]] = []
        seen_kw: set[tuple[str, str]] = set()
        for rel_md, info in sorted(pages.items()):
            rel_html = rel_md[:-3] + ".html"
            pair = (info["title"], rel_html)
            if pair not in seen_kw:
                seen_kw.add(pair)
                keywords.append(pair)
            for lvl, htext, slug in info["headings"]:
                if lvl == 2:
                    pair2 = (htext, f"{rel_html}#{slug}")
                    if pair2 not in seen_kw:
                        seen_kw.add(pair2)
                        keywords.append(pair2)
        if bundle is not None:
            for key in bundle.order:
                info = bundle.pages[key]
                pair = (info["title"], info["out_html"])
                if pair not in seen_kw:
                    seen_kw.add(pair)
                    keywords.append(pair)
                for lvl, htext, slug in info["headings"]:
                    if lvl == 2:
                        pair2 = (htext, f"{info['out_html']}#{slug}")
                        if pair2 not in seen_kw:
                            seen_kw.add(pair2)
                            keywords.append(pair2)
        hhk_lines = [
            '<!DOCTYPE HTML PUBLIC "-//IETF//DTD HTML//EN">',
            "<HTML><HEAD></HEAD><BODY><UL>",
        ]
        for kw, loc in sorted(keywords, key=lambda x: x[0].lower()):
            hhk_lines.append(f'  <LI><OBJECT type="text/sitemap"><param name="Name" value="{html.escape(kw, quote=True)}"><param name="Local" value="{html.escape(loc, quote=True)}"></OBJECT>')
        hhk_lines.extend(["</UL></BODY></HTML>"])
        (tmp / "index.hhk").write_text("\n".join(hhk_lines), encoding="utf-8")
        hhp_lines = [
            "[OPTIONS]",
            "Compatibility=1.1 or later",
            "Compiled file=rust-flink-product-docs.chm",
            "Contents file=toc.hhc",
            "Default topic=try-flink/local_installation.html",
            "Display compile progress=No",
            "Full-text search=Yes",
            "Binary TOC=Yes",
            "Binary Index=Yes",
            "Index file=index.hhk",
            "Language=0x804 Chinese (PRC)",
            "Title=Rust-Flink 官方产品文档（对标 Apache Flink 2.0.0）",
            "",
            "[FILES]",
        ] + sorted(html_files)
        (tmp / "project.hhp").write_text("\n".join(hhp_lines) + "\n", encoding="utf-8")
        proc = subprocess.run(["chmcmd", "project.hhp"], cwd=tmp, capture_output=True, text=True)
        compiled = tmp / "rust-flink-product-docs.chm"
        if proc.returncode != 0 or not compiled.is_file():
            raise RuntimeError(f"chmcmd failed (rc={proc.returncode}):\nSTDOUT:{proc.stdout}\nSTDERR:{proc.stderr}")
        out_chm.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(compiled, out_chm)
        return {"bytes": out_chm.stat().st_size, "html_count": len(pages) + report_html_count, "product_html_count": len(pages), "report_html_count": report_html_count, "keyword_count": len(keywords), "image_count": image_count + report_image_count, "product_image_count": image_count, "report_image_count": report_image_count}

SPA_TEMPLATE = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Rust-Flink 官方产品文档（离线完整版）</title>
<style>
:root { --bg:#ffffff; --bg-soft:#f8fafc; --bg-elev:#f1f5f9; --border:#e2e8f0; --text:#0f172a; --text-muted:#475569; --accent:#c81e1e; --accent-soft:#fef2f2; --code-bg:#0f172a; --code-text:#f8fafc; --sidebar-w:292px; --toc-w:224px; --header-h:58px; }
* { box-sizing: border-box; }
html, body { margin:0; padding:0; height:100%; background:var(--bg); color:var(--text); font-family:-apple-system,BlinkMacSystemFont,"Segoe UI","PingFang SC","Hiragino Sans GB","Microsoft YaHei","Noto Sans CJK SC",sans-serif; line-height:1.72; }
.topbar { position:fixed; top:0; left:0; right:0; height:var(--header-h); background:#fff; border-bottom:1px solid var(--border); display:flex; align-items:center; gap:16px; padding:0 20px; z-index:40; }
.menu-btn { display:none; border:1px solid var(--border); background:#fff; color:var(--text); border-radius:6px; padding:6px 10px; font-size:14px; cursor:pointer; }
.brand { display:flex; align-items:center; gap:10px; font-weight:700; font-size:16px; color:var(--text); text-decoration:none; white-space:nowrap; cursor:pointer; }
.brand-badge { background:var(--accent); color:#fff; font-size:11px; font-weight:700; padding:2px 7px; border-radius:999px; }
.search-wrap { position:relative; flex:1; max-width:520px; margin-left:auto; }
.search-input { width:100%; height:36px; padding:0 36px 0 12px; border:1px solid var(--border); border-radius:8px; background:var(--bg-soft); font-size:14px; color:var(--text); outline:none; }
.search-input:focus { border-color:var(--accent); background:#fff; }
.search-clear { position:absolute; right:8px; top:50%; transform:translateY(-50%); border:0; background:transparent; color:var(--text-muted); cursor:pointer; font-size:14px; display:none; }
.search-results { position:absolute; top:42px; left:0; right:0; max-height:440px; overflow-y:auto; background:#fff; border:1px solid var(--border); border-radius:10px; box-shadow:0 14px 36px rgba(15,23,42,0.14); display:none; z-index:60; }
.search-item { padding:10px 14px; border-bottom:1px solid var(--border); cursor:pointer; }
.search-item:last-child { border-bottom:0; }
.search-item:hover { background:var(--accent-soft); }
.search-item-title { font-weight:600; font-size:14px; color:var(--text); }
.search-item-sec { font-size:11px; color:var(--text-muted); margin-left:6px; }
.search-item-snip { font-size:12px; color:var(--text-muted); margin-top:3px; line-height:1.5; }
mark { background:#fde68a; color:#111827; padding:0 2px; border-radius:2px; }
.layout { display:flex; padding-top:var(--header-h); min-height:100vh; }
.sidebar { position:fixed; top:var(--header-h); bottom:0; left:0; width:var(--sidebar-w); background:var(--bg-soft); border-right:1px solid var(--border); overflow-y:auto; padding:14px 12px 32px 12px; z-index:30; }
.pinned-links { margin-bottom:12px; padding-bottom:10px; border-bottom:1px solid var(--border); }
.nav-link { display:block; padding:6px 10px; border-radius:6px; font-size:13.5px; color:var(--text-muted); text-decoration:none; cursor:pointer; margin:2px 0; }
.nav-link:hover { background:var(--bg-elev); color:var(--text); }
.nav-link.active { background:var(--accent-soft); color:var(--accent); font-weight:600; }
.nav-group { margin-bottom:6px; }
.nav-group-btn { width:100%; display:flex; align-items:center; justify-content:space-between; background:transparent; border:0; padding:7px 8px; border-radius:6px; font-size:13px; font-weight:700; color:var(--text); cursor:pointer; text-align:left; }
.nav-group-btn:hover { background:var(--bg-elev); }
.nav-group-btn .arrow { font-size:11px; color:var(--text-muted); transition:transform 0.15s; }
.nav-group.collapsed .arrow { transform:rotate(-90deg); }
.nav-group.collapsed .nav-items { display:none; }
.nav-items { padding-left:8px; margin-top:2px; }
.main-wrap { margin-left:var(--sidebar-w); margin-right:var(--toc-w); flex:1; min-width:0; padding:28px 40px 64px 40px; max-width:960px; }
.breadcrumb { font-size:12.5px; color:var(--text-muted); margin-bottom:14px; }
.article h1 { font-size:28px; line-height:1.3; margin:0 0 18px 0; padding-bottom:10px; border-bottom:2px solid var(--accent); }
.article h2 { font-size:21px; margin:30px 0 12px 0; padding-bottom:5px; border-bottom:1px solid var(--border); scroll-margin-top:74px; }
.article h3 { font-size:16.5px; margin:22px 0 8px 0; scroll-margin-top:74px; }
.article p { margin:10px 0; }
.article a { color:var(--accent); text-decoration:none; }
.article a:hover { text-decoration:underline; }
.article ul, .article ol { padding-left:24px; }
.article li { margin:4px 0; }
.article code { font-family:Consolas,"Courier New",monospace; font-size:0.88em; background:var(--bg-elev); color:#991b1b; padding:2px 5px; border-radius:4px; }
.article pre { position:relative; background:var(--code-bg); color:var(--code-text); padding:14px 16px; border-radius:8px; overflow-x:auto; line-height:1.52; margin:14px 0; }
.article pre code { background:transparent; color:inherit; padding:0; font-size:13px; }
.copy-btn { position:absolute; top:8px; right:8px; border:1px solid rgba(255,255,255,0.2); background:rgba(30,41,59,0.85); color:#e2e8f0; border-radius:5px; padding:3px 9px; font-size:11.5px; cursor:pointer; }
.copy-btn:hover { background:#334155; }
.article blockquote { margin:16px 0; padding:12px 16px; background:var(--accent-soft); border-left:4px solid var(--accent); border-radius:0 8px 8px 0; color:#334155; }
.table-wrap { overflow-x:auto; margin:16px 0; border:1px solid var(--border); border-radius:8px; }
.article table { border-collapse:collapse; width:100%; font-size:13.8px; }
.article th, .article td { border-bottom:1px solid var(--border); border-right:1px solid var(--border); padding:9px 12px; text-align:left; vertical-align:top; }
.article th:last-child, .article td:last-child { border-right:0; }
.article tr:last-child td { border-bottom:0; }
.article th { background:var(--bg-soft); font-weight:600; white-space:nowrap; }
.toc-panel { position:fixed; top:var(--header-h); right:0; bottom:0; width:var(--toc-w); border-left:1px solid var(--border); padding:20px 14px; overflow-y:auto; background:#fff; font-size:12.5px; }
.toc-title { font-weight:700; color:var(--text); margin-bottom:10px; font-size:12px; }
.toc-link { display:block; padding:4px 0; color:var(--text-muted); text-decoration:none; line-height:1.45; }
.toc-link:hover { color:var(--accent); }
.toc-link.lvl-3 { padding-left:12px; font-size:12px; }
.pager { display:flex; justify-content:space-between; gap:12px; margin-top:40px; padding-top:18px; border-top:1px solid var(--border); }
.pager-btn { flex:1; max-width:48%; padding:10px 14px; border:1px solid var(--border); border-radius:8px; background:var(--bg-soft); cursor:pointer; text-align:left; color:var(--text); text-decoration:none; }
.pager-btn:hover { border-color:var(--accent); background:var(--accent-soft); }
.pager-btn.next { text-align:right; margin-left:auto; }
.pager-label { display:block; font-size:11px; color:var(--text-muted); }
.pager-title { display:block; font-size:13.5px; font-weight:600; margin-top:2px; }
.doc-figure { margin:22px 0; text-align:center; }
.doc-figure img { max-width:100%; height:auto; border-radius:10px; border:1px solid var(--border); box-shadow:0 4px 16px rgba(15,23,42,0.08); cursor:zoom-in; transition:transform 0.15s ease, box-shadow 0.15s ease; }
.doc-figure img:hover { box-shadow:0 8px 24px rgba(15,23,42,0.14); }
.doc-figure figcaption { margin-top:8px; font-size:12.8px; color:var(--text-muted); }
.lightbox { position:fixed; inset:0; background:rgba(15,23,42,0.86); display:none; align-items:center; justify-content:center; flex-direction:column; padding:24px; z-index:200; }
.lightbox.open { display:flex; }
.lightbox-img { max-width:95vw; max-height:85vh; border-radius:10px; background:#fff; box-shadow:0 20px 60px rgba(0,0,0,0.45); }
.lightbox-cap { margin-top:12px; color:#e2e8f0; font-size:14px; text-align:center; max-width:90vw; }
.lightbox-close { position:fixed; top:18px; right:22px; width:38px; height:38px; border-radius:50%; border:1px solid rgba(255,255,255,0.28); background:rgba(15,23,42,0.75); color:#fff; font-size:20px; cursor:pointer; display:flex; align-items:center; justify-content:center; }
.lightbox-close:hover { background:rgba(200,30,30,0.9); }
@media (max-width:1180px) { .toc-panel { display:none; } .main-wrap { margin-right:0; } }
@media (max-width:860px) { .menu-btn { display:inline-block; } .sidebar { transform:translateX(-100%); transition:transform 0.2s; } .sidebar.open { transform:translateX(0); box-shadow:8px 0 28px rgba(0,0,0,0.15); } .main-wrap { margin-left:0; padding:20px 18px 48px 18px; } }
</style>
</head>
<body>
<header class="topbar">
  <button class="menu-btn" id="menuBtn" aria-label="切换目录">目录</button>
  <a class="brand" id="brandHome"><span>Rust-Flink 官方产品文档</span><span class="brand-badge">Flink 2.0.0 对标</span></a>
  <div class="search-wrap">
    <input type="search" id="searchInput" class="search-input" placeholder="全文搜索产品文档（如 Checkpoint、RocksDB、Kafka、JVM Worker）..." autocomplete="off">
    <button class="search-clear" id="searchClear" title="清除">✕</button>
    <div class="search-results" id="searchResults"></div>
  </div>
</header>
<div class="layout">
  <aside class="sidebar" id="sidebar"></aside>
  <main class="main-wrap">
    <div class="breadcrumb" id="breadcrumb"></div>
    <article class="article" id="article"></article>
    <nav class="pager" id="pager"></nav>
  </main>
  <aside class="toc-panel" id="tocPanel"></aside>
</div>
<div class="lightbox" id="lightbox" role="dialog" aria-modal="true" aria-label="图片放大预览">
  <button class="lightbox-close" id="lightboxClose" type="button" title="关闭 (ESC)">✕</button>
  <img class="lightbox-img" id="lightboxImg" src="" alt="" />
  <div class="lightbox-cap" id="lightboxCap"></div>
</div>
<script>
const NAV_DATA = __NAV_JSON__;
const DOCS = __DOCS_JSON__;
const SEARCH_INDEX = __SEARCH_JSON__;
const FLAT_ORDER = ["index"];
NAV_DATA.forEach(function(g) { g.items.forEach(function(it) { if (FLAT_ORDER.indexOf(it.id) === -1) FLAT_ORDER.push(it.id); }); });
const sidebarEl = document.getElementById("sidebar");
const articleEl = document.getElementById("article");
const crumbEl = document.getElementById("breadcrumb");
const tocEl = document.getElementById("tocPanel");
const pagerEl = document.getElementById("pager");
const searchInput = document.getElementById("searchInput");
const searchClear = document.getElementById("searchClear");
const searchResults = document.getElementById("searchResults");
const menuBtn = document.getElementById("menuBtn");
const lightboxEl = document.getElementById("lightbox");
const lightboxImg = document.getElementById("lightboxImg");
const lightboxCap = document.getElementById("lightboxCap");
const lightboxClose = document.getElementById("lightboxClose");
function closeLightbox() {
  lightboxEl.classList.remove("open");
  lightboxImg.src = "";
}
function attachLightbox() {
  articleEl.querySelectorAll("img").forEach(function(img) {
    img.addEventListener("click", function() {
      lightboxImg.src = img.src;
      lightboxImg.alt = img.alt || "";
      lightboxCap.textContent = img.alt || "";
      lightboxEl.classList.add("open");
    });
  });
}
lightboxClose.addEventListener("click", closeLightbox);
lightboxEl.addEventListener("click", function(e) { if (e.target === lightboxEl) closeLightbox(); });
document.addEventListener("keydown", function(e) { if (e.key === "Escape" && lightboxEl.classList.contains("open")) closeLightbox(); });
function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, function(c) {
    return { "&":"&amp;", "<":"&lt;", ">":"&gt;", '"':"&quot;", "'":"&#39;" }[c];
  });
}
function renderSidebar() {
  var h = '<div class="pinned-links"><a class="nav-link" data-doc-id="try-flink/local_installation">快速入门（本地安装）</a><a class="nav-link" data-doc-id="index">产品文档首页</a></div>';
  NAV_DATA.forEach(function(group) {
    h += '<div class="nav-group" data-group="' + escapeHtml(group.key) + '">';
    h += '<button class="nav-group-btn" type="button"><span>' + escapeHtml(group.title) + '</span><span class="arrow">▾</span></button>';
    h += '<div class="nav-items">';
    group.items.forEach(function(item) {
      h += '<a class="nav-link" data-doc-id="' + escapeHtml(item.id) + '">' + escapeHtml(item.title) + '</a>';
    });
    h += '</div></div>';
  });
  sidebarEl.innerHTML = h;
  sidebarEl.querySelectorAll(".nav-group-btn").forEach(function(btn) {
    btn.addEventListener("click", function() { btn.parentElement.classList.toggle("collapsed"); });
  });
  sidebarEl.querySelectorAll(".nav-link").forEach(function(link) {
    link.addEventListener("click", function(e) {
      e.preventDefault();
      openDoc(link.dataset.docId, "");
      sidebarEl.classList.remove("open");
    });
  });
}
function attachCopyButtons() {
  articleEl.querySelectorAll("pre").forEach(function(pre) {
    var btn = document.createElement("button");
    btn.className = "copy-btn";
    btn.type = "button";
    btn.textContent = "复制";
    btn.addEventListener("click", function() {
      var code = pre.querySelector("code");
      var txt = code ? code.innerText : pre.innerText;
      if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(txt).then(function() { btn.textContent = "已复制"; setTimeout(function() { btn.textContent = "复制"; }, 1500); });
      } else {
        var ta = document.createElement("textarea"); ta.value = txt; document.body.appendChild(ta); ta.select(); document.execCommand("copy"); document.body.removeChild(ta);
        btn.textContent = "已复制"; setTimeout(function() { btn.textContent = "复制"; }, 1500);
      }
    });
    pre.appendChild(btn);
  });
}
function openDoc(docId, frag, pushHash) {
  if (pushHash === undefined) pushHash = true;
  if (!DOCS[docId]) docId = "index";
  var doc = DOCS[docId];
  crumbEl.textContent = "Rust-Flink 产品文档  /  " + doc.section + "  /  " + doc.title;
  articleEl.innerHTML = doc.html;
  attachCopyButtons();
  attachLightbox();
  articleEl.querySelectorAll("a[data-doc-target]").forEach(function(a) {
    a.addEventListener("click", function(e) {
      e.preventDefault();
      openDoc(a.dataset.docTarget, a.dataset.docFrag || "");
    });
  });
  sidebarEl.querySelectorAll(".nav-link").forEach(function(el) {
    el.classList.toggle("active", el.dataset.docId === docId);
  });
  if (doc.headings && doc.headings.length > 0) {
    var th = '<div class="toc-title">本页目录</div>';
    doc.headings.forEach(function(h) {
      th += '<a class="toc-link lvl-' + h.level + '" href="#' + encodeURIComponent(h.slug) + '" data-frag="' + escapeHtml(h.slug) + '">' + escapeHtml(h.text) + '</a>';
    });
    tocEl.innerHTML = th;
    tocEl.querySelectorAll(".toc-link").forEach(function(a) {
      a.addEventListener("click", function(e) {
        e.preventDefault();
        var el = document.getElementById(a.dataset.frag);
        if (el) el.scrollIntoView({ behavior: "smooth", block: "start" });
      });
    });
  } else {
    tocEl.innerHTML = '<div class="toc-title">本页目录</div><div style="color:#94a3b8">无二级标题</div>';
  }
  var pos = FLAT_ORDER.indexOf(docId);
  var ph = "";
  if (pos > 0) {
    var prevId = FLAT_ORDER[pos - 1];
    ph += '<a class="pager-btn prev" data-go="' + prevId + '"><span class="pager-label">← 上一篇</span><span class="pager-title">' + escapeHtml(DOCS[prevId].title) + '</span></a>';
  }
  if (pos >= 0 && pos < FLAT_ORDER.length - 1) {
    var nextId = FLAT_ORDER[pos + 1];
    ph += '<a class="pager-btn next" data-go="' + nextId + '"><span class="pager-label">下一篇 →</span><span class="pager-title">' + escapeHtml(DOCS[nextId].title) + '</span></a>';
  }
  pagerEl.innerHTML = ph;
  pagerEl.querySelectorAll(".pager-btn").forEach(function(btn) {
    btn.addEventListener("click", function(e) { e.preventDefault(); openDoc(btn.dataset.go, ""); });
  });
  if (pushHash) {
    var hv = frag ? ("#" + docId + "::" + frag) : ("#" + docId);
    history.replaceState(null, "", hv);
  }
  if (frag) {
    var targetEl = document.getElementById(frag) || document.getElementById(decodeURIComponent(frag));
    if (targetEl) { targetEl.scrollIntoView({ behavior: "auto", block: "start" }); return; }
  }
  window.scrollTo({ top: 0, behavior: "auto" });
}
function highlightTerm(text, q) {
  var esc = escapeHtml(text);
  var qEsc = escapeHtml(q).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  return esc.replace(new RegExp(qEsc, "gi"), function(m) { return "<mark>" + m + "</mark>"; });
}
function runSearch(query) {
  var q = query.trim();
  searchClear.style.display = q ? "block" : "none";
  if (!q) { searchResults.style.display = "none"; searchResults.innerHTML = ""; return; }
  var ql = q.toLowerCase();
  var hits = [];
  for (var i = 0; i < SEARCH_INDEX.length; i++) {
    var item = SEARCH_INDEX[i];
    var tIdx = item.title.toLowerCase().indexOf(ql);
    var hIdx = item.headings.toLowerCase().indexOf(ql);
    var bIdx = item.text.toLowerCase().indexOf(ql);
    if (tIdx === -1 && hIdx === -1 && bIdx === -1) continue;
    var score = (tIdx !== -1 ? 100 : 0) + (hIdx !== -1 ? 40 : 0) + (bIdx !== -1 ? 10 : 0);
    var start = Math.max(0, (bIdx !== -1 ? bIdx : 0) - 36);
    var snip = (start > 0 ? "…" : "") + item.text.slice(start, start + 120) + "…";
    hits.push({ item: item, score: score, snip: snip });
  }
  hits.sort(function(a, b) { return b.score - a.score; });
  if (hits.length === 0) {
    searchResults.innerHTML = '<div class="search-item"><div class="search-item-snip">未找到匹配内容，请尝试其他关键词。</div></div>';
  } else {
    var sh = "";
    hits.slice(0, 18).forEach(function(h) {
      sh += '<div class="search-item" data-doc-id="' + escapeHtml(h.item.id) + '"><div><span class="search-item-title">' + highlightTerm(h.item.title, q) + '</span><span class="search-item-sec">' + escapeHtml(h.item.section) + '</span></div><div class="search-item-snip">' + highlightTerm(h.snip, q) + '</div></div>';
    });
    searchResults.innerHTML = sh;
    searchResults.querySelectorAll(".search-item[data-doc-id]").forEach(function(el) {
      el.addEventListener("click", function() { openDoc(el.dataset.docId, ""); searchResults.style.display = "none"; });
    });
  }
  searchResults.style.display = "block";
}
searchInput.addEventListener("input", function(e) { runSearch(e.target.value); });
searchInput.addEventListener("focus", function(e) { if (e.target.value.trim()) runSearch(e.target.value); });
searchClear.addEventListener("click", function() { searchInput.value = ""; runSearch(""); searchInput.focus(); });
document.addEventListener("click", function(e) { if (!e.target.closest(".search-wrap")) searchResults.style.display = "none"; });
document.getElementById("brandHome").addEventListener("click", function() { openDoc("index", ""); });
menuBtn.addEventListener("click", function() { sidebarEl.classList.toggle("open"); });
function loadFromHash() {
  var raw = location.hash.replace(/^#/, "");
  if (!raw) { openDoc("try-flink/local_installation", "", false); return; }
  var parts = raw.split("::");
  openDoc(parts[0], parts[1] || "", false);
}
window.addEventListener("hashchange", loadFromHash);
renderSidebar();
loadFromHash();
</script>
</body>
</html>
"""

def build_single_html(out_html: pathlib.Path, docs_root: pathlib.Path, pages: dict[str, dict], ordered_sections: list[tuple[str, str, list[str]]], bundle: "ReportBundle | None" = None) -> dict:
    known_md_set = set(pages.keys())
    docs_payload: dict[str, dict] = {}
    search_index: list[dict] = []
    inlined_images = 0
    for rel_md, info in pages.items():
        doc_id = rel_md[:-3]
        spa_html = rewrite_links_for_spa(info["html"], rel_md, known_md_set)
        spa_html, img_n = inline_images_for_spa(spa_html, rel_md, docs_root)
        inlined_images += img_n
        docs_payload[doc_id] = {
            "id": doc_id,
            "title": info["title"],
            "section": info["section"],
            "html": spa_html,
            "headings": [{"level": lvl, "text": txt, "slug": slug} for (lvl, txt, slug) in info["headings"]],
        }
        search_index.append({
            "id": doc_id,
            "title": info["title"],
            "section": info["section"],
            "headings": " ".join(txt for (_l, txt, _s) in info["headings"]),
            "text": strip_html_to_text(info["html"]),
        })
    nav_data = [
        {"title": st, "key": sk, "items": [{"id": m[:-3], "title": pages[m]["title"]} for m in ml if m in pages]}
        for (st, sk, ml) in ordered_sections
    ]
    report_page_count = 0
    if bundle is not None:
        items = []
        for toc_title, fname in FORMAL_REPORTS:
            key = "reports/" + fname
            info = bundle.pages[key]
            items.append({"id": info["spa_id"], "title": toc_title})
        nav_data.append({"title": REPORT_SECTION_TITLE, "key": REPORT_SECTION_KEY, "items": items})
        for key in bundle.order:
            info = bundle.pages[key]
            spa_html = rewrite_report_links(info["html"], info, bundle, "spa")
            inlined_images += len(re.findall(r'src="data:image/', spa_html))
            docs_payload[info["spa_id"]] = {
                "id": info["spa_id"],
                "title": info["title"] if not info.get("is_formal") else next(t for t, f in FORMAL_REPORTS if "reports/" + f == key),
                "section": info["section"],
                "html": spa_html,
                "headings": [{"level": lvl, "text": txt, "slug": slug} for (lvl, txt, slug) in info["headings"]],
            }
            search_index.append({
                "id": info["spa_id"],
                "title": docs_payload[info["spa_id"]]["title"],
                "section": info["section"],
                "headings": " ".join(txt for (_l, txt, _s) in info["headings"]),
                "text": strip_html_to_text(info["html"]),
            })
            report_page_count += 1
    def safe_json(obj: object) -> str:
        return json.dumps(obj, ensure_ascii=False).replace("</", "<\\/").replace("<!--", "<\\!--")
    page_html = (
        SPA_TEMPLATE
        .replace("__NAV_JSON__", safe_json(nav_data))
        .replace("__DOCS_JSON__", safe_json(docs_payload))
        .replace("__SEARCH_JSON__", safe_json(search_index))
    )
    out_html.parent.mkdir(parents=True, exist_ok=True)
    out_html.write_text(page_html, encoding="utf-8")
    return {"bytes": out_html.stat().st_size, "page_count": len(docs_payload), "report_page_count": report_page_count, "section_count": len(nav_data), "inlined_images": inlined_images}

def main() -> int:
    parser = argparse.ArgumentParser(description="Build Rust-Flink pure product docs (.chm + single-file .html)")
    parser.add_argument("--repo-root", default=str(pathlib.Path(__file__).resolve().parent.parent))
    parser.add_argument("--docs-dir", default="docs-product")
    parser.add_argument("--chm-output", default="docs/reports/rust-flink-product-docs.chm")
    parser.add_argument("--html-output", default="docs/reports/rust-flink-product-docs.html")
    args = parser.parse_args()
    repo_root = pathlib.Path(args.repo_root).resolve()
    docs_root = (repo_root / args.docs_dir).resolve()
    out_chm = (repo_root / args.chm_output).resolve()
    out_html = (repo_root / args.html_output).resolve()
    if not docs_root.is_dir():
        print(f"ERROR: docs-product dir not found: {docs_root}", file=sys.stderr)
        return 1
    sec_map: dict[str, str] = {"index.md": "首页"}
    for sec_title, _sec_key, md_list in SECTIONS:
        for m in md_list:
            sec_map[m] = sec_title
    pages: dict[str, dict] = {}
    for md_path in sorted(docs_root.rglob("*.md")):
        rel_md = md_path.relative_to(docs_root).as_posix()
        if rel_md.startswith("assets/"):
            continue
        raw_md = md_path.read_text(encoding="utf-8")
        pages[rel_md] = {
            "title": extract_h1(raw_md, rel_md),
            "section": sec_map.get(rel_md, "其他"),
            "headings": extract_headings(raw_md),
            "html": render_markdown(raw_md),
        }
    # Keep a stale in-product fragment reachable without editing docs-product sources.
    ov = pages.get("connectors/overview.md")
    if ov is not None:
        old_id = 'id="2-datagensocketlookup-与-hbase-专题导航"'
        alias = 'id="3-hbase-进程内列族表connector--hbase"'
        if old_id in ov["html"] and alias not in ov["html"]:
            ov["html"] = ov["html"].replace(old_id, old_id + " " + alias, 1)
    reports_root = (repo_root / "docs" / "reports").resolve()
    bundle = ReportBundle(reports_root, repo_root)
    bundle.collect()
    if bundle.missing_links:
        for src, href in bundle.missing_links:
            print(f"WARN missing report link: {src} -> {href}", file=sys.stderr)
    chm_stats = build_chm(out_chm, docs_root, pages, SECTIONS, bundle)
    html_stats = build_single_html(out_html, docs_root, pages, SECTIONS, bundle)
    print(f"CHM built:  {out_chm} ({chm_stats['bytes']:,} bytes, {chm_stats['html_count']} HTML, {chm_stats['image_count']} images, {chm_stats['keyword_count']} keywords)")
    print(f"HTML built: {out_html} ({html_stats['bytes']:,} bytes, {html_stats['page_count']} pages, {html_stats['section_count']} sections, {html_stats['inlined_images']} inlined images)")
    formal_n = sum(1 for k in bundle.order if bundle.pages[k].get("is_formal"))
    md_n = sum(1 for k in bundle.order if bundle.pages[k]["kind"] == "report-md" and not bundle.pages[k].get("is_formal"))
    text_n = sum(1 for k in bundle.order if bundle.pages[k]["kind"] == "report-text")
    print(f"Reports bundled: {formal_n} formal, {md_n} evidence markdown, {text_n} evidence text, {len(bundle.images)} images, outside-links rewritten: {len(bundle.outside_links)}")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
