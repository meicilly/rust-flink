# Rust-Flink M15 官方 Apache Flink 2.0.0 Web UI 接入验收报告

**报告日期**：2026-12-28  
**里程碑编号**：M15（Official Apache Flink 2.0.0 Angular Web Dashboard Integration）  
**验收状态**：**M15 正式全绿签收** — Track 1（43 REST 端点 + 官方前端托管）、Track 2（1 JM + 2 TM 实机 Headless Chrome 11 页首轮 + 修复后复测 158 请求全绿）及 51-Crate 全仓最终回归总门禁（203 套测试 1,797/1,797 通过、0 failed、0 ignored、0 drift）均已 100% 通过。

---

## 一、执行摘要

M15 完成了官方原版 Apache Flink 2.0.0 Angular Web Dashboard（提取自官方发行归档 `flink-dist-2.0.0.jar` 的 `web/` 目录）在 Rust-Flink 原生监控模块 `crates/flink-runtime-web` 中的无损接入与实机多进程端到端验收。通过磁盘按需发现与 `64 KiB` 有界分块流式传输设计，Rust-Flink 在实现零 `include_bytes!` 编译期二进制膨胀、零运行时 RSS 内存激增的前提下，完成了 7 大模块 **43 个 REST 功能端点**（覆盖 56 个 URL 路由模板及 `/v1` 版本化命名空间）与官方 Angular 前端 JSON 契约的 1:1 对齐。

在 `1 JobManager + 2 TaskManagers`（合计 8 个 Task Slots）实机独立多进程集群中，同时承载已完成多顶点批式分析作业与持续执行周期性 Checkpoint 的 4 顶点流式作业，使用 `Google Chrome 157.0.8103.78`（`--headless=new` + Chrome DevTools Protocol）对官方 Web UI 全部 **11** 个核心路由页面执行自动化与人工目视双重验收：**11/11** 页面完整渲染，累计采集 **101** 个 HTTP 请求（**100** 个 `2xx` 响应 + 1 个在独立 Worker Target 完成加载的 Monaco Editor Web Worker 脚本请求），**0 个 HTTP 404/500**、**0 个网络加载失败**、**0 个 JS Console / PageError 报错**，全部页面右上角全局告警计数均为 `Message: 0`。针对首轮人工目视核验发现的 2 处真实数据展示问题（Checkpoints `latest_ack_timestamp` 与 `JobManager Config` 的 `rest.port`），已完成源码修复并在 1 JM + 2 TM 集群上执行全量 11 页复测：复测轮次累计采集 **158** 个 HTTP 请求（**157** 个 `2xx` + 1 个 Monaco Web Worker 脚本），**0 个 404/500、0 个 `Network.loadingFailed`、0 个 JS Console/Runtime 报错**，新截图与接口响应均 100% 精准。同时，51-crate 全仓最终回归总门禁已通过（**51 crates / 946 `.rs` / 238,622 LOC / 203 套测试 1,797/1,797 通过 / fmt 0 / clippy 0 / `flink-docs --verify-repo` 0 drift**）。

### 1.1 核心验收指标总表

| 验收维度 | 实测指标 / 核验结果 | 证据与源码依据 |
| :--- | :--- | :--- |
| **官方前端资产与合规** | 官方 Apache Flink 2.0.0 Angular Dashboard：**181** 个前端静态构建文件（`15,286,737 B` / **`14.58 MiB`**）+ **1** 份 Apache License 2.0 `NOTICE` 合规声明（`997 B`），目录合计 **182** 个文件（`15,287,734 B` / **`14.58 MiB`**） | `crates/flink-runtime-web/web-dashboard/`、`web-dashboard/NOTICE` |
| **静态资源托管机制** | **零 `include_bytes!`** 编译嵌入；启动期仅缓存规范化根目录句柄 `Arc<Path>`，请求期按需打开文件并以 `<= 64 KiB` 有界缓冲区受 TCP 背压节流分块输出；无外部磁盘目录时自动降级至 3 文件轻量内嵌兜底页 | `crates/flink-runtime-web/src/static_assets.rs`、`crates/flink-runtime-web/src/http.rs` |
| **REST 契约对齐规模** | **7 大模块、43 个 REST 功能端点**（覆盖 56 个路由模板、62 组 HTTP 方法与路径组合，全量兼容根路径 `/...` 与 `/v1/...` 前缀）与 Flink 2.0.0 Angular `HttpClient` 契约 1:1 对齐 | `crates/flink-runtime-web/src/server.rs` 及 7 个子模块、`dto.rs` |
| **Headless Chrome 巡检（含复测）** | **11/11** 核心页面 `PASS`：首轮采集 **101** 个 HTTP 请求（100 `2xx` + 1 Worker 脚本），两处数据修复后全量复测采集 **158** 个 HTTP 请求（**157** `2xx` + 1 Monaco Web Worker 脚本），均保持 **0 个 404/500**、**0 个 `Network.loadingFailed`**、**0 个 JS Console / Runtime 报错** | [track_2_webui_e2e.md](./m15-evidence/track_2_webui_e2e.md)、[m15_webui_chrome_audit.log](./m15-evidence/logs/m15_webui_chrome_audit.log) |
| **51-Crate 全仓最终回归门禁** | **51 crates / 946 `.rs` / 238,622 LOC**（较 M14 净增 4,495 LOC）；`fmt` 0 差异、`clippy -D warnings` 0 警告、`build --bins` 通过、**203 套测试 1,797/1,797 通过**（0 failed / 0 ignored，较 M14 净增 31 条）、`flink-docs --verify-repo` **0 drift** | 架构侧独立全仓复验签收（详见第六章） |
| **多进程集群冷启动耗时** | **`309 ms`**（自 `flink-jobmanager` 启动至 `GET http://127.0.0.1:18085/overview` 返回 `200 OK` 且 `taskmanagers == 2`、`slots-total == 8`） | [track_2_webui_e2e.md](./m15-evidence/track_2_webui_e2e.md) |
| **巡检后峰值进程 RSS** | **JobManager** 峰值 `VmRSS / VmHWM` 仅 **`7.31 MiB`**（`7,488 kB`，较空闲就绪态 `6.73 MiB` 仅增加 **`+0.58 MiB`**）；**TaskManager 1 (`tm-0`)** 峰值 **`5.62 MiB`**（`5,752 kB`）；**TaskManager 2 (`tm-1`)** 峰值 **`5.77 MiB`**（`5,912 kB`） | [track_2_webui_e2e.md](./m15-evidence/track_2_webui_e2e.md)（采自 `/proc/<pid>/status`） |
| **集群与环境回收状态** | 全部临时进程已停止，监听端口已释放，临时目录已彻底删除，**0 残留进程**，零改动 `Cargo.toml` / `Cargo.lock` 与业务源码 | [track_2_webui_e2e.md](./m15-evidence/track_2_webui_e2e.md) 第 5 节 |

### 1.2 集群清理与零残留确认

实机联调与 11 页截图采集完毕后，已立即停止全部 `flink-jobmanager`、`flink-taskmanager` 及 `google-chrome` 进程，释放 `18085`（JM REST）、`16223`（JM RPC）、`16224`（`tm-0` RPC）、`16225`（`tm-1` RPC）与 `19222`（Chrome CDP）端口，并彻底移除独立构建产物目录 `/tmp/flink-m15-e2e-target` 与运行时数据目录 `/tmp/m15-data/`。两轮巡检（含复测）结束后，`/tmp/m15-data/` 与 `/tmp/flink-m15-*` 已全部清空，宿主机确认 **0 残留进程**，根分区剩余 **`79G`（39% 使用率）**。

---

## 二、架构与静态资源托管设计

`crates/flink-runtime-web` 在单连接有界 HTTP/1.1 服务容器 `WebMonitorServer`（`src/server.rs`、`src/http.rs`）之上实现了磁盘驱动的静态资产发现与流式分发层 `StaticAssets`（`src/static_assets.rs`）。整个前端托管链路无外部 Web 服务器依赖、无 Node.js 运行时依赖、无二进制静态打包膨胀。

### 2.1 静态资源目录查找顺序与零 `include_bytes!` 磁盘按需读取设计

`WebMonitorServer::bind` / `bind_with_config` 在启动阶段调用 `WebUiConfig::discover()`，通过 `tokio::task::spawn_blocking` 按固定优先级依次探测以下 6 类候选目录：

1. **环境变量显式覆盖（最高优先级）**：非空环境变量 `FLINK_WEB_UI_DIR` 指定的目录路径；
2. **配置结构体显式路径**：编程调用 `WebUiConfig { web_ui_dir: Some(...) }` 指定的路径；
3. **可执行文件同级目录**：当前进程二进制所在目录下的 `web-dashboard`（`std::env::current_exe()` 父目录拼接 `web-dashboard`），适配二进制独立分发部署；
4. **当前工作目录**：相对路径 `./web-dashboard`；
5. **工作区子包相对路径**：相对路径 `crates/flink-runtime-web/web-dashboard`；
6. **编译期清单目录**：`concat!(env!("CARGO_MANIFEST_DIR"), "/web-dashboard")`。

`StaticAssets::from_directories` 对候选目录依次执行 `dir.canonicalize()`，并通过 `resolve_file(&root, "index.html")` 验证该目录内存在且未越界的常规入口文件 `index.html`。命中首个合法目录后，服务端仅在内存中保存规范化路径引用 `StaticAssets { root: Some(Arc<Path>) }`，启动期不预读任何静态文件内容；若所有候选目录均不可用（如在剥离静态目录的纯单二进制极简环境中运行），`root` 置为 `None`，自动降级至 `embedded()` 中的 3 个轻量级内嵌文本兜底资源（`dashboard.html`、`assets/app.css`、`assets/app.js`）。

针对 `14.58 MiB` 的官方 Angular 构建产物（含 JS/CSS 分包、TTF 字体、PNG/ICO/SVG 图标及 Monaco Editor 资源），`flink-runtime-web` 全库**零使用 `include_bytes!`**，磁盘按需读取流程如下：

- **元数据就绪即构造响应头**：`disk_asset` 仅打开文件句柄 `std::fs::File` 并读取 `metadata.len()`，封装为 `ResponseBody::File(file, length)`。若客户端发起 `HEAD` 请求，`Response::write` 仅写出精确的 `Content-Length`、`Content-Type` 与 `Cache-Control` 响应头，完全跳过磁盘内容读取。
- **`64 KiB` 有界缓冲复用与背压节流**：对于 `GET` 请求，`ResponseBody::write_to`（`src/http.rs`）仅分配单个容量上限为 `64 KiB`（`remaining.min(64 * 1024)`）的字节缓冲区，在循环中通过 `spawn_blocking` 调用 `file.read_exact(&mut buffer)` 读取单块并交回异步任务执行 `socket.write_all(&buffer)`，由下游 TCP Socket 发送窗口自然节流磁盘读取速率。实测连续完成 11 页 101 次请求后，JobManager 进程 `VmHWM` 较空闲态仅增长 `+0.58 MiB`。

### 2.2 安全防护：路径穿越阻断、Symlink 逐级校验与防 TOCTOU 句柄核验

为防止恶意构造 URL 读取宿主机任意文件或诱导非预期回退，`server.rs`、`server/query.rs` 与 `static_assets.rs` 实施了四层纵深防御：

1. **单次百分号解码与二次编码拦截**：`dashboard()` 先调用 `query::decode(path)` 对 URL 执行且仅执行一次百分号十六进制解码并校验 UTF-8 合法性（畸形转义如 `/%xx` 或非法 UTF-8 如 `/%ff` 直接返回 `400 Bad Request`）。解码后的字符串进入 `AssetPath::parse` 后，凡仍包含 `%` 的路径（如企图二次解码绕过的 `/%252e%252e%252fsecret`）一律被拒绝。
2. **回退前词法边界过滤（`AssetPath::parse`）**：要求请求路径必须以 `/` 开头，一旦检出连续斜杠 `//`（如 `//etc/passwd`）、反斜杠 `\`（如 `/..\secret`）、空字节 `\0`、冒号 `:`（如 `/C:/Windows`），或任一 `/` 分隔段等于 `.` 或 `..`（如 `/../Cargo.toml`、`/assets/../../secret`），立即返回 `None`，由上层直接响应 JSON `404 Not Found`（`{"errors": ["Invalid asset path"]}`），**在进入任何 SPA 路由回退前彻底阻断**。
3. **逐级下降的符号链接逃逸拦截（`resolve_file`）**：从规范化根目录 `root` 开始按 `/` 逐段向下拼接路径，并对每一级组件调用 `symlink_metadata()`（不自动跟随符号链接）：
   - 若当前组件为符号链接（`meta.is_symlink()`），当场调用 `canonical_path(root, &path)` 执行 `canonicalize()` 并断言 `canonical.starts_with(root)`；一旦指向 `root` 外部或悬空（dangling symlink），立即以 `PermissionDenied` 失败退出，绝不因叶子节点不存在而误判为 `NotFound` 并回退至 `index.html`；
   - 全部路径段遍历完毕后，对最终目标再次执行 `canonical_path(root, &path)` 并确认 `path.is_file()`。
4. **Linux `/proc/self/fd` 已打开文件描述符二次核验（防 TOCTOU）**：在 `disk_asset` 完成 `File::open(&path)` 与 `metadata.is_file()` 检查后，Linux 目标平台（`#[cfg(target_os = "linux")]`）进一步通过 `std::fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd()))` 读取内核已打开文件句柄对应的真实物理路径（无 `procfs` 环境回退至 `path.canonicalize()`），再次校验 `!opened.starts_with(root)`。即使路径组件在 `canonicalize()` 与 `File::open()` 之间被并发替换为外部符号链接，也会在发送任何字节前被阻断。此外，`StaticAssets::get` 将所有底层文件系统权限或 I/O 异常统一收敛为 `None`（外层返回统一 JSON `404`），杜绝通过错误差异探测宿主机目录结构。

### 2.3 MIME 类型映射与 `Cache-Control` 缓存策略

`static_assets.rs` 中的 `mime_type(path)` 按扩展名（不区分大小写）提供精确的 `Content-Type` 映射，对所有文本与结构化源码显式附加 `charset=utf-8`：

| 扩展名匹配（小写化后） | 响应 `Content-Type` | 典型官方前端资产示例 |
| :--- | :--- | :--- |
| `html` | `text/html; charset=utf-8` | `index.html` 及全部 SPA 回退路由 |
| `js`、`mjs` | `application/javascript; charset=utf-8` | `runtime.a9f252ddc1b38472.js`、`main.0ad72bff013cef50.js`、`assets/vs/loader.js` |
| `css` | `text/css; charset=utf-8` | `styles.776962672da4f6d2.css`、`assets/vs/editor/editor.main.css` |
| `json`、`map` | `application/json; charset=utf-8` | `assets/favicon/manifest.json`、Source Map 文件 |
| `svg` | `image/svg+xml` | `assets/images/flink.svg`、`assets/images/memory-model.svg` |
| `png` | `image/png` | `assets/favicon/flink-logo.png` |
| `ico` | `image/x-icon` | `assets/favicon/favicon.ico` |
| `woff` | `font/woff` | Web 字体文件（`.woff`） |
| `woff2` | `font/woff2` | Web 字体文件（`.woff2`） |
| `ttf` | `font/ttf` | `assets/vs/base/browser/ui/codicons/codicon/codicon.ttf` |
| `eot` | `application/vnd.ms-fontobject` | Embedded OpenType 字体（`.eot`） |
| `txt` | `text/plain; charset=utf-8` | `3rdpartylicenses.txt` |
| `wasm` | `application/wasm` | WebAssembly 模块（`.wasm`） |
| 其他 / 无扩展名 | `application/octet-stream` | 未知二进制资产或无扩展名文件 |

在缓存控制上，`asset(name, body)` 自动识别文件名中的构建内容哈希指纹：提取 `file_stem()` 并检查首个 `.` 之后的各分段（`stem.split('.').skip(1)`），仅当存在**长度 `>= 8` 且全部由 ASCII 十六进制字符组成**的分段时判定为带哈希指纹资产（该 `>= 8` 阈值可精准区分 `main.0ad72bff013cef50.js` 等构建指纹与 `editor.main.nls.de.js` 中的双字母十六进制语种代码 `de`）：

- **带内容哈希的不可变构建分包**：返回 `Cache-Control: public, max-age=31536000, immutable`，支持浏览器长期强缓存复用；
- **入口页与非哈希静态资产**（如 `index.html`、SPA 回退响应、`manifest.json`、`flink.svg`、`assets/vs/*`）：返回 `Cache-Control: no-cache`，确保前端版本升级时入口索引即时生效。

### 2.4 REST API 与 Angular SPA 路由零冲突回退机制

为确保未命中或拼写错误的 API 请求永远返回结构化 JSON 错误，同时保证 Angular 路由（无论是默认的 `/#/job/running` Hash 路由还是 `/job/running` Path 路由）刷新不报 404，`server.rs` 与 `static_assets.rs` 构建了三级无冲突分流机制：

1. **REST 路由表前置精确匹配**：`server::route` 首先通过 `http::rest_path` 归一化可选的 `/v1` 前缀（如 `/v1/jobs/overview` 映射为 `/jobs/overview`），优先匹配全部 REST 端点；方法不匹配时直接返回 JSON `405 Method Not Allowed` 并附带精确的 `Allow` 头。
2. **保留 API 命名空间硬隔离（`is_api_path`）**：落入 `dashboard()` 分支的请求在 URL 解码后立即经 `is_api_path(&path)` 检查首段路径：
   - 凡首段命中保留集合 `{"config", "overview", "jobs", "taskmanagers", "jobmanager", "jars", "v1"}`；
   - 或首段形如 `v<数字>` 且次段命中上述保留集合（如未受支持的版本前缀 `/v2/jobs`）；
   一律直接返回 JSON `404 Not Found`（`{"errors": ["Unknown endpoint"]}`）。即使静态资源目录中人工放入同名子目录或文件（如 `web-dashboard/jobs/existing.js` 或 `/v1/index.html`），API 命名空间依然绝对优先，绝不泄漏静态文件或回退到 `index.html`。
3. **扩展名感知的 SPA 入口回退（`is_spa_route`）**：对非 API 命名空间且仅使用 `GET` / `HEAD` 方法的合法路径，若磁盘未找到同名文件，`disk_asset` 调用 `is_spa_route(name)` 检查去除末尾 `/` 后的最后一段路径是否包含 `.`：
   - **不含 `.`**（如 `/`、`/job/running`、`/overview-page`）：判定为前端 SPA 视图路由，自动回退读取并返回 `index.html`（`text/html; charset=utf-8`，`Cache-Control: no-cache`）；
   - **包含 `.`**（如 `/missing.js`、`/job/missing.css`）：判定为缺失静态文件，严格返回 JSON `404 Not Found`（`{"errors": ["Unknown asset"]}`），杜绝浏览器将 HTML 文本当作 JS 脚本执行而抛出 `Unexpected token '<'` 异常。

### 2.5 官方 Apache Flink 2.0.0 前端产物来源与 Apache 2.0 NOTICE 合规说明

仓库托管目录 `/workspace/rust-flink/crates/flink-runtime-web/web-dashboard/` 中的全部前端静态资产，均原样提取自官方 Apache Flink 2.0.0 发行包 `flink-dist-2.0.0.jar` 内的 `web/` 目录，未对官方编译后的 Angular 组件逻辑做任何魔改：

- **资产组成明细**：共 **181** 个官方前端静态文件（合计 `15,286,737` 字节 / **`14.58 MiB`**），涵盖 `index.html`、Angular 2.0.0 主包与懒加载路由分包（`runtime.*.js`、`polyfills.*.js`、`main.*.js`、`common.*.js` 等）、全局样式表 `styles.776962672da4f6d2.css`、第三方开源许可清单 `3rdpartylicenses.txt`、品牌图标与内存模型矢量图（`assets/favicon/*`、`assets/images/flink.svg`、`assets/images/memory-model.svg`）以及异常与日志查看器依赖的 Monaco Editor 完整静态资源（`assets/vs/*`）。
- **Apache License 2.0 合规声明**：同级目录随附 `/workspace/rust-flink/crates/flink-runtime-web/web-dashboard/NOTICE`（`997` 字节，连同前端构建产物共 **182** 个文件 / `15,287,734` 字节），完整保留 `Copyright 2014-2025 The Apache Software Foundation` 归属声明、`flink-dist-2.0.0.jar` 提取来源说明及 Apache License, Version 2.0 授权条款，符合 Apache 2.0 二进制/静态分发合规要求。

---

## 三、REST 接口与 JSON 契约 1:1 对齐总表

`WebMonitorServer` 的全部路由实现位于 `crates/flink-runtime-web/src/server.rs` 及其 7 个子模块（`checkpoints.rs`、`jars.rs`、`jobs.rs`、`managers.rs`、`metrics.rs`、`query.rs`、`vertices.rs`），传输层与数据模型由 `http.rs`、`dto.rs`、`graph.rs`、`sampling.rs` 共同支撑。

**通用协议契约**：
- **双命名空间等价**：`http::rest_path` 对所有 REST 路由同时支持无前缀路径（如 `/overview`）与 `/v1` 前缀路径（如 `/v1/overview`）。
- **有界帧与超时保护**：最大并发连接数 `MAX_CONNECTIONS = 128`，单次读写超时 `IO_TIMEOUT = 10s`，请求头预算 `MAX_HEADERS = 16 KiB`；作业图提交与上传端点（`POST /jobs`、`POST /jobs/submit`、`POST /jars/upload`）请求体上限 `MAX_JOB_GRAPH = 8 MiB`，其余控制端点上限 `MAX_REQUEST = 64 KiB`（超限返回 `413 Payload Too Large`），完整支持 `Transfer-Encoding: chunked` 与 `Expect: 100-continue`。
- **统一错误信封**：所有 `4xx` / `5xx` 响应均采用 Flink 标准 JSON 结构 `{"errors": ["<message>"]}`；未允许的 HTTP 方法统一返回 `405 Method Not Allowed` 并附带精确的 `Allow` 响应头。

下表按 **7 大功能模块**完整列出全部 **43 个 REST 功能端点**（含同一功能端点关联的 HTTP 方法重载、兼容性路由别名及子文件/跳转路由，完整覆盖源码路由表全部 56 个 URL 路径模板与 62 组方法路径组合）：

| # | 所属模块与源码 | HTTP 方法 | 精确路径（均兼容 `/v1` 前缀） | 核心 JSON 字段 / 契约要点 | 后端数据来源 |
| :-: | :--- | :--- | :--- | :--- | :--- |
| 01 | **1. 概览与配置**<br>`server.rs` | `GET` | `/config` | 返回 `refresh-interval: 3000`、`timezone-name: "UTC"`、`timezone-offset: 0`、`flink-version: "2.0.0"`、`flink-revision: "unknown"` 及 `features`（`web-submit: true`、`web-cancel: true`、`web-rescale: false`、`web-history: false`） | `WebMonitorServer` 内置前端特性常量 |
| 02 | **1. 概览与配置**<br>`server.rs` | `GET` | `/overview` | 返回 `taskmanagers`、`slots-total`、`slots-available`、`jobs-running`、`jobs-finished`、`jobs-cancelled`、`jobs-failed`、`flink-version`、`flink-commit: "unknown"`（兼容无 `Accept` 头的旧版精简视图） | `WebMonitorBackend::overview()` |
| 03 | **2. 作业与 DAG**<br>`server.rs`、`dto.rs` | `GET` | `/jobs` | 返回 `JobList`：`{"jobs": [{"id", "status", "name", "latest-checkpoint", "latest-savepoint"}]}`，供 CLI 与简版列表消费 | `WebMonitorBackend::list_jobs()` |
| 04 | **2. 作业与 DAG**<br>`server.rs`、`graph.rs` | `POST` | `/jobs`<br>`/jobs/submit` | 接收原生 `JobGraph` 或 `{"jobGraph", "parallelism", "fromSavepoint", "allowNonRestoredState", "dynamicProperties"}`，完成拓扑排序与并行度预校验后返回 `202 Accepted` 与 `{"jobid": "<id>"}` | `graph::parse_submission()` + `WebMonitorBackend::submit_job()`（会话集群外层由 `SubmissionListener` 拦截 `/jobs`） |
| 05 | **2. 作业与 DAG**<br>`server/jobs.rs` | `GET` | `/jobs/overview` | 返回 `{"jobs": [{"jid", "name", "state", "start-time", "end-time", "duration", "pending-operators": 0, "last-modification", "tasks"}]}`；`tasks` 内含 `total` 与 10 种小写执行状态子任务计数 | `list_jobs()` + `job_details()` 聚合投影 |
| 06 | **2. 作业与 DAG**<br>`server/jobs.rs`、`graph.rs` | `GET` | `/jobs/:jobid` | 返回作业全量详情与内联 DAG：`jid`、`name`、`state`、`isStoppable`、`job-type: "STREAMING"`、`start-time`、`end-time`、`duration`、`maxParallelism`、`now`、12 状态 `timestamps`、`vertices`（含大写 `tasks` 与 I/O `metrics`）、顶层顶点级 `status-counts` 及 `plan` | `job_details()` + `job_graph()` + `JobPlan::for_job()` |
| 07 | **2. 作业与 DAG**<br>`server/jobs.rs`、`query.rs` | `PATCH`<br>`GET` | `PATCH /jobs/:jobid`<br>`GET /jobs/:jobid/yarn-cancel` | 取消运行中作业；`PATCH` 校验可选 `?mode=cancel`（拒绝重复或非法 `mode`），`yarn-cancel` 对齐 Angular **Cancel Job** 按钮；成功返回 `202 Accepted` 与 `{}`，终态重复取消返回 `409 Conflict` | `WebMonitorBackend::cancel_job()` |
| 08 | **2. 作业与 DAG**<br>`server/jobs.rs`、`graph.rs` | `GET` | `/jobs/:jobid/plan` | 返回独立 DAG 执行计划 `{"plan": {"jid", "name", "type": "STREAMING", "nodes": [{"id", "parallelism", "operator", "operator_strategy", "description", "inputs": [{"num", "id", "ship_strategy", "exchange"}], "optimizer_properties": {}}]}}`（节点描述自动 HTML 转义） | `job_details()` + `job_graph()`（无完整图时按顶点序推断 `FORWARD` / `RESCALE` 链） |
| 09 | **2. 作业与 DAG**<br>`server/jobs.rs` | `GET` | `/jobs/:jobid/config` | 返回 `{"jid", "name", "execution-config": {"execution-mode": "PIPELINED", "restart-strategy", "job-parallelism", "object-reuse-mode": false, "user-config": {}}}` | `job_details()` 顶点最大并行度推导 |
| 10 | **2. 作业与 DAG**<br>`server/jobs.rs`、`query.rs` | `GET` | `/jobs/:jobid/exceptions` | 校验可选非负整数参数 `?maxExceptions=N`，返回 `{"root-exception": null, "timestamp": null, "all-exceptions": [], "truncated": false, "exceptionHistory": {"entries": [], "truncated": false}}` | `job_details()` 存在性核验 + 异常结构投影 |
| 11 | **2. 作业与 DAG**<br>`server/metrics.rs` | `GET` | `/jobs/:jobid/metrics` | 无 `?get` 时发现指标名列表 `[{"id": "uptime"}, {"id": "fullRestarts"}, {"id": "numRestarts"}]`；带 `?get=...` 时按查询顺序返回字符串型 `"value"` | `job_details().duration` + `WebMonitorBackend::job_restarts()` |
| 12 | **2. 作业与 DAG**<br>`server/jobs.rs` | `GET`<br>`PUT` | `/jobs/:jobid/resource-requirements` | `GET` 返回各顶点 `{"<vid>": {"parallelism": {"lowerBound", "upperBound"}}}`；`PUT` 原子校验全量顶点及 `1 <= lowerBound <= upperBound <= maxParallelism`（支持 `-1` 默认边界展开）并持久化至监控器内存，返回 `{}` | `Monitor.requirements` 进程内状态 + `KeyGroupRangeAssignment` 边界校验 |
| 13 | **3. 顶点与背压**<br>`server/vertices.rs` | `GET` | `/jobs/:jobid/vertices/:vertexid` | 返回算子顶点详情：`id`、`name`、`parallelism`、`now`、`subtasks`（含 `subtask`、`attempt`、`status`、`endpoint`、`taskmanager-id`、`start_time`、`end-time`、`duration`、`metrics`、`status-duration`）及分位数汇总 `aggregated` | `job_details()` + `WebMonitorBackend::taskmanager_locations()` |
| 14 | **3. 顶点与背压**<br>`server/vertices.rs` | `GET` | `/jobs/:jobid/vertices/:vertexid/subtasktimes` | 返回各 Subtask 时间线：`{"id", "name", "now", "subtasks": [{"subtask", "host", "duration", "timestamps"}]}` | `job_details()` + `taskmanager_locations()` 轮转映射 |
| 15 | **3. 顶点与背压**<br>`server/vertices.rs` | `GET` | `/jobs/:jobid/vertices/:vertexid/taskmanagers` | 按承载该算子的 TaskManager 聚合：`{"id", "name", "now", "taskmanagers": [{"taskmanager-id", "endpoint", "status", "start-time", "end-time", "duration", "metrics", "status-counts", "aggregated"}]}` | `job_details()` + `taskmanager_locations()` |
| 16 | **3. 顶点与背压**<br>`server/vertices.rs` | `GET` | `/jobs/:jobid/vertices/:vertexid/accumulators`<br>`/jobs/:jobid/vertices/:vertexid/subtasks/accumulators` | 算子级返回 `{"id", "user-accumulators": []}`；子任务级返回 `{"id", "parallelism", "subtasks": []}`，对齐 Angular Accumulators 页签 | `job_details()` 顶点元数据 |
| 17 | **3. 顶点与背压**<br>`server/vertices.rs`、`sampling.rs` | `GET` | `/jobs/:jobid/vertices/:vertexid/backpressure` | 返回 `{"status": "ok", "backpressure-level": "ok"\|"low"\|"high", "end-timestamp", "subtasks": [{"subtask", "backpressure-level", "ratio", "idleRatio", "busyRatio"}]}`（阈值：`<=0.10` `ok`、`<=0.50` `low`、`>0.50` `high`） | `WebMonitorBackend::backpressure_sample()`（缺省时采用确定性回退样本） |
| 18 | **3. 顶点与背压**<br>`server/vertices.rs`、`sampling.rs` | `GET` | `/jobs/:jobid/vertices/:vertexid/flamegraph` | 支持 `?type=on_cpu\|off_cpu\|full`（兼容连字符）与可选 `?subtaskindex=N`，返回 `{"type", "graphType", "endTimestamp", "data": {"name", "value", "children"}}` | `flamegraph_sample()` / `subtask_flamegraph_sample()`（缺省生成 `StreamTask` 调用树） |
| 19 | **3. 顶点与背压**<br>`server/metrics.rs` | `GET` | `/jobs/:jobid/vertices/:vertexid/metrics` | 发现 `<subtask>.<metric>` 12 项算子指标列表，或按 `?get=...`（以及可选 `?agg=min,max,avg,sum,skew&subtasks=0,1`）返回单子任务字符串值或聚合数值 | `backpressure_sample()` 实时推导 `busyTimeMsPerSecond` / `idleTimeMsPerSecond` / `backPressuredTimeMsPerSecond` |
| 20 | **3. 顶点与背压**<br>`server/metrics.rs` | `GET` | `/jobs/:jobid/vertices/:vertexid/subtasks/metrics` | 跨子任务聚合指标端点（DAG 节点卡片核心数据源）：无 `?get` 返回 12 项指标名，带 `?get=...` 返回含 `min`、`max`、`avg`、`sum`、`skew`（平均绝对偏差百分比）的数值对象数组 | `backpressure_sample()` + `DoubleDataSkew` 同构聚合计算 |
| 21 | **3. 顶点与背压**<br>`server/metrics.rs` | `GET` | `/jobs/:jobid/vertices/:vertexid/watermarks` | 返回各子任务当前输入水位线数组 `[{"id": "<index>.currentInputWatermark", "value": "-9223372036854775808"}]`（`i64::MIN` 表示尚未观测到事件时间水位线） | 顶点有效并行度 `subtask_count()` |
| 22 | **4. Checkpoint / Savepoint**<br>`server/checkpoints.rs` | `GET` | `/jobs/:jobid/checkpoints` | 返回完整快照统计：`counts`（`total`、`completed`、`in_progress`、`failed`、`restored`）、6 项指标 `summary`（含 `min`/`max`/`avg`/`p50`/`p90`/`p95`/`p99`/`p999`）、`latest`（`completed`/`savepoint`/`failed`/`restored`）及按 ID 倒序的 `history` | `WebMonitorBackend::job_checkpoints()` + `job_details()` |
| 23 | **4. Checkpoint / Savepoint**<br>`server/checkpoints.rs` | `GET` | `/jobs/:jobid/checkpoints/config` | 返回 `mode: "exactly_once"`、`interval`、`timeout`、`min_pause`、`max_concurrent`、`externalization`、`state_backend`、`checkpoint_storage`、`unaligned_checkpoints` 等 15 个标准配置字段 | `WebMonitorBackend::checkpoint_schedule()`（缺省 `(0, 10_000)`） |
| 24 | **4. Checkpoint / Savepoint**<br>`server/checkpoints.rs` | `GET` | `/jobs/:jobid/checkpoints/details/:checkpointid` | 返回单次 Checkpoint 详情：`id`、`status`、`is_savepoint`、`checkpoint_type`、`external_path`、`trigger_timestamp`、`latest_ack_timestamp`、`num_subtasks`、`num_acknowledged_subtasks` 及按 `JobVertexID` 索引的 `tasks` 映射 | `job_checkpoints()` 历史快照 + `job_details()` 算子拓扑 |
| 25 | **4. Checkpoint / Savepoint**<br>`server/checkpoints.rs` | `GET` | `/jobs/:jobid/checkpoints/details/:checkpointid/subtasks/:vertexid` | 返回指定快照下特定算子的 Subtask 级确认明细：顶层算子统计、分位数 `summary`（含 `checkpoint_duration.{sync,async}` 与 `alignment`）及 `subtasks` 数组 | `job_checkpoints()` + 指定 `JobVertexInfo` |
| 26 | **4. Checkpoint / Savepoint**<br>`server/jobs.rs`、`dto.rs` | `POST` | `/jobs/:jobid/savepoints` | 解析可选 JSON 体 `{"target-directory", "cancel-job", "drain"}`，触发持久化 Savepoint 或同步 Stop-with-Savepoint，返回 `{"request-id", "checkpoint-id", "location", "status": "COMPLETED"}` | `WebMonitorBackend::trigger_savepoint()` |
| 27 | **5. TaskManager**<br>`server.rs`、`server/managers.rs` | `GET` | `/taskmanagers` | 返回 `{"taskmanagers": [{"id", "path", "dataPort": -1, "jmxPort": -1, "blocked": false, "timeSinceLastHeartbeat", "slotsNumber", "freeSlots", "totalResource", "freeResource", "hardware", "memoryConfiguration"}]}` | `WebMonitorBackend::taskmanagers()` |
| 28 | **5. TaskManager**<br>`server/managers.rs` | `GET` | `/taskmanagers/:tmid` | 在列表条目字段基础上附加 `metrics`（12 项 JVM 堆/非堆/直接内存/映射缓冲池数值及 `garbageCollectors: []`）与 `allocatedSlots: []`（支持 `%` 编码的 Resource ID） | `taskmanagers()` + `metrics::taskmanager_memory()` |
| 29 | **5. TaskManager**<br>`server/metrics.rs` | `GET` | `/taskmanagers/:tmid/metrics` | 发现或按 `?get=...` 查询 21 项 TM 指标（含真实 `taskSlotsAvailable`、`taskSlotsTotal`，以及原生运行时置 `"0"` 的 `Status.JVM.Memory.*`、`Status.Flink.Memory.Managed.*`、`Status.Shuffle.Netty.*`） | `taskmanagers()` 实时槽位 + 原生零 JVM 内存池映射 |
| 30 | **5. TaskManager**<br>`server/managers.rs`、`server/jobs.rs` | `GET` | `/taskmanagers/:tmid/log`<br>`/taskmanagers/:tmid/logs`<br>`/taskmanagers/:tmid/logs/:filename`<br>`/taskmanagers/:tmid/stdout`<br>（含 `/jobs/:jobid/taskmanagers/:tmid/log-url`） | `/log` 与 `/logs/taskmanager.log` 返回 `text/plain; charset=utf-8` 日志文本（支持 `?tail=N&maxBytes=M` UTF-8 边界安全截取）；`/stdout` 与 `/logs/taskmanager.out` 返回标准输出；`/logs` 返回虚拟文件列表 JSON；`log-url` 返回 URL 编码后的 `{"url": "/taskmanagers/<tmid>/log"}`。严格白名单虚拟文件名，拒绝磁盘路径解析 | `WebMonitorBackend::taskmanager_log()` + `taskmanager_locations()` |
| 31 | **5. TaskManager**<br>`server/managers.rs` | `GET` | `/taskmanagers/:tmid/thread-dump` | 返回 `{"threadInfos": [{"threadName": "TaskManager <id>", "stringifiedThreadInfo": "TaskManager <id>: <free> of <total> slots free\n"}]}` | `taskmanagers()` 实时槽位状态摘要 |
| 32 | **5. TaskManager**<br>`server/managers.rs` | `GET`<br>`POST` | `/taskmanagers/:tmid/profiler`<br>`GET /taskmanagers/:tmid/profiler/:artifact` | `GET .../profiler` 返回 `{"profilingList": []}`；触发采样 `POST` 或下载产物 `GET .../:artifact` 返回 `400 Bad Request` 明确提示 `rest.profiling.enabled=false` | `managers::route()` 原生监控配置契约 |
| 33 | **6. JobManager**<br>`server/managers.rs`、`server/jobs.rs` | `GET` | `/jobmanager/config`<br>（含 `/jobs/:jobid/jobmanager/config`） | 返回脱敏配置数组 `[{"key": "rest.address", "value": "..."}, {"key": "rest.port", "value": "..."}, {"key": "rest.profiling.enabled", "value": "false"}]`，绝不暴露作业动态属性中的敏感凭据 | `Monitor.address` 绑定套接字地址 |
| 34 | **6. JobManager**<br>`server/managers.rs`、`server/jobs.rs` | `GET` | `/jobmanager/environment`<br>（含 `/jobs/:jobid/jobmanager/environment`） | 返回运行时环境 `{"jvm": {"version": "Rust-Flink 2.0.0", "arch": "<ARCH>", "options": []}, "classpath": []}` | 编译目标架构 `std::env::consts::ARCH` 与版本常量 |
| 35 | **6. JobManager**<br>`server/metrics.rs` | `GET` | `/jobmanager/metrics` | 发现或按 `?get=...` 查询 19 项 JM 指标（含真实 `taskSlotsAvailable`、`taskSlotsTotal`、`numRegisteredTaskManagers`、`numRunningJobs` 及 `Status.JVM.*` 兼容计数器） | `WebMonitorBackend::overview()` 实时集群指标 |
| 36 | **6. JobManager**<br>`server/managers.rs`、`server/jobs.rs` | `GET` | `/jobmanager/log`<br>`/jobmanager/logs`<br>`/jobmanager/logs/:filename`<br>`/jobmanager/stdout`<br>（含 `/jobs/:jobid/jobmanager/log-url`） | `/log` 与 `/logs/jobmanager.log` 返回 `text/plain; charset=utf-8` 日志文本（支持 `?tail=N&maxBytes=M`）；`/stdout` 与 `/logs/jobmanager.out` 返回空标准输出；`/logs` 返回 `{"logs": [{"name": "jobmanager.log", "size", "mtime"}]}`；`log-url` 返回 `{"url": "/jobmanager/log"}` | `WebMonitorBackend::jobmanager_log()` |
| 37 | **6. JobManager**<br>`server/managers.rs` | `GET` | `/jobmanager/thread-dump` | 返回 `{"threadInfos": [{"threadName": "JobManager", "stringifiedThreadInfo": "JobManager: <N> running jobs, <M> registered TaskManagers\n"}]}` | `WebMonitorBackend::overview()` 活动摘要 |
| 38 | **6. JobManager**<br>`server/managers.rs` | `GET`<br>`POST` | `/jobmanager/profiler`<br>`GET /jobmanager/profiler/:artifact` | `GET /jobmanager/profiler` 返回 `{"profilingList": []}`；`POST` 触发或 `GET .../:artifact` 下载返回 `400 Bad Request` 提示 `rest.profiling.enabled=false` | `managers::route()` 原生监控配置契约 |
| 39 | **7. JAR 上传与提交**<br>`server/jars.rs` | `GET` | `/jars` | 返回 `{"address": "http://<addr>", "files": [{"id", "name", "uploaded", "entry"}]}`；`JobGraph` 包的 `entry` 含 `[{"name": job_name, "description": null}]`，二进制 JVM `.jar` 的 `entry` 为 `[]` | `Monitor.jars`（进程内隔离 `Repository`） |
| 40 | **7. JAR 上传与提交**<br>`server/jars.rs`、`jars/upload.rs` | `POST` | `/jars/upload` | 支持 `multipart/form-data`（`name="jarfile"`，二进制边界安全扫描）及原始请求体上传；校验文件名防穿越，配额上限 `64` 文件 / `32 MiB`（超限返回 `413`），分配不透明 `JobID` 键并返回 `{"filename": "<id>", "status": "success"}` | `Monitor.jars` + `graph::parse_submission()` |
| 41 | **7. JAR 上传与提交**<br>`server/jars.rs` | `DELETE` | `/jars/:jarid` | 校验并移除指定已上传包，即时释放仓库文件数与字节容量配额，返回 `{}`（未知 ID 返回 `404`） | `Monitor.jars` |
| 42 | **7. JAR 上传与提交**<br>`server/jars.rs`、`graph.rs` | `GET`<br>`POST` | `/jars/:jarid/plan` | 对已上传的 `JobGraph` 包应用请求局部参数覆盖（如 `parallelism`，不污染原包）并生成 DAG `JobPlan`；对二进制 JVM `.jar` 返回 `400 Bad Request` | `Monitor.jars` + `JobPlan::from_graph()` |
| 43 | **7. JAR 上传与提交**<br>`server/jars.rs` | `POST` | `/jars/:jarid/run` | 兼容 Angular 表单 JSON 请求体（空串、`null`、字符串标量或数值/布尔标量）与 Query 回退参数（`parallelism`、`savepointPath`、`allowNonRestoredState`），校验后提交 `JobGraph` 并返回 `{"jobid": "<id>"}`；对二进制 JVM `.jar` 返回 `400 Bad Request` | `Monitor.jars` + `WebMonitorBackend::submit_job()` |

---

## 四、实机 1 JM + 2 TM 集群与 Headless Chrome 11 页逐页验收明细

本节全部实测拓扑、命令、内存数据、请求统计与截图均严格来自原始验收记录 [./m15-evidence/track_2_webui_e2e.md](./m15-evidence/track_2_webui_e2e.md) 与 Chrome DevTools Protocol 原始审计日志 [./m15-evidence/logs/m15_webui_chrome_audit.log](./m15-evidence/logs/m15_webui_chrome_audit.log)。

### 4.1 实机集群拓扑、启动命令与 CDP 巡检环境

- **验收时间窗口**：`2026-12-28 18:20–18:21 PST`（CDP 审计日志落盘时间戳：`2026-12-28T18:21:19-0800`）
- **构建与浏览器环境**：
  - Rust 工具链：`cargo +1.85.1-x86_64-unknown-linux-gnu`（`--locked --release` 构建，独立构建目录 `/tmp/flink-m15-e2e-target`）
  - Headless 浏览器：`Google Chrome 157.0.8103.78`（`--headless=new --remote-debugging-port=19222`，视口分辨率 `1440×900`）
  - CDP 自动化审计：纯标准库 Python 3.13 CDP 巡检脚本连接 `ws://127.0.0.1:19222/devtools/page/5F08A5A161E83D4643299DCFBE2F8E8C`，逐页监听 `Network`、`Runtime.exceptionThrown`、`Runtime.consoleAPICalled` 与 `Log.entryAdded` 事件并截取全尺寸 PNG。

| 节点角色 | Resource ID | 进程二进制（`--release`） | 实测 PID | REST 监听地址 | RPC 监听地址 | Task Slots | 临时配置与日志目录 |
| :--- | :--- | :--- | :-: | :--- | :--- | :-: | :--- |
| **JobManager** | `jm` | `flink-jobmanager` | `3746189` | `127.0.0.1:18085` | `127.0.0.1:16223` | — | `/tmp/m15-data/{conf,logs,checkpoints}` |
| **TaskManager 1** | `tm-0` | `flink-taskmanager` | `3746190` | — | `127.0.0.1:16224` | `4` | `/tmp/m15-data/logs/tm1.log` |
| **TaskManager 2** | `tm-1` | `flink-taskmanager` | `3746191` | — | `127.0.0.1:16225` | `4` | `/tmp/m15-data/logs/tm2.log` |

实机集群构建、多进程启动、双作业提交及 Headless Chrome CDP 巡检命令摘录如下：

```bash
# 1. 构建 release 二进制（独立 target 目录，不触碰工作区 Cargo.toml / Cargo.lock）
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu build --locked --release \
  -p flink-cluster -p flink-clients --bins --target-dir /tmp/flink-m15-e2e-target

# 2. 启动 1 JM + 2 TM 独立多进程并显式挂载官方 Apache Flink 2.0.0 Angular 前端目录
FLINK_WEB_UI_DIR=/workspace/rust-flink/crates/flink-runtime-web/web-dashboard \
  /tmp/flink-m15-e2e-target/release/flink-jobmanager /tmp/m15-data/conf/jm.toml --serve \
  > /tmp/m15-data/logs/jm.log 2>&1 &

/tmp/flink-m15-e2e-target/release/flink-taskmanager /tmp/m15-data/conf/tm1.toml --serve \
  > /tmp/m15-data/logs/tm1.log 2>&1 &

/tmp/flink-m15-e2e-target/release/flink-taskmanager /tmp/m15-data/conf/tm2.toml --serve \
  > /tmp/m15-data/logs/tm2.log 2>&1 &

# 3. 提交两个真实多顶点作业（1 个已完成批式分析作业 + 1 个持续运行流式管道作业）
/tmp/flink-m15-e2e-target/release/flink -m 127.0.0.1:18085 run /tmp/m15-data/jobs/completed_wordcount_agg.json
/tmp/flink-m15-e2e-target/release/flink -m 127.0.0.1:18085 run -d /tmp/m15-data/jobs/running_streaming_pipeline.json

# 4. 启动 Google Chrome Headless CDP 实例（1440x900）并运行 11 页全量网络/控制台/截图审计
google-chrome --headless=new --no-sandbox --disable-gpu --window-size=1440,900 \
  --remote-debugging-port=19222 about:blank &
```

实机承载的两个多顶点业务作业明细：
- **已完成作业**：`M15-Completed-Analytics-DAG`（`jid: 6d4763c3075740efa518e8aa6d6d5e8a`），3 个算子顶点 / 5 个 Subtasks，状态 `FINISHED`，启动时间 `2026-12-28 18:20:20.600`，结束时间 `2026-12-28 18:20:20.890`，执行耗时 `290 ms`。
- **持续运行流式作业**：`M15-Live-Streaming-Pipeline`（`jid: 2ff4871c531749a0bd1850754f5161f8`），4 个算子顶点（`Source: Kafka Live Events` -> `Stateless Filter & Enrich` -> `Tumbling EventTime Window` -> `Sink: Iceberg/Parquet Commit`）/ 7 个 Subtasks，同时包含 `POINTWISE` 与 `ALL_TO_ALL` 数据分发边，状态 `RUNNING`，周期性 Checkpoint 在巡检期间真实持续推进并落盘至 `/tmp/m15-data/checkpoints/2ff4871c531749a0bd1850754f5161f8/chk-15`（已完成 `15+` 次）。

### 4.2 冷启动耗时与三阶段进程 RSS 内存实测

- **多进程集群冷启动耗时**：**`309 ms`**（自 `flink-jobmanager` 进程启动起，至 `GET http://127.0.0.1:18085/overview` 返回 HTTP `200 OK` 且确认 2 个 TaskManager 注册完毕、`taskmanagers == 2`、`slots-total == 8` 的端到端就绪时间）。
- **三阶段进程内存实测**（直接读取 Linux `/proc/<pid>/status` 中的 `VmRSS` 常驻物理内存与 `VmHWM` 历史峰值常驻内存）：

| 集群节点与 PID | 阶段 1：空闲就绪（已挂载官方 Angular UI） | 阶段 2：双多顶点作业提交运行中 | 阶段 3：11 页 Chrome 巡检后（累计 101 请求） | 巡检前后峰值增量 |
| :--- | :--- | :--- | :--- | :---: |
| **JobManager** (`pid=3746189`) | VmRSS **6.73 MiB** / VmHWM **6.73 MiB** (`6,896 kB`) | VmRSS **7.07 MiB** / VmHWM **7.07 MiB** (`7,236 kB`) | VmRSS **7.31 MiB** / VmHWM **7.31 MiB** (`7,488 kB`) | **`+0.58 MiB`** |
| **TaskManager 1** (`tm-0`, `pid=3746190`) | VmRSS **5.45 MiB** / VmHWM **5.45 MiB** (`5,576 kB`) | VmRSS **5.61 MiB** / VmHWM **5.61 MiB** (`5,744 kB`) | VmRSS **5.62 MiB** / VmHWM **5.62 MiB** (`5,752 kB`) | **`+0.17 MiB`** |
| **TaskManager 2** (`tm-1`, `pid=3746191`) | VmRSS **5.66 MiB** / VmHWM **5.66 MiB** (`5,800 kB`) | VmRSS **5.77 MiB** / VmHWM **5.77 MiB** (`5,904 kB`) | VmRSS **5.77 MiB** / VmHWM **5.77 MiB** (`5,912 kB`) | **`+0.11 MiB`** |

实测数据证明：即便开启完整的 `14.58 MiB` 官方 Apache Flink 2.0.0 Angular 前端并经历 11 个页面的并发 JS 分包加载、Monaco Editor 加载及高频 REST 轮询，JobManager 峰值物理内存仍仅为 **`7.31 MiB`**，1 JM + 2 TM 三进程峰值 RSS 合计仅 **`18.70 MiB`**，充分验证了零 `include_bytes!` 与 `64 KiB` 流式文件读取设计的内存稳定性。

### 4.3 Headless Chrome CDP 11 页 HTTP 请求与错误统计总表

| # | 页面名称 | 实测访问路由 URL | 请求总数 | `2xx` | `3xx` | `4xx` | `5xx` | `404` / `500` | 网络失败 | JS 报错 | 渲染结论 | 截图大小（`1440×900`） |
| :-: | :--- | :--- | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :---: |
| 01 | Overview | `http://127.0.0.1:18085/#/overview` | 20 | 20 | 0 | 0 | 0 | 0 / 0 | 0 | 0 | **PASS** | `64,868 B` |
| 02 | Jobs List (Running) | `http://127.0.0.1:18085/#/job/running` | 3 | 3 | 0 | 0 | 0 | 0 / 0 | 0 | 0 | **PASS** | `41,043 B` |
| 03 | Job Detail — Overview / DAG | `http://127.0.0.1:18085/#/job/running/2ff4871c531749a0bd1850754f5161f8/overview` | 27 | 27 | 0 | 0 | 0 | 0 / 0 | 0 | 0 | **PASS** | `95,743 B` |
| 04 | Job Detail — Checkpoints | `http://127.0.0.1:18085/#/job/running/2ff4871c531749a0bd1850754f5161f8/checkpoints` | 7 | 7 | 0 | 0 | 0 | 0 / 0 | 0 | 0 | **PASS** | `116,060 B` |
| 05 | Job Detail — Configuration | `http://127.0.0.1:18085/#/job/running/2ff4871c531749a0bd1850754f5161f8/configuration` | 6 | 6 | 0 | 0 | 0 | 0 / 0 | 0 | 0 | **PASS** | `67,223 B` |
| 06 | Job Detail — Exceptions | `http://127.0.0.1:18085/#/job/running/2ff4871c531749a0bd1850754f5161f8/exceptions` | 13* | 12 | 0 | 0 | 0 | 0 / 0 | 0 | 0 | **PASS** | `58,810 B` |
| 07 | TaskManagers List | `http://127.0.0.1:18085/#/task-manager` | 4 | 4 | 0 | 0 | 0 | 0 / 0 | 0 | 0 | **PASS** | `47,621 B` |
| 08 | TaskManager Detail (Metrics) | `http://127.0.0.1:18085/#/task-manager/tm-0/metrics` | 11 | 11 | 0 | 0 | 0 | 0 / 0 | 0 | 0 | **PASS** | `96,464 B` |
| 09 | JobManager Configuration | `http://127.0.0.1:18085/#/job-manager/config` | 4 | 4 | 0 | 0 | 0 | 0 / 0 | 0 | 0 | **PASS** | `47,048 B` |
| 10 | JobManager Logs | `http://127.0.0.1:18085/#/job-manager/log` | 2 | 2 | 0 | 0 | 0 | 0 / 0 | 0 | 0 | **PASS** | `40,597 B` |
| 11 | Submit New Job | `http://127.0.0.1:18085/#/submit` | 4 | 4 | 0 | 0 | 0 | 0 / 0 | 0 | 0 | **PASS** | `36,870 B` |
| **合计** | **11 个官方核心视图** | — | **101** | **100** | **0** | **0** | **0** | **0 / 0** | **0** | **0** | **11/11 PASS** | **`712,347 B`** |

> *说明：第 06 页（Job Detail — Exceptions）的第 8 个请求为 Monaco Editor 初始化时派生的 Web Worker 脚本 `GET http://127.0.0.1:18085/assets/vs/base/worker/workerMain.js`，该请求的 HTTP 响应在 Chrome 独立 Worker Target 内接管完成，故主 Page Target 的 CDP `Network` 通道记为 `[NO-RESPONSE]`，同时 `network_loading_failures == 0`、`unhandled_network_failures == 0`、`js_error_count == 0`，页面内嵌 Monaco 编辑器完整渲染行号与 `No Root Exception` 语法高亮文本。

### 4.4 01 ~ 11 逐页渲染核验与真实过程截图

以下按巡检顺序逐页列出实测路由、CDP 捕获的后端交互与 DOM 关键元素核验结果，并完整嵌入全部 11 张实机过程截图。

#### 页面 01：集群全局概览（Overview）

- **实测路由**：`http://127.0.0.1:18085/#/overview`
- **网络与控制台审计**：共 `20` 个 HTTP 请求（`20` 个 `200 OK`，含 `/`、`runtime.*.js`、`polyfills.*.js`、`main.*.js`、`styles.*.css`、`manifest.json`、`flink.svg`、`favicon.ico` 及 REST 接口 `GET /config`、`GET /overview`、`GET /jobs/overview`），`0` 个 `4xx/5xx`，`0` 个 JS 报错。
- **关键渲染元素核验**：顶部状态栏准确显示 `Version: 2.0.0`、`Commit: unknown`、`Message: 0`；核心资源卡片显示 `Available Task Slots: 6`、`Total Task Slots: 8`、`Task Managers: 2`，作业统计卡片显示 `Running Jobs: 1`、`Finished: 1`、`Canceled: 0`、`Failed: 0`；下方 `Running Job List` 渲染 `M15-Live-Streaming-Pipeline`（子任务徽标 `7 / 7`，绿色 `RUNNING`），`Completed Job List` 渲染 `M15-Completed-Analytics-DAG`（耗时 `290ms`，子任务徽标 `5 / 5`，蓝色 `FINISHED`）。

![01 集群全局概览 Overview](./m15-evidence/screenshots/01_overview.png)

*图 01：官方 Apache Flink 2.0.0 Web UI 集群概览页（`/#/overview`），准确展示 2 个 TaskManager、6/8 可用槽位及运行中/已完成双作业列表。*

#### 页面 02：运行中作业列表（Running Jobs）

- **实测路由**：`http://127.0.0.1:18085/#/job/running`
- **网络与控制台审计**：共 `3` 个 HTTP 请求（懒加载分包 `2368.aa20d3413b3e15b8.js` 与 2 次 `GET /jobs/overview`，全部 `200 OK`），`0` 个 `4xx/5xx`，`0` 个 JS 报错。
- **关键渲染元素核验**：左侧导航栏 `Jobs -> Running Jobs` 高亮激活，表格准确展示流式作业 `M15-Live-Streaming-Pipeline`、启动时间 `2026-12-28 18:20:21.617`、实时递增的运行耗时 `12s 671ms`、子任务状态徽标 `7 / 7` 与 `RUNNING` 标签。

![02 运行中作业列表 Running Jobs](./m15-evidence/screenshots/02_jobs_list.png)

*图 02：运行中作业列表页（`/#/job/running`），实时轮询 `/jobs/overview` 并正确渲染子任务状态计数与运行时长。*

#### 页面 03：作业详情与流式 DAG 拓扑图（Job Detail — Overview / DAG）

- **实测路由**：`http://127.0.0.1:18085/#/job/running/2ff4871c531749a0bd1850754f5161f8/overview`
- **网络与控制台审计**：共 `27` 个 HTTP 请求（`27` 个 `200 OK`，含 8 个 DAG 画布与算子详情懒加载 JS 分包、`GET /jobs/overview`、2 次 `GET /jobs/2ff4871c531749a0bd1850754f5161f8`、对全部 4 个算子顶点的 `GET .../subtasks/metrics?get=backPressuredTimeMsPerSecond,busyTimeMsPerSecond,numRecordsInPerSecond` 及 `GET .../watermarks`），`0` 个 `4xx/5xx`，`0` 个 JS 报错。
- **关键渲染元素核验**：顶部元数据表渲染 `Job ID: 2ff4871c531749a0bd1850754f5161f8`、`Job State: RUNNING [4]`、`Job Type: STREAMING`、右上角 `Cancel Job` 操作入口及 `Job Manager Log` 快捷链接；主画布完整绘制从左至右的 4 顶点有向无环图（`Source: Kafka Live Events [Parallelism: 2]` —`POINTWISE`→ `Stateless Filter & Enrich [Parallelism: 2]` —`ALL_TO_ALL`→ `Tumbling EventTime Window [Parallelism: 2]` —`ALL_TO_ALL`→ `Sink: Iceberg/Parquet Commit [Parallelism: 1]`），各节点实时展示 `Backpressured (max)`、`Busy (max)` 与 `Data Skew: 0%` 指标，底部算子列表同步渲染 `RUNNING` 状态与并行度徽标。

![03 作业详情与 DAG 拓扑图](./m15-evidence/screenshots/03_job_detail_overview_dag.png)

*图 03：作业详情与 DAG 拓扑页（`/#/job/running/<jid>/overview`），完整绘制 4 顶点流式算子图、`POINTWISE` / `ALL_TO_ALL` 边策略及背压/繁忙度聚合指标。*

#### 页面 04：作业 Checkpoint 统计与算子确认明细（Job Detail — Checkpoints）

- **实测路由**：`http://127.0.0.1:18085/#/job/running/2ff4871c531749a0bd1850754f5161f8/checkpoints`
- **网络与控制台审计**：共 `7` 个 HTTP 请求（`7` 个 `200 OK`，含懒加载分包 `7435.f1fe07a09c59cf92.js`、`GET /jobs/<jid>/checkpoints`、2 次 `GET /jobs/<jid>/checkpoints/config`、`GET /jobs/<jid>/checkpoints/details/15` 及 2 次 `GET /jobs/<jid>`），`0` 个 `4xx/5xx`，`0` 个 JS 报错。
- **关键渲染元素核验（复测刷新截图）**：修复 Bug 1 后，`Checkpoints -> Overview` 页签准确展示最新完成快照 `Latest Completed Checkpoint: ID 30`、真实完成时间戳 **`Completion Time: 2026-12-28 18:47:50.269`**、`End to End Duration: 0ms`，以及下方 `Operators` 明细表中全部 4 个算子顶点（`Source: Kafka Live Events`、`Stateless Filter & Enrich`、`Tumbling EventTime Window`、`Sink: Iceberg/Parquet Commit`）的 `100%` Subtask 确认进度且全部 4 行 **`Latest Acknowledgment` 均准确显示 `2026-12-28 18:47:50.269`**，页面彻底消除 `1969-12-31` 与 `n/a`。

![04 作业 Checkpoint 统计与算子确认明细](./m15-evidence/screenshots/04_job_detail_checkpoints.png)

*图 04：作业 Checkpoints 详情页（`/#/job/running/<jid>/checkpoints`），完整展示 15 次已完成快照计数、`chk-15` 持久化路径及 4 个算子 100% 确认明细。*

#### 页面 05：作业执行配置页（Job Detail — Configuration）

- **实测路由**：`http://127.0.0.1:18085/#/job/running/2ff4871c531749a0bd1850754f5161f8/configuration`
- **网络与控制台审计**：共 `6` 个 HTTP 请求（`6` 个 `200 OK`，含懒加载分包 `6497.2d68c2632b6c8e6b.js`、3 次 `GET /jobs/<jid>/config` 与 2 次 `GET /jobs/<jid>`），`0` 个 `4xx/5xx`，`0` 个 JS 报错。
- **关键渲染元素核验**：`Execution Configuration` 卡片准确渲染 `Max. number of execution retries: Cluster level default restart strategy`、`Job parallelism: 2`、`Object reuse mode: false`；`User Configuration` 卡片正常展示空态占位 `No Data`。

![05 作业执行配置页](./m15-evidence/screenshots/05_job_detail_config.png)

*图 05：作业 Configuration 页（`/#/job/running/<jid>/configuration`），与 `GET /jobs/:jobid/config` 的 `execution-config` 契约完全吻合。*

#### 页面 06：作业异常诊断与 Monaco 编辑器视图（Job Detail — Exceptions）

- **实测路由**：`http://127.0.0.1:18085/#/job/running/2ff4871c531749a0bd1850754f5161f8/exceptions`
- **网络与控制台审计**：共 `13` 个 HTTP 请求（`12` 个主页面 `200 OK` + `1` 个 Worker Target 加载的 `assets/vs/base/worker/workerMain.js`，含 `GET /jobs/<jid>/exceptions?maxExceptions=10` 及 `assets/vs/loader.js`、`editor.main.js`、`editor.main.css`、`editor.main.nls.js`、`apex.js`），`0` 个 `4xx/5xx`，`0` 个网络失败，`0` 个 JS 报错。
- **关键渲染元素核验**：`Root Exception` 与 `Exception History` 子页签正常挂载，内嵌 Monaco Editor 完整加载样式、行号与语法着色器，第 1 行清晰显示 `No Root Exception`。

![06 作业异常诊断页](./m15-evidence/screenshots/06_job_detail_exceptions.png)

*图 06：作业 Exceptions 页（`/#/job/running/<jid>/exceptions`），Monaco Editor 静态资源与 Web Worker 正常加载并渲染 `No Root Exception`。*

#### 页面 07：TaskManager 节点列表（Task Managers List）

- **实测路由**：`http://127.0.0.1:18085/#/task-manager`
- **网络与控制台审计**：共 `4` 个 HTTP 请求（`4` 个 `200 OK`，含 `common.f24b4f58cfbf3400.js`、`7444.3ab5e257c8b87f67.js` 及 2 次 `GET /taskmanagers`），`0` 个 `4xx/5xx`，`0` 个 JS 报错。
- **关键渲染元素核验**：表格完整列出已注册的两个独立进程工作节点 `tm-0`（`tcp://127.0.0.1:16224/taskexecutor`）与 `tm-1`（`tcp://127.0.0.1:16225/taskexecutor`），准确显示各自 `Last Heartbeat: 2026-12-28 18:21:02`、`All Slots: 4`、`Free Slots: 3`（与流式作业共享占用的 2 个槽位一致，合计剩余 `6` 个可用槽位）以及原生零 JVM 内存字段 `0 B`。

![07 TaskManager 节点列表页](./m15-evidence/screenshots/07_taskmanagers_list.png)

*图 07：Task Managers 列表页（`/#/task-manager`），准确展示 `tm-0` 与 `tm-1` 的 RPC 端点、心跳时间及槽位分配状态（各 `3 / 4` 空闲）。*

#### 页面 08：TaskManager 节点详情与内存模型视图（TaskManager Detail — Metrics）

- **实测路由**：`http://127.0.0.1:18085/#/task-manager/tm-0/metrics`
- **网络与控制台审计**：共 `11` 个 HTTP 请求（`11` 个 `200 OK`，含 2 个懒加载 JS 分包、`assets/images/memory-model.svg`、5 次 `GET /taskmanagers/tm-0` 及 3 次带 8 项内存指标列表的 `GET /taskmanagers/tm-0/metrics?get=Status.JVM.Memory.Heap.Used,...`），`0` 个 `4xx/5xx`，`0` 个 JS 报错。
- **关键渲染元素核验**：顶部状态卡片完整展示 `tm-0` 的 `Path: tcp://127.0.0.1:16224/taskexecutor`、`Free/All Slots: 3 / 4`、`Last Heartbeat: 2026-12-28 18:21:06`；导航栏渲染 `Metrics`、`Logs`、`Stdout`、`Log List`、`Thread Dump`、`Profiler` 6 个子页签；下方 `Memory` 面板清晰渲染官方矢量图 `Flink Memory Model` 及全部内存分区的 `Effective Configuration` 与实时进度条（`0 B / 0 B`、`0%`，无 `NaN` 或除零异常）。

![08 TaskManager 详情与内存模型页](./m15-evidence/screenshots/08_taskmanager_detail.png)

*图 08：TaskManager 详情页（`/#/task-manager/tm-0/metrics`），官方 `memory-model.svg` 矢量图与 8 项实时指标查询均无损渲染。*

#### 页面 09：JobManager 配置与运行环境页（JobManager Configuration）

- **实测路由**：`http://127.0.0.1:18085/#/job-manager/config`
- **网络与控制台审计**：共 `4` 个 HTTP 请求（`4` 个 `200 OK`，含 2 个懒加载分包、`GET /jobmanager/config` 与 `GET /jobmanager/environment`），`0` 个 `4xx/5xx`，`0` 个 JS 报错。
- **关键渲染元素核验（复测刷新截图）**：修复 Bug 2 后，`Configurations` 卡片精确展示外部 REST 监听配置 `rest.address: 127.0.0.1`、**`rest.port: 18085`**、`rest.profiling.enabled: false`（接口 `GET /jobmanager/config` 与 `GET /jobs/:id/jobmanager/config` 均返回 `{"key":"rest.port","value":"18085"}`）；`JVM` 运行环境卡片清晰展示原生运行时标识 `version: Rust-Flink 2.0.0`、`arch: x86_64`，`Classpath` 卡片为空列表。

![09 JobManager 配置与运行环境页](./m15-evidence/screenshots/09_jobmanager_config.png)

*图 09：JobManager Configuration 页（`/#/job-manager/config`），准确展示监控配置与 `Rust-Flink 2.0.0`（`x86_64`）原生环境标识。*

#### 页面 10：JobManager 日志列表页（JobManager Logs / Log List）

- **实测路由**：`http://127.0.0.1:18085/#/job-manager/log`
- **网络与控制台审计**：共 `2` 个 HTTP 请求（`2` 个 `200 OK`，即懒加载分包 `8859.5ef2971a0938f5d2.js` 与 `GET /jobmanager/logs`），`0` 个 `4xx/5xx`，`0` 个 JS 报错。
- **关键渲染元素核验**：Angular 路由自动激活 `Log List` 页签，表格准确渲染虚拟日志文件链接 `jobmanager.log`、最新修改时间 `2026-12-28 18:21:11.666` 及文件大小 `0.22` KB。

![10 JobManager 日志列表页](./m15-evidence/screenshots/10_jobmanager_logs.png)

*图 10：JobManager 日志列表页（`/#/job-manager/log`），通过 `GET /jobmanager/logs` 正确展示 `jobmanager.log` 元数据。*

#### 页面 11：作业包上传与新作业提交页（Submit New Job）

- **实测路由**：`http://127.0.0.1:18085/#/submit`
- **网络与控制台审计**：共 `4` 个 HTTP 请求（`4` 个 `200 OK`，含 2 个懒加载分包与 2 次 `GET /jars`），`0` 个 `4xx/5xx`，`0` 个 JS 报错。
- **关键渲染元素核验**：左侧导航栏 `Submit New Job` 激活（由 `GET /config` 中 `features.web-submit = true` 驱动开启），主面板完整渲染 `Uploaded Jars` 表格表头（`Name`、`Upload Time`、`Entry Class`）、右上角 `+ Add New` 上传按钮及初始空仓库占位符 `No Data`。

![11 作业包上传与新作业提交页](./m15-evidence/screenshots/11_submit_new_job.png)

*图 11：Submit New Job 页（`/#/submit`），`GET /jars` 契约正常联通，完整展示 `+ Add New` 上传入口与作业包列表容器。*

---

## 五、实测发现并已修复的问题清单与已知边界说明

本轮实机 11 页浏览器巡检共发现 **2 处真实数据展示错误**，并在回归门禁中顺手定位 **1 处客户端兼容问题**。上述问题均已在 M15 签收前由 `@RH网络与协议` 完成代码修复，并由 `@RH测试与压测` 重新在 `1 JM + 2 TM` 实机集群上完成全量 11 页 Headless Chrome CDP 复测与截图刷新，实现 **100% 闭环清零**。

### 5.1 实测发现并已修复的问题清单（复测全绿闭环）

1. **Bug 1（已修复并复测通过）：Checkpoints 完成时间戳显示 `1969-12-31` / `n/a`**
   - **首轮现象**：首轮巡检中 `Latest Completed Checkpoint` 的 `Completion Time` 格式化为 `1969-12-31 15:59:59.999`，算子明细表的 `Latest Acknowledgment` 为 `n/a`。
   - **根因**：`DistributedJobReport` 仅上报已完成 Checkpoint ID，未携带毫秒级触发/完成时间戳，导致 `CheckpointStatistics` 保留 `-1`，被前端 `Date(-1)` 在 `UTC-8` 时区格式化为 `1969-12-31`。
   - **修复与复测实证**：控制面与分布式监控后端贯通真实毫秒级 `trigger_timestamp` / `latest_ack_timestamp`。复测截图 `04_job_detail_checkpoints.png` 清晰显示 **`Latest Completed Checkpoint: ID 30`**、**`Completion Time: 2026-12-28 18:47:50.269`**，下方 `Operators` 表全部 4 行 `Latest Acknowledgment` 均准确显示 **`2026-12-28 18:47:50.269`**，页面无 `1969-12-31`、无 `n/a`；接口 `GET /jobs/:id/checkpoints` 与 `details/:cid` 均返回真实毫秒级时间戳。

2. **Bug 2（已修复并复测通过）：JobManager Configuration `rest.port` 显示内部随机端口 `35147`**
   - **首轮现象**：首轮巡检中 `JobManager Configuration` 页面 `rest.port` 显示进程内 `WebMonitorServer` 随机回环端口 `35147`，而非集群对外 REST 监听端口 `18085`。
   - **根因**：外层 `SubmissionListener` 绑定 `127.0.0.1:18085` 并将监控流量转发至内部 `127.0.0.1:0`（临时端口 `35147`），`managers::config` 直接读取了内部监听地址端口。
   - **修复与复测实证**：向 `WebMonitorServer` 透传外部公开 REST 监听地址与端口。复测截图 `09_jobmanager_config.png` 精确显示 **`rest.port = 18085`**，且 `GET /jobmanager/config` 与 `GET /jobs/:id/jobmanager/config` 均返回 `{"key":"rest.port","value":"18085"}`。

3. **回归顺手修复（已通过全仓门禁）：`flink-clients` 2 条集成测试双契约兼容**
   - **修复内容**：同步修复 `flink-clients` 中涉及 `/jobs/:id/logs` 路由匹配顺序与空 `exceptionHistory` 诊断回退的 2 条集成测试兼容性，确保 Rust CLI 客户端与官方 Apache Flink 2.0.0 Angular 前端双契约同时 100% 兼容。

4. **全量复测总计（2026-12-28 18:47–18:49 PST）**
   - 全部 **11/11 页 PASS**；复测轮次累计采集 **158 个 HTTP 请求**（**157 个 `2xx`** + 1 个 Monaco Editor Web Worker 脚本请求），**0 个 HTTP 404/500**、**0 个 `Network.loadingFailed`**、**0 个 JS Console Error / `Runtime.exceptionThrown`**，并已刷新 `04_job_detail_checkpoints.png`、`09_jobmanager_config.png` 及原始日志（详见 [track_2_webui_e2e.md](./m15-evidence/track_2_webui_e2e.md) 与 [m15_webui_chrome_audit.log](./m15-evidence/logs/m15_webui_chrome_audit.log)）。

### 5.2 原生非 JVM 运行时的 JAR 执行与诊断契约边界

Rust-Flink 是 100% 纯 Rust 编写的原生流批一体运行时，进程内**不包含 JVM**，亦**不直接加载或执行 Java 字节码 `.jar` 文件**。围绕官方 Angular 前端 `Submit New Job` 及运维诊断页面的契约边界（详见 `crates/flink-runtime-web/src/server/jars.rs` 与 `managers.rs`）明确如下：

1. **`/jars/*` 上传仓库与双轨载荷契约**：
   - `WebMonitorServer` 内置进程级隔离的内存上传仓库 `jars::Repository`，强制施加容量保护上限：最多保存 **`64` 个文件**（`MAX_FILES = 64`）、累计总大小不超过 **`32 MiB`**（`MAX_BYTES = 32 MiB`）、单次上传请求体不超过 **`8 MiB`**（`MAX_JOB_GRAPH = 8 MiB`），并为每次上传生成不透明的 URL 安全 `JobID` 作为仓库键，彻底隔离用户原始文件名与后端路径。
   - **可执行的 Rust-Flink `JobGraph` 包（`Package::Graph`）**：若上传载荷（无论是 `.json` 还是封装为 `.jar` 后缀）可通过 `graph::parse_submission` 的 JSON 解析、顶点命名、并行度上限（`1..=32768` 且不超过 `max_parallelism`）及 DAG 拓扑无环校验，则在 `GET /jars` 列表的 `entry` 字段中展示作业名，并完整支持通过 `GET | POST /jars/:jarid/plan` 预览算子执行计划、以及在挂载了提交网关的后端上通过 `POST /jars/:jarid/run`（支持覆盖 `parallelism`、`savepointPath`、`allowNonRestoredState`）直接提交运行。需注意：在 `flink-cluster` 会话模式下，`GraphBackend` 未实现原生 `JobGraph` 二次提交接口（向集群命令行提交作业请使用 `flink -m <host:port> run <job.json>` 走外层 `SubmissionListener` 的 `POST /jobs` 入口）。
   - **不透明二进制 JVM `.jar` 包（`Package::Jvm`）**：若上传文件以 `.jar` 结尾且非合法 Rust-Flink `JobGraph` JSON（如传统 Java 编译产出的 ZIP/JAR 字节码归档），`POST /jars/upload` 允许正常接收（`200 OK`），`GET /jars` 正常列出该文件（`entry: []`），`DELETE /jars/:jarid` 正常删除并回收配额，确保前端文件管理交互完全不报错；但当对该包发起 `GET | POST /jars/:jarid/plan` 或 `POST /jars/:jarid/run` 时，服务端严格拦截并返回 HTTP `400 Bad Request` 及明确错误说明：
     `{"errors": ["Rust-Flink does not execute JVM bytecode JARs directly; submit a Rust-Flink JobGraph or SQL job instead"]}`。
2. **JVM 专属运维视图的原生映射边界**：
   - **JVM 内存池与 GC 指标**：`TaskManager` 与 `JobManager` 的 `Status.JVM.Memory.*`、`Status.Flink.Memory.Managed.*`、`Status.Shuffle.Netty.*` 等指标恒定返回数值/字符串 `0`，`garbageCollectors` 返回空数组 `[]`，同时 `taskSlotsAvailable`、`taskSlotsTotal`、`numRegisteredTaskManagers`、`numRunningJobs` 均实时反映真实集群控制面状态。
   - **Thread Dump 与 Profiler**：`GET .../thread-dump` 返回原生节点的活跃作业数与槽位占用摘要文本而非 JVM 线程栈；`rest.profiling.enabled` 固定为 `"false"`，`GET .../profiler` 返回空列表 `{"profilingList": []}`，发起 `POST .../profiler` 采样请求返回 `400 Bad Request` 明确告知当前原生监控器已禁用 Profiler。

---

## 六、51-Crate 全仓最终回归总门禁（已 100% 全绿签收）

M15 **51-crate** 全仓最终回归总门禁已由架构侧在独立环境中完成全量复验，所有检查项均 **100% 通过**：

| 门禁检查项 | 标准复验命令 / 核验范围 | 最终实测结果 |
| :--- | :--- | :--- |
| **工作区代码规模** | 全仓 51 个 Rust Crates（`.rs` 源文件总数与总代码行数 LOC） | **51 crates / 946 个 `.rs` 文件 / 238,622 LOC**（较 M14 的 234,127 LOC 净增 **4,495 LOC**） |
| **代码格式门禁** | `cargo +1.85.1-x86_64-unknown-linux-gnu fmt --all -- --check` | **0 差异** |
| **静态检查门禁** | `cargo +1.85.1-x86_64-unknown-linux-gnu clippy --workspace --all-targets -- -D warnings` | **0 警告** |
| **全仓二进制构建** | `cargo +1.85.1-x86_64-unknown-linux-gnu build --workspace --bins` | **通过** |
| **全仓单元与集成测试** | `cargo +1.85.1-x86_64-unknown-linux-gnu test --workspace -- --test-threads=2` | **203 个测试套件、1,797/1,797 全部通过、0 failed、0 ignored**（较 M14 的 1,766 净增 **31 条测试**） |
| **文档零漂移校验** | `flink-docs --verify-repo --repo-root /workspace/rust-flink` | **`7 file(s) checked, 0 drift issue(s)`** |
| **官方 Web UI 实机 E2E 门禁** | 1 JM + 2 TM 多进程 + Headless Chrome CDP 11 页首轮与修复复测 | **PASS（100% 闭环）**：11/11 页通过，复测 158 请求（157 `2xx` + 1 Worker）`0` 个 `404/500`、`0` 个 JS 报错，冷启动 `309 ms`，JM 峰值 RSS `7.31 MiB` |
| **环境与磁盘清理** | 全部临时进程、构建缓存与数据目录回收 | **0 残留进程**，`/tmp/m15-data/` 与 `/tmp/flink-m15-*` 全部清空，根分区剩余 **`79G`（39% 使用率）** |
| **里程碑联合签收** | 架构侧、运行时 Web 产线、测试产线与官方文档工程联合签收 | **M15 正式全绿签收（2026-12-28）** |

---

## 七、原始证据索引

本报告引用的全部实机验收记录、Chrome DevTools Protocol 原始审计日志及 11 张 `1440×900` 全尺寸过程截图均归档于相对路径 `./m15-evidence/` 下，可逐项溯源核对：

### 7.1 验收文档与原始审计日志

| 证据类别 | 相对路径引用 | 文件规模 | 内容说明 |
| :--- | :--- | :---: | :--- |
| **Track 2 实机 E2E 验收分报告** | [./m15-evidence/track_2_webui_e2e.md](./m15-evidence/track_2_webui_e2e.md) | `13,667 B`（169 行） | 1 JM + 2 TM 实机拓扑、启动与提交命令、冷启动 `309 ms`、三阶段 `VmRSS/VmHWM` 实测表、11 页巡检统计及清理确认 |
| **Headless Chrome CDP 原始审计日志** | [./m15-evidence/logs/m15_webui_chrome_audit.log](./m15-evidence/logs/m15_webui_chrome_audit.log) | `87,005 B`（1868 行） | 11 页逐页完整 HTTP 请求状态码与 MIME 明细、DOM 文本快照、Console/Exception 零报错记录及末尾机器可读 JSON 汇总 |

### 7.2 11 张 Headless Chrome 实机过程截图清单

| 序号 | 相对路径引用 | 分辨率 | 文件大小 | 对应实测路由与视图说明 |
| :-: | :--- | :-: | :-: | :--- |
| 01 | [./m15-evidence/screenshots/01_overview.png](./m15-evidence/screenshots/01_overview.png) | `1440×900` | `64,873 B` | `/#/overview` — 集群全局概览（2 TM、6/8 可用槽位、运行中与已完成作业列表） |
| 02 | [./m15-evidence/screenshots/02_jobs_list.png](./m15-evidence/screenshots/02_jobs_list.png) | `1440×900` | `41,247 B` | `/#/job/running` — 运行中作业列表（`M15-Live-Streaming-Pipeline`，`7/7 RUNNING`） |
| 03 | [./m15-evidence/screenshots/03_job_detail_overview_dag.png](./m15-evidence/screenshots/03_job_detail_overview_dag.png) | `1440×900` | `95,678 B` | `/#/job/running/<jid>/overview` — 作业详情与 4 顶点流式 DAG 拓扑图（`POINTWISE` + `ALL_TO_ALL`） |
| 04 | [./m15-evidence/screenshots/04_job_detail_checkpoints.png](./m15-evidence/screenshots/04_job_detail_checkpoints.png) | `1440×900` | `122,200 B` | `/#/job/running/<jid>/checkpoints` — Checkpoint 统计概览（`Completed: 15`、`chk-15` 路径与 4 算子 100% 确认） |
| 05 | [./m15-evidence/screenshots/05_job_detail_config.png](./m15-evidence/screenshots/05_job_detail_config.png) | `1440×900` | `67,768 B` | `/#/job/running/<jid>/configuration` — 作业执行配置（并行度 `2`、默认重启策略、`object-reuse: false`） |
| 06 | [./m15-evidence/screenshots/06_job_detail_exceptions.png](./m15-evidence/screenshots/06_job_detail_exceptions.png) | `1440×900` | `58,846 B` | `/#/job/running/<jid>/exceptions` — 作业异常诊断与 Monaco Editor（`No Root Exception`） |
| 07 | [./m15-evidence/screenshots/07_taskmanagers_list.png](./m15-evidence/screenshots/07_taskmanagers_list.png) | `1440×900` | `47,274 B` | `/#/task-manager` — TaskManager 列表（`tm-0` / `tm-1` 独立 RPC 地址、心跳与槽位） |
| 08 | [./m15-evidence/screenshots/08_taskmanager_detail.png](./m15-evidence/screenshots/08_taskmanager_detail.png) | `1440×900` | `96,490 B` | `/#/task-manager/tm-0/metrics` — `tm-0` 节点详情与官方 `memory-model.svg` 内存模型视图 |
| 09 | [./m15-evidence/screenshots/09_jobmanager_config.png](./m15-evidence/screenshots/09_jobmanager_config.png) | `1440×900` | `47,158 B` | `/#/job-manager/config` — JobManager 配置（复测刷新：`rest.port = 18085`）与 `Rust-Flink 2.0.0`（`x86_64`）运行环境视图 |
| 10 | [./m15-evidence/screenshots/10_jobmanager_logs.png](./m15-evidence/screenshots/10_jobmanager_logs.png) | `1440×900` | `40,715 B` | `/#/job-manager/log` — JobManager 日志文件列表（`jobmanager.log`，`0.22 KB`） |
| 11 | [./m15-evidence/screenshots/11_submit_new_job.png](./m15-evidence/screenshots/11_submit_new_job.png) | `1440×900` | `36,870 B` | `/#/submit` — 新作业提交与已上传包管理页（`+ Add New` 入口与 `Uploaded Jars` 列表） |
