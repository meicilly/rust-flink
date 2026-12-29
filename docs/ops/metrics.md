# 指标系统与 Reporter

Rust-Flink 使用指标记录累计处理量、当前负载、吞吐量和延迟分布。应用程序将指标注册到 `MetricsRegistry` 后，可以让 Prometheus 通过 HTTP 主动拉取，也可以通过 `ReporterRegistry` 将同一份快照交给多个报告器（Reporter），写入日志、推送到 OpenTelemetry 或 StatsD，或发布到进程内的 MBean 树。

[`rh-common-telemetry`](../../crates/rh-common-telemetry/src/lib.rs) 提供基础指标接口和日志初始化函数。[`flink-metrics`](../../crates/flink-metrics/src/lib.rs) 的注册表、快照、Prometheus 文本和日志报告器已随三期 M6-Step1 签收。

> **M11 全量里程碑已正式签收**（37 个 crate、147 个测试套件、1,326/1,326 项测试通过，0 失败、0 忽略，181,666 LOC）。本次签收涵盖下文的 HTTP 导出器、OpenTelemetry、StatsD、JMX 和生产级直方图。

## 注册指标

### 指标类型

应用程序可以通过 `Arc` 保留已注册实例的引用，在处理记录时更新指标。采集快照时，注册表读取各实例的当前值。

| 类型 | 用途 | 接口和实现 |
| --- | --- | --- |
| 计数器 `Counter` | 记录已处理的行数等累计值。 | `inc(delta: i64)` 增加计数，`dec(delta: i64)` 减少计数，`count()` 返回 `i64`。`AtomicI64` 已实现该接口。 |
| 瞬时值 `Gauge<T = f64>` | 在采集时读取当前值，例如队列长度或负载。 | `value()` 返回 `T`。满足 `Fn() -> T + Send + Sync` 的函数和闭包可直接用作 `Gauge`。`Metric::Gauge` 使用默认类型 `f64`。 |
| 直方图 `Histogram` | 记录观测值并查询分位数，例如处理延迟。 | `update(value: i64)` 添加一个观测值，`count()` 返回 `u64`，`quantile(q: f64)` 返回 `Option<f64>`。 |
| 速率计 `Meter` | 同时报告事件总数和每秒事件数。 | 应用程序实现 `count() -> i64` 和 `rate() -> f64`，通过 `register_meter` 或 `register_meter_with_labels` 注册。 |

### 作用域、名称与标签

`MetricRegistry` 是注册和注销指标的公共接口。[`MetricsRegistry`](../../crates/flink-metrics/src/snapshot.rs) 实现该接口，并支持带标签的指标和快照。调用 `register` 和 `unregister` 时，需要将 `MetricRegistry` 引入当前作用域。

`register(scope, name, metric)` 使用空标签集。作用域 `scope` 的类型为 `&[&str]`，各段与指标名用点号连接。例如，作用域 `&["task", "source"]` 和指标名 `"rows"` 组成完整名称 `task.source.rows`。作用域为空时，直接使用指标名。

使用 `register_with_labels(scope, name, labels, metric)` 可以为同名指标区分作业或任务。`Labels` 是 `BTreeMap<String, String>` 的类型别名。完整名称和标签集共同标识一条时间序列。指标名为空，或重复注册同一名称和标签集时，注册表返回错误。

`unregister(scope, name)` 只移除空标签集对应的指标。移除带标签的指标时，使用 `unregister_with_labels(scope, name, &labels)` 传入原标签集。

### 生产级直方图（M11）

要监控延迟，先选定观测值的单位，例如微秒。下例将单位写入指标名，并通过 `register_histogram` 注册直方图。这样报告器可以从同一次采集中取得计数、分位数和统计量。带标签时使用 `register_histogram_with_labels(scope, name, labels, histogram)`。

```rust
use flink_metrics::{HdrHistogram, Histogram, HistogramWithStatistics, MetricsRegistry};
use std::sync::Arc;

fn main() -> rh_common_error::Result<()> {
    let metrics = MetricsRegistry::new();
    let latency = Arc::new(HdrHistogram::default());
    metrics.register_histogram(&["task"], "latency_us", Arc::clone(&latency))?;
    for value in [7, 3, 5] {
        latency.update(value);
    }
    let snapshot = latency.snapshot();
    assert_eq!(snapshot.get_quantile(0.99), Some(7.0));
    assert_eq!(snapshot.statistics.sum, 15);
    Ok(())
}
```

[`HistogramWithStatistics`](../../crates/flink-metrics/src/histogram.rs) 扩展了 `Histogram`。`snapshot()` 返回独立的 `HistogramSnapshot`，其中 `count` 是观测数，`statistics` 包含总和 `sum`、最小值 `min`、最大值 `max`、均值 `mean` 和样本标准差 `stddev`。`values()` 返回按值排序的（代表值，权重）对。对同一份快照调用 `get_quantile`，传入 `0.5`、`0.95`、`0.99` 和 `0.999` 即可读取 P50、P95、P99 和 P999（第 99.9 百分位）。没有观测值、参数超出 `[0, 1]` 或为 `NaN` 时返回 `None`。

| 监控需求 | 实现与取值限制 |
| --- | --- |
| 正延迟，希望控制相对误差 | [`HdrHistogram`](../../crates/flink-metrics/src/hdr_histogram.rs) 默认范围为 `1..=3_600_000_000_000`，保留 3 位有效数字，范围内正值的相对误差上限为 0.1%。`with_bounds(min, max, significant_digits)` 要求 `0 <= min < max`，有效数字为 1 至 5 位。越界值先截到最近的边界，再参与所有统计。要记录零值，需将下界设为 0。 |
| 观测值可能为负数，关注分布尾部 | [`TDigestHistogram`](../../crates/flink-metrics/src/tdigest_histogram.rs) 接受有符号的 `i64`，通过加权质心插值估算分位数。`new(delta)` 的压缩参数须为 `10..=1_000_000` 内的有限数，默认 200。值越大，保留的质心通常越多。 |
| 只对最近若干条记录计算分位数 | `FlinkHistogram::default()` 保留最近 1,024 条。可用 `FlinkHistogram::new(window_size)` 调整，传入 0 时保留 1 条。计数和统计量仍覆盖全部观测值。 |

要让计数、统计量和分位数都只反映最近一段时间，使用 `SlidingWindowHdrHistogram::new(window, buckets)` 或 `SlidingWindowTDigestHistogram::new(window, buckets)`。两者都使用[单调时钟和时间桶](../../crates/flink-metrics/src/sliding_window.rs)。`window` 为 `Duration`，桶数为 1 至 `u32::MAX`，每桶至少 1 纳秒。

例如，将 60 秒分成 6 个桶时，读写都会清理过期桶。第 0 至 10 秒（不含第 10 秒）的样本在第 60 秒一起过期，所以第 9 秒写入的样本只保留约 51 秒。单条样本可能提前最多一个桶宽过期。空闲后再次读取也会清理过期数据，之前取得的快照保持不变。

HDR 和 t-digest 及其滑动窗口版本都支持 `reset()` 和 `merge(&other)`。合并时 HDR 的范围和精度须相同，t-digest 的压缩参数须相同。滑动窗口还要求窗口时长、桶数一致，时钟使用相同起点。合并会保留样本所属的时间桶。

## 上报指标

下面的程序注册一个带作业标签的行数计数器，并用闭包提供当前负载。两个报告器共享一次采集的结果。程序保留 `PrometheusReporter` 的克隆，用于读取本次上报生成的文本。

```rust
use flink_metrics::{
    Counter, Labels, Metric, MetricRegistry, MetricsRegistry, PrometheusReporter, ReporterConfig,
    ReporterRegistry, TracingReporter,
};
use std::sync::{atomic::AtomicI64, Arc};

fn main() -> rh_common_error::Result<()> {
    let metrics = MetricsRegistry::new();
    let rows = Arc::new(AtomicI64::new(0));
    let labels = Labels::from([("job-id".into(), "orders".into())]);
    metrics.register_with_labels(&["task"], "rows", labels, Metric::Counter(rows.clone()))?;
    metrics.register(&["task"], "load", Metric::Gauge(Arc::new(|| 0.5)))?;

    let mut reporters = ReporterRegistry::new();
    let config = ReporterConfig::default();
    let prometheus = PrometheusReporter::new();
    reporters.register(Box::new(prometheus.clone()), &config)?;
    reporters.register(Box::new(TracingReporter::new()), &config)?;

    rows.inc(12);
    for result in reporters.report_all(&metrics).into_values() {
        result?;
    }
    print!("{}", prometheus.last_rendered());

    for result in reporters.close_all().into_values() {
        result?;
    }
    Ok(())
}
```

在独立程序中查看结构化日志时，还需安装 `tracing` 订阅器。可以在 `main` 开头调用 `rh_common_telemetry::init_logging("info")?`。如果应用程序已经初始化日志，沿用已有订阅器即可。

### 指标快照

`metrics.snapshot()` 返回 `MetricsSnapshot`。通过 `samples()` 可以按完整名称和标签集顺序读取 `MetricSample`。每个样本包含 `name`、`labels` 和 `value`。其中 `MetricValue` 保存采集时的读数，此后的指标更新不会改变已生成的快照。

对直方图，注册表读取观测总数，并查询 `0.5`、`0.75`、`0.95`、`0.98`、`0.99` 和 `0.999` 六个分位数。快照省略返回 `None` 的分位数，仍保留总数。通过 `Metric::Histogram` 注册时，注册表分别读取计数和分位数。通过 `register_histogram` 注册时，注册表只调用一次直方图的 `snapshot()`，避免读取期间发生窗口切换。

`samples()` 将 `Meter` 表示为速率对应的 `Gauge`。要同时读取计数和速率，或读取直方图的附加统计量，请使用 `readings()`。它返回的 `MetricReading` 还分别保留了作用域 `scope`、原始指标名 `name` 和完整名称 `scoped_name`。

### 报告器接口与生命周期

自定义报告器需实现 [`MetricReporter`](../../crates/flink-metrics/src/reporter.rs) 并满足 `Send + Sync`。下表中的 `Result` 来自 `rh_common_error`。

| 方法 | 调用时机 |
| --- | --- |
| `fn name(&self) -> &str` | 注册时取得报告器名称，名称不能为空或重复。 |
| `fn open(&mut self, config: &ReporterConfig) -> Result<()>` | 注册时调用一次。打开成功后才加入注册表。默认实现返回成功。 |
| `fn report(&self, snapshot: &MetricsSnapshot) -> Result<()>` | 处理本轮采集的指标快照。 |
| `fn close(&mut self) -> Result<()>` | 移除报告器时释放资源。默认实现返回成功。 |

`ReporterRegistry::register` 接收 `Box<dyn MetricReporter>` 和 `&ReporterConfig`。调用 `report_all(&metrics)` 时，只要存在已注册的报告器，就采集一次快照，并按报告器名称顺序依次调用 `report`。即使其中一个报告器返回错误，后续报告器仍会收到该快照。没有报告器时不会读取指标。

`unregister(name)` 移除并关闭指定报告器，名称不存在时返回 `Ok(false)`。`close_all()` 移除并关闭所有报告器。`report_all` 和 `close_all` 均返回 `ReporterResults`，即以报告器名称为键的 `BTreeMap<String, Result<()>>`。需要检查关闭错误时，应显式调用 `close_all()`。注册表释放时也会关闭剩余报告器。

## Prometheus 报告器

[`PrometheusReporter`](../../crates/flink-metrics/src/prometheus.rs) 的注册名为 `prometheus`，使用 Prometheus 0.0.4 文本格式。上例中的 `last_rendered()` 返回以下内容。

```text
# HELP task_load task.load
# TYPE task_load gauge
task_load 0.5
# HELP task_rows task.rows
# TYPE task_rows counter
task_rows{job_id="orders"} 12
```

`# HELP` 保留原始完整名称。输出的指标名和标签名中，不允许的字符会替换为下划线。因此 `task.rows` 变为 `task_rows`，标签 `job-id` 变为 `job_id`。名称以数字开头时会补上前导下划线。规范化后遇到重名时，报告器使用 `_2`、`_3` 等后缀区分。标签值中的反斜杠、双引号和换行符会转义。

`Counter` 允许调用 `dec` 减少计数，报告器仍将其标记为 `counter`。对于队列长度这类会增减的读数，可以使用 `Gauge`，使输出类型为 `gauge`。

### 选择读取方式

| 方法 | 行为 |
| --- | --- |
| `render(&self, snapshot: &MetricsSnapshot) -> String` | 将给定快照直接渲染为文本，保留原有缓存。 |
| `report(&self, snapshot: &MetricsSnapshot) -> Result<()>` | 渲染并替换最近一次上报的文本。此方法由 `MetricReporter` 提供。 |
| `last_rendered(&self) -> String` | 读取最近一次完成上报的文本。克隆的报告器共享该缓存。第一次上报前返回空字符串。 |

如果应用程序按请求采集，可以直接返回 `prometheus.render(&metrics.snapshot())`。如果应用程序定期调用 `report_all`，可以在请求到达时读取 `last_rendered()`。后一种方式下，更新计数器后须等到下一次上报，新的值才会出现在文本中。

### 直方图的输出格式

`Counter` 和 `Gauge` 分别输出为 `counter` 和 `gauge`。`Histogram` 提供分位数和观测总数，因此输出为 `summary`。例如，[直方图测试](../../crates/flink-metrics/src/tests.rs)依次记录 4、10、2 和 8，得到以下文本。

```text
# HELP delay delay
# TYPE delay summary
delay{app="a",quantile="0.5",zone="west"} 4
delay{app="a",quantile="0.75",zone="west"} 8
delay{app="a",quantile="0.95",zone="west"} 10
delay{app="a",quantile="0.98",zone="west"} 10
delay{app="a",quantile="0.99",zone="west"} 10
delay{app="a",quantile="0.999",zone="west"} 10
delay_count{app="a",zone="west"} 4
```

报告器为分位数保留 `quantile` 标签，为观测总数保留 `_count` 序列。上例通过 `Metric::Histogram` 注册。通过 `register_histogram` 或其带标签版本注册时，还会输出 `_sum`。空直方图省略分位数。两种注册方式都不输出 `_bucket`。速率计拆分为 `_rate`（gauge）和 `_count`（counter）。

### Prometheus HTTP 导出器（M11）

[`PrometheusHttpExporter`](../../crates/flink-metrics/src/prometheus_exporter.rs) 提供两种抓取方式。若每次抓取都需要读取最新指标，选择 `bind`。若多个系统需要看到同一次采集的结果，选择 `bind_cached`。

| 异步调用 | `GET /metrics` 返回的内容 |
| --- | --- |
| `PrometheusHttpExporter::bind(config, registry).await?` | 每次请求都从传入的 `Arc<MetricsRegistry>` 采集并渲染新快照。新增和注销的指标在下一次抓取时生效。 |
| `PrometheusHttpExporter::bind_cached(config).await?` | 返回 `(exporter, reporter)`。将返回的 `PrometheusReporter` 注册到 `ReporterRegistry`，由应用程序调用 `report_all` 刷新缓存。抓取时只返回最近一次完整上报的文本，首次上报前正文为空。 |

`PrometheusExporterConfig` 的 `host` 和 `port` 默认为 `127.0.0.1` 和 `9249`。下例使用系统分配的端口，并在调用方提供的停止信号到达时关闭服务。在 Tokio 运行时中调用此函数。

```rust
use flink_metrics::{
    Labels, Metric, MetricsRegistry, PrometheusExporterConfig, PrometheusHttpExporter,
};
use std::{
    future::Future,
    sync::{atomic::AtomicI64, Arc},
};

async fn serve_metrics(stop: impl Future<Output = ()>) -> rh_common_error::Result<()> {
    let metrics = Arc::new(MetricsRegistry::new());
    metrics.register_with_labels(
        &["task"],
        "rows",
        Labels::from([("job".into(), "m11".into())]),
        Metric::Counter(Arc::new(AtomicI64::new(42))),
    )?;
    let config = PrometheusExporterConfig { port: 0, ..Default::default() };
    let exporter = PrometheusHttpExporter::bind(config, metrics).await?;
    println!("http://{}/metrics", exporter.local_addr());
    stop.await;
    exporter.shutdown().await
}
```

抓取打印出的地址，可以看到 `task_rows{job="m11"} 42`。`port: 0` 让操作系统选择空闲端口，`local_addr()` 返回实际监听地址。`shutdown().await` 停止接受新连接，释放监听套接字，并给正在处理的请求最多 1 秒完成响应。直接丢弃句柄也会通知服务停止，但不会等待退出。

`metric_prefix` 默认留空，在规范化指标名之前直接拼接。`include_labels` 默认为 `None`，即保留所有标签。指定集合时先按原始键筛选，再去掉 `<job_name>` 这类键的外层尖括号。`filter_label_value_characters` 默认关闭，开启后将标签值中除 ASCII 字母、数字、冒号和下划线以外的字符替换为下划线。筛选或替换后，同一指标下标签集相同的序列只保留最后一条。

| 请求 | 响应 |
| --- | --- |
| `GET /metrics` | `200`，类型为 `text/plain; version=0.0.4; charset=utf-8`。查询参数不改变输出。 |
| `GET /`、`GET /healthz` | `200`，正文为 `OK` 加换行符。 |
| 其他路径的 GET 请求 | `404 Not Found`。 |
| 其他方法，如 `POST /metrics` | `405 Method Not Allowed`，带 `Allow: GET`。 |

导出器和 JMX HTTP 桥共用[只读 HTTP 服务](../../crates/flink-metrics/src/http.rs)，接受 HTTP/1.0 和 HTTP/1.1 请求。请求行格式无效时返回 `400 Bad Request`。

## 日志报告器

[`TracingReporter`](../../crates/flink-metrics/src/tracing_reporter.rs) 的注册名为 `tracing`。它为快照中的每条时间序列发送一条 `INFO` 事件，公共字段为 `target`、`metric`、`labels` 和 `kind`。计数器和瞬时值使用 `value` 字段，直方图使用 `count` 和 `quantiles` 字段。

`ReporterConfig` 的两个字段均为 `String`，由 `TracingReporter::open` 读取。

| 字段 | 默认值 | 用途 |
| --- | --- | --- |
| `prefix` | 空字符串 | 直接拼接到指标完整名称之前。前缀为 `"job."` 时，`task.rows` 记录为 `job.task.rows`。 |
| `target` | `"flink_metrics"` | 写入事件的 `target` 字段。`tracing` 调用点的静态目标始终为 `flink_metrics`。 |

使用 `init_logging` 时，环境变量 `RUST_LOG` 优先于传入的默认过滤表达式。按日志目标设置过滤条件时，应使用静态目标 `flink_metrics`。日志报告器通过 `samples()` 读取指标，因此速率计只记录速率。

`PrometheusReporter::new()` 忽略公共前缀。使用 `PrometheusReporter::with_config` 创建的报告器（包括 `bind_cached` 返回的报告器）、OpenTelemetry、StatsD 和 JMX 在注册时，如果自身前缀为空，会沿用 `ReporterConfig.prefix`。

## OpenTelemetry OTLP HTTP 报告器（M11）

[`OpenTelemetryReporter`](../../crates/flink-metrics/src/otel_reporter.rs) 的注册名为 `otel`。它通过 HTTP 向收集器发送 `POST /v1/metrics`，请求的 `Content-Type` 为 `application/json`。使用 `OpenTelemetryReporter::new(config)` 创建报告器。异步程序可调用 `flush(&snapshot).await`，同步的 `report(&snapshot)` 会阻塞到请求完成。只需预览 JSON 时，使用 `payload(&snapshot).await`，该方法不会发送请求或推进计数基线。

### 配置收集器

| `OpenTelemetryReporterConfig` 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `endpoint` | `http://127.0.0.1:4318/v1/metrics` | 只支持明文 HTTP。省略路径时补上 `/v1/metrics`，显式给出的路径和查询参数会保留。 |
| `service_name` | `flink` | 非空，写入资源属性 `service.name`，覆盖同名属性。 |
| `resource_attributes` | 空标签集 | 附加的资源属性，例如 `service.version`，值按字符串编码。 |
| `headers` | 空标签集 | 附加请求头，例如 `X-Tenant`。非法头或覆盖 `Host`、`Content-Type`、`Content-Length`、`Transfer-Encoding`、`Connection`、`Expect` 等保留头会导致创建失败。 |
| `timeout` | 10 秒 | 必须大于零。覆盖等待上一次导出完成及本次 HTTP 请求的时间。 |
| `metric_prefix` | 空字符串 | 直接拼接到以点分隔的完整指标名之前。 |

### 读取 JSON 负载和处理失败

`resourceMetrics[0].resource.attributes` 保存资源属性。`resourceMetrics[0].scopeMetrics[0]` 包含 `scope.name` 和 `metrics` 数组。报告器按指标名称和类型归组，同一组中的不同标签集对应 `dataPoints` 数组中的不同数据点。

每个数据点的 `attributes` 存放标签，去掉键名外层的尖括号。例如，`job=m11` 编码为 `{"key":"job","value":{"stringValue":"m11"}}`。有作用域时还会补充 `flink.scope`，并保留调用方已提供的同名标签。采集时间 `timeUnixNano` 和起始时间 `startTimeUnixNano` 以纳秒数字符串表示，后者用于增量和直方图摘要。

| 指标 | JSON 表示 |
| --- | --- |
| `Counter` | 单调增量 `sum`，`aggregationTemporality` 为 `1`，`isMonotonic` 为 `true`。数据点的 `asInt` 为十进制字符串。 |
| `Gauge` | `gauge.dataPoints` 中的 `asDouble`。 |
| `Meter` | `.rate` 为 `gauge`，`.count` 为增量 `sum`。 |
| `Histogram` | `summary.dataPoints` 包含 `count` 和 `quantileValues`。有统计量时附加 `sum`，非空时还用分位点 0 和 1 表示最小值和最大值。 |

报告器以零为新序列的初始基线。计数回退时跳过该数据点，避免发送负增量。只有收到 HTTP 2xx 响应后才会提交本轮基线。例如，上次成功时计数为 7，计数到 9 时收到 503，下次计数为 12 时将发送增量 5。

配置无效时，构造函数返回 `ErrorCode::Config`。请求超时、状态行无效或最终状态为 4xx、5xx 时返回 `ErrorCode::Network`，连接和读写失败会传回 I/O 错误。报告器不会自动重试。

## StatsD UDP 报告器（M11）

[`StatsDReporter`](../../crates/flink-metrics/src/statsd_reporter.rs) 的注册名为 `statsd`。使用 `StatsDReporter::new(config)` 创建报告器。`StatsDReporterConfig` 的 `host` 和 `port` 默认为 `127.0.0.1` 和 `8125`。`prefix` 默认为空，非空时去掉末尾的点，再用一个点连接完整指标名。`sanitize` 默认开启，名称和标签中只保留 ASCII 字母、数字、点、下划线和连字符，其余字符替换为下划线。关闭后仍会替换协议分隔符、空白和控制字符。

### 指标类型与标签

- 计数器按当前读数发送 `c`，例如 `task.rows:42|c`。报告器不计算相邻两轮的差值。
- 瞬时值发送 `g`。负值前先发同名的 `0|g`，避免接收端把负数当作对上次读数的相对调整。速率计的 `.rate` 使用 `g`，`.count` 使用 `c`。
- 直方图的 `.count` 和分位数（如 `.p99`、`.p999`）都使用 `g`。有统计量且计数大于零时，还发送 `.min`、`.max`、`.mean` 和 `.stddev`。
- StatsD 的 `ms` 表示单次毫秒耗时。即使直方图名以 `_ms` 结尾，报告器也只会发送汇总后的 Gauge，例如 `task.hdr_ms.p99:7|g`。端到端测试从 Gauge 中取出实测 P99，另外用 UDP 套接字发送 `task.p99:<P99>|ms` 来检查计时器格式。报告器不会自动生成这种报文。

`tag_format` 使用 `StatsDTagFormat`。以下示例对同一个带有 `job=m11` 标签的计数器使用三种格式，前缀均为 `app`。

```text
app.task.rows:42|c|#job:m11
app.task.rows,job=m11:42|c
app.task.rows:42|c
```

三行依次对应 `DogStatsD`（默认，在类型后追加标签）、`InfluxDb`（在指标名后添加标签）和 `None`（省略标签）。多组标签以逗号分隔。

### 控制数据报大小

`format_lines(&snapshot)` 生成指标行，`packets(&snapshot)` 按 `max_packet_size` 分包。该值默认 1,432 字节，允许范围为 `1..=65507`。一个包内以换行符连接完整指标行，大小按 UTF-8 字节计算，包含换行符。单行超限时整轮在发送前返回配置错误。同步的 `report` 和异步的 `flush` 都按此规则发送 UDP 数据报。

## JMX 报告器（M11）

[`JmxReporter`](../../crates/flink-metrics/src/jmx_reporter.rs) 的注册名为 `jmx`。`reporter.server()` 返回共享当前 MBean 树的 `JmxMBeanServer`。每次成功上报都会原子替换整棵树，已注销的指标随之消失。如果规范化后对象名冲突，本次上报失败，旧树保持不变。`close()` 清空树。

### 对象名和属性

[`ObjectName`](../../crates/flink-metrics/src/object_name.rs) 的默认形式为 `org.apache.flink.<scope>:key=value,...`。`JmxReporterConfig.domain_prefix` 默认为 `org.apache.flink`，作用域为空时直接使用该域。指标名放在保留属性 `name` 中，可通过 `metric_prefix` 添加前缀。其余属性来自标签，按键排序。与已有属性重名的标签键会加上 `label_` 前缀，直到不再重名。含逗号、等号等特殊字符的值会被引用并按需转义。

用 `get` 按对象名查找，用 `list` 列出全部 MBean，用 `query` 按模式查询。属性顺序不影响匹配。域和属性值中的 `*` 匹配任意长度的字符，`?` 匹配一个字符。末尾的 `,*` 允许出现额外属性，例如 `org.apache.flink.task:name=rows,*` 也会匹配带作业标签的计数器。

计数器提供 `Count`，瞬时值提供 `Value`，速率计提供 `Count` 和 `Rate`。直方图提供 `Count` 和可用的分位数属性，如 `Median`、`50thPercentile`、`99thPercentile` 和 `999thPercentile`。非空且有统计量时还提供 `Min`、`Max`、`Mean` 和 `StdDev`。

### JSON 快照与 HTTP 桥

调用 `server.snapshot_json()` 可以读取整棵树。例如，只有一个带标签的计数器时，快照如下。

```json
{
  "beans": [
    {
      "object_name": "org.apache.flink.task:job=m11,name=rows",
      "mbean_type": "Counter",
      "attributes": { "Count": 42 }
    }
  ]
}
```

通过 `JmxHttpBridge::bind("127.0.0.1:0", reporter.server()).await?` 启动只读 HTTP 桥。用 `local_addr()` 读取地址，用 `shutdown().await` 关闭服务。

- `GET /jmx` 返回当前 JSON 快照，不触发重新采集。
- `GET /jmx?qry=org.apache.flink.task%3Aname%3Drows%2C%2A` 按上述模式筛选。没有匹配项时返回 `{"beans":[]}`，编码或模式无效时返回 400。
- 其他 GET 路径返回 404，其他请求方法返回 405。

## 与 Apache Flink 2.0.0 的兼容边界

- 应用程序显式注册指标和报告器，决定何时调用 `report_all`。当前不通过 Apache Flink 的报告器插件配置自动加载或调度报告器。`Meter` 的速率计算由实现方提供。
- Prometheus HTTP 端点由 `PrometheusHttpExporter` 启动。`PrometheusReporter` 负责文本渲染和缓存。直方图按 `summary` 输出。
- OTLP 使用明文 HTTP 和 Protobuf 的 JSON 映射，未实现二进制 Protobuf、gRPC 或 HTTPS。StatsD 的 `InfluxDb` 仅指定标签格式，未提供独立的 InfluxDB 报告器。
- JMX 提供 Rust 进程内的 MBean 树和只读 HTTP 查询，不嵌入 JVM，也不提供 Java JMX/RMI 连接器。

## 验证

以下测试覆盖公开接口和本机回环网络。精度测试的断言只针对各自的样本分布。

| 测试文件 | 测试函数与验证内容 |
| --- | --- |
| [基础指标测试](../../crates/flink-metrics/src/tests.rs) | `histograms_use_flink_summary_quantiles_and_count` 核对文本，`tracing_emits_configured_structured_fields` 核对日志，`fan_out_samples_once_and_attempts_all_reporters_on_error` 检查失败后继续上报。 |
| [报告器测试](../../crates/flink-metrics/src/reporter_tests.rs) | `otlp_groups_points_by_name_and_maps_flink_types_to_protobuf_json` 检查 JSON 映射，`statsd_formats_meters_histogram_statistics_and_sanitized_tags` 检查指标行，`jmx_typed_attributes_and_atomic_refresh_replace_the_entire_tree` 检查 MBean 树替换。 |
| [HTTP 与 UDP 测试](../../crates/flink-metrics/tests/network.rs) | `prometheus_concurrent_live_scrapes_routes_and_shutdown` 检查实时抓取与关闭，`registry_fans_out_one_sample_to_all_transports` 检查缓存抓取和多报告器共享快照。 |
| [网络异常与分包测试](../../crates/flink-metrics/tests/network.rs) | `otlp_posts_json_and_only_commits_deltas_after_2xx`、`otlp_times_out_if_the_collector_never_responds` 检查增量与超时，`statsd_udp_packets_contain_every_line_and_respect_the_byte_limit` 检查分包，`jmx_bridge_serves_current_tree_and_decodes_property_filters` 检查查询。 |
| [直方图测试](../../crates/flink-metrics/tests/histograms.rs) | `million_log_normal_latencies` 将 100 万条对数正态延迟样本排序，要求默认 HDR 和 t-digest 的 P50、P95、P99、P999 相对误差均小于 1%。`sliding_windows_expire_spikes_on_reads_and_after_idle_gaps` 检查读取和空闲后的过期行为。 |
| [M11 端到端测试](../../crates/flink-it/tests/m11_metrics_python_and_yarn_native_e2e.rs) | `metrics_multi_reporters_and_one_million_sample_histogram_accuracy_e2e` 用另一组 100 万条样本检查包括 P99 在内的四个分位数相对误差均小于 1%，并核对 Prometheus、OTLP、StatsD 和 JMX 的实际输出。 |

## 相关文档

- [配置参考](../deployment/config.md)
- [DataStream API V2 概览](../dev/datastream-v2/overview.md)
- [Table API 与 SQL 概览](../dev/table/overview.md)
- [Python Worker 进程池指标](../dev/python/overview.md#查看进程池指标)
