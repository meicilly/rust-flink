#!/usr/bin/env bash
set -euo pipefail
tools=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
[[ -r "$tools/env.sh" ]] || { echo "Missing tools/env.sh" >&2; exit 1; }
source "$tools/env.sh"
cd "$tools/.."
export LC_ALL=C CARGO_HOME=/tmp/flink-it-target/cargo-home
work=$(mktemp -d "$tools/.m3-bench.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
export TMPDIR="$work" FLINK_LOG_DIR="$work"
export JVM_ARGS="${JVM_ARGS:-} -Djava.io.tmpdir=$work -Duser.language=en -Duser.country=US"
flink="$FLINK_HOME/bin/flink"
jar="$FLINK_HOME/examples/streaming/WordCount.jar"
[[ -x "$JAVA_HOME/bin/java" && -x "$flink" && -r "$jar" ]] || { echo "Missing JDK or Flink distribution" >&2; exit 1; }
jdk=$("$JAVA_HOME/bin/java" -version 2>&1)
[[ $jdk == *'version "17.'* ]] || { echo "Expected JDK 17" >&2; exit 1; }
version=$("$flink" --version)
[[ $version == "Version: 2.0.0,"* ]] || { echo "Expected Flink 2.0.0, got $version" >&2; exit 1; }

cargo build --locked --release -p flink-it --example m3_bench --target-dir /tmp/flink-it-target
bench=/tmp/flink-it-target/release/examples/m3_bench
"$bench" --generate-lines 50000 > "$work/input.txt"
for backend in hashmap rocksdb; do
    "$bench" --workload wordcount --backend "$backend" --input "$work/input.txt" > "$work/wc-$backend.json"
    "$bench" --workload keyedstate --backend "$backend" --records 4096 --keys 128 > "$work/ks-$backend.json"
done

python3 - "$work" "$flink" "$jar" "$(rustc --version)" "${jdk%%$'\n'*}" <<'PY'
import datetime
import json
import platform
import re
import subprocess
import sys
import time
from pathlib import Path

work = Path(sys.argv[1])
command = [sys.argv[2], "run", "-t", "local", "-p", "1", "-Drest.bind-port=0",
           "-Drest.port=0", f"-Dio.tmp.dirs={work}", sys.argv[3], "--execution-mode",
           "BATCH", "--input", str(work/"input.txt"), "--output", str(work/"output")]
# bin/flink execs the JVM in place. Follow its PID through launcher and JVM startup.
peak = 0
with (work/"flink.log").open("w") as log:
    start = time.monotonic()
    proc = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
    status = Path(f"/proc/{proc.pid}/status")
    while proc.poll() is None:
        try:
            sample = status.read_text()
        except (FileNotFoundError, ProcessLookupError):
            break
        hwm = re.search(r"^VmHWM:\s+(\d+) kB", sample, re.M)
        if hwm and sample.startswith("Name:\tjava\n"):
            peak = max(peak, int(hwm[1]))
        time.sleep(0.01)
    code = proc.wait()
    elapsed = time.monotonic() - start
if code:
    sys.exit((work/"flink.log").read_text())
if not peak:
    sys.exit("Could not measure Java VmHWM")

counts = {}
for path in (work/"output").rglob("part-*"):
    for line in path.read_text().splitlines():
        row = re.fullmatch(r"\(([a-z0-9_]+),([1-9][0-9]*)\)", line)
        if not row or row[1] in counts:
            sys.exit(f"Invalid or duplicate Flink BATCH row: {line}")
        counts[row[1]] = int(row[2])
total = sum(counts.values())
if total != 400000:
    sys.exit(f"Expected 400000 tokens, got {total}")

def read_rows(prefix):
    return [json.loads((work/f"{prefix}-{b}.json").read_text()) for b in ("hashmap", "rocksdb")]

wc, ks = read_rows("wc"), read_rows("ks")
for row in wc:
    if (row["counts"] != counts or row["distinct_words"] != len(counts)
            or row["records"] != total or row["checksum"] != total):
        sys.exit(f"WordCount mismatch for {row['backend']}")
for row in ks:
    if row["records"] != 4096 or row["keys"] != 128 or row["checksum"] != 8192:
        sys.exit(f"KeyedState mismatch for {row['backend']}")

java = dict(workload="wordcount", backend="java", records=total, elapsed_ms=elapsed*1000,
            throughput_rps=total/elapsed, peak_rss_mib=peak/1024, checksum=total)
names = {"hashmap": "Rust HashMap", "rocksdb": "Rust RocksDB embedded", "java": "Java Flink 2.0.0"}
report = [
    "# M3-Step1 基准实测",
    "",
    f"{datetime.date.today()} · {platform.system()} {platform.machine()} · {sys.argv[4].split(' (')[0]} · {sys.argv[5]}",
    "",
    f"WordCount 使用同一份 50,000 行输入。三组结果逐词一致，共 {len(counts)} 个不同词，{total:,} 词次。",
    "",
    "| 工作负载 | 实现 | 记录数 | 耗时 ms | 记录/s | P50 µs | P95 µs | P99 µs | Peak RSS MiB | 校验和 |",
    "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|",
]
for row in [*wc, java, *ks]:
    name = "WordCount" if row["workload"] == "wordcount" else "KeyedState"
    latency = [f"{row[k]:,.3f}" if k in row else "—" for k in ("p50_us", "p95_us", "p99_us")]
    cells = [name, names[row["backend"]], f"{row['records']:,}", f"{row['elapsed_ms']:,.3f}",
             f"{row['throughput_rps']:,.0f}", *latency, f"{row['peak_rss_mib']:.2f}", f"{row['checksum']:,}"]
    report.append("| " + " | ".join(cells) + " |")
report.extend([
    "",
    "## 测量口径",
    "",
    f"- Rust release 单线程。WordCount 按词计吞吐，按 {wc[0]['batch_lines']} 行微批计延迟，含读取、分词、批内预聚合和逐词合并到 ValueState。末批按实际行数计。",
    "- KeyedState 轮询 128 个键，逐条累加 ValueState 并读改写 4 个 MapState 桶之一。延迟按单条计算。校验和为回读的总计与各桶计数之和。",
    "- Rust 计时排除后端初始化、最终回读校验与 JSON 输出。分位数取最近秩。RocksDB embedded 使用仓库的纯 Rust 本地存储，每次更新同步落盘。",
    "- Java 使用 JDK 17 和官方 WordCount.jar，BATCH 本地并行度 1。端到端耗时包含 CLI、JVM、MiniCluster 启停及文件读写。未采集批延迟，两侧耗时不能直接推算引擎加速比。",
    "- 各组独立进程各运行一次。Peak RSS 取 Linux VmHWM，Rust 读取自身状态，Java 每 10 ms 采样 JVM。运行 `bash tools/run_m3_benchmark.sh` 可重新生成本表。",
])
(work/"report.md").write_text("\n".join(report) + "\n", encoding="utf-8")
PY
mv -- "$work/report.md" "$tools/m3_baseline_report.md"
cat "$tools/m3_baseline_report.md"
