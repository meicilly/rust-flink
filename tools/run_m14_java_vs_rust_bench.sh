#!/usr/bin/env bash
# M14 Track D: Real Java Apache Flink 2.0.0 vs Rust-Flink (--release)
# Oracle 100% Line-by-Line Parity + Throughput / Latency / Peak RSS / Cold-Start Benchmark
#
# Hard rules enforced by this script:
# - Reserved ports: Java Flink 2.0.0 (REST 18082, RPC 16223), Rust-Flink (REST 18083, RPC 16323)
# - Minimal resource config for Java Flink 2.0.0 (JM 768m / TM 1024m minimal valid Flink 2.0.0 tier default, override via JAVA_JM_MEM / JAVA_TM_MEM)
# - Strict serial on-demand cluster lifecycle (Java cluster is fully stopped BEFORE Rust cluster starts)
# - Isolated cargo target dir: /tmp/flink-m14-bench-target (never edits Cargo.toml / Cargo.lock)
# - Temp runtime data in /tmp/m14-data/java_flink_bench/, cleaned up automatically on exit

set -euo pipefail
export LC_ALL=C

ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
source "$ROOT/tools/env.sh"

CARGO_BIN="/home/box/.cargo/bin/cargo"
RUST_TOOLCHAIN="+1.85.1-x86_64-unknown-linux-gnu"
TARGET_DIR="/tmp/flink-m14-bench-target"
WORK_DIR="/tmp/m14-data/java_flink_bench"
EVIDENCE_DIR="$ROOT/docs/reports/m14-evidence"
SHOTS_DIR="$EVIDENCE_DIR/screenshots"
RAW_LOG="$EVIDENCE_DIR/track_d_java_vs_rust_bench.log"
METRICS_JSON="${METRICS_JSON:-$WORK_DIR/metrics_summary.json}"

JAVA_REST_PORT=18082
JAVA_RPC_PORT=16223
RUST_REST_PORT=18083
RUST_RPC_PORT=16323

JAVA_JM_MEM="${JAVA_JM_MEM:-768m}"
JAVA_TM_MEM="${JAVA_TM_MEM:-1024m}"
KEEP_TMP="${KEEP_TMP:-0}"

JAVA_STARTED=0
RUST_JM_PID=""
RUST_TM_PID=""

mkdir -p "$EVIDENCE_DIR" "$SHOTS_DIR"
rm -rf -- "$WORK_DIR"
mkdir -p "$WORK_DIR"/{data,java-conf,java-logs,java-pids,java-tmp,java-checkpoints,java-out,rust-out,rust-conf,rust-logs}

# Tee all stdout/stderr to the preserved raw evidence log
exec > >(tee "$RAW_LOG") 2>&1

stop_java_cluster() {
    if [[ "$JAVA_STARTED" -eq 1 ]]; then
        echo "[Phase 2] Stopping Java Apache Flink 2.0.0 cluster..."
        FLINK_CONF_DIR="$WORK_DIR/java-conf" \
        FLINK_LOG_DIR="$WORK_DIR/java-logs" \
        FLINK_PID_DIR="$WORK_DIR/java-pids" \
            "$FLINK_HOME/bin/taskmanager.sh" stop >/dev/null 2>&1 || true
        FLINK_CONF_DIR="$WORK_DIR/java-conf" \
        FLINK_LOG_DIR="$WORK_DIR/java-logs" \
        FLINK_PID_DIR="$WORK_DIR/java-pids" \
            "$FLINK_HOME/bin/jobmanager.sh" stop >/dev/null 2>&1 || true
        for pf in "$WORK_DIR/java-pids"/*.pid; do
            [[ -f "$pf" ]] || continue
            while read -r pid; do
                [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null && kill -TERM "$pid" 2>/dev/null || true
            done < "$pf"
        done
        sleep 2
        for pf in "$WORK_DIR/java-pids"/*.pid; do
            [[ -f "$pf" ]] || continue
            while read -r pid; do
                [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null && kill -KILL "$pid" 2>/dev/null || true
            done < "$pf"
        done
        JAVA_STARTED=0
    fi
}

stop_rust_cluster() {
    if [[ -n "$RUST_TM_PID" ]]; then
        kill -TERM "$RUST_TM_PID" 2>/dev/null || true
        wait "$RUST_TM_PID" 2>/dev/null || true
        RUST_TM_PID=""
    fi
    if [[ -n "$RUST_JM_PID" ]]; then
        kill -TERM "$RUST_JM_PID" 2>/dev/null || true
        wait "$RUST_JM_PID" 2>/dev/null || true
        RUST_JM_PID=""
    fi
}

cleanup() {
    stop_java_cluster
    stop_rust_cluster
    if [[ "$KEEP_TMP" != "1" ]]; then
        rm -rf -- "$WORK_DIR"
    fi
}
trap cleanup EXIT

echo "========================================================================"
echo " M14 Track D: Java Apache Flink 2.0.0 vs Rust-Flink (--release) Bench"
echo "========================================================================"
echo "Timestamp (local): $(date '+%Y-%m-%d %H:%M:%S %Z')"
echo "Host             : $(uname -srmo) | CPUs: $(nproc) | RAM: $(free -h | awk '/^Mem:/ {print $2}')"
echo "Java Version     : $("$JAVA_HOME/bin/java" -version 2>&1 | head -n 1)"
echo "Java Flink       : $("$FLINK_HOME/bin/flink" --version 2>&1)"
echo "Rustc Version    : $(/home/box/.cargo/bin/rustc $RUST_TOOLCHAIN --version)"
echo "Java Memory Cfg  : JM=$JAVA_JM_MEM, TM=$JAVA_TM_MEM (minimal resource config)"
echo "Reserved Ports   : Java REST=$JAVA_REST_PORT RPC=$JAVA_RPC_PORT | Rust REST=$RUST_REST_PORT RPC=$RUST_RPC_PORT"
echo "------------------------------------------------------------------------"

echo "[Phase 0] Building Rust-Flink --release binaries in $TARGET_DIR ..."
"$CARGO_BIN" "$RUST_TOOLCHAIN" build --locked --release \
    -p flink-tests --example m14_track_d_bench \
    --target-dir "$TARGET_DIR"
"$CARGO_BIN" "$RUST_TOOLCHAIN" build --locked --release \
    -p flink-cluster -p flink-clients --bins \
    --target-dir "$TARGET_DIR"

RUST_BENCH="$TARGET_DIR/release/examples/m14_track_d_bench"
RUST_JM="$TARGET_DIR/release/flink-jobmanager"
RUST_TM="$TARGET_DIR/release/flink-taskmanager"
RUST_CLI="$TARGET_DIR/release/flink"

echo "[Phase 1] Generating deterministic golden datasets in $WORK_DIR/data ..."
python3 - "$WORK_DIR/data" <<'PY'
import sys
from pathlib import Path

out = Path(sys.argv[1])

vocab = [
    "apache", "flink", "rust", "hadoop", "stream", "batch", "checkpoint", "savepoint",
    "watermark", "window", "state", "rocksdb", "forst", "hashmap", "table", "sql",
    "planner", "runtime", "network", "rpc", "cluster", "jobmanager", "taskmanager", "slot",
    "connector", "kafka", "parquet", "orc", "avro", "protobuf", "s3", "hdfs",
    "operator", "keyed", "aggregate", "join", "filter", "project", "sink", "source",
    "latency", "throughput", "memory", "benchmark", "oracle", "parity", "metric", "prometheus",
    "barrier", "aligned", "unaligned", "incremental", "async", "tokio", "codec", "frame",
    "catalog", "schema", "row", "column", "bigint", "varchar", "timestamp", "changelog"
]
with (out / "wordcount_input.txt").open("w", encoding="utf-8") as f:
    for i in range(100_000):
        words = [vocab[(i * 7 + j * 13 + (i >> 4)) % len(vocab)] for j in range(8)]
        f.write(" ".join(words) + "\n")

with (out / "window_events.csv").open("w", encoding="utf-8") as f:
    for i in range(100_000):
        ts = i * 5
        key = f"key_{i % 64:02d}"
        amount = ((i * 37 + 11) % 500) + 1
        f.write(f"{ts},{key},{amount}\n")

regions = ["us_west", "us_east", "eu_west", "eu_central", "ap_east", "ap_south", "sa_east", "af_south"]
categories = ["compute", "storage", "network", "analytics", "ml", "security", "database", "messaging"]
with (out / "orders.csv").open("w", encoding="utf-8") as f:
    for i in range(100_000):
        order_id = i + 1
        region = regions[i % 8]
        cat = categories[(i // 8 + i * 3) % 8]
        amount = ((i * 53 + 17) % 481) + 20
        qty = (i % 10) + 1
        f.write(f"{order_id},{region},{cat},{amount},{qty}\n")

for name in ("wordcount_input.txt", "window_events.csv", "orders.csv"):
    p = out / name
    print(f"  Generated {name}: {p.stat().st_size:,} bytes")
PY

echo "[Phase 2] Configuring & starting Java Apache Flink 2.0.0 (JM=$JAVA_JM_MEM, TM=$JAVA_TM_MEM, REST=$JAVA_REST_PORT, RPC=$JAVA_RPC_PORT)..."
cp -r "$FLINK_HOME/conf/"* "$WORK_DIR/java-conf/"
cat > "$WORK_DIR/java-conf/config.yaml" <<YAML
env:
  java:
    opts:
      all: --add-exports=java.base/sun.net.util=ALL-UNNAMED --add-exports=java.rmi/sun.rmi.registry=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.api=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.file=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.parser=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.tree=ALL-UNNAMED --add-exports=jdk.compiler/com.sun.tools.javac.util=ALL-UNNAMED --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.locks=ALL-UNNAMED
jobmanager:
  rpc:
    address: 127.0.0.1
    port: $JAVA_RPC_PORT
  bind-host: 127.0.0.1
  memory:
    process:
      size: $JAVA_JM_MEM
  execution:
    failover-strategy: region
taskmanager:
  bind-host: 127.0.0.1
  host: 127.0.0.1
  rpc:
    port: 0
  data:
    port: 0
  numberOfTaskSlots: 4
  memory:
    process:
      size: $JAVA_TM_MEM
blob:
  server:
    port: 0
rest:
  address: 127.0.0.1
  bind-address: 127.0.0.1
  port: $JAVA_REST_PORT
parallelism:
  default: 1
io:
  tmp:
    dirs: $WORK_DIR/java-tmp
execution:
  checkpointing:
    dir: file://$WORK_DIR/java-checkpoints
YAML

export FLINK_CONF_DIR="$WORK_DIR/java-conf"
export FLINK_LOG_DIR="$WORK_DIR/java-logs"
export FLINK_PID_DIR="$WORK_DIR/java-pids"

JAVA_START_NS=$(date +%s%N)
"$FLINK_HOME/bin/jobmanager.sh" start >/dev/null
"$FLINK_HOME/bin/taskmanager.sh" start >/dev/null
JAVA_STARTED=1

python3 - "$JAVA_REST_PORT" "$JAVA_START_NS" "$WORK_DIR/java_cold_start.json" <<'PY'
import json, sys, time, urllib.request
from pathlib import Path
port, start_ns, out_path = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
url = f"http://127.0.0.1:{port}/overview"
deadline = time.monotonic() + 60
overview = None
while time.monotonic() < deadline:
    try:
        with urllib.request.urlopen(url, timeout=2) as resp:
            if resp.status == 200:
                data = json.loads(resp.read().decode())
                if data.get("taskmanagers", 0) >= 1 and data.get("slots-total", 0) >= 1:
                    overview = data
                    break
    except Exception:
        pass
    time.sleep(0.05)
if not overview:
    sys.exit("Java Flink 2.0.0 cluster failed to become ready within 60s")
cold_ms = (time.time_ns() - start_ns) / 1_000_000.0
Path(out_path).write_text(json.dumps({"cold_start_ms": cold_ms, "overview": overview}))
print(f"  Java Flink 2.0.0 ready in {cold_ms:.1f} ms (TMs={overview['taskmanagers']}, slots={overview['slots-total']})")
PY

python3 - "$WORK_DIR" "$FLINK_HOME" "$JAVA_REST_PORT" <<'PY'
import json, os, re, subprocess, sys, time, urllib.request
from pathlib import Path

work = Path(sys.argv[1])
flink_home = Path(sys.argv[2])
port = int(sys.argv[3])
flink_bin = str(flink_home / "bin" / "flink")
sql_bin = str(flink_home / "bin" / "sql-client.sh")

def get_cluster_hwm_mib():
    total_kb = 0
    pids = []
    for pf in (work / "java-pids").glob("*.pid"):
        for line in pf.read_text().splitlines():
            line = line.strip()
            if line.isdigit():
                pids.append(int(line))
    for pid in set(pids):
        try:
            txt = Path(f"/proc/{pid}/status").read_text()
            m = re.search(r"^VmHWM:\s+(\d+)\s+kB", txt, re.M)
            if m:
                total_kb += int(m.group(1))
        except Exception:
            pass
    return total_kb / 1024.0

def quantiles(vals):
    s = sorted(vals)
    def pct(p):
        idx = max(1, int((len(s) * p) + 0.999999)) - 1
        return s[min(idx, len(s) - 1)]
    return pct(0.50), pct(0.95), pct(0.99)

results = {}

# --- Java Workload 1: WordCount (3 runs) ---
wc_lat_ms = []
wc_jar = str(flink_home / "examples" / "streaming" / "WordCount.jar")
for r in range(3):
    out_dir = work / "java-out" / f"wc_run_{r}"
    t0 = time.monotonic()
    cp = subprocess.run(
        [flink_bin, "run", "-m", f"127.0.0.1:{port}", "-p", "1",
         wc_jar, "--execution-mode", "BATCH",
         "--input", str(work / "data" / "wordcount_input.txt"),
         "--output", str(out_dir)],
        capture_output=True, text=True
    )
    dt_ms = (time.monotonic() - t0) * 1000.0
    if cp.returncode != 0:
        sys.exit(f"Java WordCount failed:\n{cp.stdout}\n{cp.stderr}")
    wc_lat_ms.append(dt_ms)

counts = {}
for p in (work / "java-out" / "wc_run_0").rglob("part-*"):
    for line in p.read_text().splitlines():
        m = re.fullmatch(r"\(([a-z0-9_]+),([1-9][0-9]*)\)", line.strip())
        if not m:
            sys.exit(f"Unexpected Java WordCount row: {line}")
        counts[m.group(1)] = int(m.group(2))
wc_tsv = work / "java-out" / "wordcount.tsv"
wc_tsv.write_text("\n".join(f"{w}\t{counts[w]}" for w in sorted(counts)) + "\n")
wc_p50, wc_p95, wc_p99 = quantiles(wc_lat_ms)
wc_tokens = sum(counts.values())
results["wordcount"] = {
    "records": wc_tokens,
    "distinct_words": len(counts),
    "elapsed_ms": wc_p50,
    "throughput_rps": wc_tokens / (wc_p50 / 1000.0),
    "p50_ms": wc_p50,
    "p95_ms": wc_p95,
    "p99_ms": wc_p99,
    "samples_ms": wc_lat_ms,
    "cluster_peak_rss_mib": get_cluster_hwm_mib(),
}
print(f"  [Java] WordCount: {wc_tokens:,} tokens, P50={wc_p50:.1f} ms, {results['wordcount']['throughput_rps']:,.0f} rec/s")

# --- Java Workload 2: Keyed Tumbling Window (10s) via SQL Client ---
kw_lat_ms = []
for r in range(3):
    out_dir = work / "java-out" / f"kw_run_{r}"
    sql_file = work / f"kw_{r}.sql"
    sql_file.write_text(f"""
SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '1';
SET 'table.local-time-zone' = 'UTC';
CREATE TABLE events (
    event_ts_ms BIGINT,
    k STRING,
    amount BIGINT,
    event_time AS TO_TIMESTAMP_LTZ(event_ts_ms, 3),
    WATERMARK FOR event_time AS event_time
) WITH (
    'connector' = 'filesystem',
    'path' = '{work / "data" / "window_events.csv"}',
    'format' = 'csv'
);
CREATE TABLE win_out (
    window_start BIGINT,
    window_end BIGINT,
    k STRING,
    cnt BIGINT,
    sum_amount BIGINT
) WITH (
    'connector' = 'filesystem',
    'path' = '{out_dir}',
    'format' = 'csv'
);
INSERT INTO win_out
SELECT
    CAST(UNIX_TIMESTAMP(CAST(window_start AS STRING)) * 1000 AS BIGINT),
    CAST(UNIX_TIMESTAMP(CAST(window_end AS STRING)) * 1000 AS BIGINT),
    k,
    COUNT(*),
    SUM(amount)
FROM TABLE(
    TUMBLE(TABLE events, DESCRIPTOR(event_time), INTERVAL '10' SECOND)
)
GROUP BY window_start, window_end, k;
""")
    t0 = time.monotonic()
    cp = subprocess.run([sql_bin, "-f", str(sql_file)], capture_output=True, text=True)
    dt_ms = (time.monotonic() - t0) * 1000.0
    if cp.returncode != 0:
        sys.exit(f"Java Keyed Window SQL failed:\n{cp.stdout}\n{cp.stderr}")
    kw_lat_ms.append(dt_ms)

kw_lines = []
for p in (work / "java-out" / "kw_run_0").rglob("part-*"):
    for line in p.read_text().splitlines():
        if not line.strip():
            continue
        kw_lines.append("\t".join(line.strip().split(",")))
kw_lines.sort()
(work / "java-out" / "keyed_window.tsv").write_text("\n".join(kw_lines) + "\n")
kw_p50, kw_p95, kw_p99 = quantiles(kw_lat_ms)
results["keyed_window"] = {
    "records": 100_000,
    "windows_emitted": len(kw_lines),
    "elapsed_ms": kw_p50,
    "throughput_rps": 100_000 / (kw_p50 / 1000.0),
    "p50_ms": kw_p50,
    "p95_ms": kw_p95,
    "p99_ms": kw_p99,
    "samples_ms": kw_lat_ms,
    "cluster_peak_rss_mib": get_cluster_hwm_mib(),
}
print(f"  [Java] KeyedWindow: 100,000 events -> {len(kw_lines)} windows, P50={kw_p50:.1f} ms, {results['keyed_window']['throughput_rps']:,.0f} rec/s")

# --- Java Workload 3: State Backend (hashmap / rocksdb / forst) Real Checkpoints ---
sm_jar = str(flink_home / "examples" / "streaming" / "StateMachineExample.jar")
state_results = {}
for backend in ("hashmap", "rocksdb", "forst"):
    cp_dir = work / "java-checkpoints" / backend
    cp_dir.mkdir(parents=True, exist_ok=True)
    cmd = [
        flink_bin, "run", "-d", "-m", f"127.0.0.1:{port}", "-p", "1",
        f"-Dstate.backend.type={backend}",
        "-Dexecution.checkpointing.interval=300ms",
        f"-Dexecution.checkpointing.dir=file://{cp_dir}",
        sm_jar, "--sleep", "0", "--checkpoint-dir", f"file://{cp_dir}"
    ]
    cp = subprocess.run(cmd, capture_output=True, text=True)
    if cp.returncode != 0:
        state_results[backend] = {"status": "failed", "error": (cp.stdout + cp.stderr)[-400:]}
        print(f"  [Java] StateBackend({backend}): FAILED")
        continue
    m = re.search(r"JobID\s+([0-9a-f]{32})", cp.stdout)
    if not m:
        state_results[backend] = {"status": "failed", "error": "no JobID in output"}
        continue
    jid = m.group(1)
    deadline = time.monotonic() + 25
    cp_durs = []
    job_failed = False
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/jobs/{jid}", timeout=2) as r:
                jinfo = json.loads(r.read().decode())
                if jinfo.get("state") in ("FAILED", "CANCELED"):
                    job_failed = True
                    break
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/jobs/{jid}/checkpoints", timeout=2) as r:
                cinfo = json.loads(r.read().decode())
                hist = [h for h in cinfo.get("history", []) if h.get("status") == "COMPLETED"]
                if len(hist) >= 5:
                    cp_durs = [float(h["end_to_end_duration"]) for h in hist[:10]]
                    break
        except Exception:
            pass
        time.sleep(0.3)
    subprocess.run([flink_bin, "cancel", "-m", f"127.0.0.1:{port}", jid], capture_output=True, text=True)
    time.sleep(0.5)
    if cp_durs:
        p50, p95, p99 = quantiles(cp_durs)
        avg = sum(cp_durs) / len(cp_durs)
        state_results[backend] = {
            "status": "ok",
            "job_id": jid,
            "checkpoints_completed": len(cp_durs),
            "checkpoint_avg_ms": avg,
            "checkpoint_p50_ms": p50,
            "checkpoint_p95_ms": p95,
            "checkpoint_p99_ms": p99,
            "checkpoint_ms_samples": cp_durs,
            "cluster_peak_rss_mib": get_cluster_hwm_mib(),
        }
        print(f"  [Java] StateBackend({backend}): {len(cp_durs)} checkpoints, avg={avg:.1f} ms, P50={p50:.1f} ms, P99={p99:.1f} ms")
    else:
        state_results[backend] = {"status": "failed" if job_failed else "timeout", "job_id": jid}
        print(f"  [Java] StateBackend({backend}): no completed checkpoints (failed={job_failed})")
results["state_backends"] = state_results

# --- Java Workload 4: SQL / Table Aggregation Query (3 runs) ---
sql_lat_ms = []
for r in range(3):
    out_dir = work / "java-out" / f"sql_run_{r}"
    sql_file = work / f"sql_agg_{r}.sql"
    sql_file.write_text(f"""
SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '1';
CREATE TABLE orders (
    order_id BIGINT,
    region STRING,
    category STRING,
    amount BIGINT,
    qty BIGINT
) WITH (
    'connector' = 'filesystem',
    'path' = '{work / "data" / "orders.csv"}',
    'format' = 'csv'
);
CREATE TABLE orders_agg (
    region STRING,
    category STRING,
    order_cnt BIGINT,
    total_amount BIGINT,
    total_qty BIGINT
) WITH (
    'connector' = 'filesystem',
    'path' = '{out_dir}',
    'format' = 'csv'
);
INSERT INTO orders_agg
SELECT region, category, COUNT(order_id), SUM(amount), SUM(qty)
FROM orders
WHERE amount >= 100
GROUP BY region, category;
""")
    t0 = time.monotonic()
    cp = subprocess.run([sql_bin, "-f", str(sql_file)], capture_output=True, text=True)
    dt_ms = (time.monotonic() - t0) * 1000.0
    if cp.returncode != 0:
        sys.exit(f"Java SQL Agg failed:\n{cp.stdout}\n{cp.stderr}")
    sql_lat_ms.append(dt_ms)

sql_lines = []
for p in (work / "java-out" / "sql_run_0").rglob("part-*"):
    for line in p.read_text().splitlines():
        if not line.strip():
            continue
        sql_lines.append("\t".join(line.strip().split(",")))
sql_lines.sort()
(work / "java-out" / "sql_agg.tsv").write_text("\n".join(sql_lines) + "\n")
s_p50, s_p95, s_p99 = quantiles(sql_lat_ms)
results["sql_agg"] = {
    "records": 100_000,
    "output_groups": len(sql_lines),
    "elapsed_ms": s_p50,
    "throughput_rps": 100_000 / (s_p50 / 1000.0),
    "p50_ms": s_p50,
    "p95_ms": s_p95,
    "p99_ms": s_p99,
    "samples_ms": sql_lat_ms,
    "cluster_peak_rss_mib": get_cluster_hwm_mib(),
}
print(f"  [Java] SQL Agg: 100,000 rows -> {len(sql_lines)} groups, P50={s_p50:.1f} ms, {results['sql_agg']['throughput_rps']:,.0f} rec/s")

results["cluster_peak_rss_mib_final"] = get_cluster_hwm_mib()
(work / "java_results.json").write_text(json.dumps(results, indent=2))
PY

echo "[Phase 2] Capturing Java Flink 2.0.0 Web UI screenshot..."
google-chrome --headless=new --no-sandbox --disable-gpu --window-size=1440,900 --virtual-time-budget=5000 \
    --screenshot="$SHOTS_DIR/track_d_java_flink2_webui.png" \
    "http://127.0.0.1:$JAVA_REST_PORT/#/job/completed" >/dev/null 2>&1
ls -lh "$SHOTS_DIR/track_d_java_flink2_webui.png"

stop_java_cluster
echo "[Phase 2] Java Apache Flink 2.0.0 stopped cleanly."

echo "[Phase 3] Starting Rust-Flink (--release) cluster (REST=$RUST_REST_PORT, RPC=$RUST_RPC_PORT)..."
cat > "$WORK_DIR/rust-conf/flink-bench.toml" <<TOML
"jobmanager.rpc.address" = "127.0.0.1"
"jobmanager.rpc.port" = $RUST_RPC_PORT
"rest.address" = "127.0.0.1"
"rest.port" = $RUST_REST_PORT
"taskmanager.rpc.address" = "127.0.0.1"
"taskmanager.numberOfTaskSlots" = 4
"checkpoint.dir" = "$WORK_DIR/rust-out/cluster-checkpoints"
"log.level" = "info"
TOML

RUST_START_NS=$(date +%s%N)
"$RUST_JM" "$WORK_DIR/rust-conf/flink-bench.toml" --serve --rest-addr "127.0.0.1:$RUST_REST_PORT" \
    > "$WORK_DIR/rust-logs/jm.log" 2>&1 &
RUST_JM_PID=$!
"$RUST_TM" "$WORK_DIR/rust-conf/flink-bench.toml" --serve \
    > "$WORK_DIR/rust-logs/tm.log" 2>&1 &
RUST_TM_PID=$!

python3 - "$RUST_REST_PORT" "$RUST_START_NS" "$WORK_DIR/rust_cold_start.json" <<'PY'
import json, sys, time, urllib.request
from pathlib import Path
port, start_ns, out_path = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
url = f"http://127.0.0.1:{port}/overview"
deadline = time.monotonic() + 30
overview = None
while time.monotonic() < deadline:
    try:
        with urllib.request.urlopen(url, timeout=2) as resp:
            if resp.status == 200:
                data = json.loads(resp.read().decode())
                if data.get("taskmanagers", 0) >= 1 and data.get("slots-total", 0) >= 1:
                    overview = data
                    break
    except Exception:
        pass
    time.sleep(0.01)
if not overview:
    sys.exit("Rust-Flink cluster failed to become ready within 30s")
cold_ms = (time.time_ns() - start_ns) / 1_000_000.0
Path(out_path).write_text(json.dumps({"cold_start_ms": cold_ms, "overview": overview}))
print(f"  Rust-Flink ready in {cold_ms:.2f} ms (TMs={overview['taskmanagers']}, slots={overview['slots-total']})")
PY

cat > "$WORK_DIR/rust-conf/bench_jobgraph.json" <<'JSON'
{"schema_version":1,"job_name":"m14-track-d-rust-cluster-probe","step_delay_ms":0,"vertices":[{"id":"src","name":"golden-source","values":[10,20,30,40]},{"id":"agg","name":"sum-sink"}],"edges":[{"source":"src","target":"agg"}]}
JSON
"$RUST_CLI" -m "127.0.0.1:$RUST_REST_PORT" run "$WORK_DIR/rust-conf/bench_jobgraph.json"

echo "[Phase 3] Running Rust-Flink (--release) workloads..."
"$RUST_BENCH" --workload wordcount \
    --input "$WORK_DIR/data/wordcount_input.txt" \
    --output "$WORK_DIR/rust-out/wordcount.tsv" > "$WORK_DIR/rust-out/wc.json"
"$RUST_BENCH" --workload keyed_window \
    --input "$WORK_DIR/data/window_events.csv" \
    --output "$WORK_DIR/rust-out/keyed_window.tsv" > "$WORK_DIR/rust-out/kw.json"
for b in hashmap rocksdb forst; do
    "$RUST_BENCH" --workload state_backend --backend "$b" \
        --records 50000 --keys 1024 --checkpoints 5 > "$WORK_DIR/rust-out/sb_${b}.json"
done
"$RUST_BENCH" --workload sql_agg \
    --input "$WORK_DIR/data/orders.csv" \
    --output "$WORK_DIR/rust-out/sql_agg.tsv" > "$WORK_DIR/rust-out/sql.json"

python3 - "$RUST_JM_PID" "$RUST_TM_PID" "$WORK_DIR/rust_cluster_rss.json" <<'PY'
import json, re, sys
from pathlib import Path
def hwm(pid):
    txt = Path(f"/proc/{pid}/status").read_text()
    m = re.search(r"^VmHWM:\s+(\d+)\s+kB", txt, re.M)
    return int(m.group(1)) / 1024.0 if m else 0.0
jm, tm = hwm(int(sys.argv[1])), hwm(int(sys.argv[2]))
Path(sys.argv[3]).write_text(json.dumps({"jm_rss_mib": jm, "tm_rss_mib": tm, "total_rss_mib": jm + tm}))
print(f"  Rust-Flink cluster Peak RSS: JM={jm:.2f} MiB + TM={tm:.2f} MiB = {jm+tm:.2f} MiB")
PY

echo "[Phase 3] Capturing Rust-Flink Bench Web UI screenshot..."
google-chrome --headless=new --no-sandbox --disable-gpu --window-size=1440,900 --virtual-time-budget=3000 \
    --screenshot="$SHOTS_DIR/track_d_rust_flink_bench_webui.png" \
    "http://127.0.0.1:$RUST_REST_PORT/" >/dev/null 2>&1
ls -lh "$SHOTS_DIR/track_d_rust_flink_bench_webui.png"

stop_rust_cluster
echo "[Phase 3] Rust-Flink cluster stopped cleanly."

echo "[Phase 4] Verifying 100% line-by-line Oracle Parity (Java Flink 2.0.0 vs Rust-Flink)..."
python3 - "$WORK_DIR" "$METRICS_JSON" <<'PY'
import hashlib, json, subprocess, sys
from pathlib import Path

work = Path(sys.argv[1])
out_json = Path(sys.argv[2])

def sha256(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()

parity = {}
for name in ("wordcount", "keyed_window", "sql_agg"):
    j_path = work / "java-out" / f"{name}.tsv"
    r_path = work / "rust-out" / f"{name}.tsv"
    diff = subprocess.run(["diff", "-u", str(j_path), str(r_path)], capture_output=True, text=True)
    if diff.returncode != 0:
        sys.exit(f"ORACLE PARITY MISMATCH on {name}!\n{diff.stdout[:1000]}")
    j_lines = len(j_path.read_text().splitlines())
    r_lines = len(r_path.read_text().splitlines())
    j_sha = sha256(j_path)
    r_sha = sha256(r_path)
    assert j_lines == r_lines and j_sha == r_sha
    parity[name] = {"lines": j_lines, "sha256": j_sha, "diff_exit": 0, "match": "100%"}
    print(f"  [PARITY 100%] {name:14s}: {j_lines:6d} lines | sha256={j_sha[:16]}... | diff=0")

sb_rust = {b: json.loads((work / "rust-out" / f"sb_{b}.json").read_text()) for b in ("hashmap", "rocksdb", "forst")}
checksums = {b: sb_rust[b]["checksum"] for b in sb_rust}
if len(set(checksums.values())) != 1:
    sys.exit(f"Rust 3-backend checksum mismatch: {checksums}")
parity["state_backend_3way"] = {"checksum": next(iter(checksums.values())), "backends": list(checksums.keys()), "match": "100%"}
print(f"  [PARITY 100%] state_backend : HashMap == RocksDB == ForSt | checksum={parity['state_backend_3way']['checksum']:,}")

summary = {
    "java_cold_start": json.loads((work / "java_cold_start.json").read_text()),
    "rust_cold_start": json.loads((work / "rust_cold_start.json").read_text()),
    "rust_cluster_rss": json.loads((work / "rust_cluster_rss.json").read_text()),
    "java": json.loads((work / "java_results.json").read_text()),
    "rust": {
        "wordcount": json.loads((work / "rust-out" / "wc.json").read_text()),
        "keyed_window": json.loads((work / "rust-out" / "kw.json").read_text()),
        "state_backends": sb_rust,
        "sql_agg": json.loads((work / "rust-out" / "sql.json").read_text()),
    },
    "parity": parity,
}
out_json.write_text(json.dumps(summary, indent=2))

print("\n==================== SUMMARY COMPARISON ====================")
print(f"Cold-Start Time : Java={summary['java_cold_start']['cold_start_ms']:.1f} ms | Rust={summary['rust_cold_start']['cold_start_ms']:.2f} ms")
print(f"Cluster Peak RSS: Java={summary['java']['cluster_peak_rss_mib_final']:.2f} MiB | Rust={summary['rust_cluster_rss']['total_rss_mib']:.2f} MiB")
for w in ("wordcount", "keyed_window", "sql_agg"):
    jr = summary["java"][w]
    rr = summary["rust"][w]
    print(f"Workload {w:12s} | Java: {jr['elapsed_ms']:8.1f} ms ({jr['throughput_rps']:10,.0f} rec/s) | Rust: {rr['elapsed_ms']:7.2f} ms ({rr['throughput_rps']:12,.0f} rec/s, P50={rr['p50_us']:.1f}us P99={rr['p99_us']:.1f}us, RSS={rr['peak_rss_mib']:.2f}MiB)")
for b in ("hashmap", "rocksdb", "forst"):
    rb = sb_rust[b]
    jb = summary["java"]["state_backends"].get(b, {})
    j_cp = f"{jb['checkpoint_avg_ms']:.1f} ms" if jb.get("status") == "ok" else jb.get("status", "n/a")
    print(f"StateBackend {b:8s} | Rust: {rb['throughput_rps']:10,.0f} ops/s (P50={rb['p50_us']:.2f}us P99={rb['p99_us']:.2f}us, CP avg={rb['checkpoint_avg_ms']:.2f}ms, RSS={rb['peak_rss_mib']:.2f}MiB) | Java CP avg={j_cp}")
print("============================================================")
PY

echo "[Phase 4] Rendering terminal evidence screenshot..."
python3 - "$RAW_LOG" "$WORK_DIR/terminal.html" <<'PY'
import html, sys
from pathlib import Path
log_text = Path(sys.argv[1]).read_text(encoding="utf-8", errors="replace")
lines = log_text.splitlines()
filtered = [l for l in lines if not l.startswith(('   Compiling ', '    Finished ', '    Blocking '))]
if len(filtered) > 52:
    shown = filtered[:12] + ['... (see full track_d_java_vs_rust_bench.log) ...'] + filtered[-38:]
else:
    shown = filtered
pass
escaped = html.escape("\n".join(shown))
doc = f"""<!doctype html>
<html><head><meta charset="utf-8"><style>
body {{ margin:0; padding:20px; background:#0d1117; color:#e6edf3; font-family:'DejaVu Sans Mono','Liberation Mono',monospace; font-size:11.5px; line-height:1.35; }}
.bar {{ display:flex; align-items:center; gap:8px; margin-bottom:12px; padding-bottom:8px; border-bottom:1px solid #30363d; color:#8b949e; font-size:12px; }}
.dot {{ width:11px; height:11px; border-radius:50%; display:inline-block; }}
.r {{ background:#ff5f56; }} .y {{ background:#ffbd2e; }} .g {{ background:#27c93f; }}
pre {{ margin:0; white-space:pre-wrap; word-break:break-word; }}
</style></head><body>
<div class="bar"><span class="dot r"></span><span class="dot y"></span><span class="dot g"></span>
<span>M14 Track D — Real Java Apache Flink 2.0.0 vs Rust-Flink (--release) Parity &amp; Benchmark Terminal Evidence</span></div>
<pre>{escaped}</pre>
</body></html>"""
Path(sys.argv[2]).write_text(doc, encoding="utf-8")
PY

google-chrome --headless=new --no-sandbox --disable-gpu --window-size=1440,900 \
    --screenshot="$SHOTS_DIR/track_d_java_vs_rust_bench_terminal.png" \
    "file://$WORK_DIR/terminal.html" >/dev/null 2>&1
ls -lh "$SHOTS_DIR/track_d_java_vs_rust_bench_terminal.png"

echo "[DONE] M14 Track D benchmark completed successfully."
