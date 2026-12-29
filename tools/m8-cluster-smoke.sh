#!/usr/bin/env bash
# Live runs create clusters and retain them for inspection. Use a test namespace
# and queue. Supply credentials through kubeconfig or FLINK_YARN_* variables.
set -euo pipefail
usage() {
    cat <<'HELP'
Usage: m8-cluster-smoke.sh [--dry-run] [--mode all|yarn-session|yarn-application|k8s-session|k8s-application]
  --job-graph FILE                       default: generated bounded JobGraph
  --rm-endpoint URL --staging-dir hdfs://HOST/PATH [--queue NAME] [--am-binary FILE]
  --kubeconfig FILE --namespace NAME --image IMAGE [--service-account NAME]
  --timeout SECONDS                      REST readiness deadline (default 90)
Live sessions and Kubernetes resources remain available for inspection.
Use a reachable REST URL and a native image containing flink-container.
YARN applications report their final state through the ResourceManager.
HELP
}
die() { printf 'm8 smoke: %s\n' "$*" >&2; exit 2; }
mode=all
dry=0
graph=
rm=${FLINK_YARN_RM_ENDPOINTS:-}
staging=${FLINK_YARN_STAGING_DIR:-}
queue=default
am=${FLINK_YARN_AM_BINARY:-}
kube=${KUBECONFIG:-}
namespace=default
image=${FLINK_K8S_IMAGE:-}
account=default
seconds=90
while (($#)); do
    case "$1" in
        --dry-run) dry=1; shift; continue ;;
        -h|--help) usage; exit 0 ;;
    esac
    [[ $# -ge 2 && -n $2 && $2 != --* ]] || die "missing value for $1"
    case "$1" in
        --mode) mode=$2 ;;
        --job-graph) graph=$2 ;;
        --rm-endpoint) rm=$2 ;;
        --staging-dir) staging=$2 ;;
        --queue) queue=$2 ;;
        --am-binary) am=$2 ;;
        --kubeconfig) kube=$2 ;;
        --namespace) namespace=$2 ;;
        --image) image=$2 ;;
        --service-account) account=$2 ;;
        --timeout) seconds=$2 ;;
        *) die "unknown option $1" ;;
    esac
    shift 2
done
case "$mode" in
    all) modes=(yarn-session yarn-application k8s-session k8s-application) ;;
    yarn-session|yarn-application|k8s-session|k8s-application) modes=("$mode") ;;
    *) die "unknown mode $mode" ;;
esac
[[ $seconds =~ ^[1-9][0-9]*$ ]] || die 'timeout must be a positive integer'
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
target=/tmp/flink-m8s2-it-target
bin=$target/debug
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
if [[ -z $graph ]]; then
    graph=$tmp/jobgraph.json
    cat > "$graph" <<'JSON'
{"schema_version":1,"job_name":"m8-smoke","step_delay_ms":0,"vertices":[{"id":"in","name":"input","values":[3,5,8]},{"id":"out","name":"sum"}],"edges":[{"source":"in","target":"out"}]}
JSON
fi
[[ -s $graph && -r $graph ]] || die "cannot read $graph"
python3 - "$graph" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf8") as source:
    graph = json.load(source)
if graph.get("schema_version", graph.get("version")) != 1 or not graph.get("vertices"):
    sys.exit("Expected a nonempty version 1 JobGraph")
PY
if ((dry)); then
    rm=${rm:-http://127.0.0.1:8088}
    staging=${staging:-hdfs://namenode:9870/tmp/flink-m8}
    image=${image:-rust-flink:smoke}
fi
if [[ $mode == yarn-* || $mode == all ]]; then
    [[ -n $rm && $staging == hdfs://*/* ]] || die 'set --rm-endpoint and --staging-dir hdfs://HOST/PATH'
fi
if [[ $mode == k8s-* || $mode == all ]]; then
    [[ -n $image ]] || die 'set --image to a native Flink image'
    [[ -z $kube || -r $kube ]] || die "cannot read kubeconfig $kube"
fi
(cd "$root" && /home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu build --locked \
    -p flink-clients -p flink-cluster -p flink-container -p flink-yarn --bins --target-dir /tmp/flink-m8s2-it-target)
for exe in flink flink-jobmanager flink-taskmanager flink-container; do
    [[ -x $bin/$exe ]] || die "missing $bin/$exe"
done
if [[ $mode == yarn-* || $mode == all ]]; then
    am=${am:-$bin/flink-yarn-am}
    [[ -x $am || $am == hdfs://* ]] || die 'provide a native YARN ApplicationMaster with --am-binary'
fi
run_id=m8-$$-$RANDOM
for variant in "${modes[@]}"; do
    command_name=${variant/k8s-/kubernetes-}
    args=("$command_name" --output json --taskmanager-slots 2)
    if [[ $variant == yarn-* ]]; then
        args+=(--rm-endpoint "$rm" --queue "$queue" --staging-dir "$staging"
               --application-name "$run_id-$variant" --am-binary "$am" --tm-binary "$bin/flink-taskmanager")
    else
        args+=(--namespace "$namespace" --cluster-id "$run_id-${variant#k8s-}" --image "$image" --service-account "$account")
        if [[ -n $kube ]]; then args+=(--kubeconfig "$kube"); fi
    fi
    if [[ $variant == *-application ]]; then args+=(--job-graph "$graph"); fi
    if ((dry)); then
        args+=(--dry-run)
        if [[ $variant == yarn-* ]]; then
            am_args=(--dry-run --mode "${variant#yarn-}" --rm-endpoint "$rm" --tm-binary "$bin/flink-taskmanager")
            if [[ $variant == yarn-application ]]; then am_args+=(--job-graph "$graph"); fi
            "$bin/flink-yarn-am" "${am_args[@]}"
        fi
    fi
    printf '%q ' "$bin/flink" "${args[@]}"; printf '\n'
    "$bin/flink" "${args[@]}" > "$tmp/result.json"
    endpoint=$(python3 - "$tmp/result.json" "$command_name" "$dry" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf8") as src:
    plan = json.load(src)
result = plan["result"]
dry = sys.argv[3] == "1"
if plan["target"] != sys.argv[2] or result["status"] != ("validated" if dry else "deployed"):
    sys.exit("Unexpected deployment response")
if not dry:
    if not result.get("cluster_id") or not result.get("rest_endpoint"):
        sys.exit("Missing cluster ID or REST endpoint")
    print("Deployed", result["cluster_id"], file=sys.stderr)
    print(result["rest_endpoint"])
PY
)
    if ((dry)); then
        if "$bin/flink" "${args[@]}" -Dtaskmanager.numberOfTaskSlots=0 >/dev/null 2>&1; then
            die "invalid slot count accepted for $variant"
        fi
        printf '%s validated offline\n' "$variant"
        continue
    fi
    deadline=$((SECONDS + seconds))
    # An application AM shuts down its REST listener on job completion.
    # Poll the durable RM report instead of racing that shutdown.
    if [[ $variant == yarn-application ]]; then
        python3 - "$tmp/result.json" "$rm" "$seconds" <<'PY'
import json, os, sys, time, urllib.request, urllib.parse
with open(sys.argv[1], encoding="utf8") as src:
    app_id = json.load(src)["result"]["cluster_id"]
rm = sys.argv[2].rstrip("/")
if "://" not in rm:
    rm = "http://" + rm
url = rm + "/ws/v1/cluster/apps/" + urllib.parse.quote(app_id, safe="")
request = urllib.request.Request(url, headers={"Accept": "application/json"})
token = os.getenv("FLINK_YARN_DELEGATION_TOKEN")
ticket = os.getenv("FLINK_YARN_SPNEGO_TOKEN")
if token:
    request.add_unredirected_header("X-Hadoop-Delegation-Token", token)
if ticket:
    request.add_unredirected_header("Authorization", "Negotiate " + ticket.removeprefix("Negotiate "))
deadline = time.monotonic() + int(sys.argv[3])
while time.monotonic() < deadline:
    with urllib.request.urlopen(request, timeout=5) as response:
        report = json.load(response)["app"]
    if report["state"] in ("FINISHED", "FAILED", "KILLED"):
        print(app_id, report["state"], report.get("finalStatus"))
        if report["state"] != "FINISHED" or report.get("finalStatus", "SUCCEEDED") != "SUCCEEDED":
            sys.exit("YARN application failed")
        break
    time.sleep(1)
else:
    sys.exit("YARN application timed out")
PY
        continue
    fi
    until timeout 5 "$bin/flink" list --rest-endpoint "$endpoint" > "$tmp/jobs"; do
        ((SECONDS < deadline)) || die "REST unavailable at $endpoint"
        sleep 1
    done
    if [[ $variant == *-session ]]; then
        timeout "$seconds" "$bin/flink" run --job-graph "$graph" --rest-endpoint "$endpoint"
    fi
    # Each mode creates an isolated cluster containing just the smoke job.
    until timeout 5 "$bin/flink" list --rest-endpoint "$endpoint" > "$tmp/jobs" &&
        grep -Eq '[(](FINISHED|FAILED|CANCELED)[)]$' "$tmp/jobs"; do
        ((SECONDS < deadline)) || die "job did not finish at $endpoint"
        sleep 1
    done
    cat "$tmp/jobs"
    grep -q '(FINISHED)$' "$tmp/jobs" || die "job failed at $endpoint"
done
