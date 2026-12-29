#!/usr/bin/env bash
# Read-only RM, WebHDFS and NodeManager checks.
set -euo pipefail
die() { printf 'yarn smoke: %s\n' "$*" >&2; exit 2; }
need() { command -v "$1" >/dev/null || die "missing executable $1"; }
dry=0
while (($#)); do
    case "$1" in
        --dry-run) dry=1; shift; continue ;;
        -h|--help)
            cat <<'HELP'
Usage: yarn_native_interop_smoke.sh [--dry-run] [options]
  --rm-url URL --nm-addr HOST:PORT --webhdfs-url URL --transport-mode hrpc|http
  --tls-ca-cert FILE --tls-client-cert FILE --tls-client-key FILE
  --krb5-principal NAME --krb5-keytab FILE
  --hadoop-delegation-token TOKEN --hadoop-token-file-location FILE
  --nm-token-file FILE
Use base URLs. HTTP mode uses the NM web port, hrpc uses its RPC port.
For TOKEN authentication supply an HDTS file containing the NMToken under
the exact host:port alias (--nm-addr), or set YARN_NM_TOKEN_FILE.
Kerberos authenticates curl via SPNEGO. A token file enables a Java YARN CLI check.
Prefer HADOOP_DELEGATION_TOKEN in the environment to avoid shell history.
HELP
            exit 0 ;;
    esac
    [[ $# -ge 2 && -n $2 && $2 != --* ]] || die "missing value for $1"
    case "$1" in
        --rm-url|--yarn-rm-url) YARN_RM_URL=$2 ;;
        --nm-addr|--yarn-nm-addr) YARN_NM_ADDR=$2 ;;
        --webhdfs-url) WEBHDFS_URL=$2 ;;
        --transport-mode|--yarn-transport-mode) YARN_TRANSPORT_MODE=$2 ;;
        --tls-ca-cert|--yarn-tls-ca-cert) YARN_TLS_CA_CERT=$2 ;;
        --tls-client-cert|--yarn-tls-client-cert) YARN_TLS_CLIENT_CERT=$2 ;;
        --tls-client-key|--yarn-tls-client-key) YARN_TLS_CLIENT_KEY=$2 ;;
        --krb5-principal) KRB5_PRINCIPAL=$2 ;;
        --krb5-keytab) KRB5_KEYTAB=$2 ;;
        --hadoop-delegation-token|--delegation-token) HADOOP_DELEGATION_TOKEN=$2 ;;
        --hadoop-token-file-location|--token-file-location) HADOOP_TOKEN_FILE_LOCATION=$2 ;;
        --nm-token-file) YARN_NM_TOKEN_FILE=$2 ;;
        *) die "unknown argument $1" ;;
    esac
    shift 2
done
mode=${YARN_TRANSPORT_MODE:-hrpc}
case "$mode" in
    hrpc) port=8041 ;;
    http) port=8042 ;;
    *) die 'expected hrpc or http' ;;
esac
rm_url=${YARN_RM_URL:-http://127.0.0.1:8088}
fs_url=${WEBHDFS_URL:-http://127.0.0.1:9870}
nm=${YARN_NM_ADDR:-127.0.0.1:$port}
need python3
need curl
python3 - "$rm_url" "$fs_url" "$nm" <<'PY'
import sys, urllib.parse as url
for i, raw in enumerate(sys.argv[1:]):
    u = url.urlsplit('http://'+raw if i == 2 else raw)
    if (u.scheme not in ('http','https') or not u.hostname or u.username is not None
        or u.query or u.fragment or u.port == 0 or any(c.isspace() for c in raw)
        or (i == 2 and (u.path or not u.port))):
        sys.exit("Invalid base URL or NM host:port")
PY
for f in "${YARN_TLS_CA_CERT:-}" "${YARN_TLS_CLIENT_CERT:-}" "${YARN_TLS_CLIENT_KEY:-}" "${KRB5_KEYTAB:-}" "${HADOOP_TOKEN_FILE_LOCATION:-}" "${YARN_NM_TOKEN_FILE:-}"; do
    [[ -z $f || ( -f $f && -r $f && -s $f ) ]] || die "unreadable or empty file $f"
done
[[ -z ${YARN_TLS_CLIENT_CERT:-} && -z ${YARN_TLS_CLIENT_KEY:-} || -n ${YARN_TLS_CLIENT_CERT:-} && -n ${YARN_TLS_CLIENT_KEY:-} ]] || die 'client cert and key must be paired'
[[ -z ${KRB5_PRINCIPAL:-} && -z ${KRB5_KEYTAB:-} || -n ${KRB5_PRINCIPAL:-} && -n ${KRB5_KEYTAB:-} ]] || die 'principal and keytab must be paired'
umask 077
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
http=(curl -q --silent --show-error --fail --max-time 15 --connect-timeout 5 --header 'Accept: application/json')
[[ -z ${YARN_TLS_CA_CERT:-} ]] || http+=(--cacert "$YARN_TLS_CA_CERT")
[[ -z ${YARN_TLS_CLIENT_CERT:-} ]] || http+=(--cert "$YARN_TLS_CLIENT_CERT" --key "$YARN_TLS_CLIENT_KEY")
if [[ -n ${KRB5_PRINCIPAL:-} ]]; then
    need kinit
    export KRB5CCNAME="FILE:$tmp/ccache"
    ((dry)) || kinit -kt "$KRB5_KEYTAB" "$KRB5_PRINCIPAL"
    http+=(--negotiate -u :)
fi
if [[ -n ${HADOOP_TOKEN_FILE_LOCATION:-} ]]; then
    need yarn
    export HADOOP_TOKEN_FILE_LOCATION
    echo 'yarn node -list (Hadoop token storage)'
    ((dry)) || yarn node -list
fi
if [[ -n ${HADOOP_DELEGATION_TOKEN:-} ]]; then
    [[ $HADOOP_DELEGATION_TOKEN != *[[:space:]]* ]] || die 'invalid token'
    printf 'X-Hadoop-Delegation-Token: %s\n' "$HADOOP_DELEGATION_TOKEN" > "$tmp/header"
    printf '%s' "$HADOOP_DELEGATION_TOKEN" > "$tmp/token"
    http+=(--header "@$tmp/header" --get --data-urlencode "delegation@$tmp/token")
fi
probe() {
    local cmd=("${http[@]}" "$1")
    printf 'GET %s\n' "$1"
    ((dry)) || "${cmd[@]}" | python3 -c 'import json,sys
if sys.argv[1] not in json.load(sys.stdin): sys.exit("Unexpected response")' "$2"
}
probe "${rm_url%/}/ws/v1/cluster/info" clusterInfo
probe "${fs_url%/}/webhdfs/v1/?op=GETFILESTATUS" FileStatus
if [[ $mode == http ]]; then
    probe "${rm_url%%:*}://$nm/ws/v1/node/info" nodeInfo
else
    root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
    target=${CARGO_TARGET_DIR:-/tmp/flink-m11s3-it-target}
    [[ $target = /* ]] || target=$PWD/$target
    need /home/box/.cargo/bin/cargo
    need /home/box/.cargo/bin/rustc
    (cd "$root" && /home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu build --locked --offline --lib -p flink-yarn -p tokio --target-dir "$target")
    /home/box/.cargo/bin/rustc +1.85.1-x86_64-unknown-linux-gnu --edition=2021 -Dwarnings \
        -L "dependency=$target/debug/deps" --extern "flink_yarn=$target/debug/libflink_yarn.rlib" \
        --extern "tokio=$target/debug/libtokio.rlib" -o "$tmp/nm-probe" - <<'RS'
use flink_yarn::{
    ipc::{GetContainerStatusesRequestProto, HrpcConfig}, HadoopCredentials,
    HrpcAuthConfig, NativeYarnNodeManagerClient, SaslQop,
};
#[tokio::main(flavor="current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let node = std::env::args().nth(1).unwrap();
    let user = std::env::var("HADOOP_USER_NAME").or_else(|_| std::env::var("USER"))?;
    let rpc = HrpcConfig::simple(user);
    let nm = if let Some(path) = std::env::args_os().nth(2) {
        let hdts = HadoopCredentials::read_token_storage(&std::fs::read(path)?)?;
        let token = hdts.get_token(&node).filter(|t| t.kind == "NMToken")
            .ok_or("missing NMToken for the specified NodeManager")?;
        let auth = HrpcAuthConfig::token(token.clone(), SaslQop::Auth);
        NativeYarnNodeManagerClient::with_config(rpc.with_auth(auth))
    } else {
        NativeYarnNodeManagerClient::new(rpc)
    };
    let reply = nm.get_container_statuses(&node, &GetContainerStatusesRequestProto::default()).await?;
    nm.shutdown().await;
    assert!(reply.failed_requests.is_empty() && reply.status.is_empty());
    Ok(())
}
RS
    [[ -x $tmp/nm-probe ]] || die 'missing native NM probe'
    auth=SIMPLE
    args=("$nm")
    if [[ -n ${YARN_NM_TOKEN_FILE:-} ]]; then
        auth=TOKEN
        args+=("$YARN_NM_TOKEN_FILE")
    fi
    printf 'hrpc v9 %s getContainerStatuses([]) %s\n' "$auth" "$nm"
    ((dry)) || "$tmp/nm-probe" "${args[@]}"
fi
if ((dry)); then echo 'dry-run OK (offline)'; else echo 'YARN smoke OK'; fi
