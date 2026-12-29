#!/usr/bin/env bash
set -euo pipefail

unset CDPATH
script_path=${BASH_SOURCE[0]}
while [[ -L "$script_path" ]]; do
    link=$(readlink "$script_path")
    if [[ $link == /* ]]; then
        script_path=$link
    else
        script_path=$(dirname -- "$script_path")/$link
    fi
done
script_dir=$(cd -- "$(dirname -- "$script_path")" && pwd -P)
export FLINK_HOME="${FLINK_HOME:-$(cd -- "$script_dir/.." && pwd -P)}"
export FLINK_BIN_DIR="${FLINK_BIN_DIR:-$FLINK_HOME/bin}"
export FLINK_CONF_DIR="${FLINK_CONF_DIR:-$FLINK_HOME/conf}"
export FLINK_LOG_DIR="${FLINK_LOG_DIR:-$FLINK_HOME/log}"
export FLINK_PID_DIR="${FLINK_PID_DIR:-$FLINK_LOG_DIR}"
