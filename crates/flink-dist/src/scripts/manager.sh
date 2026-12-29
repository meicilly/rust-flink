action=${1:-}
case "$action" in
    start|start-foreground)
        shift
        resolve_binary
        args=(--serve)
        # Native cluster bootstrap takes an optional positional TOML file.
        if [[ -f "$FLINK_CONF_DIR/config.toml" && ( $# == 0 || $1 == -* ) ]]; then
            args+=("$FLINK_CONF_DIR/config.toml")
        fi
        args+=("$@")
        if [[ $action == start-foreground ]]; then
            exec "$binary" "${args[@]}"
        fi
        ;;
    stop|stop-all|status) ;;
    *) echo "Usage: ${0##*/} {start|start-foreground|stop|stop-all|status} [args...]" >&2; exit 2 ;;
esac

pid_file="$FLINK_PID_DIR/$program.pid"
log_file="$FLINK_LOG_DIR/$program.log"

# Check birth time as well as PID so a stale file cannot stop a recycled PID.
start_time() {
    local info
    [[ $1 =~ ^[1-9][0-9]{0,8}$ ]] || return 1
    info=$(LC_ALL=C TZ=UTC ps -p "$1" -o lstart= -o stat= 2>/dev/null) || return 1
    [[ ${info##* } != Z* ]] || return 1
    printf '%s\n' "${info% *}"
}

running() {
    local recorded current
    [[ -f "$pid_file" && -f "$pid_file.start" ]] || return 1
    read -r pid < "$pid_file" || return 1
    [[ $pid != 1 ]] || return 1
    read -r recorded < "$pid_file.start" || return 1
    current=$(start_time "$pid") && [[ -n $recorded && $current == "$recorded" ]]
}

# Fail before changing PID files or launching a process if ps is unavailable.
if ! start_time "$$" >/dev/null; then
    echo "Manager scripts require ps with lstart and stat support" >&2
    exit 2
fi

if [[ $action == status ]]; then
    if running; then echo "$program is running (pid $pid)"; exit 0; fi
    echo "$program is stopped"
    exit 1
fi

mkdir -p -- "$FLINK_PID_DIR"
if ! mkdir -- "$pid_file.lock" 2>/dev/null; then
    echo "Cannot lock $pid_file, another operation may be running" >&2
    exit 1
fi
trap 'rmdir -- "$pid_file.lock"' EXIT

if running; then
    if [[ $action == start ]]; then
        echo "$program is already running (pid $pid)"
        exit 0
    fi
    kill -TERM "$pid" || ! running
    for ((i=0; i<100; i++)); do
        if ! running; then break; fi
        sleep 0.1
    done
    if running; then
        echo "$program (pid $pid) did not stop within 10 seconds" >&2
        exit 1
    fi
fi
rm -f -- "$pid_file" "$pid_file.start"
if [[ $action != start ]]; then exit 0; fi

mkdir -p -- "$FLINK_LOG_DIR"
nohup "$binary" "${args[@]}" </dev/null >>"$log_file" 2>&1 &
pid=$!
sleep 0.1
if ! started=$(start_time "$pid"); then
    kill -TERM "$pid" 2>/dev/null || true
    echo "$program failed to start. See $log_file" >&2
    exit 1
fi
if ! printf '%s\n' "$started" >"$pid_file.start" || ! printf '%s\n' "$pid" >"$pid_file"; then
    kill -TERM "$pid" || true
    rm -f -- "$pid_file" "$pid_file.start"
    exit 1
fi
echo "Started $program (pid $pid)"
