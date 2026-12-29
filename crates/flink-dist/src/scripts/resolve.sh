resolve_binary() {
    for binary in "$FLINK_BIN_DIR/$program" "$FLINK_HOME/lib/$program"; do
        # bin/flink is itself a wrapper, including when reached via a symlink.
        if [[ -f "$binary" && -x "$binary" && ! "$binary" -ef "${BASH_SOURCE[0]}" ]]; then
            return 0
        fi
    done
    printf 'Cannot find executable %s. Set FLINK_BIN_DIR or install it in %s/lib.\n' \
        "$program" "$FLINK_HOME" >&2
    exit 127
}
