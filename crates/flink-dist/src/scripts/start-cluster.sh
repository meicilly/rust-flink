jobmanager="$script_dir/jobmanager.sh"
taskmanager="$script_dir/taskmanager.sh"
started_jobmanager=false
if ! "$jobmanager" status >/dev/null; then
    "$jobmanager" start "$@"
    started_jobmanager=true
fi
if ! "$taskmanager" start "$@"; then
    # Only roll back a JobManager started by this invocation.
    if [[ $started_jobmanager == true ]]; then "$jobmanager" stop; fi
    exit 1
fi
