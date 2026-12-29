result=0
"$script_dir/taskmanager.sh" stop || result=$?
"$script_dir/jobmanager.sh" stop || result=$?
exit "$result"
