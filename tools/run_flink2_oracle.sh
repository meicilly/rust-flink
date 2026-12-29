#!/usr/bin/env bash
# Run the bounded example in an isolated local Flink JVM for each execution mode.
set -euo pipefail
tools=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
source "$tools/env.sh"
export LC_ALL=C
work=$(mktemp -d "$tools/.flink2-oracle.XXXXXXXX")
trap 'rm -r -- "$work"' EXIT
export FLINK_LOG_DIR="$work"
export JVM_ARGS="${JVM_ARGS:-} -Djava.io.tmpdir=$work -Duser.language=en -Duser.country=US"

flink="$FLINK_HOME/bin/flink"
jar="$FLINK_HOME/examples/streaming/WordCount.jar"
version=$("$flink" --version)
echo "$version"
[[ $version == "Version: 2.0.0,"* ]] || { echo "Expected Apache Flink 2.0.0" >&2; exit 1; }

for mode in BATCH STREAMING; do
    "$flink" run -t local -p 1 -Drest.bind-port=0 -Drest.port=0 -Dio.tmp.dirs="$work" \
        "$jar" --execution-mode "$mode" --input "$tools/wordcount_golden_input.txt" \
        --output "$work/$mode"

    # With one sink writer, part numbers preserve the order of updates across rolls.
    # Reject duplicate batch rows and skipped/repeated streaming updates before
    # comparing the final counts to the same fixture included by golden.rs.
    find "$work/$mode" -type f -name 'part-*' -print0 | sort -zV | xargs -0 -r cat |
        awk -F '[(),]' -v mode="$mode" '
            !/^\([a-z0-9_]+,[1-9][0-9]*\)$/ ||
            (mode == "BATCH" && ($2 in counts)) ||
            (mode == "STREAMING" && $3 != counts[$2] + 1) {
                print mode " invalid WordCount row " NR ": " $0 > "/dev/stderr"
                exit 1
            }
            { counts[$2] = $3 }
            END { for (word in counts) printf "%s\t%s\n", word, counts[word] }
        ' | sort > "$work/$mode.tsv"
    diff -u "$tools/wordcount_golden_expected.tsv" "$work/$mode.tsv"
    echo "$mode WordCount matches the M1 golden counts."
done
