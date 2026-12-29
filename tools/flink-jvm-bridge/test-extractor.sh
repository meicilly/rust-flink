#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
./build.sh
jdk="$(cd ../jdk/bin && pwd)"
flink="$(cd ../flink-2.0.0/lib && pwd)/*"
bridge="$PWD/flink-jvm-bridge.jar"
tests="$PWD/src/test/java"
work=$(mktemp -d "${TMPDIR:-/tmp}/flink-extractor.XXXXXXXX")
trap 'rm -r -- "$work"' EXIT
cd "$work"

"$jdk/javac" -encoding UTF-8 -cp "$flink" -d native "$tests/example/NativeExample.java"
"$jdk/javac" -encoding UTF-8 -cp "$flink" -d custom "$tests/example/CustomUdfExample.java"
"$jdk/javac" -encoding UTF-8 -cp "$flink:native" -d extra "$tests/example/ExtraExamples.java"
"$jdk/javac" -encoding UTF-8 -cp "$flink" -d advanced "$tests/example/"{Advanced,Typed}Example.java
"$jdk/jar" --create --file native_example.jar --main-class example.NativeExample -C native .
"$jdk/jar" --create --file custom_udf_example.jar --main-class example.CustomUdfExample -C custom .
"$jdk/jar" --create --file extra.jar --main-class example.ExtraExamples -C extra . -C native .
"$jdk/jar" --create --file advanced.jar --main-class example.AdvancedExample -C advanced .
"$jdk/jar" --create --file missing-main.jar -C native .
printf 'program-class: example.NativeExample\n' > program.mf
"$jdk/jar" --create --file program.jar --manifest program.mf -C native .
printf 'broken ZIP' > corrupt.jar
ln -s custom_udf_example.jar alias.jar

extract() {
    "$jdk/java" -Xms64m -Xmx192m -cp "$bridge:$flink" \
        org.apache.flink.rustbridge.JarGraphExtractorMain "$@"
}

expect_failure() {
    local message=$1
    shift
    if extract "$@" --out unexpected.json > received.out 2> received.err; then
        echo "Unexpected success for $*" >&2
        exit 1
    fi
    if ! grep -Fq -- "$message" received.err || [[ -s received.out || -e unexpected.json ]]; then
        cat received.err >&2
        exit 1
    fi
    echo "Expected failure for $*"
}

extract --jar native_example.jar --parallelism 3 --args 'A B' 你好 --option --out native.json
extract --jar native_example.jar --parallelism 3 --args 'A B' 你好 --option -- --out repeat.json
extract --jar native_example.jar > stdout.json
extract --jar missing-main.jar --class example.NativeExample --out explicit.json -- --out '' --
extract --jar missing-main.jar --class example.NativeExample --arg --out --arg '' --arg -- --out literals.json
cmp explicit.json literals.json
extract --jar program.jar --args single --out program.json
extract --jar alias.jar --parallelism 2 --arg 8 --arg 19 --out custom.json
for mode in keyed files window collect sql sql-udf; do
    extract --jar extra.jar --arg "$mode" --out "$mode.json"
done
extract --jar advanced.jar --out advanced.json
extract --jar advanced.jar --arg sql --out scalar.json

expect_failure 'JAR/ZIP' --jar corrupt.jar
expect_failure 'not found' --jar absent.jar
expect_failure 'Main-Class' --jar missing-main.jar
expect_failure 'example.Missing' --jar native_example.jar --class example.Missing
expect_failure 'user exception before submission' --jar extra.jar --arg fail
expect_failure 'user exception after submission' --jar extra.jar --arg late
expect_failure 'execute()' --jar extra.jar --arg empty
expect_failure 'Invalid --parallelism' --jar native_example.jar --parallelism 0

cp_checks="$bridge:$flink:custom_udf_example.jar:extra.jar:advanced.jar"
"$jdk/javac" -encoding UTF-8 -cp "$cp_checks" -d checks \
    "$tests/org/apache/flink/rustbridge/ExtractorChecks.java"
"$jdk/java" -Xms64m -Xmx192m -ea -cp "checks:$cp_checks" org.apache.flink.rustbridge.ExtractorChecks
echo 'Extractor checks passed'
