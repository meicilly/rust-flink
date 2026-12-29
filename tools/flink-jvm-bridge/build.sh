#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

if [[ -x ../jdk/bin/javac && -x ../jdk/bin/jar ]]; then
    export JAVA_HOME="$(cd ../jdk && pwd)"
elif [[ -z ${JAVA_HOME:-} || ! -x $JAVA_HOME/bin/javac || ! -x $JAVA_HOME/bin/jar ]]; then
    JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")"
    export JAVA_HOME
fi
jdk="$JAVA_HOME/bin"
if [[ -d ../flink-2.0.0/lib ]]; then
    FLINK_LIB="$PWD/../flink-2.0.0/lib"
fi
if [[ ! -x $jdk/javac || ! -x $jdk/jar || ! -d ${FLINK_LIB:-} ]]; then
    echo "Expected a JDK with javac and jar in $jdk and Flink libraries in ${FLINK_LIB:-../flink-2.0.0/lib}" >&2
    exit 1
fi

mkdir -p build
work=$(mktemp -d build/flink-jvm-bridge-classes.XXXXXXXX)
trap 'rm -r -- "$work"' EXIT

mkdir "$work/classes"
mapfile -d '' -t sources < <(find src/main/java -name '*.java' -print0 | sort -z)
"$jdk/javac" --release 17 -encoding UTF-8 -cp "$FLINK_LIB/*" -d "$work/classes" "${sources[@]}"
if [[ -d src/main/resources ]]; then
    cp -R src/main/resources/. "$work/classes/"
fi
"$jdk/jar" --create --file "$work/flink-jvm-bridge.jar" -C "$work/classes" .
# Track 2 also consumes build/classes. Package the clean staging tree so stale
# local classes cannot leak into the shared Track 1 / Track 2 JAR.
mkdir -p build/classes
cp -R "$work/classes/." build/classes/
mv -f "$work/flink-jvm-bridge.jar" flink-jvm-bridge.jar
