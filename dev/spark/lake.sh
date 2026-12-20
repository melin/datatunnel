#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cp=$(python3.11 "$here/pack.py" "$1" | tr ':' '\n' | grep -v '/datatunnel-connector-kafka-' | paste -sd: -)
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
export SPARK_LOCAL_IP=127.0.0.1
"$JAVA_HOME/bin/javac" -cp "$cp" -d . "$here/LakeChecks.java"
java=("$JAVA_HOME/bin/java" -Duser.timezone=UTC --add-opens=java.base/sun.nio.ch=ALL-UNNAMED
      --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED
      --add-opens=java.base/java.util=ALL-UNNAMED)
"${java[@]}" -cp ".:$cp:$6" LakeChecks
status=0
"${java[@]}" -cp ".:$cp:$4" LakeChecks "$2" "$3" PAIMON || status=1
"${java[@]}" -cp ".:$cp:$5" LakeChecks "$2" "$3" ICEBERG || status=1
exit "$status"
