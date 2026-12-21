#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cp=$(python3.11 "$root/dev/spark/pack.py" "$1")
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
export SPARK_LOCAL_IP=127.0.0.1
"$JAVA_HOME/bin/javac" -cp "$cp" -d . "$root/dev/docs/DocExamples.java"
"$JAVA_HOME/bin/java" --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
  --add-opens=java.base/java.util=ALL-UNNAMED -cp ".:$cp" com.superior.datatunnel.core.DocExamples "$root/examples/sql"
