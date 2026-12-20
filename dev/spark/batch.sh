#!/usr/bin/env bash
# Disposable loopback databases only. See batch.md for fixture requirements.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cp=$(python3.11 "$here/pack.py" "$1")
shift
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
export SPARK_LOCAL_IP=127.0.0.1
run() {
    local check=$1
    shift
    "$JAVA_HOME/bin/javac" -cp "$cp" -d . "$here/$check.java"
    "$JAVA_HOME/bin/java" --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
        --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
        --add-opens=java.base/java.util=ALL-UNNAMED -cp ".:$cp" "$check" "$@"
}
run BulkChecks "$1" "$2"
run ShardChecks "$1"
run BudgetChecks "$2"
