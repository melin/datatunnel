#!/usr/bin/env bash
# Run only with a disposable database and a table-creation account.
set -euo pipefail
: "${M5_USER:?}" "${M5_PASSWORD:?}"
here=$(cd "$(dirname "$0")" && pwd)
cp=$(python3.11 "$here/pack.py" "$1")
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
export SPARK_LOCAL_IP=127.0.0.1
"$JAVA_HOME/bin/javac" -cp "$cp" -d . "$here/DialectChecks.java"
"$JAVA_HOME/bin/java" --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED \
    --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED \
    -cp ".:$cp" DialectChecks "$2" "$3"
