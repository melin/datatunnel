#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cp=$(python3.11 "$here/pack.py" "$1")
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
export SPARK_LOCAL_IP=127.0.0.1
if [[ $2 == s3a://* ]]; then
    : "${M5_ENDPOINT:?}" "${M5_ACCESS:?}" "${M5_SECRET:?}"
    if [[ -n ${M5_S3_CP:-} ]]; then cp="$cp:$M5_S3_CP"; fi
fi
"$JAVA_HOME/bin/javac" -cp "$cp" -d . "$here/StorageChecks.java"
"$JAVA_HOME/bin/java" --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED \
    --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED \
    -cp ".:$cp" StorageChecks "${@:2}"
