#!/usr/bin/env bash
# Use only disposable local instances containing a pre-created m5 database.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cp=$(python3.11 "$here/pack.py" "$1")
: "${M5_OLAP_ADAPTERS:?classpath for both DataTunnel adapters}"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
export SPARK_LOCAL_IP=127.0.0.1
cp="$cp:$M5_OLAP_ADAPTERS"
"$JAVA_HOME/bin/javac" -cp "$cp" -d . "$here/OlapChecks.java"
status=0
for vendor in DORIS STARROCKS; do
    for direction in read write; do
        (
            for key in USER PASSWORD QUERY_PORT HTTP_PORT RUNTIME; do
                ref="${vendor}_$key"
                if [[ -z ${!ref:-} ]]; then
                    echo "BLOCKED $vendor $direction missing $ref"
                    exit 1
                fi
                export "M5_$key=${!ref}"
            done
            "$JAVA_HOME/bin/java" --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED \
                --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED \
                -cp ".:$cp:$M5_RUNTIME" OlapChecks "$vendor" "$direction" || {
                echo "FAIL $vendor $direction"
                exit 1
            }
        ) || status=1
    done
done
exit "$status"
