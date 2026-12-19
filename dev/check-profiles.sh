#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
log=$(mktemp)
trap 'rm -f "$log"' EXIT
if ./mvnw "$@" -N -Pspark-3.5,spark-4.1 validate >"$log" 2>&1; then
  echo "both Spark profiles were accepted" >&2
  exit 1
fi
grep -F 'Conflicting profiles: spark-3.5 and spark-4.1' "$log"
for line in 3.5 4.1; do
  if [[ $line == 3.5 ]]; then scala=2.12; else scala=2.13; fi
  ./mvnw "$@" -Pspark-"$line" -pl api -am clean package
  test -f "api/target/datatunnel-api-5.0.0-SNAPSHOT-spark-${line}_${scala}.jar"
done
