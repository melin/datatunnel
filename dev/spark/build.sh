#!/usr/bin/env bash
# Run once per clean checkout. Additional arguments are passed to the Maven wrapper.
set -euo pipefail
line=$1
out=$2
repo=$3
shift 3
case "$line" in
  3.5|4.1) ;;
  *) echo "Unknown Spark line: $line" >&2; exit 2 ;;
esac
mkdir -p "$out"
export SPARK_LOCAL_IP=127.0.0.1
(
  git rev-parse HEAD
  "$JAVA_HOME/bin/java" -version
  # Retry only distribution downloads. Never rerun a failed build or checksum check.
  for attempt in 1 2 3; do
    if ./mvnw --version >"$out/wrapper.log" 2>&1; then
      cat "$out/wrapper.log"
      break
    else
      status=$?
      cat "$out/wrapper.log" >&2
      if [[ $attempt == 3 ]] || ! grep -Eq '^(wget|curl): Failed to fetch ' "$out/wrapper.log"; then
        exit "$status"
      fi
      sleep "$((attempt * 10))"
    fi
  done
  ./mvnw -B "-Dmaven.repo.local=$repo" "-Pspark-$line" -pl assembly -am clean verify "$@"
  python3.11 dev/spark/pack.py "$out/bundle" --freeze "$line"
  cp=$(python3.11 dev/spark/pack.py "$out/bundle")
  "$JAVA_HOME/bin/java" dev/spark/CheckClasspath.java "$line" "$cp"
  bash dev/spark/check-negative.sh
  python3.11 -B -m unittest discover dev/spark
) 2>&1 | tee "$out/build-$line.log"
