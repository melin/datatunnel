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
  ./mvnw -B -ntp "-Dmaven.repo.local=$repo" "-Pspark-$line" -pl assembly -am clean verify "$@"
  python3.11 dev/spark/pack.py "$out/bundle" --freeze "$line"
  cp=$(python3.11 dev/spark/pack.py "$out/bundle")
  "$JAVA_HOME/bin/java" dev/spark/CheckClasspath.java "$line" "$cp"
  bash dev/spark/check-negative.sh
  python3.11 -B -m unittest discover dev/spark
) 2>&1 | tee "$out/build-$line.log"
