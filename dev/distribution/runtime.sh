#!/usr/bin/env bash
# Get the official JVM files only. No pip, interpreter or Python environment.
set -euo pipefail
case "$1" in
  3.5)
    v=3.5.8
    path=80/5a/3806f44eb47387e8af803508cdd6bbc0df784febf4dc010700be04a1ff89
    digest=54cca0767b21b40e3953ad1d30f8601c53abf9cbda763653289cdcfcac52313c ;;
  4.1)
    v=4.1.2
    path=5e/71/4dd20c69332a2a4bf7ece8a655c9da98e4bd9b6bcea235349c1a00399d57
    digest=fa5d6159f700d0990a07f4f62df1b7449401dccee9cd7d5d6df8957530841602 ;;
  *) exit 2 ;;
esac
mkdir -p "$2"
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
curl -fsSL --retry 3 "https://files.pythonhosted.org/packages/$path/pyspark-$v.tar.gz" -o "$tmp/spark.tgz"
echo "$digest  $tmp/spark.tgz" | sha256sum -c -
tar xzf "$tmp/spark.tgz" --strip-components=2 -C "$2" "pyspark-$v/deps/bin" "pyspark-$v/deps/jars"
curl -fsSL --retry 3 'https://repo.maven.apache.org/maven2/com/h2database/h2/2.3.232/h2-2.3.232.jar' -o "$3/h2.jar"
echo "8dae62d22db8982c3dcb3826edb9c727c5d302063a67eef7d63d82de401f07d3  $3/h2.jar" | sha256sum -c -
