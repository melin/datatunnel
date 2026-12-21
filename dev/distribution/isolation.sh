#!/usr/bin/env bash
# Run with a JDK, an external Spark and an unpacked distribution.
set -euo pipefail
if ! command -v sha256sum >/dev/null; then sha256sum() { shasum -a 256 "$@"; }; fi
home=$(cd "$1" && pwd)
dir=$(mktemp -d)
trap 'rm -rf -- "$dir"' EXIT
cp="$SPARK_HOME/jars/*:$home/lib/*"
mkdir "$dir/main"
"$JAVA_HOME/bin/javac" -proc:none -cp "$cp" -d "$dir/main" "$(dirname "$0")/IsolationProbe.java"
cd "$dir"
"$JAVA_HOME/bin/jar" cf probe.jar -C main .
refs=()
files=()
for m in hive log;do
  mkdir "$m"
  printf 'package sample;public class Dependency{public static String version(){return "%s";}}' "$m" >Dependency.java
  "$JAVA_HOME/bin/javac" -d "$m" Dependency.java
  "$JAVA_HOME/bin/jar" cf "$m.jar" -C "$m" .
  for f in "$home/connectors/$m"/*.jar "$m.jar";do
    hash=$(sha256sum "$f" |cut -c1-64)
    cp "$f" "dt-$m-$hash.jar"
    refs+=("$m:$hash")
    files+=("$dir/dt-$m-$hash.jar")
  done
done
jars=("$home"/lib/*.jar)
IFS=,
export SPARK_LOCAL_IP=127.0.0.1
"$SPARK_HOME/bin/spark-submit" --master 'local[2]' --conf spark.ui.enabled=false \
  --conf spark.plugins=com.superior.datatunnel.common.util.TaskModules \
  --conf "spark.datatunnel.modules=${refs[*]}" --jars "${jars[*]}" --files "${files[*]}" --class IsolationProbe probe.jar
