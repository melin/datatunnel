#!/usr/bin/env bash
set -euo pipefail
home=$(cd "$1" && pwd)
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cp="$home/lib/cli/*:$home/lib/*"
"$JAVA_HOME/bin/javac" -cp "$cp" -d "$work" dev/distribution/SparkProbe.java
cd "$work"
probe() { "$JAVA_HOME/bin/java" -cp ".:$cp" com.superior.datatunnel.cli.SparkProbe "$home" "$@"; }
deny() { if probe "$@" >error.log 2>&1; then echo "unexpected success"; exit 1; fi; }
probe strict "$work/report"
mkdir -p sandbox/{bin,jars}
ln -s "$SPARK_HOME/bin/spark-submit" sandbox/bin/
for jar in "$SPARK_HOME"/jars/*.jar; do ln -s "$jar" sandbox/jars/; done
export SPARK_HOME="$work/sandbox"
set -- sandbox/jars/spark-core_*.jar
mv "$1" "${1%.jar}9.jar"
deny strict
probe compatible
ln -s "$home"/lib/datatunnel-core-*.jar sandbox/jars/
deny compatible
unlink "$(echo sandbox/jars/datatunnel-core-*.jar)"
mv sandbox/jars/scala-library-*.jar sandbox/jars/scala-library-2.99.1.jar
deny compatible
mv sandbox/jars/scala-library-2.99.1.jar "sandbox/jars/$(basename "$(readlink sandbox/jars/scala-library-2.99.1.jar)")"
mv sandbox/jars/spark-sql_*.jar .
deny compatible
echo 'Spark submit and negative probes passed'
