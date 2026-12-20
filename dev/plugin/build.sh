#!/usr/bin/env bash
set -euo pipefail
line=$1
api=$2
spark=$3
dest=$4
here=$(cd "$(dirname "$0")" && pwd)
case "$line" in
  3.5) scala=2.12 ;;
  4.1) scala=2.13 ;;
  *) echo "Unknown Spark line $line" >&2; exit 1 ;;
esac
[[ $(basename "$api") == datatunnel-api-*-spark-"${line}_${scala}".jar ]] || exit 2
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
printf 'package demo; final class Target { static final String SPARK="%s", SCALA="%s"; }\n' "$line" "$scala" > "$work/Target.java"
"$JAVA_HOME/bin/javac" -proc:none -cp "$api:$spark/*" -d "$work/classes" "$work/Target.java" "$here/src/demo/Sample.java"
mkdir -p "$dest"
"$JAVA_HOME/bin/jar" cf "$dest/sample.jar" -C "$work/classes" . -C "$here/resources" .
