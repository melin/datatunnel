#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
jar=$1
cp=$2
home=$3
mkdir -p "$home/connectors"
mkdir "$home/connectors/sample"
installed="$home/connectors/sample/sample.jar"
cp "$jar" "$installed"
mkdir -p "$home/tests"
"$JAVA_HOME/bin/javac" -proc:none -cp "$cp" -d "$home/tests" "$here/SourceTck.java"
java=("$JAVA_HOME/bin/java" --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED)
for case_name in missing malformed; do
  root="$home/$case_name"
  mkdir -p "$root/META-INF/services"
  if [[ "$case_name" == malformed ]]; then
    echo demo.Unavailable > "$root/META-INF/services/com.superior.datatunnel.api.ConnectorProvider"
    reason="Cannot load connector or dependency"
  else
    reason="Missing connector descriptor"
  fi
  "$JAVA_HOME/bin/jar" cf "$root/broken.jar" -C "$root" META-INF
  if "${java[@]}" -cp "$home/tests:$root/broken.jar:$cp" SourceTck "$root/broken.jar" sample > "$root/result" 2>&1; then
    exit 1
  fi
  grep -q "$reason" "$root/result" || { cat "$root/result"; exit 1; }
done
"${java[@]}" -cp "$home/tests:$installed:$cp" SourceTck "$installed" sample
