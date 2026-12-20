#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
cd "$tmp"
echo 'public class Fixture {}' >Fixture.java
"$JAVA_HOME/bin/javac" --release 17 Fixture.java
"$JAVA_HOME/bin/jar" cf incompatible-java.jar Fixture.class
"$JAVA_HOME/bin/javac" --release 11 Fixture.java
"$JAVA_HOME/bin/jar" cf cross_2.13-1.jar Fixture.class
"$JAVA_HOME/bin/jar" cf datatunnel-core-test-spark-4.1_2.13.jar Fixture.class
if "$JAVA_HOME/bin/java" "$here/CheckClasspath.java" 3.5 \
    'incompatible-java.jar:cross_2.13-1.jar:datatunnel-core-test-spark-4.1_2.13.jar' >log 2>&1; then
  echo 'accepted incompatible classes' >&2
  exit 1
fi
grep -F 'incompatible-java.jar Fixture.class major=61' log
grep -F 'cross_2.13-1.jar expected Scala 2.12' log
grep -F 'datatunnel-core-test-spark-4.1_2.13.jar wrong DataTunnel profile' log
