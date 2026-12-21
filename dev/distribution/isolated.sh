#!/usr/bin/env bash
# Executed inside a fresh Linux container. Never copy build caches to runtime.
set -euo pipefail
for name in python python2 python3 python3.11 pypy pypy3; do
  if command -v "$name" >/dev/null; then echo "Unexpected interpreter $name"; exit 1; fi
done
if find /usr /opt -type f -executable \( -name python -o -name 'python[23]' -o -name 'python[23].[0-9]*' \) | grep .; then exit 1; fi
export SPARK_LOCAL_IP=127.0.0.1
case "$1" in
  build)
    git config --global --add safe.directory "$PWD"
    # strace follows the Kotlin compiler daemon after Maven exits on the 3.5 line.
    ./mvnw -B -ntp -Dkotlin.compiler.daemon=false clean package "-Pspark-$2" -s dev/spark/ci-settings.xml
    bash dev/distribution/check-package.sh "$2"
    grep -F "\"commit\":\"$(git rev-parse HEAD)\"" assembly/target/stage/release.json
    ;;
  runtime)
    test ! -e /src && test ! -e "$HOME/.m2"
    test ! -e /input/pom.xml
    cd /input
    jdk=$(java -XshowSettings:properties -version 2>&1 | awk '/java.specification.version =/ {print $3}')
    digest=$(sha256sum datatunnel-*.tar.gz | cut -d' ' -f1)
    printf '%s %s %s %s' "$(cat revision)" "$2" "$jdk" "$digest" > /proof/identity
    record() { printf '%s %s success\n' "$(cat /proof/identity)" "$1" >> /proof/cases; }
    sha256sum -c datatunnel-*.tar.gz.sha256
    record checksum
    export SPARK_HOME=/spark
    bash first-run.sh /input README.md
    record first-run
    bash smoke.sh /input/datatunnel-*.tar.gz /input/h2.jar
    record smoke
    tmp=$(mktemp -d)
    tar -xzf /input/datatunnel-*.tar.gz -C "$tmp"
    bash /checks/isolation.sh "$tmp"/datatunnel-*
    record isolation
    bash /checks/sql-check.sh "$tmp"/datatunnel-*/bin/datatunnel
    record sql-check
    bash /checks/yarn-control.sh "$tmp"/datatunnel-*/bin/datatunnel
    record yarn-control
    ;;
  *) exit 2 ;;
esac
