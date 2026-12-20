#!/usr/bin/env bash
set -euo pipefail
: "${DT_CP:?absolute Spark and DataTunnel classpath}"
here=$(cd "$(dirname "$0")" && pwd)
out=$(mkdir "$1" && cd "$1" && pwd)
tmp=$(mktemp -d)
id=
cleanup() {
  if [[ -n "$id" ]]; then docker stop -t 5 "$id" >/dev/null; fi
  rm -rf -- "$tmp"
}
trap cleanup EXIT
cd "$tmp"
export SPARK_LOCAL_IP=127.0.0.1
"$JAVA_HOME/bin/javac" -cp "$DT_CP" -d . "$here/Baseline.java"
id=$(docker run -d --rm --cpus=2 --memory=2g -p 127.0.0.1::5432 -e POSTGRES_HOST_AUTH_METHOD=trust \
  postgres:16 -c log_connections=on -c log_disconnections=on -c log_min_duration_statement=0 \
  -c log_parameter_max_length=0 -c 'log_line_prefix=%m [%p] ')
port=$(docker port "$id" 5432/tcp | cut -d: -f2)
for i in {1..60}; do
  if docker exec "$id" pg_isready -h 127.0.0.1 -U postgres -q; then break; fi
  sleep 1
done
docker exec "$id" pg_isready -h 127.0.0.1 -U postgres -q
cpu_snapshot() {
  docker exec "$id" cat /sys/fs/cgroup/cpu.stat >"$out/cpu-$1.txt"
}
jvm=()
if [[ ${DT_DIAGNOSTICS:-0} == 1 ]]; then
  cpu_snapshot before
  jvm+=("-Xlog:gc:file=$out/gc.log:uptime,level,tags")
fi
"$JAVA_HOME/bin/java" ${jvm[@]+"${jvm[@]}"} -Xmx2g --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED -cp ".:$DT_CP" Baseline "$port" >"$out/spark.log" 2>&1
if [[ ${DT_DIAGNOSTICS:-0} == 1 ]]; then cpu_snapshot after; fi
docker logs "$id" >"$out/postgres.log" 2>&1
grep '^RESULT ' "$out/spark.log" >"$out/results.txt"
