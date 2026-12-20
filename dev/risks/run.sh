#!/usr/bin/env bash
set -euo pipefail
: "${DT_CP:?absolute Spark, distribution and connector classpath required}"
case ${1:-} in
  Overwrite|Metrics|OracleBounds|KafkaReplay|IcebergReplay) ;;
  *) echo "Choose Overwrite, Metrics, OracleBounds, KafkaReplay or IcebergReplay" >&2; exit 2 ;;
esac
here=$(cd "$(dirname "$0")" && pwd)
dir=$(mktemp -d)
container=
cleanup() {
  if [[ -n "$container" ]]; then docker stop -t 5 "$container" >/dev/null; fi
  rm -rf -- "$dir"
}
trap cleanup EXIT
cd "$dir"
export SPARK_LOCAL_IP=127.0.0.1
export PATH="$JAVA_HOME/bin:$PATH"
javac -cp "$DT_CP" -d . "$here/$1.java"
port=0
case "$1" in
  Overwrite)
    container=$(docker run --rm -d -p 127.0.0.1::5432 -e POSTGRES_HOST_AUTH_METHOD=trust postgres:16)
    port=$(docker port "$container" 5432/tcp | cut -d: -f2)
    ;;
  KafkaReplay)
    port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
    container=$(docker run --rm -d -p "127.0.0.1:$port:9092" \
      -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://127.0.0.1:$port" \
      -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
      -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
      -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
      -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 apache/kafka:3.9.2)
    ;;
  OracleBounds)
    export ORACLE_PASSWORD="Dt$(openssl rand -hex 12)"
    export APP_USER_PASSWORD="Dt$(openssl rand -hex 12)"
    container=$(docker run --rm -d -p 127.0.0.1::1521 -e ORACLE_PASSWORD -e APP_USER=DT_READER -e APP_USER_PASSWORD gvenzl/oracle-free:23-slim-faststart)
    port=$(docker port "$container" 1521/tcp | cut -d: -f2)
    for i in {1..120}; do
      if docker logs "$container" 2>&1 | grep 'DATABASE IS READY TO USE' >/dev/null; then break; fi
      sleep 2
    done
    ;;
esac
run_java() {
  java --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED -cp ".:$DT_CP" "$1" "$port"
}
if [[ $1 == Metrics ]]; then
  run_java "$@" 2>&1 | tee metrics.log
  # Reproduction only. A change in output requires reassessing the baseline.
  [[ $(grep -Fc 'DataTunnelExprCommand: execution metrics:[]' metrics.log) == 4 ]]
else
  run_java "$@"
fi
