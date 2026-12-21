#!/usr/bin/env bash
# One private master and worker, no external service, no existing cluster configuration.
set -euo pipefail
home=$(cd "$1" && pwd)
src=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait || true
  rm -rf -- "$tmp"
}
trap cleanup EXIT
cd "$tmp"
export SPARK_LOCAL_IP=127.0.0.1 SPARK_LOCAL_HOSTNAME=127.0.0.1
export SPARK_CONF_DIR=$tmp/conf DATATUNNEL_CONNECTORS_DIR=$tmp/plugins DATATUNNEL_HOME=$home
unset HADOOP_CONF_DIR YARN_CONF_DIR DATATUNNEL_CONF_DIR SPARK_MASTER_HOST
mkdir conf classes
printf '%s\n' 'spark.ui.enabled false' 'spark.driver.host 127.0.0.1' 'spark.driver.bindAddress 127.0.0.1' >conf/spark-defaults.conf
export SPARK_MASTER_OPTS="-Dspark.master.rest.enabled=false"
start() {
  log=$1 pattern=$2
  shift 2
  "$SPARK_HOME/bin/spark-class" "$@" >"$log" 2>&1 &
  pids+=("$!")
  for i in {1..90}; do
    if grep -q "$pattern" "$log"; then return; fi
    sleep 1
  done
  tail -20 "$log"; exit 1
}
start master 'Starting Spark master at' org.apache.spark.deploy.master.Master --host 127.0.0.1 --port 0 --webui-port 0
url=$(grep -Eo 'spark://127\.0\.0\.1:[0-9]+' master | head -1)
start worker 'Successfully registered' org.apache.spark.deploy.worker.Worker --host 127.0.0.1 --port 0 --webui-port 0 --work-dir "$tmp/work" --cores 1 --memory 2g "$url"
cli=$home/bin/datatunnel
if [[ -n ${2:-} ]]; then
  "$cli" plugins install "$2"
  "$cli" plugins activate hive "$3"
fi
echo test >fixture.txt
"$cli" sql --master "$url" --deploy-mode client --files "$tmp/fixture.txt" -f "$home/examples/sql/quick-start.sql" >result
tr -d ' ' <result |grep -F '|1|10.20|'
"$JAVA_HOME/bin/javac" -proc:none -cp "$home/lib/*:$SPARK_HOME/jars/*" -d classes "$src/ResourceProbe.java"
"$JAVA_HOME/bin/jar" cf probe.jar -C classes .
jars=("$home"/lib/*.jar)
IFS=,
"$SPARK_HOME/bin/spark-submit" --master "$url" --jars "${jars[*]}" --class com.superior.datatunnel.core.ResourceProbe probe.jar
