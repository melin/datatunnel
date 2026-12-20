#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
bundle=$1
cp=$2
api=$3
common=$4
mkdir -p drivers/META-INF/services
cd drivers
echo 'DriverChecks$Dialect' > META-INF/services/com.superior.datatunnel.api.JdbcDialectProvider
export SPARK_HOME=$PWD/home SPARK_LOCAL_IP=127.0.0.1
mkdir -p "$SPARK_HOME"/{conf,work}
mkdir -p "$SPARK_HOME/jars"
for item in "$bundle"/spark/*.jar; do
  case "$item" in
    */h2-*.jar) continue ;;
    */scala-library-2.12*) export SPARK_SCALA_VERSION=2.12 ;;
    */scala-library-2.13*) export SPARK_SCALA_VERSION=2.13 ;;
  esac
  ln -s "$item" "$SPARK_HOME/jars/"
done
cp=$(printf '%s' "$cp" | tr ':' '\n' | grep -v '/h2-' | paste -sd : -)
"$JAVA_HOME/bin/javac" -proc:none -cp "$cp" -d . "$here/DriverChecks.java"
"$JAVA_HOME/bin/java" -XX:ActiveProcessorCount=2 --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED -cp ".:$cp" DriverChecks "$bundle"/spark/h2-*.jar "$PWD:$api:$common"
