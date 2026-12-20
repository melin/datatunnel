#!/usr/bin/env bash
# Use a fresh MySQL source and PostgreSQL target. Only ephemeral loopback ports.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cp=$(python3.11 "$here/pack.py" "$1")
tmp=$(mktemp -d)
src=
sink=
cleanup() {
  if [[ -n "$src" ]]; then docker stop -t 3 "$src" >/dev/null || true; fi
  if [[ -n "$sink" ]]; then docker stop -t 3 "$sink" >/dev/null || true; fi
  rm -rf -- "$tmp"
}
trap cleanup EXIT
export SPARK_LOCAL_IP=127.0.0.1
cd "$tmp"
"$JAVA_HOME/bin/javac" -d . -cp "$cp" "$here/JobChecks.java"
src=$(docker run --rm -d -p 127.0.0.1::3306 -e MYSQL_ALLOW_EMPTY_PASSWORD=yes -e MYSQL_DATABASE=crm -e MYSQL_ROOT_HOST=% mysql:8.0)
sink=$(docker run --rm -d -p 127.0.0.1::5432 -e POSTGRES_HOST_AUTH_METHOD=trust postgres:16)
for i in {1..90}; do
  if docker exec "$src" mysql -h127.0.0.1 -uroot crm -e 'SELECT 1' >/dev/null 2>&1 &&
    docker exec "$sink" pg_isready -h 127.0.0.1 -U postgres -q; then break; fi
  sleep 1
done
"$JAVA_HOME/bin/java" --add-opens=java.base/sun.nio.ch=ALL-UNNAMED -cp ".:$cp" JobChecks \
  "$(docker port "$src" 3306/tcp | cut -d: -f2)" "$(docker port "$sink" 5432/tcp | cut -d: -f2)"
