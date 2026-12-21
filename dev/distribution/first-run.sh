#!/usr/bin/env bash
# Run the documented commands in a fresh directory with just the archive and checksum.
set -euo pipefail
out=$1
readme=$2
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cp "$out"/datatunnel-*.tar.gz{,.sha256} "$work/"
awk '/^```bash$/ {inside=1;next} /^```$/ {inside=0} inside {print}' "$readme" > "$work/commands"
grep -Fxq 'bin/datatunnel sql -f examples/sql/quick-start.sql' "$work/commands"
cd "$work"
export SPARK_LOCAL_IP=127.0.0.1
unset DATATUNNEL_HOME DATATUNNEL_CONF_DIR
start=$SECONDS
bash -eu -o pipefail commands >result
tr -d ' ' <result | grep -F '|1|10.20|'
elapsed=$((SECONDS-start))
echo "First run: $elapsed seconds"
test "$elapsed" -le 300
