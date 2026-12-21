#!/usr/bin/env bash
# Input: a checked standard archive and a separately obtained H2 driver.
set -euo pipefail
trap 'echo "distribution assertion failed at line $LINENO" >&2' ERR
archive=$1
driver=$2
work=$(mktemp -d)
trap 'chmod -R u+w "$work"; rm -rf -- "$work"' EXIT
tar -xzf "$archive" -C "$work"
home=$(cd "$work"/datatunnel-* && pwd)
export DATATUNNEL_HOME="$home" SPARK_LOCAL_IP=127.0.0.1
unset DATATUNNEL_CONF_DIR
cp "$driver" "$work/h2.jar"
cd "$home"
cli=bin/datatunnel
checksum() {
  if command -v sha256sum >/dev/null; then sha256sum "$@"; else shasum -a 256 "$@"; fi
}
reject() {
  local rc=0
  "$cli" "$@" >"$work/failure" 2>"$work/err" || rc=$?
  test "$rc" = 3
  grep -q DT-DEP "$work/failure"
}
checksum -c SHA256SUMS >/dev/null
"$cli" version
"$cli" doctor | grep 'warnings'
"$cli" plugins list >"$work/plugins"
grep -q '"name":"log"' "$work/plugins"
reject doctor --connector h2
cp "$work/h2.jar" drivers/h2.jar
cp "$work/h2.jar" drivers/duplicate.jar
reject doctor --connector h2
mv drivers/duplicate.jar "$work/unused.jar"
printf '%064d  h2.jar\n' 0 > drivers/SHA256SUMS
reject doctor --connector h2
(cd drivers && checksum h2.jar >SHA256SUMS)
"$cli" doctor --connector h2 --verbose --format json | grep '"locked":true'
mv examples/sql/data-transform.sql "$work/missing"
reject version
mv "$work/missing" examples/sql/data-transform.sql
chmod -R a-w "$home"
"$cli" sql -f examples/sql/quick-start.sql >"$work/quick"
tr -d ' ' <"$work/quick" | grep -F '|1|10.20|'
"$cli" sql -f examples/sql/data-transform.sql >"$work/transform"
tr -d ' ' <"$work/transform" | grep -F '|1|1020.00|'
query() {
  "$JAVA_HOME/bin/java" -cp drivers/h2.jar org.h2.tools.Shell \
    -url "jdbc:h2:file:$work/orders;DATABASE_TO_LOWER=TRUE" -sql "$1"
}
query "$(cat examples/datasets/h2.sql) INSERT INTO orders VALUES (11,NULL);"
sed "s|\${WORK}|$work|g" examples/conf/bindings.json >"$work/bindings"
sed 's/"type"/"password":"${env.D2_MISSING}","type"/' "$work/bindings" >"$work/missing-binding"
unset D2_MISSING
code=0
"$cli" validate --sql-file examples/sql/orders.sql --bindings "$work/missing-binding" >"$work/invalid" 2>&1 || code=$?
test "$code" = 2
if grep -Eq 'D2_MISSING|submitting' "$work/invalid"; then exit 1; fi
export D2_MISSING="D2_SENTINEL_$$"
code=0
"$cli" validate --sql-file examples/sql/orders.sql --bindings "$work/missing-binding" >"$work/auth" 2>&1 || code=$?
test "$code" = 0
grep -q 'source missing or unknown' "$work/auth"
"$cli" run --sql-file examples/sql/orders.sql --bindings "$work/missing-binding" >>"$work/auth" 2>&1 || code=$?
test "$code" = 3
grep -q DT-RUN "$work/auth"
if grep -q 'D2_SENTINEL' "$work/auth"; then exit 1; fi
unset D2_MISSING
"$cli" validate --sql-file examples/sql/orders.sql --bindings "$work/bindings" >"$work/validate"
"$cli" explain --config examples/json/orders.json --bindings "$work/bindings" >"$work/plan"
query 'SELECT COUNT(*) AS n FROM orders_stage' | grep -x 0
"$cli" run --config examples/json/orders.json --bindings "$work/bindings" | grep '"readRows":4'
query 'SELECT id,amount FROM orders ORDER BY id' >"$work/source"
verify_rows() {
  query 'SELECT id,amount FROM orders_stage ORDER BY id' >"$work/target"
  # H2 prints elapsed wall time on the last line.
  diff <(sed '$d' "$work/source") <(sed '$d' "$work/target")
  grep -qi '11 .*null' "$work/target"
}
verify_rows
code=0
"$cli" run --config examples/json/orders.json --bindings "$work/bindings" >"$work/duplicate" || code=$?
test "$code" = 3
grep -q 'DT-COMMIT-UNKNOWN' "$work/duplicate"
grep -q '"retryable":false' "$work/duplicate"
verify_rows
checksum -c SHA256SUMS >/dev/null
echo 'Distribution smoke passed'
