#!/usr/bin/env bash
# Isolated fake submitter for replies that must not cause a second write.
set -euo pipefail
cli=$(cd "$1" && pwd)/bin/datatunnel
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
mkdir bin
ln -s "$SPARK_HOME/jars" jars
export SPARK_HOME="$work" LOG="$work/calls"
cat >bin/spark-submit <<'STUB'
#!/usr/bin/env bash
set -eu
echo submitted >> "$LOG"
cat >/dev/null
[[ "$*" != *D2_SENTINEL* ]] || exit 12
[[ "$REPLY_MODE" != lost ]] || exit 10
printf '%s' "$REPLY_MODE" > "${!#}"
STUB
chmod +x bin/spark-submit
echo '{}' >bindings
echo "D2_SENTINEL" >input
check() {
  local status=0
  : > "$LOG"
  REPLY_MODE="$1" "$cli" run --sql-file input --bindings bindings >out 2>err || status=$?
  test "$status" = "$2"
  test "$(wc -l < "$LOG")" -eq 1
  grep -F "$3" out
  grep -F '"retryable":false' out
  if grep D2_SENTINEL out err; then exit 1; fi
}
check lost 3 DT-COMMIT-UNKNOWN
check '{"state":"SUCCEEDED"}' 3 DT-COMMIT-UNKNOWN
check '{"state":"SUCCEEDED","report":{"state":"SUCCEEDED","readRows":3,"committedRows":2}}' 4 DT-COMMIT-UNKNOWN
check '{"state":"CANCELLED","errorCode":"DT-RUN"}' 5 CANCELLED
check '{"state":"INVALID"}' 2 DT-ARG
