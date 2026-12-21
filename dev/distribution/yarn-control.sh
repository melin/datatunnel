#!/usr/bin/env bash
# CLI contract only. Never contact a configured ResourceManager.
set -euo pipefail
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export HADOOP_HOME=$tmp
unset YARN_CONF_DIR HADOOP_CONF_DIR
mkdir "$tmp/bin"
cat >"$tmp/bin/yarn" <<'CLIENT'
#!/usr/bin/env bash
set -eu
test "$1" = application && test "$3" = application_10_0001 || exit 2
case "$2" in
  -status) cat "$HADOOP_HOME/report" ;;
  -kill)
    echo "$3" >>"$HADOOP_HOME/requests"
    if [[ -f "$HADOOP_HOME/ack" ]]; then cp "$HADOOP_HOME/ack" "$HADOOP_HOME/report"; fi ;;
  *) exit 2 ;;
esac
CLIENT
chmod +x "$tmp/bin/yarn"
control() { "$1" "$2" --application-id application_10_0001 >"$tmp/out"; }
if control "$1" status; then exit 1; fi
grep -F '"applicationState":"UNKNOWN"' "$tmp/out"
printf 'Application-Id : application_10_0001\nState : RUNNING\nFinal-State : UNDEFINED\n' >"$tmp/report"
control "$1" status
grep -F '"applicationState":"RUNNING"' "$tmp/out"
if control "$1" cancel; then exit 1; fi
grep -F '"applicationState":"RUNNING"' "$tmp/out"
printf 'Application-Id : application_10_0001\nState : KILLED\nFinal-State : KILLED\n' >"$tmp/ack"
control "$1" cancel
grep -F '"applicationState":"CANCELLED"' "$tmp/out"
control "$1" cancel
test "$(wc -l < "$tmp/requests")" -eq 2
