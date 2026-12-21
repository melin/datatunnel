#!/usr/bin/env bash
set -euo pipefail
cli=$1
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
printf '%s\n' "CREATE TEMP VIEW dt AS SELECT 'a;b' AS v; -- ;" "/* ; */ SELECT v FROM dt;" > script.sql
"$cli" sql -f script.sql --format json > result
grep -F '"a;b"' result
"$cli" sql -e "SELECT 'a,b' AS v" --format csv > result
grep -Fx '"a,b"' result
"$cli" sql -e "SELECT 'abcdef' AS v" --truncate 3 --format vertical > result
grep -Fx 'v: abc' result
"$cli" sql -e "SELECT 98765" --quiet > result
test ! -s result
code=0
"$cli" sql -e "INSERT OVERWRITE DIRECTORY 'file:$work/before' USING parquet SELECT 1;
SELECT 12345 AS v;
SELECT * FROM missing_table_for_d2;
INSERT OVERWRITE DIRECTORY 'file:$work/after' USING parquet SELECT 2;" > result 2> diagnostic || code=$?
test "$code" = 3
test -e before/_SUCCESS && test ! -e after
grep 12345 result
grep '"statement":3' diagnostic
grep '"line":3' diagnostic
