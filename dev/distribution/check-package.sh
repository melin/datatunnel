#!/usr/bin/env bash
# Verify the end-user payload independently of the internal compatibility bundle.
set -euo pipefail
line=$1
case "$line" in
  3.5) binary=2.12; spark=3.5.8; scala=2.12.18 ;;
  4.1) binary=2.13; spark=4.1.2; scala=2.13.17 ;;
  *) exit 2 ;;
esac
out=$(cd "${2:-assembly/target}" && pwd)
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$out"
set -- datatunnel-*.tar.gz
[[ $# == 1 && $1 == *-spark-${line}_${binary}.tar.gz ]]
shasum -a 256 -c "$1.sha256"
tar -xzf "$1" -C "$work"
cd "$work/${1%.tar.gz}"
[[ -x bin/datatunnel && -d conf && -d drivers && -d connectors && -d examples ]]
for file in LICENSE NOTICE README.md release.json examples/sql/quick-start.sql; do test -s "$file"; done
grep -F "\"spark\":\"$spark\"" release.json
grep -F "\"scala\":\"$scala\"" release.json
shasum -a 256 -c SHA256SUMS
diff <(find . -type f ! -name SHA256SUMS | sed 's,^./,,' | LC_ALL=C sort) \
     <(cut -c67- SHA256SUMS | LC_ALL=C sort)
if find . -type f | grep -E '/(spark-|scala-|junit-|h2-|mysql-connector-|ojdbc|mssql-jdbc-|postgresql-|jacoco)|\.py$'; then exit 1; fi
if grep -i python bin/datatunnel; then exit 1; fi
test "$(find . -type f -name 'datatunnel-core-*.jar' | wc -l)" -eq 1
if find . -type f | grep -Ei '/(python|pyspark|py4j-)|\.pyc$'; then exit 1; fi
