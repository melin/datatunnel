#!/usr/bin/env bash
# Use a disposable checkout with the wrapper, both profiles and plugins warmed.
set -euo pipefail
for line in 3.5 4.1 3.5; do
  ./mvnw -B -ntp -o "$@" -Pspark-"$line" -pl assembly -am clean package -DskipTests
  bash dev/distribution/check-package.sh "$line"
  cmp examples/sql/quick-start.sql assembly/target/stage/examples/sql/quick-start.sql
  case "$line" in 3.5) other=2.13 ;; 4.1) other=2.12 ;; esac
  if find assembly/target/stage -name "*_${other}*.jar" | grep .; then exit 1; fi
done
