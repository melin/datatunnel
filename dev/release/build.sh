#!/usr/bin/env bash
# Build one runtime from an isolated checkout. Never push or publish.
set -euo pipefail
line=$1
out=$2
repo=$3
shift 3
case "$line" in 3.5|4.1) ;; *) exit 2;; esac
test ! -e "$out"
mkdir -p "$out"
out=$(cd "$out" && pwd)
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
revision=$(git rev-parse HEAD)
git clone -q --local --no-hardlinks . "$work/src"
cd "$work/src"
git checkout -q --detach "$revision"
export SPARK_LOCAL_IP=127.0.0.1
./mvnw -B -ntp "-Dmaven.repo.local=$repo" "-Pspark-$line" -pl assembly -am clean verify "$@" 2>&1 | tee "$out/build.log"
python3.11 dev/spark/pack.py "$out/bundle" --freeze "$line"
python3.11 dev/release/package.py "$out/bundle" "$out/dist"
(cd "$out/dist" && shasum -a 256 -c SHA256SUMS)
