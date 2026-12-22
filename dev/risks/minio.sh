#!/usr/bin/env bash
# Same source as the isolated arm64 lab. Keep the image in this run only.
set -euo pipefail
target=$PWD
module=github.com/minio/minio@v0.0.0-20260212201848-7aac2a2c5b7c
work=$(mktemp -d)
go mod download -json "$module" > "$work/module.json"
src=$(python3.11 - "$work/module.json" <<'PY'
import json, sys
m = json.load(open(sys.argv[1]))
if m["Sum"] != "h1:/qdoYujxF5MBLDMVLeiYJ/7fBa1HikX39Dvzb9Ji8pA=":
    sys.exit("unexpected MinIO module")
print(m["Dir"])
PY
)
mkdir "$work/image" "$target/service"
(cd "$src" && GOOS=linux CGO_ENABLED=0 go build -mod=readonly -trimpath -o "$work/image/minio" .)
printf 'FROM scratch\nCOPY minio /minio\nENTRYPOINT ["/minio"]\n' > "$work/image/Dockerfile"
docker build -t dt-q24-minio:local "$work/image"
docker save -o service/minio.tar dt-q24-minio:local
cp "$src/LICENSE" service/
cp "$(python3.11 -c 'import json,sys;print(json.load(open(sys.argv[1]))["Zip"])' "$work/module.json")" service/source.zip
cp "$0" service/
