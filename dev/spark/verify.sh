#!/usr/bin/env bash
set -euo pipefail
line=$1
bundle=$(cd "$2" && pwd)
results=$(mkdir -p "${3:-results}" && cd "${3:-results}" && pwd)
here=$(cd "$(dirname "$0")" && pwd)
cp=$(python3.11 "$here/pack.py" "$2")
dir=$(mktemp -d)
trap 'rm -rf -- "$dir"' EXIT
export SPARK_LOCAL_IP=127.0.0.1
cd "$dir"
java=("$JAVA_HOME/bin/java" --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED -cp ".:$cp")
"$JAVA_HOME/bin/javac" -cp "$cp" -d . "$here/BindingChecks.java" "$here/NativeChecks.java" "$here/RangeChecks.java" "$here/HiveChecks.java" "$here/ExportChecks.java" "$here/CopyChecks.java" "$here/JobChecks.java" "$here/ReportChecks.java" "$here/../risks/Metrics.java" "$here/RunChecks.java" "$here/Smoke.java" "$here/CatalogChecks.java" "$here/BridgeChecks.java" "$here/ExecutionChecks.java" "$here/../compat/Replay.java"
bash "$here/../plugin/build.sh" "$line" "$bundle"/lib/datatunnel-api-*.jar "$bundle/spark" plugins
bash "$here/../plugin/certify.sh" plugins/sample.jar "$cp" clean
"$JAVA_HOME/bin/javac" -cp "plugins/sample.jar:$cp" -d . "$here/PluginChecks.java" "$here/OptionChecks.java"
"${java[@]}" -cp ".:plugins/sample.jar:$cp" OptionChecks
"${java[@]}" -cp ".:plugins/sample.jar:$cp" PluginChecks
bash "$here/drivers.sh" "$bundle" "$cp" "$bundle"/lib/datatunnel-api-*.jar "$bundle"/lib/datatunnel-common-*.jar
"${java[@]}" BridgeChecks "$line"
"${java[@]}" RunChecks
"${java[@]}" ReportChecks
"${java[@]}" Metrics
"${java[@]}" BindingChecks
"${java[@]}" NativeChecks
python3.11 "$here/../compat/compare.py" native.tsv extended.tsv
"${java[@]}" RangeChecks
"${java[@]}" HiveChecks
"${java[@]}" ExportChecks
python3.11 "$here/exports.py"
"${java[@]}" CopyChecks
"${java[@]}" JobChecks
# Actions artifact downloads drop the executable bit.
chmod +x "$bundle/bin/datatunnel"
bash "$here/../docs/run.sh" "$bundle"
env -u SPARK_HOME python3.11 "$here/../cli/check.py" "$bundle"
"${java[@]}" CatalogChecks
"${java[@]}" Replay "$here/../compat/cases.tsv"
"${java[@]}" ExecutionChecks 2>&1 | tee events.log
read -r prefix retry clean < <(grep '^EXECUTIONS ' events.log)
[[ $prefix == EXECUTIONS && $retry != "$clean" ]]
grep -E "execution=$retry attempts=([0-9]+) successfulPartitions=" events.log
python3.11 - "$retry" "$clean" <<'PY'
import re
import sys
from pathlib import Path
events = re.findall(r"execution=(\d+) attempts=(\d+) successfulPartitions=(\d+) read=(\d+) .*committed=UNKNOWN",Path("events.log").read_text())
for execution, failed in zip(sys.argv[1:],(1,0)):
    [(attempts, successful, rows)] = [(int(a), int(s), int(r)) for k,a,s,r in events if k==execution]
    if rows != (3 if failed else 11) or successful == 0 or attempts != successful + failed:
        raise SystemExit(f"unexpected execution {execution}: {events}")
PY
"${java[@]}" Smoke "$line" smoke.record
python3.11 "$here/matrix.py" "$results" "$line" "$bundle/manifest.json" smoke.record
