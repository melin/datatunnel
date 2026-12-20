#!/bin/sh
# Portable checks. No Spark, database or external publication required.
set -eu
cd "$(dirname "$0")/../.."
tool=tools/requirements/dt-req
"$tool" validate
python=tools/requirements/.venv/bin/python
if [ ! -x "$python" ]; then
  python=${PYTHON:-python3}
fi
"$python" -m unittest discover -s tools/requirements/tests
case "${1:-basic}" in
  basic) ;;
  quality) "$tool" validate --quality ;;
  release) "$tool" validate --quality; "$tool" release-check "${2:?missing version}" ;;
  *) echo 'usage: ci.sh [basic|quality|release VERSION]' >&2; exit 2 ;;
esac
