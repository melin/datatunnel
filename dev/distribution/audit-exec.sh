#!/usr/bin/env bash
# Keep raw argv inside the disposable container. Only publish the conclusion.
set -euo pipefail
log=$(mktemp)
trap 'rm -f "$log"' EXIT
strace -f -qq -s 4096 -e trace=execve,execveat -o "$log" bash "$@"
grep -q 'execve(' "$log"
if grep -Eiq 'execve(at)?\((AT_FDCWD, )?"([^"]*/)?(python|pypy)([0-9.]+)?"' "$log"; then
  echo 'Interpreter invocation detected' >&2
  exit 1
fi
echo 'No Python invocation detected'
if [[ ${2:-} == runtime ]]; then
  printf '%s no-python success\n' "$(cat /proof/identity)" >> /proof/cases
fi
