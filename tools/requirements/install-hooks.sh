#!/bin/sh
set -eu
cd "$(git rev-parse --show-toplevel)"
current=$(git config --get core.hooksPath || true)
if [ "$current" = .githooks ]; then exit 0; fi
if [ -n "$current" ]; then
    echo "保留现有 core.hooksPath=$current，请在原钩子中串联 .githooks 下对应入口。" >&2
    exit 1
fi
for hook in "$(git rev-parse --git-path hooks)"/*; do
    case "$hook" in *.sample) continue;; esac
    if [ -f "$hook" ] && [ -x "$hook" ]; then
        echo "保留现有钩子 $hook。请先合并钩子入口。" >&2
        exit 1
    fi
done
git config --local core.hooksPath .githooks
