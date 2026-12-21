#!/usr/bin/env bash
# Exercise only private directories and a disposable one-row target.
set -euo pipefail
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
unset DATATUNNEL_HOME DATATUNNEL_CONF_DIR DATATUNNEL_CONNECTORS_DIR
for release in old new; do
  mkdir "$tmp/$release"
  tar xzf "$1" -C "$tmp/$release" --strip-components=1
  shift
  cp -R "$tmp/$release/conf" "$tmp/$release/settings"
  printf 'export DEPLOYMENT=%s\n' "$release" > "$tmp/$release/settings/env.sh"
done
cd "$tmp"
cp -R old/settings backup
cp old/SHA256SUMS old.manifest
export DATATUNNEL_CONF_DIR="$tmp/current/settings"
check() {
  test "$(readlink current)" = "$1"
  cmp current/settings/env.sh "$1/settings/env.sh"
  current/bin/datatunnel version
}
switch() {
  test -f paused && test ! -f pending || return 1
  ln -s "$1" next
  case "$(uname)" in
    Darwin) mv -fh next current ;;
    Linux) mv -Tf next current ;;
    *) exit 2 ;;
  esac
}
touch paused
switch old
check old
switch new
check new
# The single writer committed a batch, but the caller lost its response.
echo batch1 > pending
cp pending target
if switch old; then exit 1; fi
test "$(readlink current)" = new
cmp pending target
mv pending confirmed
diff -r backup old/settings
switch old
check old
cmp confirmed target
cmp old.manifest old/SHA256SUMS
(cd old && shasum -a 256 -c SHA256SUMS >/dev/null)
echo 'Rollback verified, one confirmed batch'
