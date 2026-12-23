#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
dist="$tmp/release files"
mkdir -p "$dist"
echo keep > "$dist/notes.txt"
echo stale > "$dist/previous.tar.gz"

PLATFORMS=linux/amd64 bash hack/package-release.sh v1.2.3 "$dist"
(
  cd "$dist"
  grep -qx keep notes.txt
  grep -qx stale previous.tar.gz
  [[ "$(wc -l < checksums.txt)" -eq 1 ]]
  grep -Fq './kekspose_1.2.3_linux_amd64.tar.gz' checksums.txt
  shasum -a 256 -c checksums.txt
  tar -tzf kekspose_1.2.3_linux_amd64.tar.gz | grep -x kekspose
)
