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

# A failed second platform must leave the existing archive and manifest paired.
archive="$dist/kekspose_1.2.3_linux_amd64.tar.gz"
echo original > "$archive"
echo manifest > "$dist/checksums.txt"
if PLATFORMS='linux/amd64 invalid/invalid' bash hack/package-release.sh v1.2.3 "$dist" 2>/dev/null; then
  echo "Expected the invalid build target to fail" >&2
  exit 1
fi
grep -qx original "$archive"
grep -qx manifest "$dist/checksums.txt"
