#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
dist="$(mktemp -d)"
trap 'rm -rf "$dist"' EXIT

for platform in darwin_arm64 darwin_amd64 linux_arm64; do
  echo "$platform" > "$dist/kekspose_1.2.3_${platform}.tar.gz"
done
if bash render-homebrew-formula.sh v1.2.3 "$dist" > "$dist/formula.rb" 2>/dev/null; then
  echo "Expected a missing archive to fail rendering" >&2
  exit 1
fi
[[ ! -s "$dist/formula.rb" ]]

echo linux_amd64 > "$dist/kekspose_1.2.3_linux_amd64.tar.gz"
bash render-homebrew-formula.sh v1.2.3 "$dist" > "$dist/formula.rb"
for archive in "$dist"/*.tar.gz; do
  digest="$(shasum -a 256 "$archive" | awk '{print $1}')"
  grep -Fq "sha256 \"$digest\"" "$dist/formula.rb"
done
