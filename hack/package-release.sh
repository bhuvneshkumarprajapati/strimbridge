#!/usr/bin/env bash

set -euo pipefail

VERSION="${1:?usage: package-release.sh <version> [dist-dir]}"
DIST_DIR="${2:-dist}"
PLATFORMS="${PLATFORMS:-darwin/arm64 darwin/amd64 linux/amd64 linux/arm64 windows/amd64 windows/arm64}"
VERSION_NO_V="${VERSION#v}"

mkdir -p "$DIST_DIR"
# Track only this invocation's artifacts. The output directory may contain unrelated files.
archives=()
staging_dir="$(mktemp -d "$DIST_DIR/.release.XXXXXXXX")"
staging_dir="$(cd "$staging_dir" && pwd)"
trap 'rm -rf "$staging_dir"' EXIT

for platform in $PLATFORMS; do
  IFS=/ read -r goos goarch <<< "$platform"

  archive_base="kekspose_${VERSION_NO_V}_${goos}_${goarch}"
  binary_name="kekspose"

  if [[ "$goos" == "windows" ]]; then
    binary_name="kekspose.exe"
  fi

  echo "Building ${platform}"
  env GOOS="$goos" GOARCH="$goarch" go build -o "$staging_dir/$binary_name" .

  cp README.md LICENSE "$staging_dir/"
  tar -C "$staging_dir" -czf "$staging_dir/${archive_base}.tar.gz" "$binary_name" README.md LICENSE

  archives+=("./${archive_base}.tar.gz")
done

if (( ${#archives[@]} == 0 )); then
  echo "No release platforms selected" >&2
  exit 1
fi

# Finish every build and checksum before replacing a previous release.
(
  cd "$staging_dir"
  shasum -a 256 "${archives[@]}" > checksums.txt
)
for archive in "${archives[@]}" checksums.txt; do
  mv "$staging_dir/$archive" "$DIST_DIR/$archive"
done
