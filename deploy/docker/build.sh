#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
version=${PACKAGE_VERSION:-$(cat "$root/VERSION")}
archive="tibridge-$version-linux-$(go env GOARCH).tar.gz"
out=${OUTPUT_DIR:-$root/dist}
(cd "$out" && sha256sum -c "$archive.sha256")
context=$(mktemp -d)
trap 'rm -rf -- "$context"' EXIT
tar -xzf "$out/$archive" --strip-components=1 -C "$context"
docker build -f "$root/deploy/docker/Dockerfile" \
  --build-arg "BASE_IMAGE=${BASE_IMAGE:-alpine:3.22}" \
  --build-arg "APK_MIRROR=${APK_MIRROR:-https://dl-cdn.alpinelinux.org/alpine}" \
  -t "${TIBRIDGE_IMAGE:-tibridge-ce:$version}" "$context"
