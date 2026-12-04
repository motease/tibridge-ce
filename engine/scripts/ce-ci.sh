#!/usr/bin/env bash
# Copyright 2026 TenSafe, Inc.
set -euo pipefail

case "$#:$*" in
    0:) verify_only=false ;;
    1:--verify-only) verify_only=true ;;
    *)
        printf 'Usage: %s [--verify-only]\n' "$0" >&2
        exit 2
        ;;
esac

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
cd "$root"
python3 - <<'PY'
import hashlib
import json
import os
from pathlib import Path

root = Path.cwd()
manifest = root / "source-manifest.json"
if manifest.is_symlink() or not manifest.is_file():
    raise SystemExit("Expected a regular source-manifest.json")
manifest_bytes = manifest.read_bytes()
expected = json.loads(manifest_bytes)["files"]

actual = {}
for directory, subdirectories, files in os.walk(root):
    directory = Path(directory)
    if directory == root:
        if ".git" in subdirectories:
            subdirectories.remove(".git")
        if ".git" in files:
            files.remove(".git")
    for name in subdirectories + files:
        if (directory / name).is_symlink():
            raise SystemExit(f"Unexpected symbolic link: {directory / name}")
    for name in files:
        item = directory / name
        if item == manifest:
            continue
        if not item.is_file():
            raise SystemExit(f"Unexpected non-regular file: {item}")
        relative_path = item.relative_to(root).as_posix()
        actual[relative_path] = hashlib.sha256(item.read_bytes()).hexdigest()

missing = expected.keys() - actual.keys()
extra = actual.keys() - expected.keys()
changed = {name for name in actual.keys() & expected.keys() if actual[name] != expected[name]}
for label, paths in (("Missing", missing), ("Unlisted", extra), ("SHA-256 mismatch", changed)):
    for path in sorted(paths):
        print(f"{label}: {path}")
if missing or extra or changed:
    raise SystemExit(1)
print(f"Verified {len(expected)} source files, manifest SHA-256 {hashlib.sha256(manifest_bytes).hexdigest()}")
PY
if "$verify_only"; then
    exit 0
fi

revision=$(git rev-parse --verify HEAD)
if ! git diff --quiet HEAD --; then
    printf '%s\n' 'Start from a clean Git checkout.' >&2
    exit 1
fi

scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
export GOENV=off GOWORK=off GOTOOLCHAIN=local GOAUTH=off GOFLAGS=-p=2
export GOPATH="$scratch/gopath" GOMODCACHE="$scratch/modules" GOCACHE="$scratch/build"
export GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org
export GOPRIVATE= GONOPROXY= GONOSUMDB= GOINSECURE= GOVCS='*:off'
export GOOS=linux GOARCH=arm64 CGO_ENABLED=0
if [[ "$(go env GOHOSTOS)/$(go env GOHOSTARCH)" != linux/arm64 ]]; then
    printf '%s\n' 'Run the Engine CE build gate on a Linux arm64 host.' >&2
    exit 1
fi

required_go=$(awk '$1 == "go" { print $2; exit }' go.mod)
actual_go=$(go env GOVERSION)
if [[ -z "$required_go" || "$actual_go" != "go$required_go" ]]; then
    printf 'Use Go %s on PATH. Found %s.\n' "$required_go" "$actual_go" >&2
    exit 1
fi
test "$(go env GOMOD)" = "$root/go.mod"
printf 'Building Git commit %s with %s for Linux arm64.\n' "$revision" "$actual_go"

make -C .. engine GO=go CE_SOURCE_REVISION="$revision"
make -C .. test-engine GO=go
go test -mod=readonly -trimpath -tags=tibridge_ce -count=1 -v \
    -run '^Test(NativeBootstrapMatchesServerRoundTrip|NativeBootstrapRejectsUnsupportedTargetConfiguration|SQLServerNormalizedTargetOptions|SQLServerTargetDigestBindsLiveDatabase|SQLServerLoadTableUsesOnlyEnforcedUniqueKeys|SQLServerBindChecksTargetStorage|TextWidthProblem|BinaryWidthProblem|NativeBootstrapMatchesPostgresServerReadback|BootstrapLeaseProtectsBelowTSOAndCancelsOnRenewalFailure|StateDoesNotAdvanceAfterAmbiguousCommit|SnapshotEventUsesNativeSourceTypes|TiDBTableSnapshotResumeAtLastCommittedKey|TiDBTableSnapshotRequiresExplicitPrimaryKey)$' \
    ./pkg/externalsource/tidbbootstrap ./pkg/externalsource/mysqlbinlog ./pkg/sink/sqltarget/sqlserver

go test -mod=readonly -trimpath -tags=tibridge_ce -count=1 -v \
    -run '^Test(OracleBootstrapTargetURI|OracleBootstrapBindsPrimaryPDBIdentity|OracleBootstrapBinds11gIdentity|OracleBootstrapMatchesNativeReadback)$' ./pkg/externalsource/tidbbootstrap
go test -mod=readonly -trimpath -tags=tibridge_ce -count=1 -v \
    -run '^TestPDClusterIdentityTLS$' ./pkg/externalsource/tidbcdc
go test -mod=readonly -trimpath -tags=tibridge_ce -count=1 -v \
    -run '^Test(StrictCatalogIdentity|RejectsNonNullEmpty|OracleStrictOption)$' ./pkg/config ./pkg/sink/sqltarget/oracle

for binary in bin/ce/cdc bin/ce/cdc-source; do
    version=$("$binary" version 2>&1)
    printf '%s\n' "$version"
    grep -Fx "Git Commit Hash: $revision" <<< "$version"
    sha256sum "$binary"
done
git diff --exit-code -- go.mod go.sum
