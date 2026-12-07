#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
web="$root/web"
version=${PACKAGE_VERSION-$(<"$root/VERSION")}
version=${version%$'\r'}
suffix='[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*'
if [[ ! $version =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-${suffix})?(\+${suffix})?$ ]]; then
    echo '打包版本号无效，请在 VERSION 文件或 PACKAGE_VERSION 中填写 v1.0.0 形式的版本号。' >&2
    exit 1
fi
engine=$(cd "${ENGINE_DIR:-$root/engine}" && pwd)
out=${OUTPUT_DIR:-$root/dist}
mkdir -p "$out"
out=$(cd "$out" && pwd)
os=$(go env GOOS)
arch=$(go env GOARCH)
[[ $(uname -s) == Linux && $os == linux && $arch == "$(go env GOHOSTARCH)" ]] || { echo '请在目标架构的 Linux 主机上构建' >&2; exit 1; }
case "$arch" in amd64|arm64) ;; *) echo "未支持的架构 $arch" >&2; exit 1;; esac
engine_rev=${ENGINE_REVISION:-${SOURCE_REVISION:-source}}
web_rev=${WEB_REVISION:-${SOURCE_REVISION:-source}}
for revision in "$engine_rev" "$web_rev"; do
    [[ $revision == source || $revision =~ ^[a-f0-9]{40}$ ]] || { echo "源码标识需为完整的 40 位小写十六进制提交号或 source" >&2; exit 1; }
done
export CGO_ENABLED=0
make -C "$root" engine ENGINE_DIR="$engine" CE_SOURCE_REVISION="$engine_rev"
(cd "$web/frontend" && npm ci --include=dev --no-audit --no-fund)
PACKAGE_VERSION="$version" make -C "$root" web
tmp=$(mktemp -d "$out/.package-XXXXXXXX")
trap 'rm -rf -- "$tmp"' EXIT
name="tibridge-$version-$os-$arch"
archive="$name.tar.gz"
pkg="$tmp/$name"
mkdir -p "$pkg"/{bin,licenses/engine,licenses/web}
install -m 755 "$engine/bin/ce/cdc" "$engine/bin/ce/cdc-source" "$web/dist/tibridge-web" "$pkg/bin/"
cp -R "$web/frontend/dist" "$pkg/ui"
test -s "$pkg/ui/index.html"
cp "$root/deploy/package/"{manage.py,tibridge.conf,README.md} "$pkg/"
install -m 755 "$root/deploy/package/"{install.sh,uninstall.sh} "$pkg/"
engine_licenses="$engine"
[[ -f "$engine_licenses/LICENSE" ]] || engine_licenses="$engine/.."
cp "$engine_licenses/"{LICENSE,TRADEMARK.md} "$pkg/licenses/engine/"
cp "$engine/"{NOTICE,AUTHORS,third-party-license.txt,ThirdPartyNotices.txt} "$pkg/licenses/engine/"
cp "$root/"{LICENSE,TRADEMARK.md} "$pkg/licenses/web/"
cp "$root/LICENSE" "$pkg/licenses/web/CE-LICENSE.txt"
cp "$web/"{NOTICE,AUTHORS} "$pkg/licenses/web/"
printf 'PRODUCT=tibridge\nVERSION=%s\nOS=%s\nARCH=%s\nENGINE_REVISION=%s\nWEB_REVISION=%s\n' "$version" "$os" "$arch" "$engine_rev" "$web_rev" > "$pkg/BUILD"
(cd "$pkg" && find bin ui licenses BUILD install.sh uninstall.sh manage.py README.md -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum > SHA256SUMS)
(cd "$tmp" && tar -cf - "$name" | gzip -1 > "$archive" && sha256sum "$archive" > "$archive.sha256")
mv "$tmp/$archive" "$tmp/$archive.sha256" "$out/"
printf '发布包 %s/%s\n' "$out" "$archive"
