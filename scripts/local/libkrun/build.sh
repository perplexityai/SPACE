#!/bin/bash
# Development bundle for arm64 macOS Tahoe. Never modifies a system runtime or an existing bundle.
set -euo pipefail
src=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$src/../../.." && pwd)
out=${1:-"$root/target/local-libkrun"}
[[ $(uname -sm) == 'Darwin arm64' && "$out" == /* && ! -e "$out" ]] || { echo "need macOS arm64 and a new absolute output directory" >&2; exit 1; }
mkdir -p "$(dirname "$out")"
tmp=$(mktemp -d "$(dirname "$out")/.krun-build.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
stage="$tmp/bundle"
mkdir -p "$stage" "$tmp/sys" "$tmp/bottles"
export PATH="$(brew --prefix rustup)/bin:$PATH"
export HOMEBREW_NO_AUTO_UPDATE=1
fetch_bottle() {
    local archive
    brew fetch --force-bottle "$1" >&2
    archive=$(brew --cache --force-bottle "$1")
    echo "$2  $archive" | shasum -a 256 -c - >&2
    tar xf "$archive" -C "$tmp/bottles"
}
fetch_bottle libkrun 5b95ca7f72b490afda382247646d82c5906e3c764d1c8841df672ef517efa955
fetch_bottle libkrunfw b35cbe5f251df243be82e1a32ebe7a2c563d2218c53582ddd292e319930903a3
fetch_bottle libepoxy b6b93f3e18a09a60f0a2e7b6f91eef274d0a34840d5141446535f6ef949377b4
fetch_bottle molten-vk 5a83a9421fb588695613464a75ea469443f9aef72db475c3b2ae64dccc97c98a
cp "$tmp/bottles"/libkrun/*/lib/libkrun.1.dylib "$stage/"
cp "$tmp/bottles"/libkrunfw/*/lib/libkrunfw.5.dylib "$stage/"
cp "$tmp/bottles"/libepoxy/*/lib/libepoxy.0.dylib "$stage/"
cp "$tmp/bottles"/molten-vk/*/lib/libMoltenVK.dylib "$stage/"
chmod u+w "$stage"/*.dylib
for dylib in "$stage"/*.dylib; do
    install_name_tool -id "@loader_path/$(basename "$dylib")" "$dylib"
done
for spec in 'libepoxy/lib/libepoxy.0.dylib' 'molten-vk/lib/libMoltenVK.dylib'; do
    install_name_tool -change "@@HOMEBREW_PREFIX@@/opt/$spec" "@loader_path/${spec##*/}" "$stage/libkrun.1.dylib"
done
for dylib in "$stage"/*.dylib; do codesign -fs - "$dylib"; done
clang -Wall -Wextra -Werror -I"$tmp/bottles/libkrun/1.19.8/include" "$src/vm.c" "$stage/libkrun.1.dylib" -framework Hypervisor -o "$stage/space-libkrun-vm"
codesign -fs - --entitlements "$src/hypervisor.plist" "$stage/space-libkrun-vm"
cd "$root"
cargo build --locked -p pplx-space-net-gateway-svc
cp "${CARGO_TARGET_DIR:-target}/debug/space-netgtw-svc" "$stage/"
export CC_aarch64_unknown_linux_musl=aarch64-linux-musl-gcc CXX_aarch64_unknown_linux_musl=aarch64-linux-musl-g++
RUSTFLAGS='-C debuginfo=0' cargo build --locked --target aarch64-unknown-linux-musl -p pplx-space-spaced-guest-svc -p pplx-space-spaced-guest-cli
crane=${CRANE:-}
if [[ -z "$crane" ]]; then
    curl -fLsS --retry 2 https://github.com/google/go-containerregistry/releases/download/v0.22.1/go-containerregistry_Darwin_arm64.tar.gz -o "$tmp/crane.tgz"
    echo "2231fc8df8806d20d680ff1225db44e095a55dd6ac1ae8eced4faf4b278b78fb  $tmp/crane.tgz" | shasum -a 256 -c -
    tar xf "$tmp/crane.tgz" -C "$tmp" crane
    crane="$tmp/crane"
fi
"$crane" export --platform linux/arm64 index.docker.io/library/python@sha256:209c477b2d5268b578d813ae5a4668682b55252a5b32ad1148dd49e937119101 "$tmp/root.tar"
# Do not extract Linux /dev entries onto the build host.
tar xpf "$tmp/root.tar" --no-same-owner --exclude dev -C "$tmp/sys"
mkdir -p "$tmp/sys"/{dev,proc,sys,workspace} "$tmp/sys/usr/local/lib/space" "$tmp/sys/usr/local/sbin"
cp "$src/boot.py" "$tmp/sys/usr/local/lib/space/boot.py"
cp "$src/guest-ssh.py" "$tmp/sys/usr/local/lib/space/guest-ssh.py"
# Only install sshd and its missing shared library. Never run a package
# postinst here: host keys belong to individual sandboxes, not the template.
deb_file() {
    local package="$1" sha="$2" member="$3" dest="$4"
    curl -fLsS --retry 2 "https://deb.debian.org/debian/pool/main/$package" -o "$tmp/pkg.deb"
    echo "$sha  $tmp/pkg.deb" | shasum -a 256 -c -
    /usr/bin/ar -p "$tmp/pkg.deb" data.tar.xz | tar -xJOf - "./$member" > "$tmp/sys/$dest"
    chmod 755 "$tmp/sys/$dest"
}
deb_file o/openssh/openssh-server_9.2p1-2+deb12u10_arm64.deb \
    63ea95107e522de7a8da9a841f3b9442875f9d064087d6ef8e5b4d21291016a9 usr/sbin/sshd usr/sbin/sshd
deb_file t/tcp-wrappers/libwrap0_7.6.q-32_arm64.deb \
    c5f02a234b481e7016d10188822b8d84420cc5978db19c0d253eb222452cffe7 \
    usr/lib/aarch64-linux-gnu/libwrap.so.0.7.6 usr/lib/aarch64-linux-gnu/libwrap.so.0
aarch64-linux-musl-gcc -static -Os -Wall -Wextra -Werror "$src/guest-link.c" -o "$tmp/sys/usr/local/lib/space/guest-link"
aarch64-linux-musl-strip -o "$tmp/sys/usr/local/sbin/spaced-svc" "${CARGO_TARGET_DIR:-target}/aarch64-unknown-linux-musl/debug/spaced-svc"
aarch64-linux-musl-strip -o "$tmp/sys/usr/local/bin/spaced" "${CARGO_TARGET_DIR:-target}/aarch64-unknown-linux-musl/debug/spaced"
printf '%s\n' 'user:x:2000:2000:SPACE:/workspace:/bin/bash' >> "$tmp/sys/etc/passwd"
printf '%s\n' 'user:x:2000:' >> "$tmp/sys/etc/group"
printf '%s\n' 'sshd:x:74:74:sshd:/run/sshd:/usr/sbin/nologin' >> "$tmp/sys/etc/passwd"
printf '%s\n' 'sshd:x:74:' >> "$tmp/sys/etc/group"
printf '%s\n' 'user:NP:1:0:99999:7:::' >> "$tmp/sys/etc/shadow"
"$(brew --prefix e2fsprogs)/sbin/mke2fs" -q -F -t ext4 -d "$tmp/sys" "$stage/rootfs.ext4" 1G
chmod 600 "$stage/rootfs.ext4"
# Bind the guest disk's NIC contract independently of gateway availability.
touch "$stage/guest-nic-dgram-v1"
touch "$stage/guest-ssh-tcp-v1"
mv "$stage" "$out"
echo "Created local runtime: $out"
