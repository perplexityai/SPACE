#!/usr/bin/env bash
set -euo pipefail

readonly KERNEL_IMAGE="${1:?usage: smoke-boot.sh KERNEL_IMAGE KERNEL_VERSION}"
readonly KERNEL_VERSION="${2:?usage: smoke-boot.sh KERNEL_IMAGE KERNEL_VERSION}"
readonly ARCH="${ARCH:-x86_64}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly SCRIPT_DIR
SMOKE_IMAGE="space-guest-kernel-smoke:$(sha256sum "${SCRIPT_DIR}/Dockerfile" | cut -c1-16)"
readonly SMOKE_IMAGE

# Both architectures boot with console=ttyS0, the 8250 UART that Firecracker
# exposes and the only serial console driver in the Firecracker base configs.
# QEMU's aarch64 virt machine has a PL011 (ttyAMA0) as its built-in UART, which
# the aarch64 kernel has no driver for, so the smoke VM gets a PCI 16550.
case "$ARCH" in
  x86_64)
    qemu_bin="qemu-system-x86_64"
    qemu_machine="pc,accel=tcg"
    qemu_serial=(-serial stdio)
    ;;
  aarch64)
    qemu_bin="qemu-system-aarch64"
    qemu_machine="virt,accel=tcg"
    qemu_serial=(-chardev "stdio,id=console" -device "pci-serial,chardev=console")
    ;;
  *)
    echo "ERROR: unsupported ARCH '${ARCH}' (expected x86_64 or aarch64)" >&2
    exit 1
    ;;
esac

if [[ ! -f "$KERNEL_IMAGE" ]]; then
  echo "ERROR: guest kernel does not exist: ${KERNEL_IMAGE}" >&2
  exit 1
fi

# KERNEL_DOCKER_BUILD_OPTIONS adds docker build options, as for build.sh.
# shellcheck disable=SC2086 # one option per word
docker build --target smoke --tag "$SMOKE_IMAGE" ${KERNEL_DOCKER_BUILD_OPTIONS:-} "$SCRIPT_DIR"

boot_log="$(mktemp)"
container_id=""
cleanup() {
  if [[ -n "$container_id" ]]; then
    docker rm --force "$container_id" >/dev/null 2>&1 || true
  fi
  rm -f "$boot_log"
}
trap cleanup EXIT

# The Buildkite Docker daemon is remote from the command container, so a bind
# mount would resolve on the daemon host. docker cp transfers the client-side
# build output into the smoke container explicitly.
container_id="$(docker create \
  "$SMOKE_IMAGE" \
  timeout 90 \
    "$qemu_bin" \
      -machine "$qemu_machine" \
      -cpu max \
      -m 512M \
      -nodefaults \
      -no-reboot \
      -display none \
      "${qemu_serial[@]}" \
      -kernel /tmp/vmlinux.bin \
      -append 'console=ttyS0 root=/dev/vda reboot=t panic=1')"
docker cp "$KERNEL_IMAGE" "${container_id}:/tmp/vmlinux.bin"

status=0
docker start --attach "$container_id" >"$boot_log" 2>&1 || status=$?

cat "$boot_log"
if [[ "$status" -ne 0 && "$status" -ne 124 ]]; then
  echo "ERROR: QEMU exited unexpectedly with status ${status}" >&2
  exit "$status"
fi
if ! grep -Fq "Linux version ${KERNEL_VERSION}" "$boot_log"; then
  echo "ERROR: guest kernel did not reach the Linux entry point" >&2
  exit 1
fi
if ! grep -Fq 'Kernel panic - not syncing: VFS: Unable to mount root fs' "$boot_log"; then
  echo "ERROR: guest kernel did not reach the expected root-filesystem handoff" >&2
  exit 1
fi

echo "Guest kernel ${KERNEL_VERSION} reached the VFS handoff under QEMU"
