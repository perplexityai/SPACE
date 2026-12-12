#!/usr/bin/env bash
# Wrapper for Firecracker RBE privileged Rust tests that need a world-
# traversable staged binary path (for non-root UID re-exec) or a private
# cgroup v2 namespace (`--private-cgroup-ns`).
set -euo pipefail

private_cgroup_ns=0
if [[ "${1:-}" == "--private-cgroup-ns" ]]; then
  private_cgroup_ns=1
  shift
fi

if [[ $# -lt 1 ]]; then
  echo "usage: privileged_rbe_wrapper.sh [--private-cgroup-ns] TEST_BIN [ARGS...]" >&2
  exit 2
fi

test_bin="$1"
shift

tmp_dir="$(mktemp -d /tmp/bazel-priv-rbe.XXXXXX)"
cleanup() {
  rm -rf "${tmp_dir}"
}
trap cleanup EXIT
chmod 0755 "${tmp_dir}"

staged_bin="${tmp_dir}/$(basename "${test_bin}")"
cp -L "${test_bin}" "${staged_bin}"
chmod 0755 "${staged_bin}"

test_bin_abs="$(cd "$(dirname "${test_bin}")" && pwd)/$(basename "${test_bin}")"
if [[ -d "${test_bin_abs}.runfiles" ]]; then
  ln -s "${test_bin_abs}.runfiles" "${staged_bin}.runfiles"
fi
if [[ -f "${test_bin_abs}.runfiles_manifest" ]]; then
  ln -s "${test_bin_abs}.runfiles_manifest" "${staged_bin}.runfiles_manifest"
fi

if [[ -n "${TESTBRIDGE_TEST_ONLY:-}" ]]; then
  set -- "$@" "${TESTBRIDGE_TEST_ONLY}"
fi

if (( private_cgroup_ns )); then
  export SPACE_TEST_EXECUTION_PRIVATE_CGROUP_NS=1
  unshare --cgroup --mount --fork bash -c '
    set -euo pipefail
    mount --make-rprivate /
    umount -l /sys/fs/cgroup 2>/dev/null || true
    mount -t cgroup2 cgroup2 /sys/fs/cgroup
    exec "$@"
  ' -- "${staged_bin}" "$@"
  exit $?
fi

"${staged_bin}" "$@"
