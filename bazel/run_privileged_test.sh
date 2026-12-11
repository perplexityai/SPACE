#!/usr/bin/env bash
# Bazel `--run_under` wrapper for local privileged Rust tests.
#
# Elevates only the test binary via `sudo` so the Bazel client and server stay
# non-root and share the BuildBuddy-backed cache cleanly. Stages a world-
# executable copy under /tmp because Bazel's output_base is 0700 and tests such
# as `volume_socket` and `gateway_isolation` drop to non-root UIDs and re-exec
# `std::env::current_exe()`.
set -euo pipefail

test_bin=$1
shift

tmp_dir=$(mktemp -d /tmp/bazel-priv-test.XXXXXX)
trap 'rm -rf "${tmp_dir}"' EXIT
chmod 0755 "${tmp_dir}"
staged_bin="${tmp_dir}/$(basename "${test_bin}")"
cp -L "${test_bin}" "${staged_bin}"
chmod 0755 "${staged_bin}"

if [[ "$(basename "${test_bin}")" == "integration_embedding" ]]; then
  export SPACE_TEST_EXECUTION_PRIVATE_CGROUP_NS=1
  sudo --preserve-env \
    unshare --cgroup --mount --fork bash -c '
      set -euo pipefail
      mount --make-rprivate /
      umount -l /sys/fs/cgroup 2>/dev/null || true
      mount -t cgroup2 cgroup2 /sys/fs/cgroup
      exec "$@"
    ' -- "${staged_bin}" "$@"
  exit $?
fi

sudo --preserve-env "${staged_bin}" "$@"
