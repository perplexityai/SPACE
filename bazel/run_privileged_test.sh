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
test_bin_abs="$(cd "$(dirname "${test_bin}")" && pwd)/$(basename "${test_bin}")"
if [[ -d "${test_bin_abs}.runfiles" ]]; then
  ln -s "${test_bin_abs}.runfiles" "${staged_bin}.runfiles"
fi
if [[ -f "${test_bin_abs}.runfiles_manifest" ]]; then
  ln -s "${test_bin_abs}.runfiles_manifest" "${staged_bin}.runfiles_manifest"
fi

if [[ -n "${SPACE_PRIVILEGED_TEST_FILTERS:-}" ]]; then
  # Undo only the split target's own skips, not additional developer skips.
  export SPACE_CI_REQUIRE_TEST_PRIVILEGE=1
  mapfile -t filters <<<"$SPACE_PRIVILEGED_TEST_FILTERS"
  remaining=("${filters[@]}")
  forwarded=()
  for arg in "$@"; do
    for i in "${!remaining[@]}"; do
      if [[ "$arg" == "--skip=${remaining[i]}" ]]; then
        unset 'remaining[i]'
        continue 2
      fi
    done
    forwarded+=("$arg")
  done
  set -- "${forwarded[@]}"
  has_positional_filter=0
  skip_next=0
  after_double_dash=0
  for arg in "$@"; do
    if ((skip_next)); then
      skip_next=0
      continue
    fi
    if ((after_double_dash)); then
      has_positional_filter=1
      break
    fi
    case "${arg}" in
      --)
        after_double_dash=1
        ;;
      --skip|--test-threads|--logfile|--color|--format|--shuffle-seed)
        skip_next=1
        ;;
      -*)
        ;;
      *)
        has_positional_filter=1
        break
        ;;
    esac
  done
  if [[ -n "${TESTBRIDGE_TEST_ONLY:-}" ]]; then
    set -- "$@" "$TESTBRIDGE_TEST_ONLY"
  elif (( ! has_positional_filter )); then
    set -- "$@" "${filters[@]}"
  fi
  # libtest succeeds on empty selections. Check the final arguments before sudo.
  if ! "$staged_bin" --list "$@" | grep -E ': test$' >/dev/null; then
    echo "No privileged tests selected for $test_bin" >&2
    exit 1
  fi
fi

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
