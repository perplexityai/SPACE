#!/usr/bin/env bash
# Wrapper for Firecracker RBE privileged Rust tests that need a world-
# traversable test binary / TMPDIR (for non-root UID re-exec) or a private
# cgroup v2 namespace (`--private-cgroup-ns`).
# --- begin runfiles.bash initialization v3 ---
set -uo pipefail; set +e; f=bazel_tools/tools/bash/runfiles/runfiles.bash
# shellcheck disable=SC1090
source "${RUNFILES_DIR:-/dev/null}/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "${RUNFILES_MANIFEST_FILE:-/dev/null}" | cut -f2- -d' ')" 2>/dev/null || \
  source "$0.runfiles/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.exe.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  { echo>&2 "ERROR: cannot find $f"; exit 1; }; f=; set -e
# --- end runfiles.bash initialization v3 ---

resolve_runfile() {
  local path="$1"
  if [[ -e "${path}" ]]; then
    printf '%s\n' "${path}"
    return 0
  fi
  local resolved
  resolved="$(rlocation "${path}")"
  if [[ -z "${resolved}" || ! -e "${resolved}" ]]; then
    echo "privileged_rbe_wrapper.sh: failed to resolve runfile: ${path}" >&2
    exit 1
  fi
  printf '%s\n' "${resolved}"
}

private_cgroup_ns=0
default_filters=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --private-cgroup-ns)
      private_cgroup_ns=1
      shift
      ;;
    --default-filter)
      if [[ $# -lt 2 ]]; then
        echo "privileged_rbe_wrapper.sh: --default-filter requires a pattern" >&2
        exit 2
      fi
      default_filters+=("$2")
      shift 2
      ;;
    *)
      break
      ;;
  esac
done

if [[ $# -lt 1 ]]; then
  echo "usage: privileged_rbe_wrapper.sh [--private-cgroup-ns] [--default-filter PATTERN]... TEST_BIN [ARGS...]" >&2
  exit 2
fi

test_bin="$(resolve_runfile "$1")"
shift

export PATH="${PATH}:/usr/sbin:/sbin"

make_traversable() {
  local dir="$1"
  while [[ -n "${dir}" && "${dir}" != "/" ]]; do
    chmod a+rx "${dir}" 2>/dev/null || true
    dir="$(dirname "${dir}")"
  done
}

test_bin_abs="$(cd "$(dirname "${test_bin}")" && pwd)/$(basename "${test_bin}")"
test_bin_real="$(readlink -f "${test_bin_abs}" 2>/dev/null || printf '%s\n' "${test_bin_abs}")"

staged_dir=""
cleanup() {
  if [[ -n "${staged_dir}" ]]; then
    rm -rf "${staged_dir}"
  fi
}
trap cleanup EXIT

# In Firecracker RBE the action runs as root and `/tmp` is a small tmpfs.
# Avoid copying large debug Rust test binaries into `/tmp` (which exhausts
# `/tmp` when tests like `integration_embedding` copy `current_exe()` multiple
# times): instead make the binary and `${TEST_TMPDIR}` ancestors world-
# traversable and point `TMPDIR` at a `1777` directory on the workspace disk.
if [[ "$(id -u)" -eq 0 ]]; then
  make_traversable "$(dirname "${test_bin_abs}")"
  make_traversable "$(dirname "${test_bin_real}")"
  chmod a+rx "${test_bin_real}" 2>/dev/null || true

  if [[ -n "${TEST_TMPDIR:-}" && -d "${TEST_TMPDIR}" ]]; then
    make_traversable "${TEST_TMPDIR}"
    priv_tmp="${TEST_TMPDIR}/priv-tmp"
    mkdir -p "${priv_tmp}"
    chmod 1777 "${priv_tmp}"
    export TMPDIR="${priv_tmp}"
  fi
fi

staged_bin="${test_bin_abs}"
if [[ ! -x "${test_bin_real}" ]] || ! stat -c '%A' "${test_bin_real}" 2>/dev/null | grep -q 'x$'; then
  stage_root="${TMPDIR:-${TEST_TMPDIR:-/tmp}}"
  staged_dir="$(mktemp -d "${stage_root}/bazel-priv-rbe.XXXXXX")"
  chmod 0755 "${staged_dir}"
  staged_bin="${staged_dir}/$(basename "${test_bin}")"
  cp -L "${test_bin_abs}" "${staged_bin}"
  chmod 0755 "${staged_bin}"
  if [[ -d "${test_bin_abs}.runfiles" ]]; then
    ln -s "${test_bin_abs}.runfiles" "${staged_bin}.runfiles"
  fi
  if [[ -f "${test_bin_abs}.runfiles_manifest" ]]; then
    ln -s "${test_bin_abs}.runfiles_manifest" "${staged_bin}.runfiles_manifest"
  fi
fi

has_positional_filter=0
skip_next=0
after_double_dash=0
for arg in "$@"; do
  if (( after_double_dash )); then
    has_positional_filter=1
    break
  fi
  if (( skip_next )); then
    skip_next=0
    continue
  fi
  case "$arg" in
    --skip|--format|--color|--logfile|--report-time|--shuffle-seed|--test-threads)
      skip_next=1
      ;;
    --)
      after_double_dash=1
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
  set -- "$@" "${TESTBRIDGE_TEST_ONLY}"
elif (( ! has_positional_filter && ${#default_filters[@]} > 0 )); then
  set -- "$@" "${default_filters[@]}"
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
