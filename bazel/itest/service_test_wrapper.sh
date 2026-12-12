#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: service_test_wrapper.sh TEST_BIN [ARGS...]" >&2
  exit 2
fi

test_bin="$1"
shift

lookup_port() {
  local label="$1"
  local port
  port="$(printf '%s\n' "${ASSIGNED_PORTS:-}" | sed -nE "s|.*\"[^\"]*${label}\":\"?([0-9]+)\"?.*|\1|p")"
  if [[ -z "${port}" ]]; then
    echo "service_test_wrapper.sh: port for ${label} not found in ASSIGNED_PORTS=${ASSIGNED_PORTS:-<unset>}" >&2
    exit 1
  fi
  printf '%s\n' "${port}"
}

if [[ -n "${SPACE_ITEST_REDIS_LABEL:-}" ]]; then
  redis_port="$(lookup_port "${SPACE_ITEST_REDIS_LABEL}")"
  export SPACE_TEST_REDIS_URL="redis://127.0.0.1:${redis_port}"
fi

if [[ -n "${SPACE_ITEST_POSTGRES_LABEL:-}" ]]; then
  pg_port="$(lookup_port "${SPACE_ITEST_POSTGRES_LABEL}")"
  export SPACE_TEST_POSTGRES_ADMIN_URL="postgres://postgres@127.0.0.1:${pg_port}/postgres?sslmode=disable"
fi

if [[ -n "${SPACE_ITEST_BARE_POSTGRES_LABEL:-}" ]]; then
  bare_pg_port="$(lookup_port "${SPACE_ITEST_BARE_POSTGRES_LABEL}")"
  export SPACE_TEST_BARE_POSTGRES_ADMIN_URL="postgres://postgres@127.0.0.1:${bare_pg_port}/postgres?sslmode=disable"
fi

export SPACE_CI_REQUIRE_TEST_DEPS=1
export NEXTEST=1
export AWS_EC2_METADATA_DISABLED=true

extra_args=()
has_include_ignored=0
has_test_threads=0
for arg in "$@"; do
  case "${arg}" in
    --include-ignored)
      has_include_ignored=1
      ;;
    --test-threads|--test-threads=*)
      has_test_threads=1
      ;;
  esac
done
if (( ! has_include_ignored )); then
  extra_args+=(--include-ignored)
fi
if (( ! has_test_threads )); then
  # Cap libtest parallelism so large service-backed suites do not exhaust
  # per-target Postgres connections or starve timing-sensitive tests on
  # high-core-count RBE workers.
  extra_args+=(--test-threads=4)
fi

if [[ "${SPACE_CI_REQUIRE_TEST_PRIVILEGE:-}" == "1" && "$(id -u)" -eq 0 ]]; then
  # Stage a world-executable copy under /tmp so privileged tests that drop to
  # non-root UIDs and re-exec `std::env::current_exe()` (e.g. `volume_socket`)
  # do not fail traversing 0700 parent directories.
  tmp_dir="$(mktemp -d /tmp/bazel-service-priv.XXXXXX)"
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
  if [[ -n "${TESTBRIDGE_TEST_ONLY:-}" ]]; then
    "${staged_bin}" "${extra_args[@]}" "$@" "${TESTBRIDGE_TEST_ONLY}"
    exit $?
  fi
  "${staged_bin}" "${extra_args[@]}" "$@"
  exit $?
fi

if [[ -n "${TESTBRIDGE_TEST_ONLY:-}" ]]; then
  exec "${test_bin}" "${extra_args[@]}" "$@" "${TESTBRIDGE_TEST_ONLY}"
fi

exec "${test_bin}" "${extra_args[@]}" "$@"
