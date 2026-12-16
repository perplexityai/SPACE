#!/usr/bin/env bash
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
    echo "service_test_wrapper.sh: failed to resolve runfile: ${path}" >&2
    exit 1
  fi
  printf '%s\n' "${resolved}"
}

if [[ $# -lt 1 ]]; then
  echo "usage: service_test_wrapper.sh TEST_BIN [ARGS...]" >&2
  exit 2
fi

test_bin="$(resolve_runfile "$1")"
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

if [[ -n "${SPACE_ITEST_REDIS_CLUSTER_LABEL:-}" ]]; then
  redis_cluster_port="$(lookup_port "${SPACE_ITEST_REDIS_CLUSTER_LABEL}")"
  export SPACE_TEST_REDIS_CLUSTER_URL="redis://127.0.0.1:${redis_cluster_port}"
fi

if [[ -n "${SPACE_ITEST_POSTGRES_LABEL:-}" ]]; then
  pg_port="$(lookup_port "${SPACE_ITEST_POSTGRES_LABEL}")"
  export SPACE_TEST_POSTGRES_ADMIN_URL="postgres://postgres@127.0.0.1:${pg_port}/postgres?sslmode=disable"
fi

if [[ -n "${SPACE_ITEST_BARE_POSTGRES_LABEL:-}" ]]; then
  bare_pg_port="$(lookup_port "${SPACE_ITEST_BARE_POSTGRES_LABEL}")"
  export SPACE_TEST_BARE_POSTGRES_ADMIN_URL="postgres://postgres@127.0.0.1:${bare_pg_port}/postgres?sslmode=disable"
fi

if [[ -n "${SPACE_ITEST_POSTGRES_LAUNCHER:-}" ]]; then
  pg_launcher="$(resolve_runfile "${SPACE_ITEST_POSTGRES_LAUNCHER}")"
  pg_initdb="$(resolve_runfile "${SPACE_ITEST_POSTGRES_INITDB}")"
  pg_bin="$(resolve_runfile "${SPACE_ITEST_POSTGRES_BIN}")"
  export SPACE_TEST_POSTGRES_LAUNCHER="${pg_launcher}"
  export SPACE_TEST_POSTGRES_INITDB="${pg_initdb}"
  export SPACE_TEST_POSTGRES_BIN="${pg_bin}"
fi

export SPACE_CI_REQUIRE_TEST_DEPS=1
export NEXTEST=1
export AWS_EC2_METADATA_DISABLED=true

if [[ -n "${SPACE_ITEST_EXTRA_PATH_TOOL:-}" ]]; then
  extra_tool="$(resolve_runfile "${SPACE_ITEST_EXTRA_PATH_TOOL}")"
  if [[ -d "${extra_tool}" ]]; then
    export PATH="$(cd "${extra_tool}" && pwd):${PATH}"
  else
    export PATH="$(cd "$(dirname "${extra_tool}")" && pwd):${PATH}"
  fi
fi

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

if [[ "${SPACE_CI_REQUIRE_TEST_PRIVILEGE:-}" == "1" ]]; then
  export PATH="${PATH}:/usr/sbin:/sbin"
fi

exec_args=("$@")
shard_args=()
total_shards="${TEST_TOTAL_SHARDS:-1}"
if [[ "${total_shards}" =~ ^[0-9]+$ ]] && (( total_shards > 1 )); then
  shard_index="${TEST_SHARD_INDEX:-0}"
  if [[ -n "${TEST_SHARD_STATUS_FILE:-}" ]]; then
    touch "${TEST_SHARD_STATUS_FILE}"
  fi
  exec_args=()
  list_filter_args=()
  list_pos_args=()
  after_double_dash=0
  raw_args=("$@")
  i=0
  while (( i < ${#raw_args[@]} )); do
    arg="${raw_args[$i]}"
    if (( after_double_dash )); then
      list_pos_args+=("${arg}")
    else
      case "${arg}" in
        --)
          after_double_dash=1
          ;;
        --skip)
          list_filter_args+=("${arg}")
          if (( i + 1 < ${#raw_args[@]} )); then
            i=$(( i + 1 ))
            list_filter_args+=("${raw_args[$i]}")
          fi
          ;;
        --skip=*|--exact)
          list_filter_args+=("${arg}")
          ;;
        --ignored|--include-ignored)
          list_filter_args+=("${arg}")
          exec_args+=("${arg}")
          ;;
        --test-threads|--color|--format|--logfile|--shuffle-seed|-Z)
          exec_args+=("${arg}")
          if (( i + 1 < ${#raw_args[@]} )); then
            i=$(( i + 1 ))
            exec_args+=("${raw_args[$i]}")
          fi
          ;;
        -*)
          exec_args+=("${arg}")
          ;;
        *)
          list_pos_args+=("${arg}")
          ;;
      esac
    fi
    i=$(( i + 1 ))
  done
  if [[ -n "${TESTBRIDGE_TEST_ONLY:-}" ]]; then
    list_pos_args+=("${TESTBRIDGE_TEST_ONLY}")
  fi
  list_args=(--list --format=terse)
  if (( ${#list_filter_args[@]} > 0 )); then
    list_args+=("${list_filter_args[@]}")
  fi
  if (( ${#list_pos_args[@]} > 0 )); then
    list_args+=(-- "${list_pos_args[@]}")
  fi
  test_list="$("${test_bin}" "${list_args[@]}")"
  sorted_tests="$(printf '%s\n' "${test_list}" | sed -n 's/: test$//p' | LC_ALL=C sort)"
  shard_tests=()
  test_idx=0
  if [[ -n "${sorted_tests}" ]]; then
    while IFS= read -r test_name; do
      if (( test_idx % total_shards == shard_index )); then
        shard_tests+=("${test_name}")
      fi
      test_idx=$(( test_idx + 1 ))
    done <<< "${sorted_tests}"
  fi
  if (( ${#shard_tests[@]} == 0 )); then
    exit 0
  fi
  shard_args=(--exact "${shard_tests[@]}")
elif [[ -n "${TESTBRIDGE_TEST_ONLY:-}" ]]; then
  shard_args=("${TESTBRIDGE_TEST_ONLY}")
fi

cmd_args=()
if (( ${#extra_args[@]} > 0 )); then
  cmd_args+=("${extra_args[@]}")
fi
if (( ${#exec_args[@]} > 0 )); then
  cmd_args+=("${exec_args[@]}")
fi
if (( ${#shard_args[@]} > 0 )); then
  cmd_args+=("${shard_args[@]}")
fi

if [[ "${SPACE_CI_REQUIRE_TEST_PRIVILEGE:-}" == "1" && "$(id -u)" -eq 0 ]]; then
  make_traversable() {
    local dir="$1"
    while [[ -n "${dir}" && "${dir}" != "/" ]]; do
      chmod a+rx "${dir}" 2>/dev/null || true
      dir="$(dirname "${dir}")"
    done
  }

  test_bin_abs="$(cd "$(dirname "${test_bin}")" && pwd)/$(basename "${test_bin}")"
  test_bin_real="$(readlink -f "${test_bin_abs}" 2>/dev/null || printf '%s\n' "${test_bin_abs}")"
  make_traversable "$(dirname "${test_bin_abs}")"
  make_traversable "$(dirname "${test_bin_real}")"
  chmod a+rx "${test_bin_real}" 2>/dev/null || true

  # Keep TMPDIR on /tmp (mode 1777, short path) so non-root child processes
  # can traverse temp directories (e.g. `volume_socket`) without exceeding
  # Linux's 108-byte Unix socket SUN_LEN limit on long Bazel TEST_TMPDIR paths.
  export TMPDIR=/tmp

  staged_dir=""
  cleanup() {
    if [[ -n "${staged_dir}" ]]; then
      rm -rf "${staged_dir}"
    fi
  }
  trap cleanup EXIT

  staged_bin="${test_bin_abs}"
  if [[ ! -x "${test_bin_real}" ]] || ! stat -c '%A' "${test_bin_real}" 2>/dev/null | grep -q 'x$'; then
    stage_root="${TMPDIR:-${TEST_TMPDIR:-/tmp}}"
    staged_dir="$(mktemp -d "${stage_root}/bazel-service-priv.XXXXXX")"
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

  "${staged_bin}" "${cmd_args[@]+"${cmd_args[@]}"}"
  exit $?
fi

exec "${test_bin}" "${cmd_args[@]+"${cmd_args[@]}"}"
