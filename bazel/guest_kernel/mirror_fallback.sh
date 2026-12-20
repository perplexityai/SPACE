#!/usr/bin/env bash
# Shared bounded mirror-fetch fallback helper for guest_kernel_smoke_test.sh.
# Expects caller to define `output_root` (temp dir) and `build_options` (string;
# empty when not using mirror build contexts).

# Match registry fetch errors from BuildKit/Docker so only mirror transport
# failures fall back to the upstream Dockerfile base (compilation and QEMU
# failures remain fatal).
readonly FETCH_FAILURE='^ERROR:.*(httpReadSeeker|could not fetch content descriptor|failed to copy:|unexpected status|failed to verify|blob unknown|failed to do request|failed to resolve source metadata|i/o timeout|connection reset|connection refused|TLS handshake timeout|unexpected EOF|no such host|context deadline exceeded)'

timeout_bin="$(command -v timeout || command -v gtimeout || true)"

with_deadline() {
  local seconds="$1"
  shift
  if [[ -n "${timeout_bin}" ]]; then
    "${timeout_bin}" --kill-after=10 "${seconds}" "$@"
  else
    "$@"
  fi
}

# Run a command with mirror build-contexts under a bounded deadline; if it
# fails due to a registry fetch error or times out while using the mirror,
# disable mirror contexts for this and subsequent builds and retry once from
# the Dockerfile source.
run_with_mirror_fallback() {
  local deadline="$1"
  shift
  if [[ -z "${build_options}" ]]; then
    KERNEL_DOCKER_BUILD_OPTIONS="" "$@"
    return $?
  fi

  local log started took status=0 last_error=""
  local -a pipe_statuses=()
  log="$(mktemp "${output_root:-${TMPDIR:-/tmp}}/build-log.XXXXXX")"
  started="${SECONDS}"

  # Foreground pipeline ensures tee finishes writing `${log}` before we inspect
  # it, while PIPESTATUS[0] captures the command's own exit code.
  set +e
  with_deadline "${deadline}" env KERNEL_DOCKER_BUILD_OPTIONS="${build_options}" "$@" 2>&1 | tee "${log}"
  pipe_statuses=("${PIPESTATUS[@]}")
  set -e
  status="${pipe_statuses[0]}"
  took="$((SECONDS - started))"

  if [[ "${status}" -eq 0 ]]; then
    rm -f "${log}"
    return 0
  fi

  last_error="$(awk '/^ERROR:/ { line = $0 } END { print line }' "${log}")"
  rm -f "${log}"
  local timed_out=false
  if [[ -n "${timeout_bin}" && ( "${status}" -eq 124 || "${status}" -eq 137 ) && "${took}" -ge "$((deadline - 3))" ]]; then
    timed_out=true
  fi
  if [[ "${timed_out}" == "true" || "${last_error}" =~ ${FETCH_FAILURE} ]]; then
    echo "WARNING: mirror fetch failed or timed out; retrying from Dockerfile source without mirror" >&2
    build_options=""
    KERNEL_DOCKER_BUILD_OPTIONS="" "$@"
    return $?
  fi
  return "${status}"
}
