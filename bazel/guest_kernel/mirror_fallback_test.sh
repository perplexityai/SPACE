#!/usr/bin/env bash
set -euo pipefail

# --- begin runfiles.bash initialization v3 ---
# Copy-pasted from the Bazel Bash runfiles library v3.
set -uo pipefail; set +e; f=bazel_tools/tools/bash/runfiles/runfiles.bash
# shellcheck disable=SC1090
source "${RUNFILES_DIR:-/dev/null}/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "${RUNFILES_MANIFEST_FILE:-/dev/null}" | cut -f2- -d' ')" 2>/dev/null || \
  source "$0.runfiles/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.exe.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  { echo>&2 "ERROR: cannot find $f"; exit 1; }; f=; set -e
# --- end runfiles.bash initialization v3 ---

helper="$(rlocation "${MIRROR_FALLBACK_RLOCATION:?MIRROR_FALLBACK_RLOCATION must be set}")"
# shellcheck source=bazel/guest_kernel/mirror_fallback.sh disable=SC1090
source "${helper}"

output_root="$(mktemp -d)"
trap 'rm -rf "${output_root}"' EXIT

calls_file="${output_root}/calls"
fake_cmd="${output_root}/fake-cmd"
cat > "${fake_cmd}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
calls_file="$1"
mode="$2"
printf '%s\n' "${KERNEL_DOCKER_BUILD_OPTIONS:-<empty>}" >> "${calls_file}"
case "${mode}" in
  ok)
    echo "build ok"
    exit 0
    ;;
  fetch_then_ok)
    if [[ -n "${KERNEL_DOCKER_BUILD_OPTIONS:-}" ]]; then
      echo "downloading layers..."
      echo "ERROR: failed to copy: unexpected EOF"
      exit 1
    fi
    echo "fallback build ok"
    exit 0
    ;;
  compile_fail)
    echo "ERROR: make vmlinux failed with exit code 2"
    exit 2
    ;;
  fetch_always_fail)
    echo "ERROR: failed to do request: i/o timeout"
    exit 1
    ;;
  *)
    echo "unexpected mode: ${mode}" >&2
    exit 99
    ;;
esac
EOF
chmod +x "${fake_cmd}"

assert_calls() {
  local expected="$1"
  local actual
  actual="$(cat "${calls_file}")"
  if [[ "${actual}" != "${expected}" ]]; then
    echo "ASSERTION FAILED: expected calls:" >&2
    printf '%s\n' "${expected}" >&2
    echo "actual calls:" >&2
    printf '%s\n' "${actual}" >&2
    exit 1
  fi
}

# Case 1: Fetch error as final log line -> exactly one retry without mirror, clears build_options.
: > "${calls_file}"
build_options="--build-context=ubuntu=docker-image://ghcr.io/mirror"
run_with_mirror_fallback 30 "${fake_cmd}" "${calls_file}" fetch_then_ok
assert_calls "$(printf '%s\n%s' "--build-context=ubuntu=docker-image://ghcr.io/mirror" "<empty>")"
[[ -z "${build_options}" ]] || { echo "expected build_options to be cleared after fallback" >&2; exit 1; }

# Case 2: Compile-style error -> fatal, no retry, preserves status and build_options.
: > "${calls_file}"
build_options="--build-context=ubuntu=docker-image://ghcr.io/mirror"
status=0
run_with_mirror_fallback 30 "${fake_cmd}" "${calls_file}" compile_fail || status=$?
[[ "${status}" -eq 2 ]] || { echo "expected exit 2, got ${status}" >&2; exit 1; }
assert_calls "--build-context=ubuntu=docker-image://ghcr.io/mirror"
[[ "${build_options}" == "--build-context=ubuntu=docker-image://ghcr.io/mirror" ]] || {
  echo "expected build_options preserved on non-fetch error" >&2
  exit 1
}

# Case 3: Success with mirror options -> single run, no retry.
: > "${calls_file}"
build_options="--build-context=ubuntu=docker-image://ghcr.io/mirror"
run_with_mirror_fallback 30 "${fake_cmd}" "${calls_file}" ok
assert_calls "--build-context=ubuntu=docker-image://ghcr.io/mirror"

# Case 4: No mirror options -> single direct run, no retry even on fetch error.
: > "${calls_file}"
build_options=""
status=0
run_with_mirror_fallback 30 "${fake_cmd}" "${calls_file}" fetch_always_fail || status=$?
[[ "${status}" -eq 1 ]] || { echo "expected exit 1, got ${status}" >&2; exit 1; }
assert_calls "<empty>"

echo "mirror_fallback_test: all 4 cases passed"
