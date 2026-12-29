#!/usr/bin/env bash
# --- begin runfiles.bash initialization v3 ---
set -uo pipefail; set +e; f=bazel_tools/tools/bash/runfiles/runfiles.bash
# shellcheck disable=SC1090
source "${RUNFILES_DIR:-/dev/null}/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "${RUNFILES_MANIFEST_FILE:-/dev/null}" | cut -f2- -d' ')" 2>/dev/null || \
  source "$0.runfiles/$f" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  source "$(grep -sm1 "^$f " "$0.exe.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \
  true
f=; set -e
# --- end runfiles.bash initialization v3 ---

resolve_runfile() {
  local path="$1"
  if [[ -e "${path}" ]]; then
    printf '%s\n' "${path}"
    return 0
  fi
  if declare -F rlocation >/dev/null 2>&1; then
    local resolved
    resolved="$(rlocation "${path}")"
    if [[ -n "${resolved}" && -e "${resolved}" ]]; then
      printf '%s\n' "${resolved}"
      return 0
    fi
  fi
  echo "gateway_traffic_runner.sh: failed to resolve runfile: ${path}" >&2
  exit 1
}

mode="run"
gateway=""
control=""
build_git_sha_file=""
python_bin="python3"
suites=()
tls_identity_files=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --suite=*)
      suites+=("${1#--suite=}")
      shift
      ;;
    --tls-identity-file=*)
      tls_identity_files+=("${1#--tls-identity-file=}")
      shift
      ;;
    --check-wiring)
      mode="check"
      shift
      ;;
    --gateway)
      gateway="$2"
      shift 2
      ;;
    --control)
      control="$2"
      shift 2
      ;;
    --build-git-sha)
      build_git_sha_file="$2"
      shift 2
      ;;
    --python)
      python_bin="$2"
      shift 2
      ;;
    --)
      shift
      break
      ;;
    *)
      break
      ;;
  esac
done

((${#suites[@]})) || { echo "No traffic suite selected" >&2; exit 1; }

gateway="$(resolve_runfile "${gateway}")"
control="$(resolve_runfile "${control}")"
[[ -n "$gateway" && -x "$gateway" ]] || { echo "Missing gateway binary: $gateway" >&2; exit 1; }
[[ -n "$control" && -x "$control" ]] || { echo "Missing control binary: $control" >&2; exit 1; }

# Resolve before prepare_work_root changes the working directory. Keep the
# runfile's own name (-s): the runner matches files to their pins by name.
for i in "${!tls_identity_files[@]}"; do
  tls_identity_files[i]="$(realpath -s "$(resolve_runfile "${tls_identity_files[i]}")")"
done

if [[ -n "$build_git_sha_file" ]]; then
  build_git_sha_file="$(resolve_runfile "${build_git_sha_file}")"
fi

if [[ "$python_bin" == external/* ]]; then
  python_bin="$(resolve_runfile "${python_bin#external/}")"
fi

gateway_abs="$(realpath "$gateway")"
control_abs="$(realpath "$control")"
if [[ "$python_bin" == */* ]]; then
  python_bin="$(realpath "$python_bin")"
fi
# The functional tests run unsandboxed: keep the toolchain's interpreter and
# pip from writing bytecode into its external repository.
export PYTHONDONTWRITEBYTECODE=1

build_git_sha="unknown"
if [[ -n "$build_git_sha_file" && -r "$build_git_sha_file" ]]; then
  sha_val="$(tr -d '[:space:]' < "$build_git_sha_file")"
  if [[ -n "$sha_val" ]]; then
    build_git_sha="$sha_val"
  fi
fi

# The traffic harness uses Git to assemble its run manifest. Tests need a
# writable checkout in their own scratch directory, not the shared runfiles.
#
# When already inside a real Git checkout (e.g. `bazel run`), use it directly.
# Otherwise, stage a writable work tree with a real minimal `.git` repository
# so system `git` continues to work across `sudo` PATH resets; fall back to a
# PATH `git` shim only if `git` is not installed.
runner_tmp=""
venv_tmp=""
cleanup_tmp() {
  if [[ -n "${runner_tmp}" ]]; then
    rm -rf "${runner_tmp}" 2>/dev/null || true
  fi
  if [[ -n "${venv_tmp}" ]]; then
    rm -rf "${venv_tmp}" 2>/dev/null || true
  fi
}

setup_git_shim() {
  local shim_dir="$1"
  mkdir -p "$shim_dir"
  cat > "${shim_dir}/git" <<EOF
#!/usr/bin/env bash
set -euo pipefail
if [[ "\${1:-}" == "rev-parse" && "\${2:-}" == "HEAD" && \$# -eq 2 ]]; then
  printf '%s\n' '${build_git_sha}'
  exit 0
fi
if [[ "\${1:-}" == "status" && "\${2:-}" == "--porcelain" && \$# -eq 2 ]]; then
  exit 0
fi
exit 127
EOF
  chmod +x "${shim_dir}/git"
  export PATH="${shim_dir}:${PATH}"
}

prepare_work_root() {
  local src_root="$1"
  if [[ -z "${TEST_TMPDIR:-}" ]] && git -C "$src_root" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    cd "$src_root"
    return 0
  fi

  local base_dir
  if [[ -n "${TEST_TMPDIR:-}" ]]; then
    runner_tmp="$(mktemp -d "${TEST_TMPDIR}/gateway-traffic.XXXXXXXX")"
    trap cleanup_tmp EXIT
    base_dir="$runner_tmp"
    export HOME="$runner_tmp"
  else
    runner_tmp="$(mktemp -d)"
    trap cleanup_tmp EXIT
    base_dir="$runner_tmp"
  fi

  if ! command -v git >/dev/null 2>&1; then
    setup_git_shim "${base_dir}/git-shim"
    cd "$src_root"
    return 0
  fi

  local work_root="${base_dir}/repo"
  mkdir -p "$work_root"
  if [[ -d "${src_root}/scripts" ]]; then
    cp -RL "${src_root}/scripts" "${work_root}/scripts"
  fi
  if [[ -d "${src_root}/docker" ]]; then
    cp -RL "${src_root}/docker" "${work_root}/docker"
  fi
  cat > "${work_root}/.gitignore" <<'EOF'
/target/
EOF

  git -C "$work_root" init -q
  git -C "$work_root" add -A
  git -C "$work_root" \
    -c user.name="Bazel Test" \
    -c user.email="bazel@localhost" \
    commit -q --allow-empty -m "gateway traffic test (${build_git_sha})"

  cd "$work_root"
}

# Apply caller filters only to the standard suite. TLS always runs its full
# matrix, including when the standard selection has no TLS counterpart.
select_cases() {
  local suite="$1"
  shift
  if [[ "$suite" == tls-authority/on ]]; then
    set -- --filter '*'
  fi
  case_args=(--cases "scripts/netgtw/traffic/$suite" "$@")
}

list_cases() {
  local suite
  for suite in "${suites[@]}"; do
    select_cases "$suite" "$@"
    "$python_bin" scripts/netgtw/traffic/run.py --list "${case_args[@]}"
  done
}

# The wiring check only reads the declared suites from the runfiles, so it
# runs before any work tree, Git or venv setup.
if [[ "$mode" == "check" ]]; then
  # Catch a missing suite even if the remaining targets all pass.
  "$python_bin" - "${suites[@]}" <<'PY'
from pathlib import Path
import sys

root = Path("scripts/netgtw/traffic")
discovered = sorted({str(path.parent.relative_to(root)) for path in root.rglob("*.toml")})
if sorted(sys.argv[1:]) != discovered:
    sys.exit(f"Declared traffic suites {sys.argv[1:]} do not match {discovered}")
PY
  list_cases
  # This standard-only filter must not empty the TLS selection.
  list_cases --filter '05-*' >/dev/null
  echo "Verified gateway traffic binaries and scenario manifests."
  exit 0
fi

repo_root="${BUILD_WORKSPACE_DIRECTORY:-$(pwd)}"
prepare_work_root "$repo_root"

for arg in "$@"; do
  case "$arg" in
    --list)
      list_cases "$@"
      exit 0
      ;;
    --help|-h)
      exec "$python_bin" scripts/netgtw/traffic/run.py "$@"
      ;;
  esac
done

# Fail schema errors and empty selections before creating namespaces.
list_cases "$@"

export PATH="${PATH}:/usr/sbin:/sbin"

for tool in python3 openssl ip nft sysctl unshare mount timeout; do
  command -v "$tool" >/dev/null || { echo "Missing dependency: $tool" >&2; exit 1; }
done

if [[ -n "${TEST_TMPDIR:-}" ]]; then
  environment="${runner_tmp}/venv"
else
  venv_tmp="$(mktemp -d)"
  trap cleanup_tmp EXIT
  environment="${venv_tmp}/venv"
fi
# The declared interpreter's bundled pip installs only the hash-locked
# wheels; no host uv or Python builds the harness environment.
if [[ ! -x "${environment}/bin/python" ]]; then
  "$python_bin" -m venv --without-pip "$environment"
fi
"$python_bin" -m pip --python "${environment}/bin/python" install --quiet \
  --disable-pip-version-check --no-deps --require-hashes --only-binary=:all: \
  --requirement scripts/netgtw/traffic/requirements.txt

mkdir -p "${PWD}/target/gateway-traffic"
owner="$(id -u):$(id -g)"

root=()
if [[ $(id -u) != 0 ]]; then
  root=(sudo)
fi

relay_dir=""
tls_identity_dir=""
relay_pid=""
namespace_pid=""
cleanup_outer() {
  local status=$?
  trap - EXIT INT TERM
  for child in "$namespace_pid" "$relay_pid"; do
    if [[ -n "$child" ]]; then
      kill "$child" 2>/dev/null || true
      wait "$child" 2>/dev/null || true
    fi
  done
  if [[ -n "$relay_dir" ]]; then
    rm -rf -- "$relay_dir"
  fi
  if [[ -n "$tls_identity_dir" ]]; then
    rm -rf -- "$tls_identity_dir"
  fi
  if ((status != 0)) && [[ -n "${TEST_UNDECLARED_OUTPUTS_DIR:-}" ]]; then
    # Retain the harness logs, never runtime credentials or private keys.
    for run in target/gateway-traffic/run.*; do
      [[ -d "$run" ]] || continue
      dest="${TEST_UNDECLARED_OUTPUTS_DIR}/${run##*/}"
      # Copy as the test user so Bazel can read the logs. A failed copy
      # must not prevent scratch cleanup or mask the original failure.
      if ! mkdir -p "$dest" || ! find "$run" -maxdepth 1 -type f -exec cp -t "$dest" -- {} +; then
        echo "Could not collect all traffic logs from $run" >&2
      fi
    done
  fi
  cleanup_tmp
  exit "$status"
}
trap cleanup_outer EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

run_isolated_suite() {
  local output
  output="$(mktemp -d "${PWD}/target/gateway-traffic/run.XXXXXXXX")"
  echo "Traffic artifacts: $output"

  relay_dir="$(mktemp -d /tmp/space-traffic-relay.XXXXXXXX)"
  "$python_bin" scripts/netgtw/traffic/peer.py relay --socket "${relay_dir}/relay.sock" >"${output}/relay.log" 2>&1 &
  relay_pid=$!
  local relay_deadline=$((SECONDS + 30))
  until [[ -S "${relay_dir}/relay.sock" ]]; do
    if ! kill -0 "$relay_pid" 2>/dev/null; then
      local relay_status=0
      wait "$relay_pid" && relay_status=0 || relay_status=$?
      relay_pid=""
      echo "DNS relay exited with status ${relay_status} before binding. relay.log:" >&2
      cat "${output}/relay.log" >&2
      exit 1
    fi
    if ((SECONDS >= relay_deadline)); then
      echo "DNS relay did not bind within 30s. relay.log:" >&2
      cat "${output}/relay.log" >&2
      exit 1
    fi
    sleep 0.02
  done

  # Keep the relay, fixture and venv setup unprivileged. The isolated
  # harness restores output ownership; do not write root-owned bytecode
  # into the caller's working tree or virtual environment.
  "${root[@]}" timeout --kill-after=5s 0 unshare --mount --net --pid --fork --kill-child=TERM --mount-proc \
    env PYTHONDONTWRITEBYTECODE=1 bash scripts/netgtw/traffic/run.sh __isolated \
    "$output" "$gateway_abs" "$control_abs" "$owner" "${relay_dir}/relay.sock" "${environment}/bin/python" "$@" &
  namespace_pid=$!
  wait "$namespace_pid"
  namespace_pid=""

  kill "$relay_pid" 2>/dev/null || true
  wait "$relay_pid" 2>/dev/null || true
  relay_pid=""
  rm -rf -- "$relay_dir"
  relay_dir=""
}

# Bazel downloads the identity (MODULE.bazel). Check it against the reviewed
# pins in tls-authority/run.py so the two copies cannot drift.
prepare_public_origin() {
  tls_identity_dir="$(mktemp -d /tmp/space-public-origin.XXXXXXXX)"
  "$python_bin" - "$tls_identity_dir" "${tls_identity_files[@]}" <<'PY'
import hashlib, importlib.util, subprocess, sys
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "tls_authority_run",
    Path("scripts/netgtw/traffic/tls-authority/run.py"),
)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

identity = Path(sys.argv[1])
sources = {Path(source).name: Path(source) for source in sys.argv[2:]}
if sorted(sources) != sorted(mod.ASSETS):
    raise ValueError(f"public test identity files {sorted(sources)} do not match {sorted(mod.ASSETS)}")
for name, digest in mod.ASSETS.items():
    content = sources[name].read_bytes()
    if hashlib.sha256(content).hexdigest() != digest:
        raise ValueError(f"public test identity checksum mismatch: {name}")
    path = identity / name
    path.write_bytes(content)
    path.chmod(0o600)

subprocess.run(
    ["openssl", "x509", "-in", str(identity / "cert.pem"), "-checkend", "0", "-noout"],
    check=True,
)
PY
}

for suite in "${suites[@]}"; do
  select_cases "$suite" "$@"
  if [[ "$suite" == tls-authority/on ]]; then
    prepare_public_origin
    run_isolated_suite "${case_args[@]}" \
      --origin-certificate "${tls_identity_dir}/cert.pem" \
      --origin-key "${tls_identity_dir}/key.pem"
  else
    run_isolated_suite "${case_args[@]}"
  fi
done
