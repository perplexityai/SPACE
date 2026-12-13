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
  local resolved
  resolved="$(rlocation "${path}")"
  if [[ -z "${resolved}" || ! -e "${resolved}" ]]; then
    echo "node_test_runner.sh: failed to resolve runfile: ${path}" >&2
    exit 1
  fi
  printf '%s\n' "${resolved}"
}

node_rloc=""
nm_rloc=""
workdir=""
cmd="node"
input_rlocs=()
test_args=()
parsing_inputs=0

while [[ $# -gt 0 ]]; do
  if [[ "${parsing_inputs}" -eq 1 ]]; then
    if [[ "$1" == "--" ]]; then
      shift
      test_args=("$@")
      break
    fi
    input_rlocs+=("$1")
    shift
    continue
  fi

  case "$1" in
    --node)
      node_rloc="$2"
      shift 2
      ;;
    --node-modules)
      nm_rloc="$2"
      shift 2
      ;;
    --workdir)
      workdir="$2"
      shift 2
      ;;
    --command)
      cmd="$2"
      shift 2
      ;;
    --inputs)
      parsing_inputs=1
      shift
      ;;
    --)
      shift
      test_args=("$@")
      break
      ;;
    *)
      echo "node_test_runner.sh: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "${node_rloc}" ]]; then
  echo "node_test_runner.sh: --node is required" >&2
  exit 2
fi

node_bin="$(resolve_runfile "${node_rloc}")"
node_dir="$(cd "$(dirname "${node_bin}")" && pwd -P)"

tmp_root="${TEST_TMPDIR:-$(mktemp -d)}"
work_root="${tmp_root}/work"
home_dir="${tmp_root}/home"
rm -rf "${work_root}" "${home_dir}"
mkdir -p "${work_root}" "${home_dir}"

for rloc in "${input_rlocs[@]}"; do
  [[ -n "${rloc}" ]] || continue
  src="$(resolve_runfile "${rloc}")"
  # Strip leading repository segment (e.g. _main/) to obtain the repo-relative path.
  rel="${rloc#*/}"
  mkdir -p "${work_root}/$(dirname "${rel}")"
  cp -RL "${src}" "${work_root}/${rel}"
done
chmod -R u+w "${work_root}"

pkg_dir="${work_root}"
if [[ -n "${workdir}" ]]; then
  pkg_dir="${work_root}/${workdir}"
  mkdir -p "${pkg_dir}"
fi

path_prefix="${node_dir}"
if [[ -n "${nm_rloc}" ]]; then
  if [[ -z "${workdir}" ]]; then
    echo "node_test_runner.sh: --workdir is required when --node-modules is set" >&2
    exit 2
  fi
  nm_tar="$(resolve_runfile "${nm_rloc}")"
  tar -xf "${nm_tar}" -C "${pkg_dir}"
  path_prefix="${path_prefix}:${pkg_dir}/node_modules/.bin"
fi

export HOME="${home_dir}"
export PATH="${path_prefix}:${PATH}"
cd "${pkg_dir}"
if [[ "${cmd}" == "node" ]]; then
  exec "${node_bin}" "${test_args[@]}"
fi
exec "${cmd}" "${test_args[@]}"
