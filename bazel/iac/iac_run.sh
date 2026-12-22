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

# Generic runner for Bazel-pinned IaC tools and scripts (see iac_run.bzl).
# Resolves declared tools from Bazel runfiles, exposes them first on PATH, and
# runs either a pinned tool or a workspace script inside the configured root
# directory under BUILD_WORKSPACE_DIRECTORY.
#
# Set IAC_RUN_DRY_RUN=1 to print the resolved working directory, pinned tool
# paths, command, and forwarded arguments without executing the command.
set -euo pipefail

export CHECKPOINT_DISABLE=1

mode=""
root_dir=""
script=""
work_dir_override=""
declare -a tool_specs=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode)
      mode="${2:?--mode requires a value}"
      shift 2
      ;;
    --root-dir)
      root_dir="${2:?--root-dir requires a value}"
      shift 2
      ;;
    --script)
      script="${2:?--script requires a value}"
      shift 2
      ;;
    --tool)
      tool_specs+=("${2:?--tool requires NAME=RLOCATION}")
      shift 2
      ;;
    --work-dir)
      work_dir_override="${2:?--work-dir requires a value}"
      shift 2
      ;;
    --)
      shift
      break
      ;;
    *)
      echo "ERROR: unknown iac_run flag: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "${mode}" || -z "${root_dir}" ]]; then
  echo "ERROR: --mode and --root-dir are required" >&2
  exit 2
fi

resolve() {
  local path
  path="$(rlocation "$1")" || true
  if [[ -z "${path}" || ! -e "${path}" ]]; then
    echo "ERROR: missing runfile $1" >&2
    exit 1
  fi
  printf '%s' "${path}"
}

tool_bin="$(mktemp -d "${TEST_TMPDIR:-${TMPDIR:-/tmp}}/iac-run-bin.XXXXXX")"
trap 'rm -rf "${tool_bin}"' EXIT

declare -a resolved_tools=()
primary_tool=""
for spec in "${tool_specs[@]}"; do
  name="${spec%%=*}"
  rloc="${spec#*=}"
  if [[ -z "${name}" || -z "${rloc}" || "${name}" == "${spec}" ]]; then
    echo "ERROR: invalid --tool spec: ${spec}" >&2
    exit 2
  fi
  resolved="$(resolve "${rloc}")"
  if [[ ! -x "${resolved}" ]]; then
    echo "ERROR: tool ${name} is not executable: ${resolved}" >&2
    exit 1
  fi
  ln -s "${resolved}" "${tool_bin}/${name}"
  resolved_tools+=("${name}=${resolved}")
  if [[ "${mode}" == "terraform" && "${name}" == "terraform" ]]; then
    primary_tool="${resolved}"
  fi
done

export PATH="${tool_bin}:${PATH}"

if [[ -n "${work_dir_override}" ]]; then
  work_dir="${work_dir_override}"
else
  if [[ -z "${BUILD_WORKSPACE_DIRECTORY:-}" ]]; then
    echo "ERROR: BUILD_WORKSPACE_DIRECTORY is unset (run via bazel run or pass --work-dir)" >&2
    exit 2
  fi
  work_dir="${BUILD_WORKSPACE_DIRECTORY}/${root_dir}"
fi

if [[ ! -d "${work_dir}" ]]; then
  echo "ERROR: working directory does not exist: ${work_dir}" >&2
  exit 1
fi

case "${mode}" in
  terraform)
    if [[ -z "${primary_tool}" ]]; then
      echo "ERROR: terraform mode requires --tool terraform=RLOCATION" >&2
      exit 2
    fi
    exec_cmd=("${primary_tool}")
    ;;
  script)
    if [[ -z "${script}" ]]; then
      echo "ERROR: script mode requires --script" >&2
      exit 2
    fi
    script_path="${work_dir}/${script}"
    if [[ ! -x "${script_path}" ]]; then
      echo "ERROR: script is missing or not executable: ${script_path}" >&2
      exit 1
    fi
    exec_cmd=("${script_path}")
    ;;
  *)
    echo "ERROR: unknown mode: ${mode}" >&2
    exit 2
    ;;
esac

if [[ "${IAC_RUN_DRY_RUN:-0}" == "1" ]]; then
  printf 'MODE=%s\n' "${mode}"
  printf 'ROOT_DIR=%s\n' "${root_dir}"
  printf 'WORK_DIR=%s\n' "${work_dir}"
  printf 'EXEC=%s\n' "${exec_cmd[0]}"
  for entry in "${resolved_tools[@]}"; do
    printf 'TOOL=%s\n' "${entry}"
  done
  for arg in "$@"; do
    printf 'ARG=%s\n' "${arg}"
  done
  exit 0
fi

cd "${work_dir}"
status=0
"${exec_cmd[@]}" "$@" || status=$?
exit "${status}"
