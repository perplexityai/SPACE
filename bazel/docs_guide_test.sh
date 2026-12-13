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
    echo "docs_guide_test.sh: failed to resolve runfile: ${path}" >&2
    exit 1
  fi
  printf '%s\n' "${resolved}"
}

runner_rloc=""
guide_rloc=""
diagram_rlocs=()
repo_rlocs=()
extra_args=()
mode=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --runner)
      runner_rloc="$2"
      shift 2
      ;;
    --guide)
      guide_rloc="$2"
      shift 2
      ;;
    --diagrams)
      mode="diagrams"
      shift
      ;;
    --repo-inputs)
      mode="repo"
      shift
      ;;
    --)
      shift
      extra_args=("$@")
      break
      ;;
    *)
      if [[ "${mode}" == "diagrams" ]]; then
        diagram_rlocs+=("$1")
      elif [[ "${mode}" == "repo" ]]; then
        repo_rlocs+=("$1")
      else
        echo "docs_guide_test.sh: unknown argument: $1" >&2
        exit 2
      fi
      shift
      ;;
  esac
done

if [[ -z "${runner_rloc}" || -z "${guide_rloc}" ]]; then
  echo "docs_guide_test.sh: --runner and --guide are required" >&2
  exit 2
fi

runner_bin="$(resolve_runfile "${runner_rloc}")"
guide_tar="$(resolve_runfile "${guide_rloc}")"

tmp_root="${TEST_TMPDIR:-$(mktemp -d)}"
manifest="${tmp_root}/docs_guide_test.manifest"
: > "${manifest}"
for rloc in "${repo_rlocs[@]}"; do
  [[ -n "${rloc}" ]] || continue
  src="$(resolve_runfile "${rloc}")"
  rel="${rloc#*/}"
  printf '%s\t%s\n' "${rel}" "${src}" >> "${manifest}"
done

diagram_paths=()
for rloc in "${diagram_rlocs[@]}"; do
  [[ -n "${rloc}" ]] || continue
  diagram_paths+=("$(resolve_runfile "${rloc}")")
done

exec "${runner_bin}" \
  --mode guide-test \
  --guide "${guide_tar}" \
  --manifest "${manifest}" \
  --diagrams "${diagram_paths[@]}" \
  -- "${extra_args[@]}"
