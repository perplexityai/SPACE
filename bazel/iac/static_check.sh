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

# Hermetic infrastructure checks for Bazel tests (see iac_test.bzl). Each tool
# is a pinned, checksummed download passed in by runfiles key; nothing is
# looked up on PATH. The declared sources, listed after --srcs, are copied by
# runfiles key to their workspace paths under a work tree first: the tools
# skip symlinked files when they walk a directory, and a manifest-only
# runfiles layout has no directories to walk.
#
# Usage (DIR and FILE are workspace paths of staged sources):
#   static_check.sh terraform-fmt TERRAFORM DIR... --srcs KEY...
#   static_check.sh packer-fmt PACKER DIR --srcs KEY...
#   static_check.sh helm-lint HELM CHART_DIR [HELM_LINT_ARGS...] --srcs KEY...
#   static_check.sh shellcheck SHELLCHECK FILE... --srcs KEY...
#
# Network modes (functional tests: Terraform downloads the locked providers):
#   static_check.sh terraform-validate TERRAFORM DIR... --srcs KEY...
#   static_check.sh terraform-test TERRAFORM DIR LOCK --srcs KEY...
#   static_check.sh packer-validate PACKER PLUGIN DIR RECIPE... --srcs KEY...
set -euo pipefail

# Terraform and Packer otherwise call home to check for newer releases.
export CHECKPOINT_DISABLE=1

mode="${1:?mode}"
shift

work="$(mktemp -d "${TEST_TMPDIR:-${TMPDIR:-/tmp}}/iac.XXXXXX")"
trap 'rm -rf "${work}"' EXIT

# Keep Helm state inside the test sandbox.
export HELM_CACHE_HOME="${work}/.helm/cache" HELM_CONFIG_HOME="${work}/.helm/config" HELM_DATA_HOME="${work}/.helm/data"

resolve() {
  local path
  path="$(rlocation "$1")" || true
  if [[ -z "${path}" || ! -e "${path}" ]]; then
    echo "static_check: runfile $1 is missing" >&2
    exit 1
  fi
  printf '%s\n' "${path}"
}

tool() {
  local path
  path="$(resolve "$1")"
  if [[ ! -x "${path}" ]]; then
    echo "static_check: pinned tool $1 is not executable" >&2
    exit 1
  fi
  printf '%s\n' "${path}"
}

# Split the mode arguments from the --srcs keys and stage each source.
args=()
while (($#)) && [[ "$1" != --srcs ]]; do
  args+=("$1")
  shift
done
(($#)) || { echo "static_check: no --srcs" >&2; exit 1; }
shift
for key in "$@"; do
  if [[ "${key}" != _main/* ]]; then
    echo "static_check: ${key} is not a workspace source" >&2
    exit 1
  fi
  src="$(resolve "${key}")"
  mkdir -p "${work}/$(dirname "${key#_main/}")"
  cp -L "${src}" "${work}/${key#_main/}"
done
set -- "${args[@]}"

# Require at least one staged file matching NAME under DIR.
require() {
  local dir="$1" name="$2" count
  count=0
  if [[ -d "${work}/${dir}" ]]; then
    count="$(find "${work}/${dir}" -type f -name "${name}" | wc -l | tr -d "[:space:]")"
  fi
  if ((count == 0)); then
    echo "static_check: ${dir} has no ${name} files; the check would test nothing" >&2
    exit 1
  fi
  echo "static_check: ${dir}: ${count} ${name} file(s)"
}

case "${mode}" in
  terraform-fmt)
    terraform="$(tool "$1")"
    shift
    "${terraform}" version
    for dir in "$@"; do
      require "${dir}" '*.tf'
      (cd "${work}" && "${terraform}" fmt -check -recursive -diff "${dir}")
    done
    ;;
  terraform-validate)
    terraform="$(tool "$1")"
    shift
    "${terraform}" version
    # The roots pin the same providers; download each once per test.
    export TF_PLUGIN_CACHE_DIR="${work}/.terraform-plugin-cache"
    mkdir -p "${TF_PLUGIN_CACHE_DIR}"
    for dir in "$@"; do
      require "${dir}" '*.tf'
      if [[ ! -f "${work}/${dir}/.terraform.lock.hcl" ]]; then
        echo "static_check: ${dir} has no .terraform.lock.hcl for -lockfile=readonly" >&2
        exit 1
      fi
      "${terraform}" -chdir="${work}/${dir}" init -backend=false -input=false -lockfile=readonly
      "${terraform}" -chdir="${work}/${dir}" validate
    done
    ;;
  terraform-test)
    terraform="$(tool "$1")"
    dir="$2"
    lock="$3"
    "${terraform}" version
    require "${dir}" '*.tftest.hcl'
    # A module keeps no lock file of its own; use the lock of a root that
    # calls it. Its tests mock every provider, so no credentials.
    cp "${work}/${lock}" "${work}/${dir}/.terraform.lock.hcl"
    "${terraform}" -chdir="${work}/${dir}" init -backend=false -input=false -lockfile=readonly
    "${terraform}" -chdir="${work}/${dir}" test
    # -lockfile=readonly must have left the tracked lock byte-for-byte as is.
    if ! cmp "${work}/${lock}" "${work}/${dir}/.terraform.lock.hcl"; then
      echo "static_check: terraform changed the lock copied from ${lock}" >&2
      exit 1
    fi
    ;;
  packer-validate)
    packer="$(tool "$1")"
    plugin="$(tool "$2")"
    dir="$3"
    shift 3
    "${packer}" version
    export PACKER_CONFIG_DIR="${work}/.packer/config" PACKER_PLUGIN_PATH="${work}/.packer/plugins" PACKER_CACHE_DIR="${work}/.packer/cache"
    require "${dir}" '*.pkr.hcl'
    # Install the pinned plugin, so packer init finds it and downloads nothing.
    "${packer}" plugins install --path "${plugin}" github.com/hashicorp/amazon
    for recipe in "$@"; do
      (cd "${work}/${dir}" && "${packer}" init "${recipe}" && "${packer}" validate -var kubernetes_version=1.36 "${recipe}")
    done
    ;;
  packer-fmt)
    packer="$(tool "$1")"
    dir="$2"
    "${packer}" version
    require "${dir}" '*.pkr.hcl'
    (cd "${work}/${dir}" && "${packer}" fmt -check -diff .)
    ;;
  helm-lint)
    helm="$(tool "$1")"
    chart="$2"
    shift 2
    "${helm}" version --short
    require "${chart}" 'Chart.yaml'
    "${helm}" lint --strict "${work}/${chart}" "$@"
    ;;
  shellcheck)
    shellcheck="$(tool "$1")"
    shift
    "${shellcheck}" --version
    (cd "${work}" && "${shellcheck}" "$@")
    ;;
  *)
    echo "static_check: unknown mode ${mode}" >&2
    exit 2
    ;;
esac
echo "static_check: ${mode} passed"
