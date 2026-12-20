#!/usr/bin/env bash
# Hermetic infrastructure checks for Bazel tests. Each tool is a pinned,
# checksummed download passed in by runfiles path; nothing is looked up on PATH.
# Sources are copied out of the runfiles tree first because the tools skip
# symlinked files when they walk a directory.
#
# Usage, from the runfiles root (the test's working directory):
#   static_check.sh terraform-fmt TERRAFORM DIR...
#   static_check.sh no-provider-backend DIR
#   static_check.sh packer-fmt PACKER DIR
#   static_check.sh helm-lint HELM CHART_DIR [HELM_LINT_ARGS...]
#   static_check.sh shellcheck SHELLCHECK FILE...
set -euo pipefail

# Terraform and Packer otherwise call home to check for newer releases.
export CHECKPOINT_DISABLE=1

mode="${1:?mode}"
shift

work="$(mktemp -d "${TEST_TMPDIR:-${TMPDIR:-/tmp}}/iac.XXXXXX")"
trap 'rm -rf "${work}"' EXIT

# Keep Helm state inside the test sandbox.
export HELM_CACHE_HOME="${work}/.helm/cache" HELM_CONFIG_HOME="${work}/.helm/config" HELM_DATA_HOME="${work}/.helm/data"

tool() {
  local path="$1"
  if [[ ! -x "${path}" ]]; then
    echo "static_check: pinned tool ${path} is missing or not executable" >&2
    exit 1
  fi
  printf '%s\n' "$(cd "$(dirname "${path}")" && pwd)/$(basename "${path}")"
}

# Copy DIR under the work tree and require at least one file matching NAME.
copy_dir() {
  local dir="$1" name="$2" count
  mkdir -p "${work}/${dir}"
  cp -RL "${dir}/." "${work}/${dir}/"
  count="$(find "${work}/${dir}" -type f -name "${name}" | wc -l | tr -d "[:space:]")"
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
      copy_dir "${dir}" '*.tf'
      (cd "${work}" && "${terraform}" fmt -check -recursive -diff "${dir}")
    done
    ;;
  no-provider-backend)
    dir="$1"
    copy_dir "${dir}" '*.tf'
    # A provider or backend block would stop other roots from calling the module.
    if grep -rnE '^[[:space:]]*(provider|backend)[[:space:]]*"' --include='*.tf' "${work}/${dir}"; then
      echo "static_check: ${dir} must not declare a provider or backend block" >&2
      exit 1
    fi
    ;;
  packer-fmt)
    packer="$(tool "$1")"
    dir="$2"
    "${packer}" version
    copy_dir "${dir}" '*.pkr.hcl'
    (cd "${work}/${dir}" && "${packer}" fmt -check -diff .)
    ;;
  helm-lint)
    helm="$(tool "$1")"
    chart="$2"
    shift 2
    "${helm}" version --short
    copy_dir "${chart}" 'Chart.yaml'
    "${helm}" lint --strict "${work}/${chart}" "$@"
    ;;
  shellcheck)
    shellcheck="$(tool "$1")"
    shift
    "${shellcheck}" --version
    for file in "$@"; do
      mkdir -p "${work}/$(dirname "${file}")"
      cp -L "${file}" "${work}/${file}"
    done
    (cd "${work}" && "${shellcheck}" "$@")
    ;;
  *)
    echo "static_check: unknown mode ${mode}" >&2
    exit 2
    ;;
esac
echo "static_check: ${mode} passed"
