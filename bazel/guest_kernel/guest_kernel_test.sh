#!/usr/bin/env bash
set -euo pipefail

readonly INPUT_HASH_FILE="${1:?usage: guest_kernel_test.sh INPUT_HASH_FILE}"
readonly KERNEL_DIR="templates/firecracker/kernel"

hash_value="$(<"${INPUT_HASH_FILE}")"
if [[ ! "${hash_value}" =~ ^[0-9a-f]{16}$ ]]; then
  echo "ERROR: expected 16-char lowercase hex input hash, got: ${hash_value}" >&2
  exit 1
fi

# Source build-kernel.sh and unit-test verify_config against synthetic configs.
# shellcheck source=templates/firecracker/kernel/build-kernel.sh
source "${KERNEL_DIR}/build-kernel.sh"

tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

valid_cfg="${tmp_dir}/valid.config"
{
  for sym in "${REQUIRED_ENABLED_CONFIGS[@]}"; do
    printf '%s=y\n' "${sym}"
  done
  printf 'CONFIG_MODULE_SIG_HASH="sha512"\n'
  printf 'CONFIG_MODULE_SIG_KEY="certs/signing_key.pem"\n'
  for sym in "${REQUIRED_DISABLED_CONFIGS[@]}"; do
    printf '# %s is not set\n' "${sym}"
  done
} >"${valid_cfg}"

verify_config "${valid_cfg}"

# Missing a required enabled symbol must fail.
missing_cfg="${tmp_dir}/missing.config"
grep -v '^CONFIG_DEBUG_INFO_BTF=y$' "${valid_cfg}" >"${missing_cfg}"
if verify_config "${missing_cfg}" 2>/dev/null; then
  echo "ERROR: verify_config should reject missing CONFIG_DEBUG_INFO_BTF" >&2
  exit 1
fi

# Any loadable module (=m) must fail.
module_cfg="${tmp_dir}/module.config"
cp "${valid_cfg}" "${module_cfg}"
printf 'CONFIG_DUMMY=m\n' >>"${module_cfg}"
if verify_config "${module_cfg}" 2>/dev/null; then
  echo "ERROR: verify_config should reject loadable modules (=m)" >&2
  exit 1
fi

# Enabling a required disabled symbol must fail.
disabled_cfg="${tmp_dir}/disabled.config"
sed 's/^# CONFIG_FUSE_FS is not set$/CONFIG_FUSE_FS=y/' "${valid_cfg}" >"${disabled_cfg}"
if verify_config "${disabled_cfg}" 2>/dev/null; then
  echo "ERROR: verify_config should reject enabled CONFIG_FUSE_FS" >&2
  exit 1
fi

echo "guest_kernel_test passed (input_hash=${hash_value})"
