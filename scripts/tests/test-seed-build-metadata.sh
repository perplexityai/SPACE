#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
script="${repo_root}/crates/l40_api/build/mgr/engine/scripts/build-seed.sh"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fake_bin="${tmp_dir}/bin"
mkdir -p "${fake_bin}"

cat >"${fake_bin}/sudo" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-}" == "-E" ]]; then
  shift
fi
exec "$@"
SH
chmod +x "${fake_bin}/sudo"

cat >"${fake_bin}/ctr" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
case "${1:-}" in
  version)
    exit 0
    ;;
  images)
    [[ "${ALLOW_CTR_RUN:-}" == "1" ]] || {
      echo "ctr images should not run in this case" >&2
      exit 97
    }
    [[ "${2:-}" == "pull" ]] || {
      echo "unexpected ctr images invocation: $*" >&2
      exit 1
    }
    exit 0
    ;;
  run)
    [[ "${ALLOW_CTR_RUN:-}" == "1" ]] || {
      echo "ctr run should not run in this case" >&2
      exit 97
    }
    env_file=""
    container_id=""
    prev=""
    while [[ $# -gt 0 ]]; do
      if [[ "$1" == type=bind,src=*,dst=/workspace/inputs,* ]]; then
        src="${1#type=bind,src=}"
        src="${src%%,dst=*}"
        env_file="${src}/rootfs-builder.env"
      fi
      # ctr run <options> <image-ref> <container-id> <cmd...>
      if [[ -z "$container_id" && "$prev" == docker.io/*@sha256:* ]]; then
        container_id="$1"
      fi
      prev="$1"
      shift
    done
    # Mirror containerd's identifier validation (identifiers.Validate).
    [[ -n "$container_id" ]] || {
      echo "ctr run: no container ID after the image ref" >&2
      exit 1
    }
    if (( ${#container_id} > 76 )); then
      echo "ctr: create container failed validation: container.ID: identifier \"${container_id}\" greater than maximum length (76 characters): invalid argument" >&2
      exit 1
    fi
    [[ "$container_id" =~ ^[A-Za-z0-9]+([._-][A-Za-z0-9]+)*$ ]] || {
      echo "ctr: container.ID: identifier \"${container_id}\" must match ^[A-Za-z0-9]+(?:[._-](?:[A-Za-z0-9]+))*\$: invalid argument" >&2
      exit 1
    }
    printf '%s\n' "$container_id" >"${CAPTURED_CONTAINER_ID:?CAPTURED_CONTAINER_ID is required}"
    [[ -n "$env_file" && -f "$env_file" ]] || {
      echo "rootfs-builder env file was not staged" >&2
      exit 1
    }
    cp "$env_file" "${CAPTURED_ENV:?CAPTURED_ENV is required}"
    mkdir -p "${SPACE_SEED_OUTPUT_DIR:?SPACE_SEED_OUTPUT_DIR is required}"
    printf 'rootfs\n' >"${SPACE_SEED_OUTPUT_DIR}/rootfs.ext4"
    printf '{}\n' >"${SPACE_SEED_OUTPUT_DIR}/metadata.json"
    exit 0
    ;;
  *)
    echo "unexpected ctr invocation: $*" >&2
    exit 1
    ;;
esac
SH
chmod +x "${fake_bin}/ctr"

make_case_dirs() {
  local name="$1"
  case_root="${tmp_dir}/${name}"
  out_dir="${case_root}/out/seed"
  cache_dir="${case_root}/cache"
  stage_root="${case_root}/stage"
  guest_bin_dir="${case_root}/guest-bin"
  rootfs_builder="${case_root}/rootfs-builder.sh"
  captured_env="${case_root}/rootfs-builder.env"
  captured_container_id="${case_root}/container-id"
  cargo_toml="${case_root}/Cargo.toml"

  mkdir -p "$out_dir" "$cache_dir" "$stage_root" "$guest_bin_dir"
  touch "${guest_bin_dir}/spaced" "${guest_bin_dir}/spaced-svc"
  printf '[workspace.package]\nversion = "0.1.2"\n' >"$cargo_toml"
  printf '#!/usr/bin/env bash\n' >"$rootfs_builder"
  chmod +x "$rootfs_builder" "${guest_bin_dir}/spaced" "${guest_bin_dir}/spaced-svc"
}

run_success() {
  local name="$1"
  shift
  make_case_dirs "$name"
  env \
    PATH="${fake_bin}:${PATH}" \
    ALLOW_CTR_RUN=1 \
    CAPTURED_ENV="$captured_env" \
    CAPTURED_CONTAINER_ID="$captured_container_id" \
    SPACE_SEED_OUTPUT_DIR="$out_dir" \
    SPACE_SEED_CACHE_DIR="$cache_dir" \
    SPACE_SEED_STAGE_ROOT="$stage_root" \
    SPACE_SEED_GUEST_BIN_DIR="$guest_bin_dir" \
    SPACE_SEED_ROOTFS_BUILDER_SCRIPT="$rootfs_builder" \
    SPACE_SEED_CARGO_TOML="$cargo_toml" \
    SPACE_SEED_RUNTIME=firecracker \
    SPACE_SEED_RUNTIME_VERSION=1.15.1 \
    SPACE_SEED_STATE_FORMAT_VERSION=9.0.0 \
    SPACE_SEED_SOURCE_TYPE="ubuntu-minimal-cloud-squashfs" \
    SPACE_SEED_UBUNTU_RELEASE="resolute" \
    SPACE_SEED_UBUNTU_VERSION="26.04" \
    SPACE_SEED_UBUNTU_DATE="release" \
    "$@" \
    "$script" --id "$name" >/dev/null
}

run_failure() {
  local name="$1"
  local expected_error="$2"
  shift 2
  make_case_dirs "$name"
  set +e
  env \
    PATH="${fake_bin}:${PATH}" \
    CAPTURED_ENV="$captured_env" \
    SPACE_SEED_OUTPUT_DIR="$out_dir" \
    SPACE_SEED_CACHE_DIR="$cache_dir" \
    SPACE_SEED_STAGE_ROOT="$stage_root" \
    SPACE_SEED_GUEST_BIN_DIR="$guest_bin_dir" \
    SPACE_SEED_ROOTFS_BUILDER_SCRIPT="$rootfs_builder" \
    SPACE_SEED_CARGO_TOML="$cargo_toml" \
    SPACE_SEED_RUNTIME=firecracker \
    SPACE_SEED_RUNTIME_VERSION=1.15.1 \
    SPACE_SEED_STATE_FORMAT_VERSION=9.0.0 \
    SPACE_SEED_SOURCE_TYPE="ubuntu-minimal-cloud-squashfs" \
    SPACE_SEED_UBUNTU_RELEASE="resolute" \
    SPACE_SEED_UBUNTU_VERSION="26.04" \
    SPACE_SEED_UBUNTU_DATE="release" \
    "$@" \
    "$script" --id "$name" >"${case_root}/stdout" 2>"${case_root}/stderr"
  exit_code=$?
  set -e

  [[ "$exit_code" -ne 0 ]] || {
    echo "${name}: expected failure" >&2
    exit 1
  }
  grep -F "$expected_error" "${case_root}/stderr" >/dev/null || {
    echo "${name}: expected error containing: ${expected_error}" >&2
    sed 's/^/  /' "${case_root}/stderr" >&2
    exit 1
  }
}

# Compare what the build container's `source` assigns, not the file's spelling.
assert_export() {
  local file="$1"
  local name="$2"
  local value="$3"
  local actual
  # shellcheck disable=SC2016 # the inner shell expands its own arguments
  actual="$(env -i bash --noprofile --norc -c \
    'set -euo pipefail; source "$1"; printf "%s." "${!2}"' _ "$file" "$name")" || {
    echo "sourcing ${file} failed" >&2
    exit 1
  }
  [[ "${actual%.}" == "$value" ]] || {
    echo "expected ${name}=${value@Q} in ${file}, got ${actual%.}" >&2
    echo "actual exports:" >&2
    sed 's/^/  /' "$file" >&2
    exit 1
  }
}

run_success explicit-runtime
assert_export "$captured_env" SPACE_SEED_RUNTIME firecracker
assert_export "$captured_env" SPACE_SEED_RUNTIME_VERSION 1.15.1
assert_export "$captured_env" SPACE_SEED_STATE_FORMAT_VERSION 9.0.0

run_failure missing-runtime 'builder-provided runtime is required' SPACE_SEED_RUNTIME=
run_failure missing-version 'builder-provided runtime version is required' SPACE_SEED_RUNTIME_VERSION=
run_failure missing-format 'builder-provided state format is required' SPACE_SEED_STATE_FORMAT_VERSION=

run_success explicit-new-runtime SPACE_SEED_RUNTIME_VERSION=1.17.0 SPACE_SEED_STATE_FORMAT_VERSION=12.0.0
assert_export "$captured_env" SPACE_SEED_RUNTIME_VERSION 1.17.0
assert_export "$captured_env" SPACE_SEED_STATE_FORMAT_VERSION 12.0.0

kernel_version="vmlinux-6.1.200-custom"
kernel_digest="sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
run_success guest-kernel-explicit \
  SPACE_SEED_KERNEL_VERSION="$kernel_version" \
  SPACE_SEED_KERNEL_DIGEST="$kernel_digest"
assert_export "$captured_env" SPACE_SEED_KERNEL_VERSION "$kernel_version"
assert_export "$captured_env" SPACE_SEED_KERNEL_DIGEST "$kernel_digest"

kernel_pair_error='requires both SPACE_SEED_KERNEL_VERSION and SPACE_SEED_KERNEL_DIGEST'
run_failure guest-kernel-version-only "$kernel_pair_error" \
  SPACE_SEED_KERNEL_VERSION="$kernel_version"
run_failure guest-kernel-digest-only "$kernel_pair_error" \
  SPACE_SEED_KERNEL_DIGEST="$kernel_digest"

# The privileged build container sources the env file as root, so every
# staged value must stay data however the caller spelled it.
marker="${tmp_dir}/shell-metacharacters/sourced-command-ran"
declare -A hostile=(
  [SPACE_SEED_UBUNTU_RELEASE]="resolute\"; touch '${marker}'; echo \""
  [SPACE_SEED_UBUNTU_VERSION]="\$(touch '${marker}')"
  [SPACE_SEED_UBUNTU_DATE]="\`touch '${marker}'\`"
  [SPACE_SEED_RUNTIME]=$'firecracker\ntouch '"'${marker}'"
  [SPACE_SEED_RUNTIME_VERSION]="1.16.0'; touch '${marker}'; '"
  [SPACE_SEED_STATE_FORMAT_VERSION]="10.1.0\\\"; touch '${marker}' #"
  [SPACE_SEED_KERNEL_VERSION]="\${PATH:+\$(touch '${marker}')}"
  [SPACE_SEED_KERNEL_DIGEST]=$'sha256:0\r\n$(touch '"'${marker}'"')'
  [SPACE_SEED_SPACED_VERSION]="0.1.2\$IFS\$(touch '${marker}')"
)
hostile_env=()
for name in "${!hostile[@]}"; do
  hostile_env+=("${name}=${hostile[$name]}")
done
run_success shell-metacharacters "${hostile_env[@]}"
# shellcheck disable=SC2016 # the inner shell expands its own argument
env -i bash --noprofile --norc -c 'source "$1"' _ "$captured_env" >/dev/null 2>&1 || true
[[ ! -e "$marker" ]] || {
  echo "shell-metacharacters: sourcing the staged env file ran a command" >&2
  sed 's/^/  /' "$captured_env" >&2
  exit 1
}
for name in "${!hostile[@]}"; do
  assert_export "$captured_env" "$name" "${hostile[$name]}"
done

# The ctr container ID is bounded by containerd's 76-character identifier
# limit. It must fit for any template ID and for any PID the kernel can hand
# out (pid_max is at most 2^22, i.e. 7 digits), so a long-lived builder whose
# PID counter passed 1,000,000 cannot push a long template ID over the limit.
assert_container_id_fits() {
  local case_name="$1"
  local container_id pid_suffix base
  container_id="$(cat "$captured_container_id")"
  pid_suffix="${container_id##*-}"
  base="${container_id%-*}"
  [[ "$pid_suffix" =~ ^[0-9]+$ ]] || {
    echo "${case_name}: expected a PID suffix in container ID ${container_id}" >&2
    exit 1
  }
  (( ${#base} + 1 + 7 <= 76 )) || {
    echo "${case_name}: container ID ${container_id} exceeds 76 characters with a 7-digit PID" >&2
    exit 1
  }
}

# Shape used by the template recipe build smoke: seed-bk-smoke-<job uuid>.
smoke_shaped_id="seed-bk-smoke-00000000-0000-4000-8000-000000000000"
run_success "$smoke_shaped_id"
assert_container_id_fits smoke-shaped-id

long_id="seed-$(printf 'x%.0s' {1..120})"
run_success "$long_id"
assert_container_id_fits long-id

rootfs_stderr="${tmp_dir}/rootfs-kernel-pair.stderr"
set +e
env \
  SPACE_SEED_SOURCE_TYPE=ubuntu-minimal-cloud-squashfs \
  SPACE_SEED_UBUNTU_RELEASE=resolute \
  SPACE_SEED_UBUNTU_VERSION=26.04 \
  SPACE_SEED_UBUNTU_DATE=release \
  SPACE_SEED_SPACED_VERSION=0.1.2 \
  SPACE_SEED_RUNTIME_VERSION=1.16.0 \
  SPACE_SEED_STATE_FORMAT_VERSION=10.1.0 \
  SPACE_SEED_KERNEL_VERSION="$kernel_version" \
  bash "${repo_root}/templates/firecracker/seed/rootfs-builder.sh" \
  --id guest-kernel-version-only >"${tmp_dir}/rootfs-kernel-pair.stdout" 2>"$rootfs_stderr"
rootfs_exit_code=$?
set -e
[[ "$rootfs_exit_code" -ne 0 ]] || {
  echo "rootfs-builder: expected one-sided guest kernel failure" >&2
  exit 1
}
grep -F "$kernel_pair_error" "$rootfs_stderr" >/dev/null || {
  echo "rootfs-builder: expected error containing: ${kernel_pair_error}" >&2
  sed 's/^/  /' "$rootfs_stderr" >&2
  exit 1
}

# ── Prebuilt seed rootfs path (no ctr required) ───────────────────────────────
prebuilt_dir="${tmp_dir}/prebuilt"
mkdir -p "$prebuilt_dir"
prebuilt_rootfs="${prebuilt_dir}/seed-base.ext4"
truncate -s 4M "$prebuilt_rootfs"

mke2fs_bin="$(command -v mke2fs || command -v /usr/sbin/mke2fs || command -v /sbin/mke2fs || true)"
debugfs_bin="$(command -v debugfs || command -v /usr/sbin/debugfs || command -v /sbin/debugfs || true)"
e2fsck_bin="$(command -v e2fsck || command -v /usr/sbin/e2fsck || command -v /sbin/e2fsck || true)"

if [[ -n "$mke2fs_bin" && -n "$debugfs_bin" && -n "$e2fsck_bin" ]] && command -v openssl >/dev/null 2>&1; then
  "$mke2fs_bin" -q -t ext4 -F "$prebuilt_rootfs"
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=Test Base Root CA" \
    -keyout "${prebuilt_dir}/base-ca.key" -out "${prebuilt_dir}/base-ca.crt" 2>/dev/null
  "$debugfs_bin" -w "$prebuilt_rootfs" >/dev/null <<EOF
mkdir /etc
mkdir /etc/systemd
mkdir /etc/systemd/system
mkdir /etc/systemd/system/space.target.wants
symlink /etc/systemd/system/space.target.wants/space-operator-ssh.socket /dev/null
mkdir /root
mkdir /root/.ssh
write $script /root/.ssh/authorized_keys
mkdir /home
mkdir /home/user
mkdir /home/user/.ssh
write $script /home/user/.ssh/authorized_keys
mkdir /etc/ssl
mkdir /etc/ssl/certs
write ${prebuilt_dir}/base-ca.crt /etc/ssl/certs/ca-certificates.crt
set_inode_field /etc/ssl/certs/ca-certificates.crt mode 0100644
EOF
  prebuilt_sha256="$(sha256sum "$prebuilt_rootfs" | awk '{print $1}')"

  # Generate a 2-cert MITM CA bundle (active + next) to exercise split + rehash.
  mitm_ca_file="${prebuilt_dir}/root-ca.pem"
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=Space Test Root A" \
    -keyout "${prebuilt_dir}/ca-a.key" -out "${prebuilt_dir}/ca-a.crt" 2>/dev/null
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=Space Test Root B" \
    -keyout "${prebuilt_dir}/ca-b.key" -out "${prebuilt_dir}/ca-b.crt" 2>/dev/null
  cat "${prebuilt_dir}/ca-a.crt" "${prebuilt_dir}/ca-b.crt" >"$mitm_ca_file"
  expected_ca_hash_a="$(openssl x509 -noout -subject_hash -in "${prebuilt_dir}/ca-a.crt")"

  build_git_sha_file="${prebuilt_dir}/build-git-sha"
  printf 'deadbeef1234567890\n' >"$build_git_sha_file"

  # 1. Missing sha256 fails closed.
  prebuilt_pair_err="${prebuilt_dir}/pair.stderr"
  set +e
  env \
    SPACE_SEED_OUTPUT_DIR="${prebuilt_dir}/out-pair" \
    SPACE_SEED_CACHE_DIR="${prebuilt_dir}/cache" \
    SPACE_SEED_STAGE_ROOT="${prebuilt_dir}/stage" \
    SPACE_SEED_PREBUILT_ROOTFS="$prebuilt_rootfs" \
    bash "$script" --id prebuilt-pair \
    >"${prebuilt_dir}/pair.stdout" 2>"$prebuilt_pair_err"
  pair_rc=$?
  set -e
  [[ "$pair_rc" -ne 0 ]] || { echo "prebuilt: expected missing sha256 failure" >&2; exit 1; }
  grep -F "SPACE_SEED_PREBUILT_ROOTFS and SPACE_SEED_PREBUILT_ROOTFS_SHA256 must both be set" "$prebuilt_pair_err" >/dev/null || {
    echo "prebuilt: unexpected missing-pair error" >&2
    cat "$prebuilt_pair_err" >&2
    exit 1
  }

  # 2. Digest mismatch fails closed without writing output.
  prebuilt_bad_err="${prebuilt_dir}/bad-sha.stderr"
  set +e
  env \
    SPACE_SEED_OUTPUT_DIR="${prebuilt_dir}/out-bad" \
    SPACE_SEED_CACHE_DIR="${prebuilt_dir}/cache" \
    SPACE_SEED_STAGE_ROOT="${prebuilt_dir}/stage" \
    SPACE_SEED_PREBUILT_ROOTFS="$prebuilt_rootfs" \
    SPACE_SEED_PREBUILT_ROOTFS_SHA256="$(printf '0%.0s' {1..64})" \
    SPACE_SEED_RUNTIME=firecracker \
    SPACE_SEED_RUNTIME_VERSION=1.15.1 \
    SPACE_SEED_STATE_FORMAT_VERSION=9.0.0 \
    SPACE_SEED_SPACED_VERSION=0.4.2 \
    SPACE_SEED_DEBUGFS="$debugfs_bin" \
    SPACE_SEED_E2FSCK="$e2fsck_bin" \
    bash "$script" --id prebuilt-bad \
    >"${prebuilt_dir}/bad-sha.stdout" 2>"$prebuilt_bad_err"
  bad_rc=$?
  set -e
  [[ "$bad_rc" -ne 0 ]] || { echo "prebuilt: expected sha256 mismatch failure" >&2; exit 1; }
  grep -F "prebuilt seed rootfs sha256 mismatch" "$prebuilt_bad_err" >/dev/null || {
    echo "prebuilt: unexpected sha256 mismatch error" >&2
    cat "$prebuilt_bad_err" >&2
    exit 1
  }
  [[ ! -e "${prebuilt_dir}/out-bad/rootfs.ext4" ]] || {
    echo "prebuilt: sha256 mismatch must not leave rootfs.ext4 in output dir" >&2
    exit 1
  }

  # 3. Full prebuilt seed flow with NO ctr binary on PATH.
  no_ctr_bin="${prebuilt_dir}/no-ctr-bin"
  mkdir -p "$no_ctr_bin"
  cat >"${no_ctr_bin}/ctr" <<'EOF'
#!/usr/bin/env bash
echo "ERROR: ctr must not be invoked in prebuilt seed mode" >&2
exit 99
EOF
  chmod +x "${no_ctr_bin}/ctr"

  operator_ssh_dir="${prebuilt_dir}/operator-ssh"
  mkdir -p "$operator_ssh_dir"
  cp "$repo_root/crates/l40_api/build/mgr/engine/src/operator_ssh/install.sh" "$operator_ssh_dir/"
  operator_ca="ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIA5Xp+DJsXtWLmyMAlBmCjltfrduwVPIg/HGFTKaB/8+"
  if printf '%s\nssh-ed25519 malformed\n' "$operator_ca" \
    | sh "$operator_ssh_dir/install.sh" "${prebuilt_dir}/malformed-ca" 2>/dev/null; then
    echo "prebuilt: expected a malformed operator CA key to fail the build" >&2
    exit 1
  fi
  echo "$operator_ca" >"$operator_ssh_dir/ca.pub"

  for operator_dir in "$operator_ssh_dir" ""; do
    prebuilt_out="${prebuilt_dir}/out-ok${operator_dir:+-login}"
    PATH="${no_ctr_bin}:${PATH}" \
      SPACE_SEED_OUTPUT_DIR="$prebuilt_out" \
      SPACE_SEED_CACHE_DIR="${prebuilt_dir}/cache" \
      SPACE_SEED_STAGE_ROOT="${prebuilt_dir}/stage" \
      SPACE_SEED_PREBUILT_ROOTFS="$prebuilt_rootfs" \
      SPACE_SEED_PREBUILT_ROOTFS_SHA256="sha256:${prebuilt_sha256^^}" \
      SPACE_SEED_MITM_ROOT_CA_MOUNT="$mitm_ca_file" \
      SPACE_SEED_BUILD_GIT_SHA_FILE="$build_git_sha_file" \
      SPACE_SEED_OPERATOR_SSH_DIR="$operator_dir" \
      SPACE_SEED_RUNTIME=firecracker \
      SPACE_SEED_RUNTIME_VERSION=1.15.1 \
      SPACE_SEED_STATE_FORMAT_VERSION=9.0.0 \
      SPACE_SEED_KERNEL_VERSION="$kernel_version" \
      SPACE_SEED_KERNEL_DIGEST="$kernel_digest" \
      SPACE_SEED_SPACED_VERSION=0.4.2 \
      SPACE_SEED_DEBUGFS="$debugfs_bin" \
      SPACE_SEED_E2FSCK="$e2fsck_bin" \
      bash "$script" --id prebuilt-ok >"${prebuilt_dir}/ok.stdout"

    [[ -f "${prebuilt_out}/rootfs.ext4" && -f "${prebuilt_out}/metadata.json" ]] || {
      echo "prebuilt: expected rootfs.ext4 and metadata.json in ${prebuilt_out}" >&2
      exit 1
    }
    for home in root home/user; do
      if "$debugfs_bin" -R "ls /$home/.ssh" "${prebuilt_out}/rootfs.ext4" 2>/dev/null | grep -q authorized_keys; then
        echo "prebuilt: expected the supplied SSH key removed from /$home" >&2
        exit 1
      fi
    done
  done

  "$debugfs_bin" -R "cat /etc/space/operator-ssh/ca.pub" "${prebuilt_out}-login/rootfs.ext4" 2>/dev/null | grep -aqxF "$operator_ca" || {
    echo "prebuilt: expected the operators' login in the seed" >&2
    exit 1
  }
  "$debugfs_bin" -R "stat /etc/systemd/system/space.target.wants/space-operator-ssh.socket" "${prebuilt_out}-login/rootfs.ext4" 2>/dev/null \
    | grep -qF 'link dest: "/etc/systemd/system/space-operator-ssh.socket"' || {
    echo "prebuilt: expected the operators' login to replace a stale enablement link" >&2
    exit 1
  }
  "$debugfs_bin" -R "stat /etc/ssh/sshd_config.d/00-space-prebuilt-auth.conf" "${prebuilt_out}/rootfs.ext4" 2>/dev/null | grep -q "Mode:  0644" || {
    echo "prebuilt: expected /etc/ssh/sshd_config.d/00-space-prebuilt-auth.conf mode 0644" >&2
    exit 1
  }
  "$debugfs_bin" -R "cat /etc/ssh/sshd_config.d/00-space-prebuilt-auth.conf" "${prebuilt_out}/rootfs.ext4" 2>/dev/null | grep -qx "PasswordAuthentication no" || {
    echo "prebuilt: expected PasswordAuthentication no in /etc/ssh/sshd_config.d/00-space-prebuilt-auth.conf" >&2
    exit 1
  }

  # 4. Prebuilt image already containing a SPACE MITM root CA fails closed.
  dirty_sha256="$(sha256sum "${prebuilt_out}/rootfs.ext4" | awk '{print $1}')"
  dirty_err="${prebuilt_dir}/dirty-ca.stderr"
  set +e
  PATH="${no_ctr_bin}:${PATH}" \
    SPACE_SEED_OUTPUT_DIR="${prebuilt_dir}/out-dirty" \
    SPACE_SEED_CACHE_DIR="${prebuilt_dir}/cache" \
    SPACE_SEED_STAGE_ROOT="${prebuilt_dir}/stage" \
    SPACE_SEED_PREBUILT_ROOTFS="${prebuilt_out}/rootfs.ext4" \
    SPACE_SEED_PREBUILT_ROOTFS_SHA256="$dirty_sha256" \
    SPACE_SEED_MITM_ROOT_CA_MOUNT="${prebuilt_dir}/absent-root-ca.pem" \
    SPACE_SEED_RUNTIME=firecracker \
    SPACE_SEED_RUNTIME_VERSION=1.15.1 \
    SPACE_SEED_STATE_FORMAT_VERSION=9.0.0 \
    SPACE_SEED_SPACED_VERSION=0.4.2 \
    SPACE_SEED_DEBUGFS="$debugfs_bin" \
    SPACE_SEED_E2FSCK="$e2fsck_bin" \
    bash "$script" --id prebuilt-dirty \
    >"${prebuilt_dir}/dirty-ca.stdout" 2>"$dirty_err"
  dirty_rc=$?
  set -e
  [[ "$dirty_rc" -ne 0 ]] || { echo "prebuilt: expected failure for image with pre-baked SPACE MITM CA" >&2; exit 1; }
  grep -F "prebuilt seeds must start from a clean trust baseline" "$dirty_err" >/dev/null || {
    echo "prebuilt: unexpected dirty-ca error" >&2
    cat "$dirty_err" >&2
    exit 1
  }

  # Verify split MITM CA certs, regenerated ca-certificates.crt, and OpenSSL hash symlink.
  for idx in 00 01; do
    "$debugfs_bin" -R "stat /usr/local/share/ca-certificates/space-mitm-root-${idx}.crt" "${prebuilt_out}/rootfs.ext4" 2>/dev/null | grep -q "Mode:  0644" || {
      echo "prebuilt: missing /usr/local/share/ca-certificates/space-mitm-root-${idx}.crt" >&2
      exit 1
    }
  done
  ca_bundle_out="$("$debugfs_bin" -R "cat /etc/ssl/certs/ca-certificates.crt" "${prebuilt_out}/rootfs.ext4" 2>/dev/null)"
  cert_blocks="$(printf '%s\n' "$ca_bundle_out" | grep -c -- '-----BEGIN CERTIFICATE-----')"
  [[ "$cert_blocks" -eq 3 ]] || {
    echo "prebuilt: expected 3 certificates in ca-certificates.crt (1 base + 2 MITM), got ${cert_blocks}" >&2
    exit 1
  }
  if [[ -n "$expected_ca_hash_a" ]]; then
    "$debugfs_bin" -R "stat /etc/ssl/certs/${expected_ca_hash_a}.0" "${prebuilt_out}/rootfs.ext4" 2>/dev/null | grep -q "Type: symlink" || {
      echo "prebuilt: missing OpenSSL subject-hash symlink /etc/ssl/certs/${expected_ca_hash_a}.0" >&2
      exit 1
    }
  fi

  # Verify /etc/space/build-git-sha.
  "$debugfs_bin" -R "cat /etc/space/build-git-sha" "${prebuilt_out}/rootfs.ext4" 2>/dev/null | grep -qx "deadbeef1234567890" || {
    echo "prebuilt: /etc/space/build-git-sha missing or mismatched" >&2
    exit 1
  }

  # Verify metadata.json schema v2 fields.
  grep -F '"schema_version": 2' "${prebuilt_out}/metadata.json" >/dev/null || {
    echo "prebuilt: metadata.json missing schema_version 2" >&2
    exit 1
  }
  grep -F "\"base_image\": \"prebuilt:sha256:${prebuilt_sha256}\"" "${prebuilt_out}/metadata.json" >/dev/null || {
    echo "prebuilt: metadata.json missing expected prebuilt base_image digest" >&2
    exit 1
  }
  grep -F '"spaced_compatibility_family": "0.4"' "${prebuilt_out}/metadata.json" >/dev/null || {
    echo "prebuilt: metadata.json missing expected spaced_compatibility_family" >&2
    exit 1
  }
  grep -F "\"digest\": \"${kernel_digest}\"" "${prebuilt_out}/metadata.json" >/dev/null || {
    echo "prebuilt: metadata.json missing kernel component digest" >&2
    exit 1
  }

  # 5. Prebuilt image with a retired SPACE MITM root CA baked only into ca-certificates.crt fails closed.
  retired_bundle_rootfs="${prebuilt_dir}/seed-retired-bundle.ext4"
  truncate -s 4M "$retired_bundle_rootfs"
  "$mke2fs_bin" -q -t ext4 -F "$retired_bundle_rootfs"
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=SPACE MITM Root CA" \
    -keyout "${prebuilt_dir}/retired-mitm.key" -out "${prebuilt_dir}/retired-mitm.crt" 2>/dev/null
  cat "${prebuilt_dir}/base-ca.crt" "${prebuilt_dir}/retired-mitm.crt" >"${prebuilt_dir}/dirty-bundle.crt"
  "$debugfs_bin" -w "$retired_bundle_rootfs" >/dev/null <<EOF
mkdir /etc
mkdir /etc/ssl
mkdir /etc/ssl/certs
write ${prebuilt_dir}/dirty-bundle.crt /etc/ssl/certs/ca-certificates.crt
set_inode_field /etc/ssl/certs/ca-certificates.crt mode 0100644
EOF
  retired_bundle_sha256="$(sha256sum "$retired_bundle_rootfs" | awk '{print $1}')"
  retired_bundle_err="${prebuilt_dir}/retired-bundle.stderr"
  set +e
  PATH="${no_ctr_bin}:${PATH}" \
    SPACE_SEED_OUTPUT_DIR="${prebuilt_dir}/out-retired-bundle" \
    SPACE_SEED_CACHE_DIR="${prebuilt_dir}/cache" \
    SPACE_SEED_STAGE_ROOT="${prebuilt_dir}/stage" \
    SPACE_SEED_PREBUILT_ROOTFS="$retired_bundle_rootfs" \
    SPACE_SEED_PREBUILT_ROOTFS_SHA256="$retired_bundle_sha256" \
    SPACE_SEED_MITM_ROOT_CA_MOUNT="${prebuilt_dir}/absent-root-ca.pem" \
    SPACE_SEED_RUNTIME=firecracker \
    SPACE_SEED_RUNTIME_VERSION=1.15.1 \
    SPACE_SEED_STATE_FORMAT_VERSION=9.0.0 \
    SPACE_SEED_SPACED_VERSION=0.4.2 \
    SPACE_SEED_DEBUGFS="$debugfs_bin" \
    SPACE_SEED_E2FSCK="$e2fsck_bin" \
    bash "$script" --id prebuilt-retired-bundle \
    >"${prebuilt_dir}/retired-bundle.stdout" 2>"$retired_bundle_err"
  retired_bundle_rc=$?
  set -e
  [[ "$retired_bundle_rc" -ne 0 ]] || { echo "prebuilt: expected failure for retired SPACE MITM CA in ca-certificates.crt" >&2; exit 1; }
  grep -F "prebuilt seeds must start from a clean trust baseline" "$retired_bundle_err" >/dev/null || {
    echo "prebuilt: unexpected retired-bundle error" >&2
    cat "$retired_bundle_err" >&2
    exit 1
  }

  # 6. Prebuilt image with symlinked certificate directory fails closed.
  symlink_certs_rootfs="${prebuilt_dir}/seed-symlink-certs.ext4"
  truncate -s 4M "$symlink_certs_rootfs"
  "$mke2fs_bin" -q -t ext4 -F "$symlink_certs_rootfs"
  "$debugfs_bin" -w "$symlink_certs_rootfs" >/dev/null <<EOF
mkdir /etc
mkdir /etc/ssl
mkdir /tmp
mkdir /tmp/real-certs
symlink /etc/ssl/certs /tmp/real-certs
EOF
  symlink_certs_sha256="$(sha256sum "$symlink_certs_rootfs" | awk '{print $1}')"
  symlink_certs_err="${prebuilt_dir}/symlink-certs.stderr"
  set +e
  PATH="${no_ctr_bin}:${PATH}" \
    SPACE_SEED_OUTPUT_DIR="${prebuilt_dir}/out-symlink-certs" \
    SPACE_SEED_CACHE_DIR="${prebuilt_dir}/cache" \
    SPACE_SEED_STAGE_ROOT="${prebuilt_dir}/stage" \
    SPACE_SEED_PREBUILT_ROOTFS="$symlink_certs_rootfs" \
    SPACE_SEED_PREBUILT_ROOTFS_SHA256="$symlink_certs_sha256" \
    SPACE_SEED_MITM_ROOT_CA_MOUNT="${prebuilt_dir}/absent-root-ca.pem" \
    SPACE_SEED_RUNTIME=firecracker \
    SPACE_SEED_RUNTIME_VERSION=1.15.1 \
    SPACE_SEED_STATE_FORMAT_VERSION=9.0.0 \
    SPACE_SEED_SPACED_VERSION=0.4.2 \
    SPACE_SEED_DEBUGFS="$debugfs_bin" \
    SPACE_SEED_E2FSCK="$e2fsck_bin" \
    bash "$script" --id prebuilt-symlink-certs \
    >"${prebuilt_dir}/symlink-certs.stdout" 2>"$symlink_certs_err"
  symlink_certs_rc=$?
  set -e
  [[ "$symlink_certs_rc" -ne 0 ]] || { echo "prebuilt: expected failure for symlinked /etc/ssl/certs" >&2; exit 1; }
  grep -F "must be a directory, not a symlink or non-directory" "$symlink_certs_err" >/dev/null || {
    echo "prebuilt: unexpected symlink-certs error" >&2
    cat "$symlink_certs_err" >&2
    exit 1
  }

  # 7. Malformed PEM block in mounted MITM CA fails closed before publishing output.
  bad_pem_file="${prebuilt_dir}/bad-root-ca.pem"
  printf '%s\n%s\n%s\n' '-----BEGIN CERTIFICATE-----' 'not-a-certificate' '-----END CERTIFICATE-----' >"$bad_pem_file"
  bad_pem_err="${prebuilt_dir}/bad-pem.stderr"
  set +e
  PATH="${no_ctr_bin}:${PATH}" \
    SPACE_SEED_OUTPUT_DIR="${prebuilt_dir}/out-bad-pem" \
    SPACE_SEED_CACHE_DIR="${prebuilt_dir}/cache" \
    SPACE_SEED_STAGE_ROOT="${prebuilt_dir}/stage" \
    SPACE_SEED_PREBUILT_ROOTFS="$prebuilt_rootfs" \
    SPACE_SEED_PREBUILT_ROOTFS_SHA256="$prebuilt_sha256" \
    SPACE_SEED_MITM_ROOT_CA_MOUNT="$bad_pem_file" \
    SPACE_SEED_RUNTIME=firecracker \
    SPACE_SEED_RUNTIME_VERSION=1.15.1 \
    SPACE_SEED_STATE_FORMAT_VERSION=9.0.0 \
    SPACE_SEED_SPACED_VERSION=0.4.2 \
    SPACE_SEED_DEBUGFS="$debugfs_bin" \
    SPACE_SEED_E2FSCK="$e2fsck_bin" \
    bash "$script" --id prebuilt-bad-pem \
    >"${prebuilt_dir}/bad-pem.stdout" 2>"$bad_pem_err"
  bad_pem_rc=$?
  set -e
  [[ "$bad_pem_rc" -ne 0 ]] || { echo "prebuilt: expected failure for malformed PEM certificate" >&2; exit 1; }
  grep -F "invalid X.509 certificate" "$bad_pem_err" >/dev/null || {
    echo "prebuilt: unexpected bad-pem error" >&2
    cat "$bad_pem_err" >&2
    exit 1
  }
  [[ ! -e "${prebuilt_dir}/out-bad-pem/rootfs.ext4" ]] || {
    echo "prebuilt: malformed PEM must not leave rootfs.ext4 in output dir" >&2
    exit 1
  }
fi

echo "seed build metadata tests passed"
