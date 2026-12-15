#!/usr/bin/env bash
# build-seed.sh — node-local seed build wrapper used by space-builder.
#
# This intentionally mirrors templates/firecracker/seed/build.sh closely, but
# swaps the Mac+Docker launcher for a node-local containerd+ctr launcher.
#
# Current source-of-truth references:
#   - templates/firecracker/seed/build.sh
#   - templates/firecracker/seed/rootfs-builder.sh
#   - templates/firecracker/seed/Dockerfile
#
# Current role:
#   - Invoked by `space-builder build` for `from = "scratch"` recipes.
#   - Usable directly on a devbox or builder node for manual validation.
#
# Current tradeoffs:
#   - Uses ctr directly instead of Docker.
#   - Uses a pinned Ubuntu container instead of first building the
#     current Dockerfile image.
#   - Reuses rootfs-builder.sh for the inner rootfs construction steps.
#
# Explicitly denied in this phase:
#   - Adding Docker as a cluster-node dependency
#   - Rewriting the seed build as a dockerless host script first
#   - Converting this into the future builder daemon/RPC flow in this change
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="${SPACE_SEED_REPO_ROOT:-$(cd "${SCRIPT_DIR}/../../../../../.." 2>/dev/null && pwd || true)}"
ROOTFS_BUILDER_SCRIPT="${SPACE_SEED_ROOTFS_BUILDER_SCRIPT:-${REPO_ROOT}/templates/firecracker/seed/rootfs-builder.sh}"

ID="seed"
PROFILE="release"
FORCE=""
PUBKEY=""
ARCH=""

IMAGE_REF="docker.io/library/ubuntu:26.04@sha256:da6fc2be547864451aa253836dd926da33623312df4a9a243e35dc877c378a78"
CTR_SNAPSHOTTER="${CTR_SNAPSHOTTER:-native}"

# Where the space-build-manager chart mounts the SPACE MITM root CA, and the
# fixed path rootfs-builder.sh reads it from. Keep in sync with the chart's
# mitmRootCa.mountPath and rootfs-builder.sh.
MITM_ROOT_CA_MOUNT="${SPACE_SEED_MITM_ROOT_CA_MOUNT:-/space/etc/space-mitm/root-ca.pem}"

normalize_arch() {
  case "$1" in
    aarch64|arm64) echo "aarch64" ;;
    x86_64|amd64) echo "x86_64" ;;
    *) return 1 ;;
  esac
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --id)
      ID="$2"
      shift 2
      ;;
    --profile)
      PROFILE="$2"
      shift 2
      ;;
    --force)
      FORCE="--force"
      shift
      ;;
    --pubkey)
      PUBKEY="$2"
      shift 2
      ;;
    --arch)
      ARCH="$2"
      shift 2
      ;;
    *)
      echo "Unknown arg: $1" >&2
      exit 1
      ;;
  esac
done

if [[ "$PROFILE" != "release" && "$PROFILE" != "debug" ]]; then
  echo "ERROR: --profile must be 'release' or 'debug'" >&2
  exit 1
fi

if [[ -z "$ARCH" ]]; then
  ARCH="$(uname -m)"
fi

ARCH="$(normalize_arch "$ARCH")" || {
  echo "ERROR: unsupported architecture: $ARCH (expected aarch64 or x86_64)" >&2
  exit 1
}

case "$ARCH" in
  aarch64)
    CONTAINER_PLATFORM="linux/arm64"
    RUST_TARGET="aarch64-unknown-linux-musl"
    ;;
  x86_64)
    CONTAINER_PLATFORM="linux/amd64"
    RUST_TARGET="x86_64-unknown-linux-musl"
    ;;
esac

echo "Architecture: ${ARCH} (containerd: ${CONTAINER_PLATFORM}, rust: ${RUST_TARGET})"

OUTDIR="${SPACE_SEED_OUTPUT_DIR:-${REPO_ROOT}/templates/firecracker/seed/output/${ID}}"
CACHEDIR="${SPACE_SEED_CACHE_DIR:-${REPO_ROOT}/templates/firecracker/seed/.cache}"
GUEST_BINS=(spaced-svc spaced)
# containerd rejects container IDs longer than 76 characters. Embedding the raw
# template ID made the name depend on both the ID length and the PID digit count,
# so long IDs failed once a builder's PID counter passed 1,000,000. A short
# digest keeps the name unique per ID and bounded (19 + 16 + 1 + <=7 digits).
CONTAINER_ID_DIGEST="$(printf '%s' "$ID" | sha256sum | cut -c1-16)"
CONTAINER_NAME="space-seed-builder-${CONTAINER_ID_DIGEST}-$$"
STAGE_ROOT="${SPACE_SEED_STAGE_ROOT:-$(dirname "${CACHEDIR}")/scratch-bundles}"
BUNDLE_DIR=""
INPUT_DIR=""
GUEST_BIN_STAGE_DIR=""
ROOTFS_BUILDER_STAGE_PATH=""

mkdir -p "$OUTDIR" "$CACHEDIR" "$STAGE_ROOT"

BUNDLE_DIR="$(mktemp -d "${STAGE_ROOT}/space-seed-build.XXXXXX")"
INPUT_DIR="${BUNDLE_DIR}/inputs"
GUEST_BIN_STAGE_DIR="${BUNDLE_DIR}/guest-bin"
ROOTFS_BUILDER_STAGE_PATH="${BUNDLE_DIR}/rootfs-builder.sh"

mkdir -p "$INPUT_DIR" "$GUEST_BIN_STAGE_DIR"

if [[ -f "${OUTDIR}/rootfs.ext4" && -z "$FORCE" ]]; then
  echo "Output already exists at ${OUTDIR}/rootfs.ext4. Use --force to overwrite." >&2
  exit 1
fi

resolve_builder_pubkey() {
  local pubkey="$PUBKEY"
  if [[ -z "$pubkey" ]]; then
    local -a candidates=("${OUTDIR}/sandbox_ed25519.pub" /space/etc/ssh/sandbox_ed25519.pub)
    if [[ -n "${HOME:-}" ]]; then
      candidates+=("${HOME}/.ssh/sandbox_ed25519.pub")
    fi
    local candidate
    for candidate in "${candidates[@]}"; do
      if [[ -f "$candidate" ]]; then
        pubkey="$candidate"
        break
      fi
    done
  fi

  if [[ -n "$pubkey" && -f "$pubkey" ]]; then
    BUILDER_PUBKEY="$pubkey"
    return 0
  fi

  echo "ERROR: No sandbox SSH public key found." >&2
  echo "  Checked:" >&2
  echo "    ${OUTDIR}/sandbox_ed25519.pub" >&2
  echo "    /space/etc/ssh/sandbox_ed25519.pub" >&2
  if [[ -n "${HOME:-}" ]]; then
    echo "    ${HOME}/.ssh/sandbox_ed25519.pub" >&2
  fi
  echo "  Or provide one manually: --pubkey /path/to/key.pub" >&2
  exit 1
}

resolve_cargo_toml_source() {
  CARGO_TOML_SOURCE=""
  local candidate
  for candidate in "${SPACE_SEED_CARGO_TOML:-}" "${REPO_ROOT}/Cargo.toml" /space/Cargo.toml; do
    [[ -z "$candidate" ]] && continue
    if [[ -f "$candidate" ]]; then
      CARGO_TOML_SOURCE="$candidate"
      break
    fi
  done
}

validate_execution_metadata_env() {
  : "${SPACE_SEED_RUNTIME:?builder-provided runtime is required}"
  : "${SPACE_SEED_RUNTIME_VERSION:?builder-provided runtime version is required}"
  if [[ "$SPACE_SEED_RUNTIME" == "firecracker" ]]; then
    : "${SPACE_SEED_STATE_FORMAT_VERSION:?builder-provided state format is required}"
  fi
  if [[ -n "${SPACE_SEED_KERNEL_VERSION:-}" && -z "${SPACE_SEED_KERNEL_DIGEST:-}" ]] ||
     [[ -z "${SPACE_SEED_KERNEL_VERSION:-}" && -n "${SPACE_SEED_KERNEL_DIGEST:-}" ]]; then
    echo "ERROR: seed execution metadata requires both SPACE_SEED_KERNEL_VERSION and SPACE_SEED_KERNEL_DIGEST" >&2
    exit 1
  fi
}

json_escape() {
  local s="$1"
  s="${s//\\/\\\\}"
  s="${s//\"/\\\"}"
  s="${s//$'\n'/\\n}"
  s="${s//$'\r'/\\r}"
  s="${s//$'\t'/\\t}"
  printf '%s' "$s"
}

spaced_compatibility_family() {
  local version="$1"
  local core="${version%%+*}"
  core="${core%%-*}"
  local major minor patch
  IFS='.' read -r major minor patch <<< "$core"
  if [[ -z "$major" || -z "$minor" || -z "$patch" ]]; then
    echo "ERROR: invalid spaced version for compatibility family: ${version}" >&2
    exit 1
  fi
  if [[ "$major" == "0" ]]; then
    if [[ "$minor" == "0" ]]; then
      printf '0.0.%s' "$patch"
    else
      printf '0.%s' "$minor"
    fi
  else
    printf '%s' "$major"
  fi
}

resolve_prebuilt_spaced_version() {
  if [[ -n "${SPACE_SEED_SPACED_VERSION:-}" ]]; then
    printf '%s' "$SPACE_SEED_SPACED_VERSION"
    return 0
  fi
  resolve_cargo_toml_source
  if [[ -n "$CARGO_TOML_SOURCE" ]]; then
    local parsed
    parsed="$(awk '
      /^\[workspace\.package\]/ { in_pkg = 1; next }
      /^\[/ { in_pkg = 0 }
      in_pkg && /^version[[:space:]]*=/ {
        sub(/^[^"]*"/, "")
        sub(/".*$/, "")
        print
        exit
      }
    ' "$CARGO_TOML_SOURCE")"
    if [[ -n "$parsed" ]]; then
      printf '%s' "$parsed"
      return 0
    fi
  fi
  echo "ERROR: SPACE_SEED_SPACED_VERSION is required (or a workspace Cargo.toml must be present) for prebuilt seed metadata" >&2
  exit 1
}

debugfs_path_exists() {
  local img="$1"
  local target="$2"
  local out
  out="$("$DEBUGFS_BIN" -R "stat \"${target}\"" "$img" 2>&1 || true)"
  [[ "$out" == *"Inode:"* ]]
}

debugfs_ensure_dir() {
  local img="$1"
  local dir="$2"
  local mode="$3"
  local uid="${4:-0}"
  local gid="${5:-0}"
  if ! debugfs_path_exists "$img" "$dir"; then
    "$DEBUGFS_BIN" -w -R "mkdir \"${dir}\"" "$img" >/dev/null
  fi
  "$DEBUGFS_BIN" -w "$img" >/dev/null <<EOF
set_inode_field "${dir}" mode ${mode}
set_inode_field "${dir}" uid ${uid}
set_inode_field "${dir}" gid ${gid}
EOF
  debugfs_path_exists "$img" "$dir" || {
    echo "ERROR: debugfs failed to ensure directory ${dir}" >&2
    exit 1
  }
}

debugfs_write_file() {
  local img="$1"
  local src="$2"
  local dst="$3"
  local mode="$4"
  local uid="${5:-0}"
  local gid="${6:-0}"
  if debugfs_path_exists "$img" "$dst"; then
    "$DEBUGFS_BIN" -w -R "rm \"${dst}\"" "$img" >/dev/null
  fi
  "$DEBUGFS_BIN" -w "$img" >/dev/null <<EOF
write "${src}" "${dst}"
set_inode_field "${dst}" mode ${mode}
set_inode_field "${dst}" uid ${uid}
set_inode_field "${dst}" gid ${gid}
EOF
  debugfs_path_exists "$img" "$dst" || {
    echo "ERROR: debugfs failed to write ${dst}" >&2
    exit 1
  }
  local readback="${BUNDLE_DIR}/debugfs-readback.tmp"
  "$DEBUGFS_BIN" -R "cat \"${dst}\"" "$img" >"$readback" 2>/dev/null
  if ! cmp -s "$src" "$readback"; then
    rm -f "$readback"
    echo "ERROR: debugfs readback mismatch for ${dst} (image may be out of free blocks)" >&2
    exit 1
  fi
  rm -f "$readback"
}

debugfs_create_symlink() {
  local img="$1"
  local link_path="$2"
  local target="$3"
  if debugfs_path_exists "$img" "$link_path"; then
    "$DEBUGFS_BIN" -w -R "rm \"${link_path}\"" "$img" >/dev/null
  fi
  "$DEBUGFS_BIN" -w "$img" >/dev/null <<EOF
symlink "${link_path}" "${target}"
set_inode_field "${link_path}" uid 0
set_inode_field "${link_path}" gid 0
EOF
  debugfs_path_exists "$img" "$link_path" || {
    echo "ERROR: debugfs failed to create symlink ${link_path} -> ${target}" >&2
    exit 1
  }
}

debugfs_resolve_default_user_ids() {
  local img="$1"
  local passwd_line=""
  if debugfs_path_exists "$img" /etc/passwd; then
    passwd_line="$("$DEBUGFS_BIN" -R "cat /etc/passwd" "$img" 2>/dev/null | awk -F: '$1 == "user" { print $3 ":" $4; exit }' || true)"
  fi
  if [[ "$passwd_line" =~ ^[0-9]+:[0-9]+$ ]]; then
    printf '%s' "$passwd_line"
  else
    printf '2000:2000'
  fi
}

debugfs_assert_clean_mitm_ca_baseline() {
  local img="$1"
  local dir stat_out listing bundle_stat baseline_bundle bundle_subjects
  for dir in /usr/local/share/ca-certificates /etc/ssl/certs; do
    stat_out="$("$DEBUGFS_BIN" -R "stat \"${dir}\"" "$img" 2>&1 || true)"
    if [[ "$stat_out" == *"Inode:"* ]]; then
      if [[ "$stat_out" != *"Type: directory"* ]]; then
        echo "ERROR: prebuilt seed rootfs ${dir} must be a directory, not a symlink or non-directory" >&2
        exit 1
      fi
      listing="$("$DEBUGFS_BIN" -R "ls -p \"${dir}\"" "$img" 2>/dev/null || true)"
      if printf '%s\n' "$listing" | grep -E '/space-mitm-root-[0-9]+\.(crt|pem)/' >/dev/null; then
        echo "ERROR: prebuilt seed rootfs already contains SPACE MITM root CA files in ${dir}; prebuilt seeds must start from a clean trust baseline" >&2
        exit 1
      fi
    fi
  done

  bundle_stat="$("$DEBUGFS_BIN" -R "stat /etc/ssl/certs/ca-certificates.crt" "$img" 2>&1 || true)"
  if [[ "$bundle_stat" == *"Inode:"* ]]; then
    if [[ "$bundle_stat" != *"Type: regular"* ]]; then
      echo "ERROR: prebuilt seed rootfs /etc/ssl/certs/ca-certificates.crt must be a regular file, not a symlink or non-regular file" >&2
      exit 1
    fi
    baseline_bundle="${BUNDLE_DIR}/baseline-ca-certificates.crt"
    "$DEBUGFS_BIN" -R "cat /etc/ssl/certs/ca-certificates.crt" "$img" >"$baseline_bundle" 2>/dev/null
    if [[ -s "$baseline_bundle" ]]; then
      command -v openssl >/dev/null 2>&1 || {
        echo "ERROR: openssl not found on PATH (required to inspect prebuilt seed trust baseline)" >&2
        exit 1
      }
      if ! bundle_subjects="$(openssl crl2pkcs7 -nocrl -certfile "$baseline_bundle" 2>/dev/null | openssl pkcs7 -print_certs -noout 2>/dev/null)"; then
        echo "ERROR: prebuilt seed rootfs /etc/ssl/certs/ca-certificates.crt contains invalid X.509 certificate data" >&2
        exit 1
      fi
      if printf '%s\n' "$bundle_subjects" | grep -iE '(space[[:space:]_-]*mitm|mitm[[:space:]_-]*space)' >/dev/null; then
        echo "ERROR: prebuilt seed rootfs /etc/ssl/certs/ca-certificates.crt already contains a SPACE MITM root CA; prebuilt seeds must start from a clean trust baseline" >&2
        exit 1
      fi
    fi
  fi
}

PREBUILT_ROOTFS="${SPACE_SEED_PREBUILT_ROOTFS:-}"
PREBUILT_SHA256_RAW="${SPACE_SEED_PREBUILT_ROOTFS_SHA256:-}"
if [[ -n "$PREBUILT_ROOTFS" && -z "$PREBUILT_SHA256_RAW" ]] ||
   [[ -z "$PREBUILT_ROOTFS" && -n "$PREBUILT_SHA256_RAW" ]]; then
  rm -rf "$BUNDLE_DIR"
  echo "ERROR: SPACE_SEED_PREBUILT_ROOTFS and SPACE_SEED_PREBUILT_ROOTFS_SHA256 must both be set" >&2
  exit 1
fi

if [[ -n "$PREBUILT_ROOTFS" ]]; then
  trap 'rm -rf "$BUNDLE_DIR"' EXIT

  PREBUILT_SHA256="${PREBUILT_SHA256_RAW#sha256:}"
  PREBUILT_SHA256="${PREBUILT_SHA256#SHA256:}"
  PREBUILT_SHA256="${PREBUILT_SHA256,,}"
  if [[ ! "$PREBUILT_SHA256" =~ ^[0-9a-f]{64}$ ]]; then
    echo "ERROR: SPACE_SEED_PREBUILT_ROOTFS_SHA256 must be a 64-character hex sha256 digest (optional 'sha256:' prefix)" >&2
    exit 1
  fi

  if [[ ! -f "$PREBUILT_ROOTFS" || ! -r "$PREBUILT_ROOTFS" ]]; then
    echo "ERROR: prebuilt seed rootfs not found or unreadable: ${PREBUILT_ROOTFS}" >&2
    exit 1
  fi

  validate_execution_metadata_env
  resolve_builder_pubkey
  SPACED_VERSION="$(resolve_prebuilt_spaced_version)"
  SPACED_COMPATIBILITY_FAMILY="$(spaced_compatibility_family "$SPACED_VERSION")"

  DEBUGFS_BIN="${SPACE_SEED_DEBUGFS:-debugfs}"
  E2FSCK_BIN="${SPACE_SEED_E2FSCK:-e2fsck}"
  command -v "$DEBUGFS_BIN" >/dev/null 2>&1 || {
    echo "ERROR: ${DEBUGFS_BIN} not found on PATH (required for prebuilt seed injection)" >&2
    exit 1
  }
  command -v "$E2FSCK_BIN" >/dev/null 2>&1 || {
    echo "ERROR: ${E2FSCK_BIN} not found on PATH (required for prebuilt seed verification)" >&2
    exit 1
  }

  echo "=== Verifying prebuilt seed rootfs (sha256:${PREBUILT_SHA256}) ==="
  ACTUAL_SHA256="$(sha256sum "$PREBUILT_ROOTFS" | awk '{print tolower($1)}')"
  if [[ "$ACTUAL_SHA256" != "$PREBUILT_SHA256" ]]; then
    echo "ERROR: prebuilt seed rootfs sha256 mismatch" >&2
    echo "  expected: ${PREBUILT_SHA256}" >&2
    echo "  actual:   ${ACTUAL_SHA256}" >&2
    exit 1
  fi

  WORK_ROOTFS="${BUNDLE_DIR}/rootfs.ext4"
  cp "$PREBUILT_ROOTFS" "$WORK_ROOTFS"
  COPY_SHA256="$(sha256sum "$WORK_ROOTFS" | awk '{print tolower($1)}')"
  if [[ "$COPY_SHA256" != "$PREBUILT_SHA256" ]]; then
    echo "ERROR: prebuilt seed rootfs sha256 mismatch after copy" >&2
    echo "  expected: ${PREBUILT_SHA256}" >&2
    echo "  actual:   ${COPY_SHA256}" >&2
    exit 1
  fi
  chmod 0644 "$WORK_ROOTFS"

  debugfs_assert_clean_mitm_ca_baseline "$WORK_ROOTFS"

  echo "Injecting sandbox SSH public key: ${BUILDER_PUBKEY}"
  debugfs_ensure_dir "$WORK_ROOTFS" /root 0040700 0 0
  debugfs_ensure_dir "$WORK_ROOTFS" /root/.ssh 0040700 0 0
  debugfs_write_file "$WORK_ROOTFS" "$BUILDER_PUBKEY" /root/.ssh/authorized_keys 0100600 0 0

  IFS=':' read -r DEFAULT_USER_UID DEFAULT_USER_GID <<< "$(debugfs_resolve_default_user_ids "$WORK_ROOTFS")"
  debugfs_ensure_dir "$WORK_ROOTFS" /home 0040755 0 0
  debugfs_ensure_dir "$WORK_ROOTFS" /home/user 0040755 "$DEFAULT_USER_UID" "$DEFAULT_USER_GID"
  debugfs_ensure_dir "$WORK_ROOTFS" /home/user/.ssh 0040700 "$DEFAULT_USER_UID" "$DEFAULT_USER_GID"
  debugfs_write_file "$WORK_ROOTFS" "$BUILDER_PUBKEY" /home/user/.ssh/authorized_keys 0100600 "$DEFAULT_USER_UID" "$DEFAULT_USER_GID"

  SSHD_AUTH_CONF="${BUNDLE_DIR}/00-space-prebuilt-auth.conf"
  cat >"$SSHD_AUTH_CONF" <<'EOF'
PermitRootLogin prohibit-password
PubkeyAuthentication yes
PasswordAuthentication no
KbdInteractiveAuthentication no
EOF
  debugfs_ensure_dir "$WORK_ROOTFS" /etc 0040755 0 0
  debugfs_ensure_dir "$WORK_ROOTFS" /etc/ssh 0040755 0 0
  debugfs_ensure_dir "$WORK_ROOTFS" /etc/ssh/sshd_config.d 0040755 0 0
  debugfs_write_file "$WORK_ROOTFS" "$SSHD_AUTH_CONF" /etc/ssh/sshd_config.d/00-space-prebuilt-auth.conf 0100644 0 0

  if [[ -f "$MITM_ROOT_CA_MOUNT" ]]; then
    echo "Injecting SPACE MITM root CA: ${MITM_ROOT_CA_MOUNT}"
    command -v openssl >/dev/null 2>&1 || {
      echo "ERROR: openssl not found on PATH (required to validate and hash SPACE MITM root CA certificates)" >&2
      exit 1
    }
    MITM_CA_DIR="${BUNDLE_DIR}/mitm-ca"
    mkdir -p "$MITM_CA_DIR"
    CERT_COUNT="$(awk -v out_dir="$MITM_CA_DIR" '
      /-----BEGIN CERTIFICATE-----/ {
        in_cert = 1
        out_file = sprintf("%s/space-mitm-root-%02d.crt", out_dir, count)
      }
      in_cert {
        print > out_file
      }
      /-----END CERTIFICATE-----/ {
        if (in_cert) {
          close(out_file)
          count++
          in_cert = 0
        }
      }
      END {
        if (in_cert) {
          exit 2
        }
        print count + 0
      }
    ' "$MITM_ROOT_CA_MOUNT")" || {
      echo "ERROR: malformed PEM certificate block in ${MITM_ROOT_CA_MOUNT}" >&2
      exit 1
    }
    if (( CERT_COUNT == 0 )); then
      echo "ERROR: no PEM certificates found in ${MITM_ROOT_CA_MOUNT}" >&2
      exit 1
    fi

    declare -a MITM_CERT_PATHS=()
    declare -a MITM_CERT_HASHES=()
    for cert_path in "${MITM_CA_DIR}"/space-mitm-root-*.crt; do
      cert_hash="$(openssl x509 -noout -subject_hash -in "$cert_path" 2>/dev/null)" || {
        echo "ERROR: invalid X.509 certificate in ${MITM_ROOT_CA_MOUNT} (${cert_path##*/})" >&2
        exit 1
      }
      if [[ -z "$cert_hash" ]]; then
        echo "ERROR: failed to compute subject hash for ${cert_path##*/}" >&2
        exit 1
      fi
      MITM_CERT_PATHS+=("$cert_path")
      MITM_CERT_HASHES+=("$cert_hash")
    done

    debugfs_ensure_dir "$WORK_ROOTFS" /usr 0040755
    debugfs_ensure_dir "$WORK_ROOTFS" /usr/local 0040755
    debugfs_ensure_dir "$WORK_ROOTFS" /usr/local/share 0040755
    debugfs_ensure_dir "$WORK_ROOTFS" /usr/local/share/ca-certificates 0040755
    debugfs_ensure_dir "$WORK_ROOTFS" /etc 0040755
    debugfs_ensure_dir "$WORK_ROOTFS" /etc/ssl 0040755
    debugfs_ensure_dir "$WORK_ROOTFS" /etc/ssl/certs 0040755

    CA_BUNDLE="${BUNDLE_DIR}/ca-certificates.crt"
    if debugfs_path_exists "$WORK_ROOTFS" /etc/ssl/certs/ca-certificates.crt; then
      "$DEBUGFS_BIN" -R "cat /etc/ssl/certs/ca-certificates.crt" "$WORK_ROOTFS" >"$CA_BUNDLE" 2>/dev/null
    else
      : >"$CA_BUNDLE"
    fi
    if [[ -s "$CA_BUNDLE" ]] && [[ "$(tail -c 1 "$CA_BUNDLE" | wc -l)" -eq 0 ]]; then
      printf '\n' >>"$CA_BUNDLE"
    fi

    for i in "${!MITM_CERT_PATHS[@]}"; do
      cert_path="${MITM_CERT_PATHS[$i]}"
      cert_hash="${MITM_CERT_HASHES[$i]}"
      cert_name="$(basename "$cert_path")"
      pem_name="${cert_name%.crt}.pem"
      debugfs_write_file "$WORK_ROOTFS" "$cert_path" "/usr/local/share/ca-certificates/${cert_name}" 0100644
      debugfs_write_file "$WORK_ROOTFS" "$cert_path" "/etc/ssl/certs/${pem_name}" 0100644
      cat "$cert_path" >>"$CA_BUNDLE"
      printf '\n' >>"$CA_BUNDLE"

      slot=0
      while debugfs_path_exists "$WORK_ROOTFS" "/etc/ssl/certs/${cert_hash}.${slot}"; do
        slot=$((slot + 1))
      done
      debugfs_create_symlink "$WORK_ROOTFS" "/etc/ssl/certs/${cert_hash}.${slot}" "$pem_name"
    done

    debugfs_write_file "$WORK_ROOTFS" "$CA_BUNDLE" /etc/ssl/certs/ca-certificates.crt 0100644
    echo "Injected ${CERT_COUNT} SPACE MITM root CA certificate(s) and updated /etc/ssl/certs/ca-certificates.crt"
  fi

  BUILD_GIT_SHA_SOURCE=""
  for git_sha_file in "${SPACE_SEED_BUILD_GIT_SHA_FILE:-}" /space/etc/build-git-sha /etc/space/build-git-sha; do
    [[ -z "$git_sha_file" ]] && continue
    if [[ -s "$git_sha_file" ]]; then
      BUILD_GIT_SHA_SOURCE="$git_sha_file"
      break
    fi
  done
  if [[ -n "$BUILD_GIT_SHA_SOURCE" ]]; then
    echo "Injecting build git SHA: ${BUILD_GIT_SHA_SOURCE}"
    debugfs_ensure_dir "$WORK_ROOTFS" /etc 0040755
    debugfs_ensure_dir "$WORK_ROOTFS" /etc/space 0040755
    debugfs_write_file "$WORK_ROOTFS" "$BUILD_GIT_SHA_SOURCE" /etc/space/build-git-sha 0100644
  fi

  echo "=== Checking injected ext4 filesystem integrity ==="
  "$E2FSCK_BIN" -fn "$WORK_ROOTFS"

  RUNTIME="$SPACE_SEED_RUNTIME"
  RUNTIME_VERSION="$SPACE_SEED_RUNTIME_VERSION"
  STATE_FORMAT="${SPACE_SEED_STATE_FORMAT:-firecracker-snapshot}"
  STATE_FORMAT_VERSION="${SPACE_SEED_STATE_FORMAT_VERSION:-}"
  if [[ "$RUNTIME" == "firecracker" ]]; then
    STATE_FORMAT_JSON="{\"format\": \"$(json_escape "$STATE_FORMAT")\", \"version\": \"$(json_escape "$STATE_FORMAT_VERSION")\"}"
  else
    STATE_FORMAT_JSON="null"
  fi
  KERNEL_COMPONENT=""
  if [[ -n "${SPACE_SEED_KERNEL_VERSION:-}" ]]; then
    KERNEL_FORMAT="${SPACE_SEED_KERNEL_FORMAT:-vmlinux}"
    KERNEL_COMPONENT="{\"kind\": \"kernel\", \"role\": \"boot\", \"version\": \"$(json_escape "$SPACE_SEED_KERNEL_VERSION")\", \"digest\": \"$(json_escape "$SPACE_SEED_KERNEL_DIGEST")\", \"format\": \"$(json_escape "$KERNEL_FORMAT")\"}"
  fi

  mv -f "$WORK_ROOTFS" "${OUTDIR}/rootfs.ext4"
  cat > "${OUTDIR}/metadata.json" <<EOF
{
  "schema_version": 2,
  "execution": {
    "runtime": {
      "kind": "$(json_escape "$RUNTIME")",
      "version": "$(json_escape "$RUNTIME_VERSION")"
    },
    "guest": {
      "os": "linux",
      "architecture": "$(json_escape "$ARCH")"
    },
    "state_format": ${STATE_FORMAT_JSON},
    "components": [${KERNEL_COMPONENT}]
  },
  "id": "$(json_escape "$ID")",
  "name": "seed",
  "description": "Minimal bootable Ubuntu with SSH and networking",
  "base": "",
  "built_at": "$(date -Iseconds)",
  "base_image": "prebuilt:sha256:${PREBUILT_SHA256}",
  "arch": "$(json_escape "$ARCH")",
  "spaced_version": "$(json_escape "$SPACED_VERSION")",
  "spaced_compatibility_family": "$(json_escape "$SPACED_COMPATIBILITY_FAMILY")",
  "recipe": "",
  "steps_count": 0,
  "vcpu": 0,
  "memory_mib": 0
}
EOF

  echo ""
  echo "=== Build complete (prebuilt seed) ==="
  ls -lh "${OUTDIR}/"
  cat "${OUTDIR}/metadata.json"
  exit 0
fi

if [[ ! -f "$ROOTFS_BUILDER_SCRIPT" ]]; then
  echo "ERROR: rootfs builder script not found at ${ROOTFS_BUILDER_SCRIPT}" >&2
  exit 1
fi

cp "$ROOTFS_BUILDER_SCRIPT" "$ROOTFS_BUILDER_STAGE_PATH"
chmod 755 "$ROOTFS_BUILDER_STAGE_PATH"

CTR=()
if [[ $EUID -eq 0 ]]; then
  CTR=(ctr)
else
  CTR=(sudo -E ctr)
fi

cleanup_container() {
  "${CTR[@]}" tasks rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
  "${CTR[@]}" containers rm "$CONTAINER_NAME" >/dev/null 2>&1 || true
  rm -rf "$BUNDLE_DIR"
}
trap cleanup_container EXIT

if ! "${CTR[@]}" version >/dev/null 2>&1; then
  echo "ERROR: ctr cannot talk to containerd. Is containerd running locally?" >&2
  exit 1
fi

resolve_builder_pubkey
echo "Injecting sandbox SSH public key: ${BUILDER_PUBKEY}"
cp "$BUILDER_PUBKEY" "${INPUT_DIR}/sandbox_ed25519.pub"

resolve_cargo_toml_source

GUEST_BIN_DIR=""
for candidate in "${SPACE_SEED_GUEST_BIN_DIR:-}" "${REPO_ROOT}/target/${RUST_TARGET}/${PROFILE}" /space/data/spaced; do
  [[ -z "$candidate" ]] && continue
  missing=false
  for bin in "${GUEST_BINS[@]}"; do
    if [[ ! -f "${candidate}/${bin}" ]]; then
      missing=true
      break
    fi
  done
  if [[ "$missing" == false ]]; then
    GUEST_BIN_DIR="$candidate"
    break
  fi
done

if [[ -z "$GUEST_BIN_DIR" ]]; then
  echo "ERROR: Could not find guest binaries (${GUEST_BINS[*]})." >&2
  echo "  Checked:" >&2
  if [[ -n "${SPACE_SEED_GUEST_BIN_DIR:-}" ]]; then
    echo "    ${SPACE_SEED_GUEST_BIN_DIR}" >&2
  fi
  echo "    ${REPO_ROOT}/target/${RUST_TARGET}/${PROFILE}" >&2
  echo "    /space/data/spaced" >&2
  exit 1
fi

for bin in "${GUEST_BINS[@]}"; do
  cp "${GUEST_BIN_DIR}/${bin}" "${GUEST_BIN_STAGE_DIR}/${bin}"
  chmod 755 "${GUEST_BIN_STAGE_DIR}/${bin}"
done
if [[ -f "${GUEST_BIN_DIR}/artifact.json" ]]; then
  cp "${GUEST_BIN_DIR}/artifact.json" "${GUEST_BIN_STAGE_DIR}/artifact.json"
  chmod 644 "${GUEST_BIN_STAGE_DIR}/artifact.json"
fi

: "${SPACE_SEED_SOURCE_TYPE:?SPACE_SEED_SOURCE_TYPE is required}"
: "${SPACE_SEED_UBUNTU_RELEASE:?SPACE_SEED_UBUNTU_RELEASE is required}"
: "${SPACE_SEED_UBUNTU_VERSION:?SPACE_SEED_UBUNTU_VERSION is required}"
: "${SPACE_SEED_UBUNTU_DATE:?SPACE_SEED_UBUNTU_DATE is required}"

validate_execution_metadata_env

# The build container sources this file as root, so recipe and host values
# must stay data: %q quotes each one for bash, whatever characters it holds.
ROOTFS_BUILDER_ENV="${INPUT_DIR}/rootfs-builder.env"
: >"$ROOTFS_BUILDER_ENV"
stage_env() {
  local name
  for name in "$@"; do
    if [[ -n "${!name:-}" ]]; then
      printf 'export %s=%q\n' "$name" "${!name}" >>"$ROOTFS_BUILDER_ENV"
    fi
  done
}

stage_env \
  SPACE_SEED_SOURCE_TYPE \
  SPACE_SEED_UBUNTU_RELEASE \
  SPACE_SEED_UBUNTU_VERSION \
  SPACE_SEED_UBUNTU_DATE \
  SPACE_SEED_RUNTIME \
  SPACE_SEED_RUNTIME_VERSION \
  SPACE_SEED_STATE_FORMAT \
  SPACE_SEED_STATE_FORMAT_VERSION \
  SPACE_SEED_KERNEL_FORMAT \
  SPACE_SEED_KERNEL_VERSION \
  SPACE_SEED_KERNEL_DIGEST

# Prefer an explicit version from the outer launcher when available. Otherwise
# rootfs-builder.sh will fall back to the workspace Cargo.toml copied below.
stage_env SPACE_SEED_SPACED_VERSION

if [[ -n "$CARGO_TOML_SOURCE" ]]; then
  cp "$CARGO_TOML_SOURCE" "${INPUT_DIR}/Cargo.toml"
fi

# Stage the mounted SPACE MITM root CA into the bundle; the container preamble
# copies it to the fixed path rootfs-builder.sh reads. Only the read-only mount
# is honored — no writable fallback — so `mitmRootCa.enabled: false` (mount
# gone) deterministically yields a seed that trusts no SPACE root.
if [[ -f "$MITM_ROOT_CA_MOUNT" ]]; then
  echo "Injecting SPACE MITM root CA: ${MITM_ROOT_CA_MOUNT}"
  cp "$MITM_ROOT_CA_MOUNT" "${INPUT_DIR}/root-ca.pem"
fi

echo "Guest binaries (${PROFILE}): ${GUEST_BINS[*]}"

echo "=== Pulling builder image via containerd ==="
"${CTR[@]}" images pull --platform "${CONTAINER_PLATFORM}" "${IMAGE_REF}"

MOUNTS=(
  "--mount" "type=bind,src=${OUTDIR},dst=/output,options=rbind:rw"
  "--mount" "type=bind,src=${CACHEDIR},dst=/cache,options=rbind:rw"
  "--mount" "type=bind,src=${ROOTFS_BUILDER_STAGE_PATH},dst=/workspace/rootfs-builder.sh,options=rbind:ro"
  "--mount" "type=bind,src=${INPUT_DIR},dst=/workspace/inputs,options=rbind:ro"
  "--mount" "type=bind,src=${GUEST_BIN_STAGE_DIR},dst=/guest-bin,options=rbind:ro"
)

RUN_ARGS=(bash --id "$ID")
if [[ -n "$FORCE" ]]; then
  RUN_ARGS+=(--force)
fi

echo "=== Building seed template '${ID}' with ctr ==="
"${CTR[@]}" run \
  --rm \
  --privileged \
  --net-host \
  --snapshotter "${CTR_SNAPSHOTTER}" \
  --platform "${CONTAINER_PLATFORM}" \
  "${MOUNTS[@]}" \
  "${IMAGE_REF}" \
  "${CONTAINER_NAME}" \
  /bin/bash -lc '
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y --no-install-recommends \
  ca-certificates \
  curl \
  e2fsprogs \
  gpgv \
  mount \
  squashfs-tools \
  tar \
  ubuntu-keyring \
  util-linux \
  wget
source /workspace/inputs/rootfs-builder.env
mkdir -p /space /space/etc/ssh
cp /workspace/inputs/sandbox_ed25519.pub /space/etc/ssh/sandbox_ed25519.pub
if [[ -f /workspace/inputs/Cargo.toml ]]; then
  cp /workspace/inputs/Cargo.toml /space/Cargo.toml
fi
if [[ -f /workspace/inputs/root-ca.pem ]]; then
  mkdir -p /space/etc/space-mitm
  cp /workspace/inputs/root-ca.pem /space/etc/space-mitm/root-ca.pem
fi
exec /bin/bash /workspace/rootfs-builder.sh "$@"
' "${RUN_ARGS[@]}"

echo ""
echo "=== Build complete ==="
ls -lh "${OUTDIR}/"
cat "${OUTDIR}/metadata.json"
if [[ -z "${SPACE_SEED_OUTPUT_DIR:-}" ]]; then
  echo ""
  echo "If you are running this helper directly, register the result with:"
  echo "  sudo /space/bin/space-tmplmgr register --template ${ID}"
fi
