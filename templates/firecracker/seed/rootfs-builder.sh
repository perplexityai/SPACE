#!/usr/bin/env bash
# rootfs-builder.sh — Build a minimal "seed" Firecracker rootfs inside a
# containerized Linux builder environment.
#
# The seed is the smallest bootable Ubuntu image with SSH and networking.
# All application packages (Python, Node, etc.) are installed later by
# space-builder using recipes such as recipes/code-runtime.toml.
#
# Base image: Ubuntu 26.04 Minimal Cloud (cloud-images.ubuntu.com)
#
# Produces /output/rootfs.ext4 and /output/metadata.json.
#
# Usage: rootfs-builder.sh --id <id> [--force]
#
# The seed template chain:
#   seed (this script) → code-runtime (recipe)
set -euo pipefail

# Ubuntu's cloud image signing key: the keyring the builder image installs and
# the one signer whose checksums a seed accepts.
SEED_IMAGE_KEYRING=/usr/share/keyrings/ubuntu-cloudimage-keyring.gpg
SEED_IMAGE_SIGNER=D2EB44626FDDC30B513D5BB71A5D6C4C7DB87C81
# Downloads of the release's files give up on a host that does not connect
# within 30 s or stalls below 1 KiB/s for a minute, each attempt, instead of
# waiting on it indefinitely.
SEED_IMAGE_CURL=(curl -fSL --retry 3 --retry-delay 5 --connect-timeout 30 --speed-limit 1024 --speed-time 60)

# Set SEED_IMAGE_BASE_URL and SEED_IMAGE_NAME to a dated Ubuntu minimal cloud
# release and its squashfs for the given machine architecture.
seed_image_source() {
  local release="$1" version="$2" date="$3" arch="$4" img_arch
  # Ubuntu uses "arm64" not "aarch64" in file names
  case "$arch" in
    aarch64) img_arch="arm64" ;;
    x86_64) img_arch="amd64" ;;
    *) echo "ERROR: unsupported seed architecture: ${arch}" >&2; return 1 ;;
  esac
  SEED_IMAGE_BASE_URL="https://cloud-images.ubuntu.com/minimal/releases/${release}/${date}"
  SEED_IMAGE_NAME="ubuntu-${version}-minimal-cloudimg-${img_arch}.squashfs"
}

# Print the SHA-256 that base_url's SHA256SUMS, signed by the pinned signer,
# lists for name. Every run downloads the dated SHA256SUMS, so a cache entry
# cannot change which image a build accepts: a valid signature proves the file
# is Canonical's, not that it belongs to this date.
#
# SPACE_SEED_REUSE_SIGNED_CHECKSUMS=1 (the Kind seed build, whose cache only
# the build itself and main CI's build cache fill) keeps the signed checksums
# in an existing cache_dir under the release's URL and verifies that copy
# instead, so a cached release builds with cloud-images.ubuntu.com
# unreachable. The production build manager's persistent cache never sets it.
verified_checksum() (
  set -euo pipefail
  local base_url="$1" name="$2" cache_dir="$3" keyring="$4" signer="$5"
  local verify_dir checksum file downloaded="" cache_tmp="" sums_cache=""
  [[ "${SPACE_SEED_REUSE_SIGNED_CHECKSUMS:-0}" != 1 ]] || sums_cache="${cache_dir}/sums/${base_url#*://}"
  verify_dir="$(mktemp -d)"
  trap 'rm -rf "$verify_dir"; [[ -z "$cache_tmp" ]] || rm -f "$cache_tmp"' EXIT

  signed_by_pinned_signer() {
    gpgv --status-fd 3 --homedir "$verify_dir" --keyring "$keyring" \
      "${verify_dir}/SHA256SUMS.gpg" "${verify_dir}/SHA256SUMS" 3>"${verify_dir}/status" >&2 \
      && awk -v signer="$signer" '
        $1 == "[GNUPG:]" && $2 == "VALIDSIG" && $3 == signer { valid = 1 }
        END { exit !valid }
      ' "${verify_dir}/status"
  }

  if [[ -n "$sums_cache" && -f "${sums_cache}/SHA256SUMS" && -f "${sums_cache}/SHA256SUMS.gpg" ]]; then
    cp "${sums_cache}/SHA256SUMS" "${sums_cache}/SHA256SUMS.gpg" "$verify_dir/"
    if signed_by_pinned_signer; then
      echo "Using cached signed checksums: ${sums_cache}" >&2
    else
      echo "Cached checksums failed verification; downloading them again" >&2
      rm -f "${verify_dir}/SHA256SUMS" "${verify_dir}/SHA256SUMS.gpg"
    fi
  fi
  if [[ ! -f "${verify_dir}/SHA256SUMS" ]]; then
    for file in SHA256SUMS SHA256SUMS.gpg; do
      "${SEED_IMAGE_CURL[@]}" -o "${verify_dir}/${file}" "${base_url}/${file}"
    done
    if ! signed_by_pinned_signer; then
      echo "ERROR: checksum signature does not match the pinned signer" >&2
      exit 1
    fi
    downloaded=1
  fi
  checksum="$(awk -v name="$name" '$2 == name || $2 == "*" name { print $1 }' "${verify_dir}/SHA256SUMS")"
  if [[ ! "$checksum" =~ ^[a-fA-F0-9]{64}$ ]]; then
    echo "ERROR: expected exactly one SHA-256 for ${name}" >&2
    exit 1
  fi
  if [[ -n "$sums_cache" && -n "$downloaded" && -d "$cache_dir" ]]; then
    mkdir -p "$sums_cache"
    for file in SHA256SUMS SHA256SUMS.gpg; do
      cache_tmp="$(mktemp "${sums_cache}/.${file}.XXXXXX")"
      cp "${verify_dir}/${file}" "$cache_tmp"
      chmod 0644 "$cache_tmp"
      mv -f "$cache_tmp" "${sums_cache}/${file}"
      cache_tmp=""
    done
  fi
  printf '%s\n' "$checksum"
)

# Leave at dest (when given) a copy of base_url/name that matches its verified
# checksum. A cache_dir that exists keeps the verified image under its name.
fetch_verified_squashfs() (
  set -euo pipefail
  local base_url="$1" name="$2" cache_dir="$3" keyring="$4" signer="$5" dest="$6"
  local verify_dir checksum cache_tmp=""
  checksum="$(verified_checksum "$base_url" "$name" "$cache_dir" "$keyring" "$signer")"
  verify_dir="$(mktemp -d)"
  trap 'rm -rf "$verify_dir"; [[ -z "$cache_tmp" ]] || rm -f "$cache_tmp"' EXIT

  if [[ -f "${cache_dir}/${name}" ]]; then
    echo "Using cached squashfs: ${cache_dir}/${name}"
    cp "${cache_dir}/${name}" "${verify_dir}/image.squashfs"
    if ! printf '%s  %s\n' "$checksum" "${verify_dir}/image.squashfs" | sha256sum --check --strict -; then
      echo "Cached squashfs checksum mismatch; downloading a replacement" >&2
      rm -f "${verify_dir}/image.squashfs"
    fi
  fi
  if [[ ! -f "${verify_dir}/image.squashfs" ]]; then
    echo "Downloading: ${name}"
    "${SEED_IMAGE_CURL[@]}" -o "${verify_dir}/image.squashfs" "${base_url}/${name}"
    printf '%s  %s\n' "$checksum" "${verify_dir}/image.squashfs" | sha256sum --check --strict -
    if [[ -d "$cache_dir" ]]; then
      cache_tmp="$(mktemp "${cache_dir}/.${name}.XXXXXX")"
      cp -p "${verify_dir}/image.squashfs" "$cache_tmp"
      mv -f "$cache_tmp" "${cache_dir}/${name}"
    fi
  fi
  [[ -z "$dest" ]] || mv "${verify_dir}/image.squashfs" "$dest"
)

extract_verified_squashfs() (
  set -euo pipefail
  local base_url="$1" name="$2" cache_dir="$3" build_dir="$4" keyring="$5" signer="$6"
  local image_dir
  image_dir="$(mktemp -d)"
  trap 'rm -rf "$image_dir"' EXIT
  fetch_verified_squashfs "$base_url" "$name" "$cache_dir" "$keyring" "$signer" "${image_dir}/image.squashfs"

  echo "=== Extracting squashfs ==="
  rm -rf "$build_dir"
  mkdir -p "$build_dir"
  unsquashfs -d "${build_dir}/squashfs-root" "${image_dir}/image.squashfs"
)

check_ext4_for_resize() {
  # A read-only check detects corruption without repairing it, but does not
  # update lastcheck. Record success so resize2fs accepts a post-mount image.
  e2fsck -fn "$1" || return
  tune2fs -T now "$1"
}

# Populate through the kernel, rather than libext2fs's mke2fs -d path. In
# particular, long symlinks must remain block-backed when inline_data is used:
# libext2fs's inline symlinks can break fsck/resize after an xattr is added.
populate_ext4() (
  set -euo pipefail
  local image="$1" source="$2" target mounts mount_path device attempt
  source="$(realpath -e "$source")"
  mounts="$(findmnt --raw --noheadings --output TARGET)"
  while IFS= read -r mount_path; do
    # findmnt --raw hex-escapes spaces and other unsafe path characters.
    printf -v mount_path '%b' "$mount_path"
    if [[ "$mount_path" == "$source" || "$mount_path" == "$source/"* ]]; then
      echo "ERROR: seed source still contains a mount: ${mount_path}" >&2
      exit 1
    fi
  done <<< "$mounts"
  target="$(mktemp -d)"
  # shellcheck disable=SC2329 # Invoked by the EXIT trap in this subshell.
  cleanup_population() {
    local status=$?
    if mountpoint -q "$target" && ! umount "$target"; then
      echo "ERROR: cannot unmount seed staging filesystem at ${target}" >&2
      exit 1
    fi
    rmdir "$target"
    exit "$status"
  }
  trap cleanup_population EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  # Container /dev is a snapshot of the nodes present at container startup.
  # The loop driver can return a free index whose node is missing there.
  # Select an index, create its node if needed, and ask mount to attach that
  # exact device. Retry boundedly if another build claims it first. mount owns
  # attachment cleanup on failure and autoclear on the successful unmount.
  for attempt in {1..10}; do
    device="$(losetup --find)"
    # Newer util-linux labels a missing node as "(lost)".
    device="${device% (lost)}"
    if [[ ! "$device" =~ ^/dev/loop([0-9]+)$ ]]; then
      echo "ERROR: unexpected loop device: ${device}" >&2
      exit 1
    fi
    if [[ ! -b "$device" ]]; then
      mknod -m 0600 "$device" b 7 "${BASH_REMATCH[1]}" || [[ -b "$device" ]]
    fi
    if mount -t ext4 -o "loop=$device" "$image" "$target"; then
      break
    fi
  done
  if ! mountpoint -q "$target"; then
    echo "ERROR: cannot mount seed image after ${attempt} attempts" >&2
    exit 1
  fi
  tar --create --file=- --numeric-owner --xattrs --xattrs-include='*' \
    --acls --sparse --one-file-system --directory "$source" . \
    | tar --extract --file=- --same-owner --preserve-permissions \
      --numeric-owner --xattrs --xattrs-include='*' --acls --overwrite \
      --directory "$target"
)

# Add the operators' login (docs/operator-ssh.md) to an image without mounting
# it, for seeds built elsewhere.
install_operator_login() (
  set -euo pipefail
  local image="$1" installer="$2" ca="$3" debugfs="$4" path
  tree="$(mktemp -d)"
  trap 'rm -rf "$tree"' EXIT
  sh "$installer" "$tree" <"$ca"
  # debugfs replaces nothing, and its mkdir can orphan an inode when the
  # directory exists. An rm of a file the image lacks only complains.
  find "$tree" -mindepth 1 | sort | while read -r path; do
    if [[ -d "$path" ]]; then
      "$debugfs" -R "stat ${path#"$tree"}" "$image" 2>/dev/null | grep Inode: >/dev/null || echo "mkdir ${path#"$tree"}"
      continue
    fi
    echo "rm ${path#"$tree"}"
    if [[ -L "$path" ]]; then
      echo "symlink ${path#"$tree"} $(readlink "$path")"
    else
      echo "write \"$path\" ${path#"$tree"}"
      printf "sif ${path#"$tree"} %s\n" "mode 0100644" "uid 0" "gid 0"
    fi
  done | "$debugfs" -w -f - "$image" >/dev/null
  find "$tree" -type l | while read -r path; do
    "$debugfs" -R "stat ${path#"$tree"}" "$image" 2>/dev/null | grep -F "link dest: \"$(readlink "$path")\"" >/dev/null
  done
  find "$tree" -type f | while read -r path; do
    # cat pads a file small enough to live in its inode.
    "$debugfs" -R "cat ${path#"$tree"}" "$image" 2>/dev/null | cmp -n "$(($(wc -c <"$path")))" - "$path"
  done
)

if [[ "${BASH_SOURCE[0]}" != "$0" ]]; then
  return
fi

ID=""
FORCE=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --id)    ID="$2"; shift 2 ;;
    --force) FORCE=1; shift ;;
    *) echo "Unknown arg: $1" >&2; exit 1 ;;
  esac
done

if [[ -z "$ID" ]]; then
  echo "Usage: rootfs-builder.sh --id <id> [--force]" >&2
  exit 1
fi

ARCH=$(uname -m)
OUTPUT="/output"
BUILD="/tmp/fc-rootfs-build"
CHROOT="${BUILD}/squashfs-root"
: "${SPACE_SEED_SOURCE_TYPE:?SPACE_SEED_SOURCE_TYPE is required}"
: "${SPACE_SEED_UBUNTU_RELEASE:?SPACE_SEED_UBUNTU_RELEASE is required}"
: "${SPACE_SEED_UBUNTU_VERSION:?SPACE_SEED_UBUNTU_VERSION is required}"
: "${SPACE_SEED_UBUNTU_DATE:?SPACE_SEED_UBUNTU_DATE is required}"
SOURCE_TYPE="${SPACE_SEED_SOURCE_TYPE}"
SPACED_VERSION="${SPACE_SEED_SPACED_VERSION:-}"
if [[ -z "$SPACED_VERSION" && -f /space/Cargo.toml ]]; then
  SPACED_VERSION="$(awk '
    /^\[workspace\.package\]/ { in_workspace_package = 1; next }
    /^\[/ { in_workspace_package = 0 }
    in_workspace_package && /^version[[:space:]]*=/ {
      gsub(/"/, "", $3)
      print $3
      exit
    }
  ' /space/Cargo.toml)"
fi
if [[ -z "$SPACED_VERSION" ]]; then
  echo "ERROR: could not determine spaced version (set SPACE_SEED_SPACED_VERSION or provide /space/Cargo.toml)" >&2
  exit 1
fi

spaced_compatibility_family() {
  local version="${1%%+*}"
  version="${version%%-*}"
  local major minor patch extra
  IFS=. read -r major minor patch extra <<< "$version"
  if [[ -z "$major" || -z "$minor" || -z "$patch" || -n "${extra:-}" ]]; then
    echo "ERROR: invalid SemVer version: $1" >&2
    return 1
  fi
  if [[ "$major" == "0" ]]; then
    if [[ "$minor" == "0" ]]; then
      printf '0.0.%s\n' "$patch"
    else
      printf '0.%s\n' "$minor"
    fi
  else
    printf '%s\n' "$major"
  fi
}
SPACED_COMPATIBILITY_FAMILY="$(spaced_compatibility_family "$SPACED_VERSION")"
RUNTIME="${SPACE_SEED_RUNTIME:-firecracker}"
: "${SPACE_SEED_RUNTIME_VERSION:?SPACE_SEED_RUNTIME_VERSION is required for seed execution metadata}"
RUNTIME_VERSION="${SPACE_SEED_RUNTIME_VERSION}"
STATE_FORMAT_VERSION="${SPACE_SEED_STATE_FORMAT_VERSION:-}"
STATE_FORMAT_NAME="${SPACE_SEED_STATE_FORMAT:-}"
if [[ "$RUNTIME" == "firecracker" ]]; then
  STATE_FORMAT_NAME="${STATE_FORMAT_NAME:-firecracker-snapshot}"
  : "${STATE_FORMAT_VERSION:?Firecracker requires a state format version}"
fi
STATE_FORMAT_JSON=null
if [[ -n "$STATE_FORMAT_NAME" || -n "$STATE_FORMAT_VERSION" ]]; then
  : "${STATE_FORMAT_NAME:?state format name and version must be supplied together}"
  : "${STATE_FORMAT_VERSION:?state format name and version must be supplied together}"
  STATE_FORMAT_JSON="{\"format\":\"${STATE_FORMAT_NAME}\",\"version\":\"${STATE_FORMAT_VERSION}\"}"
fi
KERNEL_FORMAT="${SPACE_SEED_KERNEL_FORMAT:-vmlinux}"
KERNEL_VERSION="${SPACE_SEED_KERNEL_VERSION:-}"
KERNEL_DIGEST="${SPACE_SEED_KERNEL_DIGEST:-}"
KERNEL_COMPONENT=""
if [[ -n "$KERNEL_VERSION" && -z "$KERNEL_DIGEST" ]] ||
  [[ -z "$KERNEL_VERSION" && -n "$KERNEL_DIGEST" ]]; then
  echo "ERROR: seed execution metadata requires both SPACE_SEED_KERNEL_VERSION and SPACE_SEED_KERNEL_DIGEST" >&2
  exit 1
fi
if [[ -n "$KERNEL_VERSION" ]]; then
  KERNEL_COMPONENT=$(cat <<EOF
{
    "kind": "kernel",
    "role": "boot",
    "version": "${KERNEL_VERSION}",
    "digest": "${KERNEL_DIGEST}",
    "format": "${KERNEL_FORMAT}"
  }
EOF
)
fi
UBUNTU_APT_MIRROR="${SPACE_UBUNTU_APT_MIRROR:-https://archive.ubuntu.com/ubuntu}"

# ── Download Ubuntu Minimal Cloud squashfs ───────────────────────────────────
echo "=== Downloading Ubuntu Minimal Cloud squashfs ==="

if [[ "$SOURCE_TYPE" != "ubuntu-minimal-cloud-squashfs" ]]; then
  echo "ERROR: unsupported seed source type: ${SOURCE_TYPE}" >&2
  exit 1
fi

UBUNTU_RELEASE="${SPACE_SEED_UBUNTU_RELEASE}"
UBUNTU_VERSION="${SPACE_SEED_UBUNTU_VERSION}"
UBUNTU_DATE="${SPACE_SEED_UBUNTU_DATE}"
seed_image_source "$UBUNTU_RELEASE" "$UBUNTU_VERSION" "$UBUNTU_DATE" "$ARCH"
BASE_URL="$SEED_IMAGE_BASE_URL"
SQUASHFS_NAME="$SEED_IMAGE_NAME"
SQUASHFS_URL="${BASE_URL}/${SQUASHFS_NAME}"

echo "Image: ${SQUASHFS_NAME}"
echo "URL:   ${SQUASHFS_URL}"

extract_verified_squashfs "$BASE_URL" "$SQUASHFS_NAME" /cache "$BUILD" \
  "$SEED_IMAGE_KEYRING" "$SEED_IMAGE_SIGNER"
cd "$BUILD"

# ── Unmount helper ────────────────────────────────────────────────────────────
safe_unmount() {
  for mnt in dev/pts dev/shm tmp dev sys proc; do
    if mountpoint -q "${CHROOT}/${mnt}" 2>/dev/null; then
      umount "${CHROOT}/${mnt}" 2>/dev/null || umount -l "${CHROOT}/${mnt}" 2>/dev/null || true
    fi
  done
}
trap safe_unmount EXIT

# ── Mount virtual filesystems for chroot ──────────────────────────────────────
echo "=== Setting up chroot ==="
mkdir -p "${CHROOT}"/{proc,sys,dev,dev/shm,dev/pts,tmp}

echo "  mounting /proc..."
mount --bind /proc "${CHROOT}/proc"
echo "  mounting /sys..."
mount --bind /sys "${CHROOT}/sys"
echo "  mounting /dev..."
mount -t devtmpfs devtmpfs "${CHROOT}/dev" 2>/dev/null \
  || mount --bind /dev "${CHROOT}/dev"
echo "  mounting /dev/shm..."
mount -t tmpfs tmpfs "${CHROOT}/dev/shm" 2>/dev/null || true
echo "  mounting /dev/pts..."
mount -t devpts devpts "${CHROOT}/dev/pts" -o gid=5,mode=620 2>/dev/null || true
echo "  mounting /tmp..."
mount -t tmpfs tmpfs "${CHROOT}/tmp"
chmod 1777 "${CHROOT}/tmp"
echo "  mounts done."

# resolv.conf may be a dangling symlink to systemd-resolved; replace it
rm -f "${CHROOT}/etc/resolv.conf"
printf 'nameserver 8.8.8.8\nnameserver 1.1.1.1\n' > "${CHROOT}/etc/resolv.conf"

mkdir -p "${CHROOT}/usr/local/sbin"
cat > "${CHROOT}/usr/local/sbin/space-configure-apt-mirror" <<'APTMIRROR'
#!/usr/bin/env bash
set -euo pipefail

mirror="${SPACE_UBUNTU_APT_MIRROR:-https://archive.ubuntu.com/ubuntu}"
mkdir -p /etc/apt/apt.conf.d
cat > /etc/apt/apt.conf.d/99space-apt-mirror <<'APTCONF'
Acquire::GzipIndexes "true";
APTCONF

mapfile -t files < <(find /etc/apt -type f \( -name '*.sources' -o -name 'sources.list' \) 2>/dev/null || true)
if ((${#files[@]} == 0)); then
  exit 0
fi

sed -i -E "s#https?://(archive|security)\.ubuntu\.com/ubuntu/?#${mirror}#g" "${files[@]}"
APTMIRROR
chmod 755 "${CHROOT}/usr/local/sbin/space-configure-apt-mirror"

# ── Copy guest binaries (spaced daemon + CLI) ───────────────────────────────
# Mounted into the build container at /guest-bin/ by the outer launcher.
for bin in spaced-svc spaced; do
  if [[ -f "/guest-bin/$bin" ]]; then
    echo "Injecting guest binary: $bin"
    cp "/guest-bin/$bin" "${CHROOT}/usr/local/bin/$bin"
    chmod 755 "${CHROOT}/usr/local/bin/$bin"
  fi
done

# Release binaries resolve their deployment revision at runtime so the same
# compiled artifact can be reused across commits. Carry the bundle/image
# identity into the guest rootfs when this builder is running from a deployed
# SPACE installation.
for git_sha_file in /space/etc/build-git-sha /etc/space/build-git-sha; do
  if [[ -f "$git_sha_file" ]]; then
    mkdir -p "${CHROOT}/etc/space"
    cp "$git_sha_file" "${CHROOT}/etc/space/build-git-sha"
    break
  fi
done

# An updater-capable release supplies its immutable descriptor with the binary
# pair. Legacy/local binary-only builds retain their existing regular-file ABI.
if [[ -f /guest-bin/artifact.json ]]; then
  mkdir -p "${CHROOT}/var/lib/spaced/slots/a" "${CHROOT}/var/lib/spaced/slots/b" "${CHROOT}/etc/spaced"
  for bin in spaced-svc spaced; do
    mv "${CHROOT}/usr/local/bin/$bin" "${CHROOT}/var/lib/spaced/slots/a/$bin"
    ln -s "/var/lib/spaced/current/$bin" "${CHROOT}/usr/local/bin/$bin"
  done
  cp /guest-bin/artifact.json "${CHROOT}/var/lib/spaced/slots/a/artifact.json"
  /guest-bin/spaced-svc --initialize-update "${CHROOT}/var/lib/spaced"
  printf '%s\n' linux-systemd-selector-v1 > "${CHROOT}/etc/spaced/update-contract"
fi

# ── Chroot: configure seed ───────────────────────────────────────────────────
echo "=== Configuring seed in chroot ==="
chroot "${CHROOT}" /bin/bash -c "
set -euo pipefail

mkdir -p /var/cache/apt/archives/partial /var/log/apt
SPACE_UBUNTU_APT_MIRROR='${UBUNTU_APT_MIRROR}' /usr/local/sbin/space-configure-apt-mirror
apt-get update

# Strip cloud packages not needed in Firecracker guests
DEBIAN_FRONTEND=noninteractive apt-get purge -y \
  cloud-init cloud-guest-utils cloud-init-base \
  chrony pollinate apparmor apport apport-core-dump-handler \
  ubuntu-pro-client ubuntu-advantage-tools \
  ubuntu-release-upgrader-core update-manager-core update-notifier-common \
  unattended-upgrades \
  2>/dev/null || true
rm -rf /etc/cloud /var/lib/cloud

# Reinstall packages that the cloud image may not include, plus procps. Avoid a
# full distro upgrade here; it makes seed builds depend on transient mirror
# state and has previously hung on package fetches.
#
# Keep iproute2 explicitly installed: autoremove would otherwise remove tools
# such as ss that workload readiness checks need.
DEBIAN_FRONTEND=noninteractive apt-get install -y \
  -o Dpkg::Options::=--force-confdef \
  -o Dpkg::Options::=--force-confold \
  openssh-server sudo curl ca-certificates procps iproute2 coreutils
apt-get autoremove -y 2>/dev/null || true

# user account (UID 2000) — rename existing 'ubuntu' user if present,
# otherwise create 'user' fresh. UID 2000 avoids conflation with host
# 'space' user (UID 1000).
if id -u ubuntu 2>/dev/null; then
  usermod -l user -d /home/user -m -u 2000 ubuntu
  groupmod -n user -g 2000 ubuntu
elif ! id -u user 2>/dev/null; then
  useradd -m -u 2000 -s /bin/bash user
fi
echo 'user ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/user
chmod 440 /etc/sudoers.d/user
mkdir -p /home/user/.ssh /home/user/workspace
install -d -m 700 /root/.ssh
chown -R user:user /home/user
chmod 700 /home/user/.ssh

# SSH config
sed -i 's/^#\?PermitRootLogin.*/PermitRootLogin prohibit-password/' /etc/ssh/sshd_config
sed -i 's/^#\?PubkeyAuthentication.*/PubkeyAuthentication yes/' /etc/ssh/sshd_config
sed -i 's/^#\?PasswordAuthentication.*/PasswordAuthentication no/' /etc/ssh/sshd_config
sed -i 's/^#\?AcceptEnv.*/AcceptEnv */' /etc/ssh/sshd_config
grep -q '^AcceptEnv ' /etc/ssh/sshd_config || echo 'AcceptEnv *' >> /etc/ssh/sshd_config
ssh-keygen -A
usermod --password '!' user

# Static network (Firecracker guest — fixed link-local, same for every sandbox.
# Per-sandbox identity comes from namespace NAT, not guest IP. Kernel boot args
# set this via ip= before userspace; keep the networkd file only as a manual
# debugging fallback if networkd is unmasked/enabled.
# Note: 169.254.x.x is link-local scope, so the boot args must set a source on
# the default route, otherwise the kernel uses 0.0.0.0 for non-link-local
# destinations.
mkdir -p /etc/systemd/network
cat > /etc/systemd/network/10-eth.network <<'NETEOF'
[Match]
Name=eth0

[Network]
Address=169.254.0.21/30
DNS=8.8.8.8 1.1.1.1

[Route]
Gateway=169.254.0.22
PreferredSource=169.254.0.21
NETEOF
systemctl disable systemd-networkd 2>/dev/null || true
# sshd stays installed for the operators' login (docs/operator-ssh.md), but
# nothing listens on the guest's network.
systemctl disable ssh.service sshd.service ssh.socket 2>/dev/null || true

# All the work users run lives in space.slice: API workloads
# (space-workloads.service, below with spaced) and SSH sessions and the native
# template start command (space-sessions.slice). The guest's infrastructure,
# spaced and the system daemons, stays in system.slice. spaced caps
# space.slice's memory and tasks at startup, from the guest's size (systemctl
# set-property --runtime), so user work of either kind can use the whole
# envelope but together cannot exhaust the guest. Under contention it runs
# behind the infrastructure, as workloads used to run behind spaced inside its
# unit (weight 1 against the default 100).
cat > /etc/systemd/system/space.slice <<'SPACESLICE'
[Unit]
Description=SPACE sandbox user work (API workloads, SSH sessions, template start command)
DefaultDependencies=no
Before=slices.target shutdown.target
Conflicts=shutdown.target

[Slice]
CPUWeight=1
IOWeight=1
# Caps from boot, before spaced replaces them with exact values from the
# guest's size: user work that starts first (the template start command)
# is bounded, and they stay if spaced's own write fails. Tighter than
# spaced's values on a 2 GiB guest; tasks are a share of the kernel's limit.
MemoryMax=90%
TasksMax=90%
SPACESLICE

# SSH sessions and the native template start command run in their own slice,
# outside spaced.service, whose KillMode would end them whenever spaced
# restarts. logind is masked, so PAM opens no session scopes: a session stays
# in ssh.service's cgroup, here.
cat > /etc/systemd/system/space-sessions.slice <<'SESSIONSSLICE'
[Unit]
Description=SPACE sandbox sessions (SSH, template start command)
DefaultDependencies=no
Before=slices.target shutdown.target
Conflicts=shutdown.target

[Slice]
# The boot-time share of space.slice's tasks, as there: spaced replaces it
# with the exact share (an eighth below the slice) at startup.
TasksMax=80%
SESSIONSSLICE

mkdir -p /etc/systemd/system/ssh.service.d
cat > /etc/systemd/system/ssh.service.d/00-space-sessions.conf <<'SSHSLICE'
[Service]
Slice=space-sessions.slice
# space.slice's limit, set by spaced from the task partition, is what binds,
# not systemd's per-unit default.
TasksMax=infinity
# A session killed for running out of memory must not stop or restart sshd
# for every other session.
OOMPolicy=continue
SSHSLICE

# Permit SSH logins without pulling multi-user.target/basic.target into the
# snapshot-optimized boot path. The stock systemd-user-sessions.service has
# DefaultDependencies=yes, so requiring it directly from space.target widens the
# boot transaction substantially.
mkdir -p /etc/tmpfiles.d
cat > /etc/tmpfiles.d/systemd-nologin.conf <<'NOLOGIN'
# SPACE boots to space.target instead of multi-user.target. The vendor tmpfiles
# rule creates /run/nologin for the normal boot path and expects
# systemd-user-sessions.service to remove it later; space.target intentionally
# skips that service, so do not create /run/nologin in sandbox guests.
NOLOGIN

cat > /etc/systemd/system/space-user-sessions.service <<'USERSESSIONS'
[Unit]
Description=Permit SPACE Sandbox User Sessions
DefaultDependencies=no
After=local-fs.target
Before=space.target ssh.socket ssh.service shutdown.target
Conflicts=shutdown.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/rm -f /run/nologin /etc/nologin
USERSESSIONS

# Boot to the smallest target that makes a SPACE sandbox useful. This is also
# the snapshot-capture readiness point, so keep local-fs in the dependency
# chain: warm starts are more important than the earliest possible cold control
# plane response.
cat > /etc/systemd/system/space.target <<'SPACETARGET'
[Unit]
Description=SPACE Sandbox Target
DefaultDependencies=no
Requires=local-fs.target spaced.service space-user-sessions.service
After=local-fs.target spaced.service space-user-sessions.service
Conflicts=shutdown.target
Before=shutdown.target
AllowIsolate=yes

[Install]
Alias=default.target
SPACETARGET
systemctl set-default space.target 2>/dev/null || true

# spaced guest daemon — runs as root, listens on /run/spaced.sock for
# CLI and agent processes (user UID 2000), and vsock for host communication.
if [ -f /usr/local/bin/spaced-svc ]; then
  # The cgroup for commands spaced starts through the API, inside space.slice
  # with the rest of user work. spaced creates its workloads/ leaf and places
  # each command there before exec. Workloads end with spaced, as they would
  # inside its unit: PartOf= restarts this unit whenever spaced stops or
  # restarts, including the automatic restart after a crash, and its KillMode
  # ends every workload it holds. spaced orders itself after this unit, so the
  # unit's fresh cgroup exists when spaced builds the leaf.
  # Resolve packaging from the recipe while building the seed, never at boot.
  holder_sleep=/usr/bin/sleep
  if dpkg --compare-versions '${UBUNTU_VERSION}' ge 26.04; then
    DEBIAN_FRONTEND=noninteractive apt-get install -y gnu-coreutils
    holder_sleep=/usr/bin/gnusleep
  fi
  \"\$holder_sleep\" --version | grep -q 'GNU coreutils'
  cat > /etc/systemd/system/space-workloads.service <<WORKLOADSEOF
[Unit]
Description=SPACE API workloads (started by spaced)
DefaultDependencies=no
PartOf=spaced.service
StartLimitIntervalSec=0
Before=shutdown.target
Conflicts=shutdown.target

[Service]
Slice=space.slice
# systemd removes an empty cgroup, so a process holds this one open, in a
# subgroup of its own: the unit's root must hold no processes for spaced to
# enable controllers on it. GNU sleep is shipped by the guest bundle; keeping
# it independent of both agent slots allows either obsolete slot to be reused.
ExecStart=\${holder_sleep} infinity
Delegate=yes
DelegateSubgroup=holder
Restart=always
RestartSec=1
# A workload killed for running out of memory must not stop the unit and end
# the others; space.slice's limit is what binds, not a per-unit task default.
OOMPolicy=continue
TasksMax=infinity
TimeoutStopSec=10
WORKLOADSEOF

  cat > /etc/systemd/system/spaced.service <<'SVCEOF'
[Unit]
Description=SPACE Guest Daemon
DefaultDependencies=no
After=local-fs.target
Before=space.target basic.target shutdown.target
Conflicts=shutdown.target
# Where spaced places API workloads. A restart of that unit (which removes the
# leaf spaced built in it) restarts spaced too, so it builds the leaf again.
Requires=space-workloads.service
After=space-workloads.service
# Never stop restarting: the default start limit (5 starts per 10 s) would
# leave a crash-looping spaced failed for good, and the sandbox unreachable.
# RestartSec bounds the rate instead; NRestarts and the journal record it.
StartLimitIntervalSec=0

[Service]
Type=notify
NotifyAccess=main
# READY=1 follows initialization and listener binding. A trial additionally
# waits for host confirmation; its selector drop-in supplies the startup budget.
# A hung start is killed and restarted rather than waiting for the 90 s default.
TimeoutStartSec=30
# Prefer workloads over spaced when the guest runs out of memory: losing spaced
# makes the sandbox unreachable and, through space-workloads.service, ends
# every workload anyway. Not -1000: a spaced that is itself the problem must
# stay killable.
# Spawned workloads reset their own score to 0 before exec, so they do not
# inherit this protection.
OOMScoreAdjust=-900
# A workload or worker killed by the OOM killer must not stop the service
# (the default for delegated units, set explicitly).
OOMPolicy=continue
# Hand spaced its own cgroup subtree so it can split itself from the
# filesystem identity workers it spawns: spaced-svc moves into a supervisor/
# leaf with a dominating cpu.weight and a memory.min reservation, while workers
# land in a filesystem/ leaf. Delegate=yes is what makes systemd enable the
# cpu/memory/pids controllers for this subtree and stop managing it, so the
# daemon can write cgroup.subtree_control and create the leaves.
Delegate=yes
# No unit-wide task cap. systemd's default (15% of the kernel's task limit)
# would bind spaced and its workers below what the partition reserves for
# them. spaced partitions the task limit itself: a capped filesystem/ leaf,
# space.slice for user work, and a reserve for the supervisor and system.
TasksMax=infinity
# New port exposures are limited to 128 and forwarding is bounded to 256 active
# connections (two stream FDs each). Leave headroom for grandfathered exposure
# listeners, RPC transports, process pipes, filesystem watches, and transient
# accepts.
LimitNOFILE=4096
# Systemd watchdog deadlines are captured in Firecracker snapshots. After
# enough wall-clock time passes, restoring a snapshot can immediately trip the
# stale deadline and restart spaced-svc. Host-side watchdogs own guest health.
WatchdogSec=0
ExecStartPre=-/bin/mknod -m 666 /dev/vsock c 10 241
# Transparent Huge Pages only where memory asks for them (madvise): khugepaged
# then scans just those regions instead of wasting CPU across FC guests, and
# spaced's upload buffers can be physically contiguous for large disk requests.
# Neither faults (defrag) nor khugepaged may compact memory for them. Guests
# boot with THP off (transparent_hugepage=never), so one from an older seed,
# without this step, keeps it off whatever spaced it runs; and the minimal boot
# target does not run systemd-tmpfiles-setup before spaced. So this turns THP
# on together with both compaction settings, before spaced starts. A kernel
# without THP has nothing to set; a control that exists but cannot be set fails
# the start. Inline, so that guests assembled from this seed's units need no
# helper. Set at boot, never from the seed build: its chroot shares the
# builder kernel's /sys.
ExecStartPre=/bin/sh -c 'test -d /sys/kernel/mm/transparent_hugepage || exit 0; echo madvise > /sys/kernel/mm/transparent_hugepage/enabled && echo never > /sys/kernel/mm/transparent_hugepage/defrag && echo 0 > /sys/kernel/mm/transparent_hugepage/khugepaged/defrag'
ExecStart=/usr/local/bin/spaced-svc
Restart=always
RestartSec=2
# The default KillMode (control-group) kills every process left in the unit's
# cgroup on stop; workloads end with space-workloads.service. The stop
# deadline, shorter than the 90s default, covers the daemon's 10s drain plus
# its 5s telemetry and 5s runtime shutdown bounds.
TimeoutStopSec=30
StandardOutput=journal+console
StandardError=journal+console

[Install]
WantedBy=space.target
SVCEOF
  if [ -f /etc/spaced/update-contract ]; then
    mkdir -p /etc/systemd/system/spaced.service.d
    cat > /etc/systemd/system/spaced.service.d/10-update-selector.conf <<'SELECTOREOF'
[Service]
# Permanent seed ABI: short selector from the last committed release. PID 1
# reaps a failed/unready candidate before this selector chooses the fallback.
ExecStartPre=/var/lib/spaced/committed/spaced-svc --select
# selector-v1 allows 30 seconds for confirmation; reserve 15 for selector work.
TimeoutStartSec=45
# A trial that never becomes ready must not add the normal stop grace.
TimeoutStartFailureMode=kill
# Restore snapshot readiness without replacing a pending lifecycle stop job.
# A target notification failure must not restart a healthy daemon/workload.
ExecStartPost=-/usr/bin/systemctl --no-block --job-mode=fail start space.target
SELECTOREOF
  fi
  systemctl enable spaced.service 2>/dev/null || true
fi

# Keep the guest journal in tmpfs. Sandbox logs are already emitted to the
# console, and persistent guest journals make systemd-journal-flush.service a
# sysinit critical-path dependency during boot.
mkdir -p /etc/systemd/journald.conf.d
cat > /etc/systemd/journald.conf.d/00-volatile.conf <<'JOURNALCONF'
[Journal]
Storage=volatile
RuntimeMaxUse=16M
RuntimeMaxFileSize=2M
JOURNALCONF
rm -rf /var/log/journal
systemctl mask systemd-journal-flush.service 2>/dev/null || true

# Bypass systemd-resolved: use static resolv.conf with direct nameservers.
# systemd-resolved's stub (127.0.0.53) doesn't work reliably in FC guests
# because it requires DefaultRoute=yes on the link, which link-local addresses
# don't get by default.
systemctl disable systemd-resolved 2>/dev/null || true
rm -f /etc/resolv.conf
printf 'nameserver 8.8.8.8\nnameserver 1.1.1.1\n' > /etc/resolv.conf

# These are part of the single readiness path for a snapshot-optimized guest.
systemctl unmask \
  systemd-tmpfiles-setup.service \
  systemd-tmpfiles-setup-dev.service \
  systemd-tmpfiles-setup-dev-early.service \
  2>/dev/null || true

# Mask services that waste boot time in a Firecracker guest (no console,
# no keyboard, no hardware, no interactive logins, no cloud entropy polling,
# no apt cron).
systemctl mask --force \
  console-setup.service \
  keyboard-setup.service \
  setvtrgb.service \
  pollinate.service \
  dbus.service \
  dbus.socket \
  systemd-networkd-persistent-storage.service \
  systemd-networkd.service \
  systemd-networkd.socket \
  systemd-networkd-varlink.socket \
  systemd-networkd-resolve-hook.socket \
  systemd-networkd-wait-online.service \
  e2scrub_reap.service \
  systemd-logind.service \
  systemd-hostnamed.service \
  systemd-hostnamed.socket \
  systemd-binfmt.service \
  modprobe@configfs.service \
  modprobe@drm.service \
  modprobe@efi_pstore.service \
  ldconfig.service \
  systemd-pstore.service \
  systemd-network-generator.service \
  systemd-udevd.service \
  systemd-udev-trigger.service \
  systemd-modules-load.service \
  systemd-journal-catalog-update.service \
  systemd-update-done.service \
  systemd-remount-fs.service \
  systemd-sysusers.service \
  systemd-sysctl.service \
  sys-kernel-debug.mount \
  dev-hugepages.mount \
  dev-mqueue.mount \
  tmp.mount \
  getty@tty1.service \
  gpu-manager.service \
  secureboot-db.service \
  sshd-keygen.service \
  sshd@sshd-keygen.service \
  sshd-vsock.socket \
  sshd-unix-local.socket \
  lxd-installer.socket \
  unattended-upgrades.service \
  ua-reboot-cmds.service \
  ubuntu-advantage.service \
  update-notifier-download.service \
  2>/dev/null || true

# Disable timers not needed in sandbox VMs
systemctl disable \
  apt-daily.timer \
  apt-daily-upgrade.timer \
  dpkg-db-backup.timer \
  e2scrub_all.timer \
  fstrim.timer \
  motd-news.timer \
  ua-timer.timer \
  update-notifier-download.timer \
  update-notifier-motd.timer \
  2>/dev/null || true

# udev is masked for faster boots. Keep a static vsock node in the image as a
# fallback; spaced.service also recreates it after devtmpfs is mounted.
mknod -m 666 /dev/vsock c 10 241 2>/dev/null || true

echo '/dev/vda / ext4 defaults,noatime 0 1' > /etc/fstab
echo 'space-sandbox' > /etc/hostname
echo '127.0.0.1 space-sandbox' >> /etc/hosts
mkdir -p /etc/spaced
printf '%s\n' '${SPACED_VERSION}' > /etc/spaced/version
printf '%s\n' '${SPACED_COMPATIBILITY_FAMILY}' > /etc/spaced/compatibility-family

rm -rf /tmp/* /var/tmp/*
apt-get clean
rm -rf /var/lib/apt/lists/*

# Remove Ubuntu minimal MOTD nag
rm -f /etc/update-motd.d/60-unminimize
"

# Install the SPACE MITM root CA(s) if the builder staged one at this fixed
# path. csplit because update-ca-certificates wants one certificate per .crt file.
MITM_ROOT_CA="/space/etc/space-mitm/root-ca.pem"
if [[ -f "$MITM_ROOT_CA" ]]; then
  echo "=== Installing SPACE MITM root CA into guest trust store ==="
  install -d "${CHROOT}/usr/local/share/ca-certificates"
  csplit -z -s -f "${CHROOT}/usr/local/share/ca-certificates/space-mitm-root-" \
    -b '%02d.crt' "$MITM_ROOT_CA" '/-----BEGIN CERTIFICATE-----/' '{*}'
  chroot "${CHROOT}" /bin/bash -c "update-ca-certificates"
fi

# The operators' login, if the builder mounted its installer and CA.
if [[ -e /operator-ssh ]]; then
  chroot "$CHROOT" /bin/sh -c "$(cat /operator-ssh/install.sh)" </operator-ssh/ca.pub
fi

# ── Tear down mounts ─────────────────────────────────────────────────────────
trap - EXIT
safe_unmount
chmod 1777 "${CHROOT}/tmp" "${CHROOT}/var/tmp" 2>/dev/null || true

# ── Pack into ext4 ────────────────────────────────────────────────────────────
echo "=== Creating ext4 image ==="
# Don't chown -R root:root — it strips setuid bits from sudo, ping, etc.
# The squashfs has correct ownership already. Only fix /home/user.
[[ -d "${CHROOT}/home/user" ]] && chown -R 2000:2000 "${CHROOT}/home/user"

# Keep seed image small for fast transfer. The builder resizes the CoW clone
# to the configured build disk size before installing packages.
IMG_SIZE="1024M"
truncate -s "$IMG_SIZE" "${OUTPUT}/rootfs.ext4"
mkfs.ext4 -O dir_nlink,large_dir,inline_data -J size=4 -m 1 -F "${OUTPUT}/rootfs.ext4"
populate_ext4 "${OUTPUT}/rootfs.ext4" "${CHROOT}"

# Shrink to minimum + 100 MB headroom (SSH host keys, logs, journal)
check_ext4_for_resize "${OUTPUT}/rootfs.ext4"
resize2fs -M "${OUTPUT}/rootfs.ext4"
check_ext4_for_resize "${OUTPUT}/rootfs.ext4"
# Get actual filesystem size (resize2fs -M shrinks fs but not the file)
FS_BLOCKS=$(dumpe2fs -h "${OUTPUT}/rootfs.ext4" 2>/dev/null | awk '/Block count:/{print $NF}')
BLOCK_SIZE=$(dumpe2fs -h "${OUTPUT}/rootfs.ext4" 2>/dev/null | awk '/Block size:/{print $NF}')
if [[ -z "$FS_BLOCKS" || -z "$BLOCK_SIZE" ]]; then
  echo "ERROR: could not parse filesystem size from dumpe2fs" >&2
  exit 1
fi
FS_SIZE=$(( FS_BLOCKS * BLOCK_SIZE ))
HEADROOM=$(( 100 * 1024 * 1024 ))
TARGET_SIZE=$(( FS_SIZE + HEADROOM ))
truncate -s "$TARGET_SIZE" "${OUTPUT}/rootfs.ext4"
resize2fs "${OUTPUT}/rootfs.ext4"
e2fsck -fn "${OUTPUT}/rootfs.ext4"

# ── Metadata ──────────────────────────────────────────────────────────────────
cat > "${OUTPUT}/metadata.json" <<EOF
{
  "schema_version": 2,
  "execution": {
    "runtime": {
      "kind": "${RUNTIME}",
      "version": "${RUNTIME_VERSION}"
    },
    "guest": {
      "os": "linux",
      "architecture": "${ARCH}"
    },
    "state_format": ${STATE_FORMAT_JSON},
    "components": [${KERNEL_COMPONENT}]
  },
  "id": "${ID}",
  "name": "seed",
  "description": "Minimal bootable Ubuntu with SSH and networking",
  "base": "",
  "built_at": "$(date -Iseconds)",
  "base_image": "${SQUASHFS_URL}",
  "arch": "${ARCH}",
  "spaced_version": "${SPACED_VERSION}",
  "spaced_compatibility_family": "${SPACED_COMPATIBILITY_FAMILY}",
  "recipe": "",
  "steps_count": 0,
  "vcpu": 0,
  "memory_mib": 0
}
EOF

echo ""
echo "=== Seed template built ==="
echo "  rootfs:    ${OUTPUT}/rootfs.ext4"
echo "  metadata:  ${OUTPUT}/metadata.json"
ls -lh "${OUTPUT}/"
