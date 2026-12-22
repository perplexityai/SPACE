#!/usr/bin/env bash
# build-seed.sh — build the production seed template artifacts for the local
# kind stack, using the SAME builder the production seed uses
# (templates/firecracker/seed/Dockerfile + rootfs-builder.sh).
#
# Output: ${SPACE_SEED_OUTPUT_DIR}/ containing
#   rootfs.ext4     — Firecracker-bootable Ubuntu rootfs with a vsock-listening
#                     spaced-svc (identical build path to the prod seed)
#   metadata.json   — schema v2 template metadata (execution block included)
#   manifest.json   — template manifest authored here, exactly the shape the
#                     production builder publishes next to its artifacts
#                     (content_hash = sha256 of rootfs.ext4 — the same digest
#                     template-manager computes on register and the pull path
#                     verifies after download)
#
# The guest binaries (spaced, spaced-svc) come out of the worker Rust build
# image so the seed's guest daemon is byte-identical to the one the node
# services were built against (spaced compatibility gating keys off the
# workspace version).
#
# The sandbox SSH public key is baked into the seed like the Packer AMI build
# does. On a devbox there is no Packer, so we generate a per-devbox keypair
# once under ~/.space-devbox/kind/ssh/ — the Tiltfile ships the key pair to
# build-manager (Secret mounted at /root/.ssh), which SSHes into build VMs as
# a builder does with its node image's key.
#
# Idempotent: skips the (slow, privileged) rootfs build when the inputs
# (guest binaries, builder script, seed recipe source, pubkey) are unchanged.
# Concurrent runs on one output directory are serialized by a file lock, which
# `--read-lock` holds shared for a command that reads the directory.
#
# The builder image's layers and the recipe's Ubuntu cloud image (its signed
# checksums and the squashfs) come from the Kind registry layer cache
# (infra/space/kind/lib/build-cache.sh, scope kind-seed-builder-e<epoch>) when it holds
# them; rootfs-builder.sh verifies both before use, and downloads whatever the
# cache could not provide.
#
# Usage:
#   bash infra/space/kind/scripts/build-seed.sh
#   bash infra/space/kind/scripts/build-seed.sh --cache-only   # build just the
#       stages the cache keeps; main CI exports them (runtime-image-cache.sh publish)
#   bash infra/space/kind/scripts/build-seed.sh --builder-only # build the seed
#       builder image, hold the cloud image in SPACE_SEED_OUTPUT_DIR and create
#       the sandbox SSH keypair, which need no Rust, so a later seed build finds
#       all three; Kind CI's shards run it while the Rust producer builds
#   bash infra/space/kind/scripts/build-seed.sh --read-lock -- <command> [args...]
#       run <command> while no seed build can rewrite SPACE_SEED_OUTPUT_DIR
#
# Env knobs:
#   SPACE_SEED_OUTPUT_DIR       artifact dir (default: ~/.space-devbox/kind/seed/build)
#   SPACE_RUST_BUILD_IMAGE      image holding /artifacts/bin/spaced{,-svc}
#                               (default: space-rust-build-kind:local, the kind
#                               stack's shared artifact image; built here via
#                               build-rust-artifacts.sh if missing)
#   SPACE_SEED_GUEST_BIN_DIR    directory with prebuilt spaced + spaced-svc; skips
#                               the rust build image entirely (e.g. a native
#                               target/release after `cargo build --bin spaced --bin spaced-svc`)
#   SPACE_KIND_PREBUILT_SEED_ROOTFS
#                               path to a hermetic Bazel-built seed rootfs.ext4
#                               (//bazel/seed:rootfs). Skips the Docker seed builder
#                               and live apt-get; injects only the per-run sandbox
#                               SSH public key via debugfs and authors metadata/manifest.
#   SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256
#                               optional expected hex SHA-256 digest of
#                               SPACE_KIND_PREBUILT_SEED_ROOTFS; verified before
#                               injecting the SSH key or publishing.
#   SPACE_KIND_PREBUILT_SEED_DEBUGFS / SPACE_KIND_PREBUILT_SEED_E2FSCK
#                               optional paths to hermetic debugfs/e2fsck binaries
#                               (defaults to PATH lookup).
#   SPACE_SEED_REBUILD=1        force a rebuild even if inputs are unchanged
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
SEED_DIR="$REPO_ROOT/templates/firecracker/seed"
SEED_RECIPE="$REPO_ROOT/templates/firecracker/recipes/seed.toml"
OUT_DIR="${SPACE_SEED_OUTPUT_DIR:-$HOME/.space-devbox/kind/seed/build}"
# The fixture stages a private pair beside its kubeconfig. The local bench
# continues to reuse its developer key across builds.
SSH_DIR="${SPACE_SANDBOX_SSH_DIR:-$HOME/.space-devbox/kind/ssh}"
RUST_BUILD_IMAGE="${SPACE_RUST_BUILD_IMAGE:-space-rust-build-kind:local}"
# Same defaults as templates/firecracker/seed/build.sh — the Firecracker
# version pinned by install-fc-vendor.sh and its snapshot state format.
SEED_RUNTIME_VERSION="${SPACE_SEED_RUNTIME_VERSION:-1.15.1}"
SEED_STATE_FORMAT_VERSION="${SPACE_SEED_STATE_FORMAT_VERSION:-9.0.0}"

log() { printf '[build-seed] %s\n' "$*"; }
die() { printf '[build-seed] ERROR: %s\n' "$*" >&2; exit 1; }

# Tilt runs the seed build from its seed-artifacts resource and from the
# seed-publish image build, which can overlap, and that image build then reads
# $OUT_DIR. Kind CI's shards also run --builder-only while the Rust producer
# builds, and an early seed build right after the Rust handoff, beside Tilt's
# two. A lock in $OUT_DIR keeps them apart. A build holds it exclusively
# from before it reads any input until its outputs and stamp are written, so a
# build that waited reads the inputs as they are once it runs, and a later
# caller finds the seed up to date instead of rebuilding it under the first.
# `--read-lock` holds it shared for the command it runs, so no build rewrites
# the directory while that command reads it. The lock goes on fd 7, which the
# command and every child inherit.
SEED_LOCK="$OUT_DIR/.build.lock"
seed_lock() { # -x | -s
  command -v flock >/dev/null 2>&1 \
    || die "flock (util-linux) is required: Tilt runs this from two resources, and Kind CI beside them"
  mkdir -p "$OUT_DIR"
  exec 7>>"$SEED_LOCK"
  if ! flock -n "$1" 7; then
    log "$SEED_LOCK is held (a seed build, or an image build reading the directory); waiting"
    flock "$1" 7
  fi
}

if [[ "${1:-}" == "--read-lock" ]]; then
  [[ "${2:-}" == "--" && $# -gt 2 ]] || die "usage: $0 --read-lock -- <command> [args...]"
  shift 2
  seed_lock -s
  exec "$@"
fi

if [[ -z "${SPACE_KIND_PREBUILT_SEED_ROOTFS:-}" ]]; then
  command -v docker >/dev/null 2>&1 || die "docker not on PATH"
fi
command -v python3 >/dev/null 2>&1 || die "python3 not on PATH (needed to author manifest.json)"

# shellcheck source=../lib/build-cache.sh
source "$REPO_ROOT/infra/space/kind/lib/build-cache.sh"
# shellcheck source=../lib/shared-build-inputs.sh
source "$REPO_ROOT/infra/space/kind/lib/shared-build-inputs.sh"
# shellcheck source=../../../../templates/firecracker/seed/rootfs-builder.sh
source "$SEED_DIR/rootfs-builder.sh"

# ── Seed source config, read from the seed recipe like build.sh does ─────────
seed_source_value() {
  awk -F' = ' -v key="$1" '
    /^\[source\]/ { in_source = 1; next }
    /^\[/ { in_source = 0 }
    in_source && $1 == key { gsub(/"/, "", $2); print $2; exit }
  ' "$SEED_RECIPE"
}
read_seed_source() {
  SEED_SOURCE_TYPE="$(seed_source_value type)"
  SEED_UBUNTU_RELEASE="$(seed_source_value release)"
  SEED_UBUNTU_VERSION="$(seed_source_value version)"
  SEED_UBUNTU_DATE="$(seed_source_value date)"
  local v
  for v in SEED_SOURCE_TYPE SEED_UBUNTU_RELEASE SEED_UBUNTU_VERSION SEED_UBUNTU_DATE; do
    [[ -n "${!v}" ]] || die "failed to read ${v#SEED_} from $SEED_RECIPE"
  done
}

# ── Seed builder builds (templates/firecracker/seed/Dockerfile) ──────────────
# In GitHub CI (SPACE_CI_IMAGE_MIRROR set) the builder's base comes from the
# repository's GHCR mirror (ci/mirrored-images.txt); elsewhere this adds nothing.
# The cache options import the builder's layers, and export them only when
# the caller enables writes; main takes its bases from the mirror the same
# way, so the layers' keys agree. A build that fails reading the cache or the
# mirrored base is built again without either; main's export keeps the
# mirrored base, so it never writes layers no reader would match.
seed_builder_build() {
  local -a mirror optional
  space_kind_mirror_contexts "$SEED_DIR/Dockerfile"
  mirror=("${MIRROR_FLAGS[@]}")
  space_kind_cache_flags "$(space_kind_layer_scope seed-builder)" "${SEED_CACHE_OPTION[@]}" \
    || die "invalid build cache configuration"
  if (( ${#CACHE_TO_FLAGS[@]} && MIRROR_MISSING )); then
    die "the mirrored seed builder base was unavailable; not exporting layers no mirrored build would match"
  fi
  optional=("${CACHE_FROM_FLAGS[@]}")
  if (( ${#CACHE_TO_FLAGS[@]} == 0 )); then
    optional+=("${mirror[@]}")
    mirror=()
  fi
  space_kind_build_reading_cache "${#optional[@]}" "${optional[@]}" \
    "${mirror[@]}" "${CACHE_TO_FLAGS[@]}" \
    --build-arg "SPACE_SEED_UBUNTU_RELEASE=$SEED_UBUNTU_RELEASE" \
    --build-arg "SPACE_SEED_UBUNTU_VERSION=$SEED_UBUNTU_VERSION" \
    --build-arg "SPACE_SEED_UBUNTU_DATE=$SEED_UBUNTU_DATE" \
    "$@" "$SEED_DIR"
}
SEED_CACHE_OPTION=()

# The cache-only build writes nothing to $OUT_DIR, so it takes no lock.
if [[ "${1:-}" == "--cache-only" ]]; then
  read_seed_source
  log "building the seed builder's cached stages (the builder and the recipe's cloud image)"
  # The export is this mode's only purpose, so its failure is not ignored.
  SEED_CACHE_OPTION=(--fail-on-export-error)
  seed_builder_build --target cloud-image --output type=cacheonly
  exit 0
fi
builder_only=0
if [[ "${1:-}" == "--builder-only" ]]; then
  builder_only=1
  shift
fi
(( $# == 0 )) || die "usage: $0 [--cache-only | --builder-only | --read-lock -- <command>]"

seed_lock -x
read_seed_source

# ── The seed builder image and the cloud image (no Rust needed) ──────────────
# The builder image, and the recipe's cloud image held in $OUT_DIR/.cache: the
# builder's /cache holds it under its name and the release's signed checksums
# under the release URL. When the cache lacks either, export the builder's
# cloud-image stage into it: from the build cache when that holds this release,
# otherwise downloaded and verified by the stage itself. With --builder-only
# done earlier, the builder build here finds every layer in the local cache
# and the cloud image is already held, which took 15-17 s of a CI shard's
# bring-up.
prepare_builder() {
  log "building seed builder image (templates/firecracker/seed/Dockerfile)"
  SPACE_KIND_BUILD_CACHE_WRITE=0 seed_builder_build -t space-seed-builder:local

  mkdir -p "$OUT_DIR" "$OUT_DIR/.cache"
  seed_image_source "$SEED_UBUNTU_RELEASE" "$SEED_UBUNTU_VERSION" "$SEED_UBUNTU_DATE" "$(uname -m)"
  local sums_cache="$OUT_DIR/.cache/sums/${SEED_IMAGE_BASE_URL#*://}" held
  if [[ -f "$OUT_DIR/.cache/$SEED_IMAGE_NAME" && -f "$sums_cache/SHA256SUMS" && -f "$sums_cache/SHA256SUMS.gpg" ]]; then
    log "cloud image already held in $OUT_DIR/.cache"
  else
    held="$(mktemp -d "$OUT_DIR/.cloud-image.XXXXXX")"
    if SPACE_KIND_BUILD_CACHE_WRITE=0 seed_builder_build --target cloud-image --output "type=local,dest=$held" \
        && cp -R --remove-destination "$held/." "$OUT_DIR/.cache/"; then
      log "cloud image held in $OUT_DIR/.cache"
    else
      log "WARNING: could not prepare a copy of the cloud image; rootfs-builder.sh downloads it"
    fi
    rm -rf "$held"
  fi
}

# ── Sandbox SSH keypair (Packer-parity, generated once per devbox) ───────────
# Tilt's sandbox-ssh-secret resource also creates it when absent, with no lock;
# Tilt orders it before its own seed builds, and CI's --builder-only creates it
# before Tilt starts.
ensure_ssh_keypair() {
  if [[ ! -f "$SSH_DIR/sandbox_ed25519" ]]; then
    log "generating sandbox SSH keypair → $SSH_DIR/sandbox_ed25519"
    install -d -m 0755 "$SSH_DIR"
    ssh-keygen -q -t ed25519 -N '' -C 'space-sandbox-local' -f "$SSH_DIR/sandbox_ed25519"
  fi
  [[ -r "$SSH_DIR/sandbox_ed25519.pub" && -s "$SSH_DIR/sandbox_ed25519.pub" ]] \
    || die "sandbox SSH public key is missing, unreadable, or empty: $SSH_DIR/sandbox_ed25519.pub"
}

if (( builder_only )); then
  ensure_ssh_keypair
  if [[ -n "${SPACE_KIND_PREBUILT_SEED_ROOTFS:-}" ]]; then
    log "SPACE_KIND_PREBUILT_SEED_ROOTFS set; skipping Docker seed builder warmup"
    exit 0
  fi
  prepare_builder
  exit 0
fi

# $OUT_DIR is shared by every checkout on the host; see the library for who
# reads this mark.
space_kind_mark_shared_input_writer "$REPO_ROOT"

# Record the bytes staged for the Kind workers, not a guessed kernel release.
# shellcheck source=lib/kind-host-paths.sh
source "$REPO_ROOT/infra/space/kind/scripts/lib/kind-host-paths.sh"
kind_host_paths__require SPACE_VENDOR_ROOT
kernel_path="$SPACE_VENDOR_ROOT/firecracker/default/kernel/vmlinux.bin"
if [[ ! -f "$kernel_path" ]]; then
  SPACE_VENDOR_ROOT="$SPACE_VENDOR_ROOT" bash "$REPO_ROOT/infra/space/kind/scripts/install-fc-vendor.sh"
fi
[[ -f "$kernel_path" ]] || die "staged guest kernel missing: $kernel_path"
SEED_KERNEL_SHA256="$(sha256sum "$kernel_path" | awk '{print $1}')"
SEED_KERNEL_VERSION="legacy-${SEED_KERNEL_SHA256:0:12}"
SEED_KERNEL_DIGEST="sha256:$SEED_KERNEL_SHA256"

ensure_ssh_keypair

# ── Fast hermetic path: Bazel-built seed rootfs (no Docker, no live apt-get) ─
if [[ -n "${SPACE_KIND_PREBUILT_SEED_ROOTFS:-}" ]]; then
  PREBUILT_ROOTFS="$SPACE_KIND_PREBUILT_SEED_ROOTFS"
  [[ -f "$PREBUILT_ROOTFS" ]] || die "SPACE_KIND_PREBUILT_SEED_ROOTFS not found: $PREBUILT_ROOTFS"

  DEBUGFS_BIN="${SPACE_KIND_PREBUILT_SEED_DEBUGFS:-$(command -v debugfs || true)}"
  E2FSCK_BIN="${SPACE_KIND_PREBUILT_SEED_E2FSCK:-$(command -v e2fsck || true)}"
  [[ -n "$DEBUGFS_BIN" && -x "$DEBUGFS_BIN" ]] \
    || die "debugfs is required for SPACE_KIND_PREBUILT_SEED_ROOTFS (set SPACE_KIND_PREBUILT_SEED_DEBUGFS or install e2fsprogs)"
  [[ -n "$E2FSCK_BIN" && -x "$E2FSCK_BIN" ]] \
    || die "e2fsck is required for SPACE_KIND_PREBUILT_SEED_ROOTFS (set SPACE_KIND_PREBUILT_SEED_E2FSCK or install e2fsprogs)"

  [[ -r "$SSH_DIR/sandbox_ed25519.pub" && -s "$SSH_DIR/sandbox_ed25519.pub" ]] \
    || die "sandbox SSH public key is missing, unreadable, or empty: $SSH_DIR/sandbox_ed25519.pub"
  expected_pubkey="$(<"$SSH_DIR/sandbox_ed25519.pub")"
  [[ -n "${expected_pubkey//[[:space:]]/}" ]] \
    || die "sandbox SSH public key is blank: $SSH_DIR/sandbox_ed25519.pub"

  prebuilt_sha="$(sha256sum "$PREBUILT_ROOTFS" | awk '{print $1}')"
  if [[ -n "${SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256:-}" ]]; then
    expected_sha="${SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256,,}"
    [[ "${prebuilt_sha,,}" == "$expected_sha" ]] \
      || die "SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256 mismatch for $PREBUILT_ROOTFS: got $prebuilt_sha, want $SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256"
  fi

  inputs_hash=$( (
    printf '%s\n' "$prebuilt_sha"
    cat "$SSH_DIR/sandbox_ed25519.pub" "$REPO_ROOT/Cargo.toml"
    echo "$SEED_RUNTIME_VERSION $SEED_STATE_FORMAT_VERSION $SEED_KERNEL_VERSION $SEED_KERNEL_DIGEST"
  ) | sha256sum | awk '{print $1}')
  stamp="$OUT_DIR/.inputs-sha256"
  if [[ "${SPACE_SEED_REBUILD:-0}" != "1" \
        && -f "$OUT_DIR/rootfs.ext4" && -f "$OUT_DIR/metadata.json" && -f "$OUT_DIR/manifest.json" \
        && -f "$stamp" && "$(cat "$stamp")" == "$inputs_hash" ]]; then
    log "seed artifacts up to date in $OUT_DIR (prebuilt rootfs inputs unchanged); skipping"
    exit 0
  fi

  log "using prebuilt hermetic seed rootfs: $PREBUILT_ROOTFS"
  rm -f "$stamp" "$OUT_DIR/rootfs.ext4" "$OUT_DIR/metadata.json" "$OUT_DIR/manifest.json"
  tmp_rootfs="$(mktemp "$OUT_DIR/.rootfs.ext4.XXXXXX")"
  tmp_cmds="$(mktemp "$OUT_DIR/.debugfs.XXXXXX")"
  trap 'rm -f "$tmp_rootfs" "$tmp_cmds"' EXIT
  cp "$PREBUILT_ROOTFS" "$tmp_rootfs"
  chmod 0644 "$tmp_rootfs"

  if [[ -n "${SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256:-}" ]]; then
    copied_sha="$(sha256sum "$tmp_rootfs" | awk '{print $1}')"
    [[ "${copied_sha,,}" == "${SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256,,}" ]] \
      || die "SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256 mismatch after copy to $tmp_rootfs: got $copied_sha, want $SPACE_KIND_PREBUILT_SEED_ROOTFS_SHA256"
  fi

  cat > "$tmp_cmds" <<EOF
rm /home/user/.ssh/authorized_keys
write "$SSH_DIR/sandbox_ed25519.pub" /home/user/.ssh/authorized_keys
sif /home/user/.ssh/authorized_keys uid 2000
sif /home/user/.ssh/authorized_keys gid 2000
sif /home/user/.ssh/authorized_keys mode 0100600
rm /root/.ssh/authorized_keys
write "$SSH_DIR/sandbox_ed25519.pub" /root/.ssh/authorized_keys
sif /root/.ssh/authorized_keys uid 0
sif /root/.ssh/authorized_keys gid 0
sif /root/.ssh/authorized_keys mode 0100600
EOF
  "$DEBUGFS_BIN" -w -f "$tmp_cmds" "$tmp_rootfs" >/dev/null
  for auth_path in /root/.ssh/authorized_keys /home/user/.ssh/authorized_keys; do
    injected_pubkey="$("$DEBUGFS_BIN" -R "cat $auth_path" "$tmp_rootfs" 2>/dev/null)" \
      || die "failed to read back $auth_path from $tmp_rootfs via debugfs"
    [[ "$injected_pubkey" == "$expected_pubkey" ]] \
      || die "SSH public key verification failed for $auth_path in $tmp_rootfs"
  done
  "$E2FSCK_BIN" -fn "$tmp_rootfs" >/dev/null
  mv -f "$tmp_rootfs" "$OUT_DIR/rootfs.ext4"
  rm -f "$tmp_cmds"
  trap - EXIT

  python3 - "$REPO_ROOT/Cargo.toml" "$OUT_DIR/metadata.json" "$(uname -m)" \
    "$SEED_RUNTIME_VERSION" "$SEED_STATE_FORMAT_VERSION" \
    "$SEED_KERNEL_VERSION" "$SEED_KERNEL_DIGEST" <<'PY'
import datetime, json, re, sys

cargo_toml, out_path, arch, runtime_ver, state_fmt_ver, kernel_ver, kernel_digest = sys.argv[1:8]
text = open(cargo_toml, encoding="utf-8").read()
in_pkg = False
spaced_version = None
for line in text.splitlines():
    s = line.strip()
    if s == "[workspace.package]":
        in_pkg = True
        continue
    if s.startswith("["):
        in_pkg = False
        continue
    if in_pkg:
        m = re.match(r'^version\s*=\s*"([^"]+)"', s)
        if m:
            spaced_version = m.group(1)
            break
if not spaced_version:
    sys.exit("ERROR: could not determine workspace version from Cargo.toml")

core = spaced_version.split("+", 1)[0].split("-", 1)[0]
major, minor, patch = core.split(".")
if major == "0":
    compat = f"0.0.{patch}" if minor == "0" else f"0.{minor}"
else:
    compat = major

metadata = {
    "schema_version": 2,
    "execution": {
        "runtime": {"kind": "firecracker", "version": runtime_ver},
        "guest": {"os": "linux", "architecture": arch},
        "state_format": {"format": "firecracker-snapshot", "version": state_fmt_ver},
        "components": [
            {
                "kind": "kernel",
                "role": "boot",
                "version": kernel_ver,
                "digest": kernel_digest,
                "format": "vmlinux",
            }
        ],
    },
    "id": "seed",
    "name": "seed",
    "description": "Minimal bootable Ubuntu with SSH and networking",
    "base": "",
    "built_at": datetime.datetime.now(datetime.timezone.utc).astimezone().isoformat(timespec="seconds"),
    "base_image": "bazel://bazel/seed:rootfs",
    "arch": arch,
    "spaced_version": spaced_version,
    "spaced_compatibility_family": compat,
    "recipe": "",
    "steps_count": 0,
    "vcpu": 0,
    "memory_mib": 0,
}
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(metadata, f, indent=2)
    f.write("\n")
PY
else
# ── Guest binaries (from the worker Rust build image, or a local dir) ────────
if [[ -n "${SPACE_SEED_GUEST_BIN_DIR:-}" ]]; then
  GUEST_BIN_DIR="$SPACE_SEED_GUEST_BIN_DIR"
  for bin in spaced spaced-svc; do
    [[ -f "$GUEST_BIN_DIR/$bin" ]] || die "SPACE_SEED_GUEST_BIN_DIR is missing $bin"
  done
  log "using prebuilt guest binaries from $GUEST_BIN_DIR"
else
  if ! docker image inspect "$RUST_BUILD_IMAGE" >/dev/null 2>&1; then
    log "building $RUST_BUILD_IMAGE (the kind stack's shared artifact image; long on a cold cache)"
    bash "$REPO_ROOT/infra/space/kind/scripts/build-rust-artifacts.sh"
  fi

  GUEST_BIN_DIR="$OUT_DIR/.guest-bin"
  mkdir -p "$GUEST_BIN_DIR"
  extract_container="space-seed-guest-bin-$$"
  docker create --name "$extract_container" "$RUST_BUILD_IMAGE" /dev/null >/dev/null
  trap 'docker rm -f "$extract_container" >/dev/null 2>&1 || true' EXIT
  for bin in spaced spaced-svc; do
    docker cp "$extract_container:/artifacts/bin/$bin" "$GUEST_BIN_DIR/$bin"
  done
  docker rm -f "$extract_container" >/dev/null
  trap - EXIT
fi

# ── Skip the rootfs build when nothing that feeds it changed ─────────────────
inputs_hash=$( (
  cat "$GUEST_BIN_DIR/spaced" "$GUEST_BIN_DIR/spaced-svc" \
      "$SEED_DIR/rootfs-builder.sh" "$SEED_DIR/Dockerfile" \
      "$SEED_RECIPE" "$SSH_DIR/sandbox_ed25519.pub"
  echo "$SEED_RUNTIME_VERSION $SEED_STATE_FORMAT_VERSION $SEED_KERNEL_VERSION $SEED_KERNEL_DIGEST"
) | sha256sum | awk '{print $1}')
stamp="$OUT_DIR/.inputs-sha256"
if [[ "${SPACE_SEED_REBUILD:-0}" != "1" \
      && -f "$OUT_DIR/rootfs.ext4" && -f "$OUT_DIR/metadata.json" && -f "$OUT_DIR/manifest.json" \
      && -f "$stamp" && "$(cat "$stamp")" == "$inputs_hash" ]]; then
  log "seed artifacts up to date in $OUT_DIR (inputs unchanged); skipping build"
  exit 0
fi

# ── Build the seed with the production seed builder ──────────────────────────
prepare_builder
rm -f "$OUT_DIR/rootfs.ext4" "$OUT_DIR/metadata.json" "$OUT_DIR/manifest.json"

log "running rootfs-builder.sh (privileged; downloads the Ubuntu minimal squashfs on first run)"
docker run --rm --privileged \
  -v "$OUT_DIR:/output" \
  -v "$OUT_DIR/.cache:/cache" \
  -v "$REPO_ROOT/Cargo.toml:/space/Cargo.toml:ro" \
  -v "$SSH_DIR/sandbox_ed25519.pub:/space/etc/ssh/sandbox_ed25519.pub:ro" \
  -v "$GUEST_BIN_DIR/spaced:/guest-bin/spaced:ro" \
  -v "$GUEST_BIN_DIR/spaced-svc:/guest-bin/spaced-svc:ro" \
  -e "SPACE_SEED_SOURCE_TYPE=$SEED_SOURCE_TYPE" \
  -e "SPACE_SEED_UBUNTU_RELEASE=$SEED_UBUNTU_RELEASE" \
  -e "SPACE_SEED_UBUNTU_VERSION=$SEED_UBUNTU_VERSION" \
  -e "SPACE_SEED_UBUNTU_DATE=$SEED_UBUNTU_DATE" \
  -e "SPACE_SEED_RUNTIME_VERSION=$SEED_RUNTIME_VERSION" \
  -e "SPACE_SEED_STATE_FORMAT_VERSION=$SEED_STATE_FORMAT_VERSION" \
  -e "SPACE_SEED_KERNEL_VERSION=$SEED_KERNEL_VERSION" \
  -e "SPACE_SEED_KERNEL_DIGEST=$SEED_KERNEL_DIGEST" \
  -e SPACE_SEED_REUSE_SIGNED_CHECKSUMS=1 \
  space-seed-builder:local --id seed --force

[[ -f "$OUT_DIR/rootfs.ext4" && -f "$OUT_DIR/metadata.json" ]] \
  || die "seed builder did not produce rootfs.ext4 + metadata.json in $OUT_DIR"
fi

# ── Author manifest.json (the builder-side artifact table of contents) ───────
# Mirrors what the production build-manager publishes next to its S3 artifacts:
# content_hash is the sha256 of the bootable rootfs (the digest the worker's
# template-manager computes on register and the pull path verifies), and the
# files map lists the artifacts that travel with the build. The manifest
# carries the same schema v2 execution block as metadata.json so
# template-manager's normalize step accepts it without patching.
log "authoring manifest.json (content_hash = sha256(rootfs.ext4))"
python3 - "$OUT_DIR" <<'PY'
import hashlib, json, os, sys

out_dir = sys.argv[1]
with open(os.path.join(out_dir, "metadata.json")) as f:
    metadata = json.load(f)

h = hashlib.sha256()
rootfs = os.path.join(out_dir, "rootfs.ext4")
with open(rootfs, "rb") as f:
    for chunk in iter(lambda: f.read(1 << 20), b""):
        h.update(chunk)
digest = f"sha256:{h.hexdigest()}"

manifest = {
    "schema_version": metadata["schema_version"],
    "execution": metadata["execution"],
    "name": metadata["name"],
    "content_hash": digest,
    "build_date": metadata.get("built_at", ""),
    "runtime": "fc",
    "arch": metadata.get("arch", ""),
    "config": {},
    "bootable_artifact": "rootfs.ext4",
    "files": {
        "rootfs.ext4": {"digest": digest, "size": os.path.getsize(rootfs)},
    },
}
with open(os.path.join(out_dir, "manifest.json"), "w") as f:
    json.dump(manifest, f, indent=2, sort_keys=False)
    f.write("\n")
print(f"[build-seed] manifest.json written (content_hash={digest})")
PY

printf '%s\n' "$inputs_hash" >"$stamp"
log "seed artifacts ready:"
ls -lh "$OUT_DIR"/rootfs.ext4 "$OUT_DIR"/metadata.json "$OUT_DIR"/manifest.json
