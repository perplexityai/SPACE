#!/usr/bin/env bash
# install-prereqs.sh — install the host-side tools the kind bootstrap needs.
#
# Idempotent: skips a tool that's already on PATH at the pinned version (or
# better). Downloads pinned-version static binaries from upstream releases and
# drops them under $INSTALL_DIR (default: /usr/local/bin; falls back to
# $HOME/.local/bin if /usr/local/bin isn't writable).
#
# Usage:
#   sudo bash infra/space/kind/scripts/install-prereqs.sh     # system-wide
#   bash infra/space/kind/scripts/install-prereqs.sh          # ~/.local/bin
#   INSTALL_DIR=/opt/bin bash ...                             # explicit dir
#
# Pinned versions are picked to match upstream stable as of the last update of
# this script. Bump them in a single PR (so kind/kubectl/helm stay roughly in
# sync) when you want to upgrade.
#
# Every download is checked against the sha256 pinned below for its version and
# platform before it is installed. To install another version, set its
# <TOOL>_SHA256 with <TOOL>_VERSION, the sha256 of that version's download for
# this platform; a version without its checksum is refused, as
# install-fc-vendor.sh does for the guest kernel.
set -euo pipefail

KIND_DEFAULT_VERSION=v0.30.0
KUBECTL_DEFAULT_VERSION=v1.32.0
HELM_DEFAULT_VERSION=v3.16.4
GRPCURL_DEFAULT_VERSION=v1.9.3
TILT_DEFAULT_VERSION=0.37.5
GO_DEFAULT_VERSION=1.25.3
KIND_VERSION="${KIND_VERSION:-$KIND_DEFAULT_VERSION}"
KUBECTL_VERSION="${KUBECTL_VERSION:-$KUBECTL_DEFAULT_VERSION}"
HELM_VERSION="${HELM_VERSION:-$HELM_DEFAULT_VERSION}"
GRPCURL_VERSION="${GRPCURL_VERSION:-$GRPCURL_DEFAULT_VERSION}"
TILT_VERSION="${TILT_VERSION:-$TILT_DEFAULT_VERSION}"
GO_VERSION="${GO_VERSION:-$GO_DEFAULT_VERSION}"

# The tools whose version differs from its default.
overridden=" "
for tool in KIND KUBECTL HELM GRPCURL TILT GO; do
  version_var="${tool}_VERSION" default_var="${tool}_DEFAULT_VERSION"
  [[ "${!version_var}" == "${!default_var}" ]] || overridden+="$tool "
done

# Choose install dir: prefer /usr/local/bin (system-wide) if writable, else
# fall back to ~/.local/bin (caller doesn't need root).
INSTALL_DIR="${INSTALL_DIR:-}"
if [[ -z "$INSTALL_DIR" ]]; then
  if [[ -w /usr/local/bin ]]; then
    INSTALL_DIR=/usr/local/bin
  else
    INSTALL_DIR="$HOME/.local/bin"
    mkdir -p "$INSTALL_DIR"
  fi
fi

case "$(uname -s)" in
  Linux)  OS=linux ;;
  Darwin) OS=darwin ;;
  *) echo "unsupported OS: $(uname -s)" >&2; exit 1 ;;
esac
case "$(uname -m)" in
  x86_64|amd64)  ARCH=amd64 ;;
  aarch64|arm64) ARCH=arm64 ;;
  *) echo "unsupported arch: $(uname -m)" >&2; exit 1 ;;
esac

log() { printf '[install-prereqs] %s\n' "$*"; }

# pin <TOOL> <sha256 of the default version's download for this platform>
# sets <TOOL>_SHA256, from the caller only when <TOOL>_VERSION was overridden,
# and refuses one that is not a sha256 before anything is downloaded.
pin() {
  local version_var="$1_VERSION" sha_var="$1_SHA256"
  if [[ "$overridden" == *" $1 "* ]]; then
    if ! [[ "${!sha_var:-}" =~ ^[0-9a-f]{64}$ ]]; then
      log "ERROR: $version_var=${!version_var} needs $sha_var, the sha256 of its $OS/$ARCH download" >&2
      exit 1
    fi
  else
    printf -v "$sha_var" '%s' "${!sha_var:-$2}"
    if ! [[ "${!sha_var}" =~ ^[0-9a-f]{64}$ ]]; then
      log "ERROR: $sha_var=${!sha_var} is not a sha256" >&2
      exit 1
    fi
  fi
}
# Each value is the sha256 the upstream project publishes for the download:
# kind's and helm's .sha256sum, kubectl's .sha256, the grpcurl and tilt
# release checksums files, and go.dev/dl/?mode=json for go (Linux only).
case "$OS-$ARCH" in
  linux-amd64)
    pin KIND 517ab7fc89ddeed5fa65abf71530d90648d9638ef0c4cde22c2c11f8097b8889
    pin KUBECTL 646d58f6d98ee670a71d9cdffbf6625aeea2849d567f214bc43a35f8ccb7bf70
    pin HELM fc307327959aa38ed8f9f7e66d45492bb022a66c3e5da6063958254b9767d179
    pin GRPCURL a926b62a85787ccf73ef8736b3ae554f1242e39d92bb8767a79d6dd23b11d1d5
    pin TILT 9efb56969c48ddea4adfb56a604b9ca5ed254924ddf140fc3e068a305cacf558
    pin GO 0335f314b6e7bfe08c3d0cfaa7c19db961b7b99fb20be62b0a826c992ad14e0f
    ;;
  linux-arm64)
    pin KIND 7ea2de9d2d190022ed4a8a4e3ac0636c8a455e460b9a13ccf19f15d07f4f00eb
    pin KUBECTL ba4004f98f3d3a7b7d2954ff0a424caa2c2b06b78c17b1dccf2acc76a311a896
    pin HELM d3f8f15b3d9ec8c8678fbf3280c3e5902efabe5912e2f9fcf29107efbc8ead69
    pin GRPCURL b20a00c1cb82ab81ec32696766d4076e99b4cb5ca0823a71767ba64dbea0f263
    pin TILT 1f9c62dcce0608aeb0c63533b14e260fc2e8c5797f81589b0914c398ba53d5b0
    pin GO 1d42ebc84999b5e2069f5e31b67d6fc5d67308adad3e178d5a2ee2c9ff2001f5
    ;;
  darwin-amd64)
    pin KIND 4f0b6e3b88bdc66d922c08469f05ef507d4903dd236e6319199bb9c868eed274
    pin KUBECTL 516585916f499077fac8c2fdd2a382818683f831020277472e6bcf8d1a6f9be4
    pin HELM 8dc25671120a4af197afe7ad9041fb8e1dd71bc01e5ef73dba1139cbc9e9f44b
    pin GRPCURL 246a6669e58c282dcaf0e9dcb06dd1c8681833d59df24eb83d3123ec64c2d2e5
    pin TILT 5db0bd3a690db4d12ddf22afbe14df5a56f0d6351731694c2e1e59158b3eb00c
    ;;
  darwin-arm64)
    pin KIND ceaf40df1d1551c481fb50e3deb5c3deecad5fd599df5469626b70ddf52a1518
    pin KUBECTL 5bfd5de53a054b4ef614c60748e28bf47441c7ed4db47ec3c19a3e2fa0eb5555
    pin HELM e2442d8f05d53d84c39b869bc5fe5affad247ee2f4c706a040919c146edb1f94
    pin GRPCURL d8391485e99a728a3a4e82af3fd621f9fdea0c417a74e5122803ad20b207b623
    pin TILT d8c701ada9d3ee29c983651a8f344d8a4c13363e6c25a843b478aa4444ee6f30
    ;;
esac

# Prefix for commands that need root. Empty when already root, `sudo -n` when
# that works, and empty again when neither — each caller decides what to do with
# "no privilege available" rather than this probe deciding for them.
sudo_prefix() {
  [[ $EUID -eq 0 ]] && return 0
  if command -v sudo >/dev/null 2>&1 && sudo -n true 2>/dev/null; then
    printf 'sudo -n\n'
  fi
}

# Run a command with whatever privilege is available, or fail if it needs more
# than this run has.
sudo_prefix_run() {
  # shellcheck disable=SC2207
  local prefix=($(sudo_prefix))
  if [[ ${#prefix[@]} -eq 0 && $EUID -ne 0 ]]; then
    return 1
  fi
  "${prefix[@]}" "$@"
}

# Use the same prerequisite list that the smoke-suite bootstrap verifies.
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
# shellcheck source=../../../../scripts/lib/space-smoke-prereqs.sh
source "$REPO_ROOT/scripts/lib/space-smoke-prereqs.sh"

want_version() {
  # want_version <bin> <expected version substring>
  command -v "$1" >/dev/null 2>&1 || return 1
  "$1" version --short 2>/dev/null | grep -q "$2" && return 0
  "$1" --version 2>/dev/null     | grep -q "$2" && return 0
  return 1
}

file_sha256() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

download() {
  # download <url> <dest> <sha256>
  # <dest> is kept only when it has <sha256>. HTTPS only, redirects included.
  # GitHub release downloads (grpcurl, tilt) can answer 500 for longer than
  # fixed 2 s retries last: four attempts over ~6 s have all failed. Match
  # install-fc-vendor.sh: curl's doubling backoff spreads seven attempts over
  # about a minute, and --retry-all-errors also retries a reset connection.
  # A transfer that stalls is an error too: one attempt that averaged under
  # 10 KB/s for 30 s is dropped and retried, where a hung HTTP/2 stream once
  # held a CI shard for 39 minutes.
  curl --proto '=https' --proto-redir '=https' -fsSL --retry 6 --retry-all-errors \
    --connect-timeout 20 --speed-limit 10240 --speed-time 30 "$1" -o "$2"
  local got
  got="$(file_sha256 "$2")"
  if [[ "$got" != "$3" ]]; then
    rm -f "$2"
    log "ERROR: $1 has sha256 $got, not the pinned $3" >&2
    return 1
  fi
}

install_kind() {
  if want_version kind "$KIND_VERSION"; then
    log "kind $KIND_VERSION already installed ($(command -v kind))"
    return
  fi
  log "downloading kind $KIND_VERSION → $INSTALL_DIR/kind"
  local tmp
  tmp=$(mktemp -d)
  # shellcheck disable=SC2064 # capture this function-local path now
  trap "rm -rf $tmp" RETURN
  download "https://kind.sigs.k8s.io/dl/${KIND_VERSION}/kind-${OS}-${ARCH}" \
    "$tmp/kind" "$KIND_SHA256"
  install -m 0755 "$tmp/kind" "$INSTALL_DIR/kind"
}

install_kubectl() {
  if want_version kubectl "$KUBECTL_VERSION"; then
    log "kubectl $KUBECTL_VERSION already installed ($(command -v kubectl))"
    return
  fi
  log "downloading kubectl $KUBECTL_VERSION → $INSTALL_DIR/kubectl"
  local tmp
  tmp=$(mktemp -d)
  # shellcheck disable=SC2064 # capture this function-local path now
  trap "rm -rf $tmp" RETURN
  download "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/${OS}/${ARCH}/kubectl" \
    "$tmp/kubectl" "$KUBECTL_SHA256"
  install -m 0755 "$tmp/kubectl" "$INSTALL_DIR/kubectl"
}

install_helm() {
  if want_version helm "$HELM_VERSION"; then
    log "helm $HELM_VERSION already installed ($(command -v helm))"
    return
  fi
  log "downloading helm $HELM_VERSION → $INSTALL_DIR/helm"
  local tmp
  tmp=$(mktemp -d)
  trap "rm -rf $tmp" RETURN
  download "https://get.helm.sh/helm-${HELM_VERSION}-${OS}-${ARCH}.tar.gz" \
    "$tmp/helm.tar.gz" "$HELM_SHA256"
  tar -xzf "$tmp/helm.tar.gz" -C "$tmp"
  install -m 0755 "$tmp/${OS}-${ARCH}/helm" "$INSTALL_DIR/helm"
}

install_grpcurl() {
  if want_version grpcurl "${GRPCURL_VERSION#v}"; then
    log "grpcurl $GRPCURL_VERSION already installed ($(command -v grpcurl))"
    return
  fi
  log "downloading grpcurl $GRPCURL_VERSION → $INSTALL_DIR/grpcurl"
  local tmp grpc_arch
  tmp=$(mktemp -d)
  trap "rm -rf $tmp" RETURN
  # grpcurl release tarballs use x86_64/arm64 (not amd64/arm64).
  case "$ARCH" in
    amd64) grpc_arch=x86_64 ;;
    arm64) grpc_arch=arm64 ;;
  esac
  local capitalized_os
  case "$OS" in
    linux)  capitalized_os=linux ;;
    darwin) capitalized_os=osx ;;
  esac
  download "https://github.com/fullstorydev/grpcurl/releases/download/${GRPCURL_VERSION}/grpcurl_${GRPCURL_VERSION#v}_${capitalized_os}_${grpc_arch}.tar.gz" \
    "$tmp/grpcurl.tar.gz" "$GRPCURL_SHA256"
  tar -xzf "$tmp/grpcurl.tar.gz" -C "$tmp"
  install -m 0755 "$tmp/grpcurl" "$INSTALL_DIR/grpcurl"
}

install_tilt() {
  if want_version tilt "$TILT_VERSION"; then
    log "tilt $TILT_VERSION already installed ($(command -v tilt))"
    return
  fi
  log "downloading tilt $TILT_VERSION → $INSTALL_DIR/tilt"
  local tmp tilt_os tilt_arch
  tmp=$(mktemp -d)
  # shellcheck disable=SC2064 # capture this function-local path now
  trap "rm -rf $tmp" RETURN
  case "$OS" in
    linux)  tilt_os=linux ;;
    darwin) tilt_os=mac ;;
  esac
  case "$ARCH" in
    amd64) tilt_arch=x86_64 ;;
    arm64) tilt_arch=arm64 ;;
  esac
  download "https://github.com/tilt-dev/tilt/releases/download/v${TILT_VERSION}/tilt.${TILT_VERSION}.${tilt_os}.${tilt_arch}.tar.gz" \
    "$tmp/tilt.tar.gz" "$TILT_SHA256"
  tar -xzf "$tmp/tilt.tar.gz" -C "$tmp" tilt
  install -m 0755 "$tmp/tilt" "$INSTALL_DIR/tilt"
}

ensure_path() {
  case ":$PATH:" in
    *":$INSTALL_DIR:"*) ;;
    *)
      log "note: $INSTALL_DIR is not on \$PATH — add 'export PATH=\"$INSTALL_DIR:\$PATH\"' to your shell rc"
      ;;
  esac
}

install_go() {
  # Go 1.25+ is required to build the SPACE containerd shim (shim/go.mod says
  # `go 1.25.0`). Debian trixie's `golang-go` apt package is 1.24 at the time
  # of writing, so we fetch the official tarball.
  #
  # As root we install to the system-wide /usr/local/go so multiple users see
  # the same go. Without root we drop it under $HOME/.local/go and symlink the
  # binary into $INSTALL_DIR/go (which is on PATH); functionally equivalent
  # for a single dev, and the only option on sudo-less devboxes like the
  # devbox platform's default user.
  local go_prefix
  if [[ $EUID -eq 0 ]]; then
    go_prefix=/usr/local
  else
    go_prefix="$HOME/.local"
  fi

  if command -v "${go_prefix}/go/bin/go" >/dev/null 2>&1; then
    local installed
    installed=$("${go_prefix}/go/bin/go" version 2>/dev/null | awk '{print $3}' | sed 's/^go//')
    if [[ "$installed" == "$GO_VERSION" ]]; then
      log "go $GO_VERSION already installed (${go_prefix}/go)"
      ln -sf "${go_prefix}/go/bin/go" "$INSTALL_DIR/go" 2>/dev/null || true
      return
    fi
  fi
  if [[ "$OS" != "linux" ]]; then
    log "go install skipped (not Linux); install go $GO_VERSION manually"
    return
  fi

  log "downloading go $GO_VERSION → ${go_prefix}/go"
  local tmp
  tmp=$(mktemp -d)
  trap "rm -rf $tmp" RETURN
  download "https://go.dev/dl/go${GO_VERSION}.${OS}-${ARCH}.tar.gz" \
    "$tmp/go.tar.gz" "$GO_SHA256"
  install -d -m 0755 "$go_prefix" 2>/dev/null || true
  rm -rf "${go_prefix}/go"
  tar -C "$go_prefix" -xzf "$tmp/go.tar.gz"
  # Symlink into the user-writable bin so PATH/INSTALL_DIR picks it up.
  ln -sf "${go_prefix}/go/bin/go" "$INSTALL_DIR/go"
}

install_apt_packages() {
  # Two package groups need apt: the smoke suites' apt-carried prerequisites,
  # read from the shared list used by the bootstrap gate, and docker.io
  # (only when start-dind.sh is also
  # needed — host docker on a constrained partition; not the common case). The
  # AWS CLI is installed separately, from Amazon's bundle; the shared list says
  # why apt cannot carry it on this image.
  local pkg
  if [[ "$OS" != "linux" ]] || ! command -v apt-get >/dev/null 2>&1; then
    log "apt-get not available; install the packages in"
    log "       scripts/lib/space-smoke-prereqs.sh (plus docker.io) manually"
    return
  fi

  # Build the missing-package list once, regardless of whether we're root. Asked
  # per package rather than from the missing-prerequisite set, because the
  # support packages (unzip) are not prerequisites and `aws` is not apt-carried.
  local pkgs=()
  while IFS= read -r pkg; do
    command -v "$pkg" >/dev/null 2>&1 || pkgs+=("$pkg")
  done < <(space_smoke_prereq_packages)
  # docker.io is only required when start-dind.sh is the chosen path; on the
  # default devbox shape there's already a host docker daemon at
  # tcp://localhost:2375, so don't drag in docker.io unless dockerd is
  # genuinely missing AND we have no working DOCKER_HOST.
  if [[ ! -x /usr/sbin/dockerd ]] && ! docker info >/dev/null 2>&1; then
    pkgs+=(docker.io)
  fi
  if (( ${#pkgs[@]} == 0 )); then
    log "the shared prerequisite packages are already present (plus docker.io if needed)"
    return
  fi

  # If we're not root but sudo is available, use it. Many devbox shapes
  # ship a passwordless sudo for the dev user.
  local apt_prefix=()
  if [[ $EUID -ne 0 ]]; then
    # shellcheck disable=SC2207
    apt_prefix=($(sudo_prefix))
    if (( ${#apt_prefix[@]} == 0 )); then
      # Fatal, not a warning: these are the suites' prerequisites (see the
      # shared list for what each one is load-bearing for), so a box that
      # continues from here looks provisioned and silently isn't.
      log "ERROR: apt packages missing (${pkgs[*]}) and this run cannot install them"
      log "       (not root, and no passwordless sudo). Rerun with sudo, or install"
      log "       them by hand: apt-get install ${pkgs[*]}"
      exit 1
    fi
  fi
  log "installing apt packages: ${pkgs[*]}"
  # Both apt calls are guarded, and the check below is the arbiter instead of
  # apt's exit code. On this image apt exits non-zero while configuring packages
  # this script never asked for — the `python3` chain the shared prerequisite
  # list describes — and under `set -e` that would abort the bring-up here,
  # before `install_aws_cli`, leaving absent the very prerequisite this script
  # exists to provide.
  #
  # force-confold: the system containerd may have a hand-modified
  # /etc/containerd/config.toml; preserve existing runtime plugin settings
  # during the package install.
  "${apt_prefix[@]}" env DEBIAN_FRONTEND=noninteractive apt-get update -qq \
    || log "WARNING: apt-get update exited non-zero; continuing to the install"
  "${apt_prefix[@]}" env DEBIAN_FRONTEND=noninteractive apt-get install -y \
    -o Dpkg::Options::="--force-confold" \
    "${pkgs[@]}" \
    || log "WARNING: apt-get install exited non-zero; verifying the requested commands"

  # A successful install is not the same as a usable command: a package that
  # puts nothing on PATH under the name we expect, or a command clobbered by the
  # install itself, would otherwise leave the caller believing the box is
  # provisioned. docker.io is out of scope here — its `docker` client
  # legitimately comes from elsewhere on the default devbox shape.
  local unusable=()
  while IFS= read -r pkg; do
    command -v "$pkg" >/dev/null 2>&1 || unusable+=("$pkg")
  done < <(space_smoke_prereq_packages)
  # docker.io too, when the fallback asked for it. Verified by its daemon and not
  # by the `docker` client, because the client legitimately comes from elsewhere
  # on the default devbox shape — that is exactly why its absence is not what we
  # asked apt to fix. Skipping this would let a tolerated apt failure report
  # success and leave start-dind.sh with no dockerd.
  local requested
  for requested in "${pkgs[@]}"; do
    [[ "$requested" == "docker.io" ]] || continue
    [[ -x /usr/sbin/dockerd ]] || command -v dockerd >/dev/null 2>&1 \
      || unusable+=("dockerd (from docker.io)")
  done
  if (( ${#unusable[@]} > 0 )); then
    log "ERROR: apt install reported success but these commands are still absent:"
    log "       ${unusable[*]}"
    exit 1
  fi
}

install_aws_cli() {
  # Every tool this script downloads lands in INSTALL_DIR, and the AWS CLI is no
  # exception: a caller that overrides it and later exposes only that directory
  # must find `aws` there. So the question is not "is a pinned aws on PATH
  # somewhere" but "is it in INSTALL_DIR" — the pinned check alone would return
  # early and leave that directory without one.
  SPACE_AWS_CLI_BIN_DIR="$INSTALL_DIR"
  if space_smoke_aws_cli_at_pin "$INSTALL_DIR/aws"; then
    log "aws $SPACE_AWS_CLI_VERSION already installed ($INSTALL_DIR/aws)"
    return 0
  fi
  if [[ "$OS" != "linux" ]]; then
    log "not linux; install the AWS CLI v2 manually if you need the node-drain smoke"
    return 0
  fi

  # A pinned CLI already installed elsewhere is linked rather than
  # downloaded again: same version, no
  # second ~70MB fetch, and INSTALL_DIR ends up with the executable either way.
  local resolved
  if resolved="$(command -v aws 2>/dev/null)" && space_smoke_aws_cli_at_pin "$resolved"; then
    log "linking the pinned aws from $resolved into $INSTALL_DIR"
    if ln -sf "$resolved" "$INSTALL_DIR/aws" 2>/dev/null \
      || sudo_prefix_run ln -sf "$resolved" "$INSTALL_DIR/aws"; then
      space_smoke_aws_cli_at_pin "$INSTALL_DIR/aws" && return 0
    fi
    log "could not link it; installing the bundle instead"
  fi
  # shellcheck disable=SC2207
  local privileged=($(sudo_prefix))
  if [[ ${#privileged[@]} -eq 0 && $EUID -ne 0 ]]; then
    # Same fallback as every downloaded tool above: install where this user can
    # write rather than refusing. The bundle takes any --bin-dir/--install-dir,
    # so a sudo-less host still ends up with a working aws.
    log "no root or passwordless sudo; installing the AWS CLI v2 under $INSTALL_DIR"
    SPACE_AWS_CLI_INSTALL_DIR="${HOME}/.local/aws-cli"
  fi
  space_smoke_install_aws_cli ${privileged[@]+"${privileged[@]}"} || {
    log "ERROR: AWS CLI v2 install failed"
    exit 1
  }
  # Reach it for the rest of this run; `ensure_path` handles future shells.
  case ":$PATH:" in
    *":$SPACE_AWS_CLI_BIN_DIR:"*) ;;
    *) PATH="$SPACE_AWS_CLI_BIN_DIR:$PATH" ;;
  esac
}

# These installers write distinct binaries and use their own extraction
# directories. Join every child before checking versions or starting apt/AWS,
# so a failed download cannot leave a successful-looking partial install.
install_parallel_tools() {
  local installers=(install_kind install_kubectl install_helm install_grpcurl install_tilt install_go)
  local pids=() index status=0
  for index in "${!installers[@]}"; do
    (
      started=$SECONDS
      "${installers[$index]}"
      log "${installers[$index]#install_} completed in $((SECONDS - started)) s"
    ) &
    pids+=("$!")
  done
  for index in "${!pids[@]}"; do
    if ! wait "${pids[$index]}"; then
      log "ERROR: ${installers[$index]#install_} installation failed"
      status=1
    fi
  done
  return "$status"
}

log "install dir: $INSTALL_DIR (override with INSTALL_DIR=…)"
log "platform: $OS/$ARCH"
install_parallel_tools
# AWS needs the unzip package supplied by apt. Keep these in the parent so
# the AWS installer's PATH update also reaches the final version report.
install_apt_packages
install_aws_cli
ensure_path
# Report what will actually be used, resolved through PATH rather than assumed to
# be under `$INSTALL_DIR`. `want_version` short-circuits when a tool is already
# installed *somewhere else* on PATH — which is the normal case on a provisioned
# devbox, where these live in /usr/local/bin while `INSTALL_DIR` has fallen back
# to ~/.local/bin because /usr/local/bin is not writable. Exec'ing
# "$INSTALL_DIR/<tool>" then fails with 127 for a tool that is present and
# correct, and takes the whole script's exit status with it.
log "done. Versions:"
report_version() {
  local tool="$1"
  shift
  local path
  if ! path="$(command -v "$tool" 2>/dev/null)"; then
    echo "  $tool: NOT FOUND on PATH" >&2
    return 1
  fi
  printf '  %s (%s): ' "$tool" "$path"
  "$path" "$@" 2>&1 | head -8 || true
}
report_version kind    version
report_version kubectl version --client --output=yaml
report_version helm    version --short
report_version grpcurl --version
report_version tilt    version
