#!/usr/bin/env bash
# Regression test for the kind bring-up's downloads: install-prereqs.sh,
# install-fc-vendor.sh and the AWS CLI installer in space-smoke-prereqs.sh
# install nothing from an artifact that fails its pinned sha256, follow no
# HTTPS-to-HTTP redirect, fetch no plain-HTTP URL, and refuse a version
# override that comes without its sha256.
#
# Each script runs with its real URLs and curl flags against a local server:
# a curl wrapper adds only --connect-to (every upstream host resolves to
# 127.0.0.1), --cacert for the server's certificate, and --retry 0 so that a
# refused transfer fails at once.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PREREQS="${REPO_ROOT}/infra/space/kind/scripts/install-prereqs.sh"
FC_VENDOR="${REPO_ROOT}/infra/space/kind/scripts/install-fc-vendor.sh"
SMOKE_PREREQS="${REPO_ROOT}/scripts/lib/space-smoke-prereqs.sh"

if [[ "$(uname -s)" != Linux ]]; then
  echo "SKIP: install-fc-vendor.sh and the AWS CLI bundle are Linux-only"
  exit 0
fi
for tool in curl openssl python3 tar; do
  command -v "$tool" >/dev/null 2>&1 || {
    echo "SKIP: $tool is not installed"
    exit 0
  }
done

WORK="$(mktemp -d)"
server_pid=""
trap '[[ -z "$server_pid" ]] || kill "$server_pid" 2>/dev/null; rm -rf "$WORK"' EXIT

HOSTS="kind.sigs.k8s.io dl.k8s.io get.helm.sh github.com go.dev awscli.amazonaws.com s3.amazonaws.com"
san=""
for host in $HOSTS; do san+="${san:+,}DNS:${host}"; done
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
  -addext "subjectAltName=${san}" \
  -keyout "$WORK/key.pem" -out "$WORK/cert.pem" >/dev/null 2>&1

# Bodies that a script would install if it did not check them: a tgz with the
# Firecracker release layout, a zip whose aws/install leaves a marker, and
# plain bytes for everything else.
mkdir -p "$WORK/fc/release-v1.15.1-x86_64"
for bin in firecracker jailer; do
  printf '#!/bin/sh\necho "Firecracker v1.15.1"\n' >"$WORK/fc/release-v1.15.1-x86_64/${bin}-v1.15.1-x86_64"
  chmod +x "$WORK/fc/release-v1.15.1-x86_64/${bin}-v1.15.1-x86_64"
done
mkdir -p "$WORK/body"
tar -czf "$WORK/body/body.tgz" -C "$WORK/fc" .
printf 'not the release\n' >"$WORK/body/body"
python3 - "$WORK/body/body.zip" "$WORK/installer-ran" <<'PY'
import sys, zipfile
info = zipfile.ZipInfo("aws/install")
info.external_attr = 0o755 << 16
with zipfile.ZipFile(sys.argv[1], "w") as z:
    z.writestr(info, f"#!/bin/sh\ntouch {sys.argv[2]}\n")
PY

# HTTPS on one port and HTTP on another. In redirect mode HTTPS answers 302 to
# the same URL over HTTP. Every request is logged per scheme.
python3 - "$WORK" <<'PY' &
import http.server, os, ssl, sys, threading
work = sys.argv[1]
class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args): pass
    def do_GET(self):
        with open(os.path.join(work, self.server.scheme + ".log"), "a") as log:
            log.write(self.headers["Host"] + self.path + "\n")
        mode = open(os.path.join(work, "mode")).read().strip()
        if self.server.scheme == "https" and mode == "redirect":
            self.send_response(302)
            self.send_header("Location", "http://" + self.headers["Host"] + self.path)
            self.end_headers()
            return
        name = "body.zip" if self.path.endswith(".zip") else "body.tgz" if self.path.endswith(".tgz") else "body"
        data = open(os.path.join(work, "body", name), "rb").read()
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
def serve(scheme):
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.scheme = scheme
    if scheme == "https":
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(os.path.join(work, "cert.pem"), os.path.join(work, "key.pem"))
        server.socket = context.wrap_socket(server.socket, server_side=True)
    with open(os.path.join(work, scheme + ".port"), "w") as f:
        f.write(str(server.server_address[1]))
    server.serve_forever()
threading.Thread(target=serve, args=("http",), daemon=True).start()
serve("https")
PY
server_pid=$!
for _ in $(seq 100); do
  [[ -s "$WORK/https.port" && -s "$WORK/http.port" ]] && break
  sleep 0.1
done
[[ -s "$WORK/https.port" && -s "$WORK/http.port" ]] || {
  echo "FAIL: the local server did not start" >&2
  exit 1
}

mkdir -p "$WORK/bin"
cat >"$WORK/bin/curl" <<SH
#!/usr/bin/env bash
args=()
for arg in "\$@"; do
  # FAKE_PLAIN_HTTP stands in for a download URL that is plain HTTP.
  if [[ -n "\${FAKE_PLAIN_HTTP:-}" && "\$arg" == https://* ]]; then arg="http://\${arg#https://}"; fi
  args+=("\$arg")
done
connect=()
for host in $HOSTS; do
  connect+=(--connect-to "\$host:443:127.0.0.1:$(cat "$WORK/https.port")" --connect-to "\$host:80:127.0.0.1:$(cat "$WORK/http.port")")
done
exec $(command -v curl) --cacert "$WORK/cert.pem" "\${connect[@]}" "\${args[@]}" --retry 0
SH
# No step under test may escalate.
printf '#!/bin/sh\nexit 1\n' >"$WORK/bin/sudo"
chmod +x "$WORK/bin/curl" "$WORK/bin/sudo"

FAILURES=0
fail() {
  echo "FAIL: $*" >&2
  FAILURES=$((FAILURES + 1))
}
empty() { [[ ! -e "$1" || -z "$(ls -A "$1")" ]]; }

# run <case> <mode> <command...>: runs a command with only the wrapper and the
# system tools on PATH, a HOME of its own, and fresh request logs.
run() {
  local case_dir="$WORK/$1" mode="$2"
  shift 2
  mkdir -p "$case_dir/home" "$case_dir/bin"
  printf '%s\n' "$mode" >"$WORK/mode"
  : >"$WORK/https.log"
  : >"$WORK/http.log"
  env -i HOME="$case_dir/home" PATH="$WORK/bin:/usr/bin:/bin" "$@" >"$case_dir/out" 2>&1
}

check_prereqs() { # check_prereqs <case> <what>
  local case_dir="$WORK/$1"
  empty "$case_dir/bin" || fail "$2: install-prereqs.sh installed $(ls -A "$case_dir/bin")"
  [[ ! -e "$case_dir/home/.local/go" ]] || fail "$2: install-prereqs.sh installed go"
}

# install-prereqs.sh. As root it would stage go under /usr/local, outside this
# test's directories.
if ((EUID == 0)); then
  echo "SKIP: the install-prereqs.sh cases do not run as root"
else
  if run prereqs-altered body INSTALL_DIR="$WORK/prereqs-altered/bin" bash "$PREREQS"; then
    fail "install-prereqs.sh accepted artifacts that fail their sha256"
  fi
  check_prereqs prereqs-altered "altered artifacts"
  grep -q "sha256" "$WORK/prereqs-altered/out" || fail "install-prereqs.sh named no sha256 mismatch: $(cat "$WORK/prereqs-altered/out")"

  if run prereqs-redirect redirect INSTALL_DIR="$WORK/prereqs-redirect/bin" bash "$PREREQS"; then
    fail "install-prereqs.sh followed HTTPS-to-HTTP redirects"
  fi
  check_prereqs prereqs-redirect "HTTPS-to-HTTP redirect"
  [[ ! -s "$WORK/http.log" ]] || fail "install-prereqs.sh followed a redirect to $(head -1 "$WORK/http.log")"

  if run prereqs-plain body FAKE_PLAIN_HTTP=1 INSTALL_DIR="$WORK/prereqs-plain/bin" bash "$PREREQS"; then
    fail "install-prereqs.sh downloaded over plain HTTP"
  fi
  check_prereqs prereqs-plain "plain-HTTP URL"
  [[ ! -s "$WORK/http.log" ]] || fail "install-prereqs.sh fetched $(head -1 "$WORK/http.log") over plain HTTP"

  if run prereqs-override body KIND_VERSION=v0.29.0 INSTALL_DIR="$WORK/prereqs-override/bin" bash "$PREREQS"; then
    fail "install-prereqs.sh accepted KIND_VERSION without KIND_SHA256"
  fi
  grep -q KIND_SHA256 "$WORK/prereqs-override/out" || fail "install-prereqs.sh did not ask for KIND_SHA256: $(cat "$WORK/prereqs-override/out")"
  [[ ! -s "$WORK/https.log" ]] || fail "install-prereqs.sh downloaded with KIND_VERSION but no KIND_SHA256"

  # A version set to its default uses the default pin.
  run prereqs-default body GO_VERSION=1.25.3 INSTALL_DIR="$WORK/prereqs-default/bin" bash "$PREREQS" || true
  ! grep -q GO_SHA256 "$WORK/prereqs-default/out" || fail "install-prereqs.sh asked for GO_SHA256 with the default GO_VERSION"
  grep -q "go.dev/dl/go1.25.3" "$WORK/https.log" || fail "install-prereqs.sh did not download the default GO_VERSION"

  if run prereqs-bad-sha body KIND_SHA256=not-a-sha INSTALL_DIR="$WORK/prereqs-bad-sha/bin" bash "$PREREQS"; then
    fail "install-prereqs.sh accepted KIND_SHA256=not-a-sha"
  fi
  grep -q KIND_SHA256 "$WORK/prereqs-bad-sha/out" || fail "install-prereqs.sh did not name KIND_SHA256: $(cat "$WORK/prereqs-bad-sha/out")"
  [[ ! -s "$WORK/https.log" ]] || fail "install-prereqs.sh downloaded with KIND_SHA256=not-a-sha"
fi

# install-fc-vendor.sh, with an empty devbox image vendor root so that it
# downloads.
fc_case() { # fc_case <case> <mode> [VAR=value...]
  local case_dir="$WORK/$1" mode="$2"
  shift 2
  mkdir -p "$case_dir/image"
  run "${case_dir##*/}" "$mode" SPACE_VENDOR_ROOT="$case_dir/vendor" \
    SPACE_IMAGE_VENDOR_ROOT="$case_dir/image" "$@" bash "$FC_VENDOR"
}
if fc_case fc-altered body; then
  fail "install-fc-vendor.sh accepted a Firecracker release that fails its sha256"
fi
[[ ! -e "$WORK/fc-altered/vendor/firecracker/v1.15.1" ]] || fail "install-fc-vendor.sh installed an altered Firecracker release"
grep -q "sha256" "$WORK/fc-altered/out" || fail "install-fc-vendor.sh named no sha256 mismatch: $(cat "$WORK/fc-altered/out")"

if fc_case fc-redirect redirect; then
  fail "install-fc-vendor.sh followed an HTTPS-to-HTTP redirect"
fi
[[ ! -e "$WORK/fc-redirect/vendor/firecracker/v1.15.1" ]] || fail "install-fc-vendor.sh installed Firecracker over a redirect to HTTP"
[[ ! -s "$WORK/http.log" ]] || fail "install-fc-vendor.sh followed a redirect to $(head -1 "$WORK/http.log")"

# The Firecracker release comes from the image, so the kernel is downloaded.
mkdir -p "$WORK/fc-kernel-redirect/image/firecracker/v1.15.1/bin"
cp "$WORK/fc/release-v1.15.1-x86_64/firecracker-v1.15.1-x86_64" "$WORK/fc-kernel-redirect/image/firecracker/v1.15.1/bin/firecracker"
cp "$WORK/fc/release-v1.15.1-x86_64/jailer-v1.15.1-x86_64" "$WORK/fc-kernel-redirect/image/firecracker/v1.15.1/bin/jailer"
if fc_case fc-kernel-redirect redirect; then
  fail "install-fc-vendor.sh followed an HTTPS-to-HTTP redirect for the kernel"
fi
[[ ! -s "$WORK/http.log" ]] || fail "install-fc-vendor.sh followed a kernel redirect to $(head -1 "$WORK/http.log")"

if fc_case fc-override body SPACE_FC_VERSION=v1.15.0; then
  fail "install-fc-vendor.sh accepted SPACE_FC_VERSION without SPACE_FC_SHA256"
fi
grep -q SPACE_FC_SHA256 "$WORK/fc-override/out" || fail "install-fc-vendor.sh did not ask for SPACE_FC_SHA256: $(cat "$WORK/fc-override/out")"
[[ ! -s "$WORK/https.log" ]] || fail "install-fc-vendor.sh downloaded with SPACE_FC_VERSION but no SPACE_FC_SHA256"

# --check of an empty vendor root fails; with the default version it must
# not fail for want of SPACE_FC_SHA256.
run fc-default body SPACE_VENDOR_ROOT="$WORK/fc-default/vendor" SPACE_FC_VERSION=v1.15.1 bash "$FC_VENDOR" --check || true
! grep -q SPACE_FC_SHA256 "$WORK/fc-default/out" || fail "install-fc-vendor.sh asked for SPACE_FC_SHA256 with the default SPACE_FC_VERSION"

# The AWS CLI bundle, which needs unzip and a bundle for this architecture.
aws_case() { # aws_case <case> <mode> [VAR=value...]
  local case_dir="$WORK/$1" mode="$2"
  shift 2
  rm -f "$WORK/installer-ran"
  # shellcheck disable=SC2016 # expanded by the inner bash
  run "${case_dir##*/}" "$mode" SPACE_AWS_CLI_BIN_DIR="$case_dir/bin" \
    SPACE_AWS_CLI_INSTALL_DIR="$case_dir/aws-cli" "$@" \
    bash -c 'source "$1" && space_smoke_install_aws_cli' bash "$SMOKE_PREREQS"
}
case "$(uname -m)" in
  x86_64 | aarch64) aws_arch=1 ;;
  *) aws_arch="" ;;
esac
if [[ -z "$aws_arch" ]] || ! command -v unzip >/dev/null 2>&1; then
  echo "SKIP: the AWS CLI cases need unzip and an x86_64 or aarch64 host"
else
  if aws_case aws-altered body; then
    fail "the AWS CLI installer accepted a bundle that fails its sha256"
  fi
  [[ ! -e "$WORK/installer-ran" ]] || fail "the AWS CLI installer ran an altered bundle"
  empty "$WORK/aws-altered/bin" || fail "the AWS CLI installer installed $(ls -A "$WORK/aws-altered/bin")"

  if aws_case aws-redirect redirect; then
    fail "the AWS CLI installer followed an HTTPS-to-HTTP redirect"
  fi
  [[ ! -e "$WORK/installer-ran" ]] || fail "the AWS CLI installer ran a bundle fetched over HTTP"
  [[ ! -s "$WORK/http.log" ]] || fail "the AWS CLI installer followed a redirect to $(head -1 "$WORK/http.log")"

  if aws_case aws-override body SPACE_AWS_CLI_VERSION=2.0.0; then
    fail "the AWS CLI installer accepted SPACE_AWS_CLI_VERSION without SPACE_AWS_CLI_SHA256"
  fi
  grep -q SPACE_AWS_CLI_SHA256 "$WORK/aws-override/out" || fail "the AWS CLI installer did not ask for SPACE_AWS_CLI_SHA256: $(cat "$WORK/aws-override/out")"
  [[ ! -s "$WORK/https.log" ]] || fail "the AWS CLI installer downloaded with SPACE_AWS_CLI_VERSION but no SPACE_AWS_CLI_SHA256"

  aws_case aws-default body SPACE_AWS_CLI_VERSION=2.36.25 || true
  ! grep -q SPACE_AWS_CLI_SHA256 "$WORK/aws-default/out" || fail "the AWS CLI installer asked for SPACE_AWS_CLI_SHA256 with the default SPACE_AWS_CLI_VERSION"
  grep -q "awscli-exe-linux-.*-2.36.25.zip" "$WORK/https.log" || fail "the AWS CLI installer did not download the default SPACE_AWS_CLI_VERSION"
fi

if ((FAILURES > 0)); then
  echo "${FAILURES} check(s) failed" >&2
  exit 1
fi
echo "PASS: downloads are checked against their pinned sha256 over HTTPS only"
