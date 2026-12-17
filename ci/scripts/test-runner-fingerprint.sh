#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUNNER_FP="${SCRIPT_DIR}/runner-fingerprint.sh"

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

FAKE_BIN="${TMP_DIR}/bin"
mkdir -p "${FAKE_BIN}"

make_fake_tool() {
  local name="$1"
  local output="$2"
  cat >"${FAKE_BIN}/${name}" <<EOF
#!/usr/bin/env bash
printf '%s\n' "${output}"
EOF
  chmod +x "${FAKE_BIN}/${name}"
}

make_fake_tool dockerd "Docker version 27.5.1, build 9f9e405"
make_fake_tool containerd "containerd github.com/containerd/containerd v1.7.25"
make_fake_tool btrfs "btrfs-progs v6.6.3"
make_fake_tool nft "nftables v1.0.9 (Old Doc Yak #3)"
make_fake_tool kind "kind v0.30.0 go1.25.3 linux/amd64"
make_fake_tool kubectl "clientVersion:
  gitVersion: v1.32.0"
make_fake_tool helm "v3.16.4+g7877b45"
make_fake_tool tilt "v0.37.5, built 2025-10-01"
make_fake_tool grpcurl "grpcurl v1.9.3"
make_fake_tool uv "uv 0.6.14"
make_fake_tool go "go version go1.25.3 linux/amd64"

OS_RELEASE="${TMP_DIR}/os-release"
cat >"${OS_RELEASE}" <<'EOF'
ID=ubuntu
VERSION_ID="24.04"
EOF

# Keep coreutils (uname, sha256sum, awk, sed, tr, head, mkdir, chmod, mv) on PATH
# while shadowing the fingerprinted tools with FAKE_BIN.
TEST_PATH="${FAKE_BIN}:${PATH}"

run_fp() {
  env -u BASH_ENV PATH="${TEST_PATH}" SPACE_RUNNER_OS_RELEASE_FILE="${OS_RELEASE}" bash "${RUNNER_FP}" "$@"
}

# 1. compute is deterministic and outputs a 64-char hex SHA-256.
fp1="$(run_fp compute)"
fp2="$(run_fp compute)"
if [[ ! "${fp1}" =~ ^[0-9a-f]{64}$ ]]; then
  echo "FAIL: expected 64-char hex digest, got: ${fp1}" >&2
  exit 1
fi
if [[ "${fp1}" != "${fp2}" ]]; then
  echo "FAIL: compute was non-deterministic: ${fp1} != ${fp2}" >&2
  exit 1
fi

# 2. stamp writes digest and manifest; read returns the stamped digest.
STAMP_FILE="${TMP_DIR}/space-runner-fingerprint"
stamped="$(run_fp stamp --output "${STAMP_FILE}")"
if [[ "${stamped}" != "${fp1}" ]]; then
  echo "FAIL: stamp digest mismatch: ${stamped} != ${fp1}" >&2
  exit 1
fi
if [[ ! -s "${STAMP_FILE}.manifest" ]]; then
  echo "FAIL: missing manifest file ${STAMP_FILE}.manifest" >&2
  exit 1
fi
if ! grep -q '^dockerd=Docker version 27.5.1, build 9f9e405$' "${STAMP_FILE}.manifest"; then
  echo "FAIL: manifest missing expected dockerd line" >&2
  cat "${STAMP_FILE}.manifest" >&2
  exit 1
fi
if ! grep -q '^kubectl=v1.32.0$' "${STAMP_FILE}.manifest"; then
  echo "FAIL: manifest missing expected kubectl gitVersion line" >&2
  cat "${STAMP_FILE}.manifest" >&2
  exit 1
fi

read_stamped="$(run_fp read --file "${STAMP_FILE}")"
if [[ "${read_stamped}" != "${fp1}" ]]; then
  echo "FAIL: read returned ${read_stamped}, expected ${fp1}" >&2
  exit 1
fi

# 3. Changing a tool version changes the computed fingerprint, while reading the
#    stamped file still returns the stamped digest.
make_fake_tool dockerd "Docker version 28.0.0, build 0000000"
fp_changed="$(run_fp compute)"
if [[ "${fp_changed}" == "${fp1}" ]]; then
  echo "FAIL: changing dockerd version did not change fingerprint" >&2
  exit 1
fi
read_still_stamped="$(run_fp read --file "${STAMP_FILE}")"
if [[ "${read_still_stamped}" != "${fp1}" ]]; then
  echo "FAIL: read should prefer stamped file, got ${read_still_stamped}" >&2
  exit 1
fi

# 4. read falls back to live compute when stamped file is absent.
read_fallback="$(run_fp read --file "${TMP_DIR}/does-not-exist")"
if [[ "${read_fallback}" != "${fp_changed}" ]]; then
  echo "FAIL: read fallback mismatch: ${read_fallback} != ${fp_changed}" >&2
  exit 1
fi

# 5. verify passes when pin matches 64-char SHA-256.
PIN_MATCH="${TMP_DIR}/pin-match.txt"
cat >"${PIN_MATCH}" <<EOF
# Comment line
${fp1}
EOF
verified="$(run_fp verify --file "${STAMP_FILE}" --pin "${PIN_MATCH}" 2>/dev/null)"
if [[ "${verified}" != "${fp1}" ]]; then
  echo "FAIL: verify match returned ${verified}, expected ${fp1}" >&2
  exit 1
fi

# 6. verify fails when pin is a mismatched 64-char SHA-256.
PIN_MISMATCH="${TMP_DIR}/pin-mismatch.txt"
cat >"${PIN_MISMATCH}" <<EOF
# Different snapshot
${fp_changed}
EOF
if run_fp verify --file "${STAMP_FILE}" --pin "${PIN_MISMATCH}" >/dev/null 2>&1; then
  echo "FAIL: verify should have failed on mismatched SHA-256 pin" >&2
  exit 1
fi

# 7. verify accepts legacy integer salt while still returning the live/stamped digest.
PIN_LEGACY="${TMP_DIR}/pin-legacy.txt"
cat >"${PIN_LEGACY}" <<'EOF'
# Legacy manual salt
1
EOF
verified_legacy="$(run_fp verify --file "${STAMP_FILE}" --pin "${PIN_LEGACY}" 2>/dev/null)"
if [[ "${verified_legacy}" != "${fp1}" ]]; then
  echo "FAIL: verify legacy returned ${verified_legacy}, expected ${fp1}" >&2
  exit 1
fi

# 8. verify rejects malformed pins (truncated hex, uppercase hex, arbitrary text).
PIN_TRUNCATED="${TMP_DIR}/pin-truncated.txt"
printf '%s\n' "${fp1:0:63}" >"${PIN_TRUNCATED}"
if run_fp verify --file "${STAMP_FILE}" --pin "${PIN_TRUNCATED}" >/dev/null 2>&1; then
  echo "FAIL: verify should have rejected 63-char truncated hex pin" >&2
  exit 1
fi

PIN_UPPER="${TMP_DIR}/pin-upper.txt"
printf '%s\n' "${fp1^^}" >"${PIN_UPPER}"
if run_fp verify --file "${STAMP_FILE}" --pin "${PIN_UPPER}" >/dev/null 2>&1; then
  echo "FAIL: verify should have rejected uppercase hex pin" >&2
  exit 1
fi

echo "PASS: runner-fingerprint.sh"
