#!/usr/bin/env bash
# Regression test for ci/scripts/fetch-release-asset.sh against a fake curl: a
# cached copy at the pinned checksum is used without a download; a missing,
# damaged or cut-short copy is downloaded again and replaced; a 618, a 5xx or
# an HTTP/2 stream reset is retried until the attempts or the time budget run
# out; and a 404 or an asset at another checksum fails at once. No failure
# leaves a file at the path. A cache directory whose name holds a backslash,
# as Windows' RUNNER_TEMP does, hashes like any other.
set -euo pipefail

SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/fetch-release-asset.sh"
WORK_DIR="$(mktemp -d)"
trap 'rm -rf "${WORK_DIR}"' EXIT

URL=https://github.com/example/tool/releases/download/v1.0.0/tool.tar.gz
head -c 4096 /dev/urandom >"${WORK_DIR}/asset"
if command -v sha256sum >/dev/null 2>&1; then
    SHA256="$(sha256sum <"${WORK_DIR}/asset" | awk '{ print $1 }')"
else
    SHA256="$(shasum -a 256 <"${WORK_DIR}/asset" | awk '{ print $1 }')"
fi

# Serves FAKE_BODY, after failing the first FAKE_FAILURES calls with
# FAKE_STATUS (curl's exit status) and FAKE_CODE (the HTTP status it reports).
mkdir -p "${WORK_DIR}/bin"
cat >"${WORK_DIR}/bin/curl" <<'SH'
#!/usr/bin/env bash
url="" out=""
while [ $# -gt 0 ]; do
    case "$1" in
        -o) out="$2"; shift ;;
        -w | --proto | --connect-timeout | --max-time) shift ;;
        https://*) url="$1" ;;
    esac
    shift
done
printf '%s\n' "${url}" >>"${FAKE_CALLS}"
calls="$(wc -l <"${FAKE_CALLS}")"
if [ "${calls}" -le "${FAKE_FAILURES:-0}" ]; then
    printf '%s' "${FAKE_CODE}"
    echo "curl: (${FAKE_STATUS}) The requested URL returned error: ${FAKE_CODE}" >&2
    exit "${FAKE_STATUS}"
fi
cp "${FAKE_BODY}" "${out}"
printf 200
SH
chmod +x "${WORK_DIR}/bin/curl"

failures=0
fail() {
    echo "FAIL: $*" >&2
    failures=$((failures + 1))
}

# Runs the script for a fresh cache directory, whose asset path is $dest.
# Sets $status, $calls (the downloads tried) and $downloaded (the step output).
run() {
    FAKE_CALLS="${WORK_DIR}/calls"
    GITHUB_OUTPUT="${WORK_DIR}/output"
    : >"${FAKE_CALLS}"
    : >"${GITHUB_OUTPUT}"
    status=0
    PATH="${WORK_DIR}/bin:${PATH}" FAKE_CALLS="${FAKE_CALLS}" GITHUB_OUTPUT="${GITHUB_OUTPUT}" \
        FAKE_BODY="${FAKE_BODY:-${WORK_DIR}/asset}" SPACE_FETCH_RETRY_DELAY_SECONDS=0 \
        bash "${SCRIPT}" "${URL}" "$1" "${dest}" >"${WORK_DIR}/log" 2>&1 || status=$?
    calls="$(wc -l <"${FAKE_CALLS}" | tr -d ' ')"
    downloaded="$(sed -n 's/^downloaded=//p' "${GITHUB_OUTPUT}")"
}

fresh() {
    rm -rf "${WORK_DIR}/cache"
    dest="${WORK_DIR}/cache/$1/tool.tar.gz"
}

expect() {
    local label="$1" want_status="$2" want_calls="$3" want_downloaded="$4" want_file="$5"
    if [ "${status}" -ne "${want_status}" ]; then
        fail "${label}: exit ${status}, want ${want_status}"; cat "${WORK_DIR}/log" >&2
    fi
    if [ "${calls}" -ne "${want_calls}" ]; then
        fail "${label}: ${calls} downloads, want ${want_calls}"; cat "${WORK_DIR}/log" >&2
    fi
    if [ "${downloaded}" != "${want_downloaded}" ]; then
        fail "${label}: downloaded='${downloaded}', want '${want_downloaded}'"
    fi
    if [ "${want_file}" = asset ]; then
        cmp -s "${dest}" "${WORK_DIR}/asset" || fail "${label}: the path does not hold the asset"
    elif [ -e "${dest}" ]; then
        fail "${label}: a failure left ${dest}"
    fi
    if [ -e "${dest}.partial" ]; then
        fail "${label}: left ${dest}.partial"
    fi
}

# A miss downloads into a directory that does not exist yet.
fresh miss
run "${SHA256}"
expect "cache miss" 0 1 true asset

# A hit at the pinned checksum is used without a download.
run "${SHA256}"
expect "cache hit" 0 0 false asset

# Windows' RUNNER_TEMP is a path such as D:\a\_temp, and GNU sha256sum puts
# a backslash before the hash of a file whose name holds one. The miss and
# the hit both hash the asset there.
fresh 'D:\a\_temp'
run "${SHA256}"
expect "cache miss, backslash in the path" 0 1 true asset
cp "${WORK_DIR}/asset" "${dest}"
run "${SHA256}"
expect "cache hit, backslash in the path" 0 0 false asset

# A damaged copy of the same size, and one cut short, are downloaded again.
fresh damaged
mkdir -p "$(dirname "${dest}")"
head -c 4096 /dev/urandom >"${dest}"
run "${SHA256}"
expect "damaged cache entry" 0 1 true asset
grep -q "downloading it again" "${WORK_DIR}/log" || fail "damaged cache entry: no warning"

fresh partial
mkdir -p "$(dirname "${dest}")"
head -c 1000 "${WORK_DIR}/asset" >"${dest}"
run "${SHA256}"
expect "partial cache entry" 0 1 true asset

# GitHub's expired-redirect 618 and a 503 are retried; curl cutting the body
# short (exit 18) is too.
fresh transient
FAKE_FAILURES=2 FAKE_STATUS=22 FAKE_CODE=618 run "${SHA256}"
expect "two 618s, then the asset" 0 3 true asset
fresh transient-5xx
FAKE_FAILURES=1 FAKE_STATUS=22 FAKE_CODE=503 run "${SHA256}"
expect "a 503, then the asset" 0 2 true asset
fresh short-body
FAKE_FAILURES=1 FAKE_STATUS=18 FAKE_CODE=200 run "${SHA256}"
expect "a body cut short, then the asset" 0 2 true asset
# So are HTTP/2 framing (16) and send (55) errors, and an HTTP/2 stream reset
# mid-body (92).
for failure in 16:000 55:000 92:200; do
    fresh "curl-${failure%%:*}"
    FAKE_FAILURES=1 FAKE_STATUS="${failure%%:*}" FAKE_CODE="${failure#*:}" run "${SHA256}"
    expect "curl exit ${failure%%:*}, then the asset" 0 2 true asset
done

# Retries are bounded, and a damaged cache entry is gone even then.
fresh exhausted
mkdir -p "$(dirname "${dest}")"
head -c 1000 "${WORK_DIR}/asset" >"${dest}"
FAKE_FAILURES=100 FAKE_STATUS=22 FAKE_CODE=618 run "${SHA256}"
expect "618 on every attempt" 1 4 "" none

# No attempt starts that could run past the time budget: a try may take 120 s.
fresh budget
FAKE_FAILURES=100 FAKE_STATUS=22 FAKE_CODE=618 SPACE_FETCH_BUDGET_SECONDS=100 run "${SHA256}"
expect "a budget too short for a second try" 1 1 "" none
grep -q "past the 100s budget" "${WORK_DIR}/log" || fail "budget: no message"

# Neither a 404 nor an asset at another checksum is retried.
fresh missing
FAKE_FAILURES=100 FAKE_STATUS=22 FAKE_CODE=404 run "${SHA256}"
expect "404" 1 1 "" none
fresh mismatch
run "$(printf '0%.0s' {1..64})"
expect "asset at another checksum" 1 1 "" none

# A malformed pin is refused before anything is downloaded.
fresh malformed
run "${SHA256^^}"
expect "uppercase pin" 2 0 "" none

if [ "${failures}" -ne 0 ]; then
    echo "${failures} check(s) failed." >&2
    exit 1
fi
echo "fetch-release-asset.sh: all checks passed."
