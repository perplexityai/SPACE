#!/usr/bin/env bash
# Usage: fetch-release-asset.sh <url> <sha256> <path>
#
# Leave the third-party release asset at <url> at <path>, checked against its
# pinned sha256. CI restores <path> from the Actions cache first (see the
# workflows that call this), so a copy already there is used as it is when its
# checksum matches, and only a miss downloads. A copy that fails the checksum,
# such as one cut short or damaged, is deleted and downloaded again, never
# used. A failed download leaves nothing at <path>.
#
# GitHub's release downloads fail now and then for a moment: a 5xx, a 618
# when the signed redirect to the asset has expired (curl: (22) ... 618), or
# an HTTP/2 stream reset mid-body. So a download that could pass on a retry is
# tried up to SPACE_FETCH_ATTEMPTS times in all (default 4), waiting
# SPACE_FETCH_RETRY_DELAY_SECONDS (default 5) before the second try and twice
# as long before each next one: 5, 10 and 20 s by default. Each try gets at
# most 120 s, which is ample for these assets of a few MB, and no try starts
# that could end more than SPACE_FETCH_BUDGET_SECONDS (default 270) after the
# script did, so a stalled download fails here, with its reason, before the
# 5-minute timeout of the workflow steps that run this. Any other HTTP error,
# or an asset whose checksum is not the pinned one, fails at once.
#
# Under GitHub Actions the step output `downloaded` says whether this run
# downloaded the asset, which tells main whether to save the cache.
set -euo pipefail

if [ "$#" -ne 3 ]; then
    echo "usage: $0 <url> <sha256> <path>" >&2
    exit 2
fi
url="$1" expected="$2" path="$3"
if ! [[ "${expected}" =~ ^[0-9a-f]{64}$ ]]; then
    echo "Error: '${expected}' is not a lowercase hex sha256." >&2
    exit 2
fi
name="$(basename "${path}")"

# Hashes stdin, because GNU sha256sum puts a backslash before the hash of a
# file whose name holds one, as Windows' RUNNER_TEMP (D:\a\_temp) does.
sha256() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum <"$1" | awk '{ print $1 }'
    else
        shasum -a 256 <"$1" | awk '{ print $1 }'
    fi
}

warn() {
    if [ -n "${GITHUB_ACTIONS:-}" ]; then
        echo "::warning title=${name}::$1"
    else
        echo "Warning: $1" >&2
    fi
}

report() {
    if [ -n "${GITHUB_OUTPUT:-}" ]; then
        echo "downloaded=$1" >>"${GITHUB_OUTPUT}"
    fi
}

if [ -f "${path}" ]; then
    actual="$(sha256 "${path}")"
    if [ "${actual}" = "${expected}" ]; then
        echo "Using ${name} from the cache (sha256 ${expected})."
        report false
        exit 0
    fi
    warn "The cached ${name} has sha256 ${actual}, not ${expected}; downloading it again."
    rm -f "${path}"
fi

mkdir -p "$(dirname "${path}")"
partial="${path}.partial"
trap 'rm -f "${partial}"' EXIT

attempts="${SPACE_FETCH_ATTEMPTS:-4}"
delay="${SPACE_FETCH_RETRY_DELAY_SECONDS:-5}"
budget="${SPACE_FETCH_BUDGET_SECONDS:-270}"
max_time=120
SECONDS=0
for ((attempt = 1; ; attempt++)); do
    rm -f "${partial}"
    status=0
    code="$(curl --proto '=https' --tlsv1.2 -fsSL --connect-timeout 20 --max-time "${max_time}" \
        -w '%{http_code}' "${url}" -o "${partial}")" || status=$?
    if [ "${status}" -eq 0 ]; then
        actual="$(sha256 "${partial}")"
        if [ "${actual}" != "${expected}" ]; then
            echo "Error: ${url} has sha256 ${actual}, not the pinned ${expected}." >&2
            exit 1
        fi
        mv -f "${partial}" "${path}"
        echo "Downloaded ${name} from ${url} (sha256 ${expected})."
        report true
        exit 0
    fi
    echo "Could not download ${url} (curl exit ${status}, HTTP ${code})." >&2
    # curl -f exits 22 for an HTTP error, whose status then decides.
    case "${status}:${code}" in
        22:408 | 22:429 | 22:5?? | 22:618) ;;
        6:* | 7:* | 16:* | 18:* | 28:* | 35:* | 52:* | 55:* | 56:* | 92:*) ;;
        *)
            echo "Error: that failure is not one a retry fixes." >&2
            exit 1
            ;;
    esac
    if ((attempt >= attempts)); then
        echo "Error: could not download ${name} after ${attempts} attempts." >&2
        exit 1
    fi
    if ((SECONDS + delay + max_time > budget)); then
        echo "Error: could not download ${name} in ${SECONDS}s, and another attempt could run past the ${budget}s budget." >&2
        exit 1
    fi
    echo "Retrying in ${delay}s (attempt ${attempt}/${attempts} failed)." >&2
    sleep "${delay}"
    delay=$((delay * 2))
done
