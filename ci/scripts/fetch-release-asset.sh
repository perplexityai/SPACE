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
# GitHub's release downloads fail now and then for a moment: a 5xx, or a 618
# when the signed redirect to the asset has expired (curl: (22) ... 618). So
# a download that could pass on a retry is retried, SPACE_FETCH_ATTEMPTS
# times in all (default 4), after SPACE_FETCH_RETRY_DELAY_SECONDS (default 5)
# that doubles each time: at most 35 s of waiting by default. Any other HTTP
# error, or an asset whose checksum is not the pinned one, fails at once.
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

sha256() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{ print $1 }'
    else
        shasum -a 256 "$1" | awk '{ print $1 }'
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
for ((attempt = 1; ; attempt++)); do
    rm -f "${partial}"
    status=0
    code="$(curl --proto '=https' --tlsv1.2 -fsSL --connect-timeout 20 --max-time 300 \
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
        6:* | 7:* | 18:* | 28:* | 35:* | 52:* | 56:*) ;;
        *)
            echo "Error: that failure is not one a retry fixes." >&2
            exit 1
            ;;
    esac
    if ((attempt >= attempts)); then
        echo "Error: could not download ${name} after ${attempts} attempts." >&2
        exit 1
    fi
    echo "Retrying in ${delay}s (attempt ${attempt}/${attempts} failed)." >&2
    sleep "${delay}"
    delay=$((delay * 2))
done
