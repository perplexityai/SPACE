#!/usr/bin/env bash
set -euo pipefail

# Resolve the event against the checked-out history, never a moving remote.
# A PR's synthetic merge can use a newer base than the event's base SHA.
event="${1:?expected local, pull_request, merge_group or push}"
candidate="${2:-}"
head="$(git rev-parse --verify HEAD)"
case "${event}" in
    pull_request)
        read -r base_parent head_parent extra_parents < <(git show -s --format=%P HEAD)
        if [[ -z "${candidate}" || -z "${base_parent}" || -z "${head_parent}" || -n "${extra_parents}" ]] \
            || [[ "${head_parent}" != "${candidate}" ]]; then
            echo "Expected the synthetic merge of the supplied PR head." >&2
            exit 1
        fi
        candidate="${base_parent}"
        ;;
    merge_group) ;;
    push)
        # A shallow boundary is not a root. Check the commit's actual headers.
        headers="$(git cat-file commit HEAD | sed '/^$/,$d')"
        if ! grep -q '^parent ' <<<"${headers}"; then
            printf '%s\n' "${head}"
            exit 0
        fi
        ;;
    local)
        candidate="${candidate:-refs/remotes/origin/main}"
        if [[ "${candidate}" == origin/* ]]; then
            candidate="refs/remotes/${candidate}"
        fi
        ;;
    *) echo "Unexpected comparison event: ${event}" >&2; exit 1 ;;
esac

if [[ -z "${candidate}" ]] || ! base="$(git rev-parse --verify --end-of-options "${candidate}^{commit}")"; then
    echo "Comparison base '${candidate}' is unavailable; provide complete history." >&2
    exit 1
fi
if [[ "${event}" != local ]] && { [[ "${base}" == "${head}" ]] || ! git merge-base --is-ancestor "${base}" HEAD; }; then
    echo "Comparison base must be a proper ancestor of HEAD." >&2
    exit 1
fi
printf '%s\n' "${base}"
