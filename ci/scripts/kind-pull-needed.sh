#!/usr/bin/env bash
# Print `true` when a pull request changes a path in ci/kind-pull-paths.txt
# that none of its `!` lines excludes, `false` otherwise (unless
# SPACE_KIND_PULL_FORCE, below, asks for it anyway), and `deferred` for a
# changed path on a draft that has not opted in. Pull CI uses the answer to
# decide whether the required space-pull-ci check must also see a passing Kind
# smoke; `deferred` runs no Kind and fails the check, so no run that skipped
# the smoke can stand as a merge-ready head's required check.
#
# Usage: ci/scripts/kind-pull-needed.sh <pull-request-head-sha>
#
# SPACE_KIND_PULL_DRAFT=true marks a draft; SPACE_KIND_PULL_OPT_IN=true, which
# Pull CI sets from the kind-smoke label, opts it in.
# SPACE_KIND_PULL_FORCE=true, which Pull CI also sets from that label for the
# main path list only, prints `true` when no listed path changed: the label
# asks for the smoke whatever the pull request changes, so an author can get
# Kind evidence for a runtime change the path list does not select. Each is
# `true`, `false` or unset, which is `false`.
#
# Run from GitHub's synthetic merge of the PR (the default pull_request
# checkout) with its parents fetched. The change set is that merge against its
# first parent: exactly what the PR adds to the base it is tested on. The merge
# is checked first so a wrong checkout fails instead of reading as "no change".
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PATHS_FILE="${SPACE_KIND_PULL_PATHS:-${SCRIPT_DIR}/../kind-pull-paths.txt}"

pull_request_head="${1:-}"
draft="${SPACE_KIND_PULL_DRAFT:-false}"
opt_in="${SPACE_KIND_PULL_OPT_IN:-false}"
force="${SPACE_KIND_PULL_FORCE:-false}"
for flag in "SPACE_KIND_PULL_DRAFT=${draft}" "SPACE_KIND_PULL_OPT_IN=${opt_in}" \
    "SPACE_KIND_PULL_FORCE=${force}"; do
    case "${flag#*=}" in
        true | false) ;;
        *) echo "${flag%%=*} must be true or false, not '${flag#*=}'." >&2; exit 1 ;;
    esac
done
# A forced selection asks for the smoke, so it never defers a draft either.
if [[ "${force}" == true ]]; then
    opt_in=true
fi
if [[ -z "${pull_request_head}" ]]; then
    echo "usage: $0 <pull-request-head-sha>" >&2
    exit 2
fi

read -r base_parent head_parent extra_parents < <(git show -s --format=%P HEAD)
if ! resolved_head="$(git rev-parse --verify "${pull_request_head}^{commit}" 2>/dev/null)" \
    || [[ -z "${base_parent}" || -z "${head_parent}" || -n "${extra_parents}" ]] \
    || [[ "${head_parent}" != "${resolved_head}" ]]; then
    echo "Kind path selection requires the synthetic merge of the expected PR head." >&2
    exit 1
fi

pathspecs=()
includes=0
while IFS= read -r line || [[ -n "${line}" ]]; do
    line="${line%%#*}"
    line="${line#"${line%%[![:space:]]*}"}"
    line="${line%"${line##*[![:space:]]}"}"
    case "${line}" in
        "") ;;
        "!"*) pathspecs+=(":(top,glob,exclude)${line#!}") ;;
        *)
            pathspecs+=(":(top,glob)${line}")
            includes=$((includes + 1))
            ;;
    esac
done <"${PATHS_FILE}"
# Git applies the excludes after the includes, so a list with only excludes
# would select every changed path rather than none.
if [[ "${includes}" -eq 0 ]]; then
    echo "${PATHS_FILE} lists no paths." >&2
    exit 1
fi

changed="$(git diff --name-only "${base_parent}" HEAD -- "${pathspecs[@]}")"
if [[ -n "${changed}" ]]; then
    echo "Kind smoke required by:" >&2
    while IFS= read -r path; do printf '  %s\n' "${path}"; done <<<"${changed}" >&2
    if [[ "${draft}" == true && "${opt_in}" != true ]]; then
        message="This draft changes a Kind path, so space-pull-ci fails until the Kind smoke runs: when the pull request is marked ready for review, or from the next push after the kind-smoke label is added."
        if [[ "${GITHUB_ACTIONS:-}" == true ]]; then
            echo "::notice title=Kind smoke deferred::${message}" >&2
        else
            echo "${message}" >&2
        fi
        printf 'deferred\n'
        exit 0
    fi
    printf 'true\n'
elif [[ "${force}" == true ]]; then
    message="No path in ${PATHS_FILE##*/} changed; the kind-smoke label requires the smoke anyway."
    if [[ "${GITHUB_ACTIONS:-}" == true ]]; then
        echo "::notice title=Kind smoke forced::${message}" >&2
    else
        echo "${message}" >&2
    fi
    printf 'true\n'
else
    echo "No Kind smoke path changed." >&2
    printf 'false\n'
fi
