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
#        ci/scripts/kind-pull-needed.sh --merge-group-base <base-sha>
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
#
# With --merge-group-base, the merge queue's form, run from the checkout of an
# entry's merge group. The change set is that commit against the entry's
# base_sha, tree to tree: what this entry adds to the entry ahead of it, as
# ci/scripts/check-needed.sh reads a merge group. A queued pull request is not
# a draft and the event carries no labels, so the draft, opt-in and force
# flags do not apply. A base it cannot read, or one that is the merge group
# itself, prints `true`: the smoke then runs, which costs time, never coverage.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PATHS_FILE="${SPACE_KIND_PULL_PATHS:-${SCRIPT_DIR}/../kind-pull-paths.txt}"

merge_group_base=""
pull_request_head=""
if [[ "${1:-}" == --merge-group-base ]]; then
    merge_group_base="${2:-}"
    if [[ -z "${merge_group_base}" || "$#" -ne 2 ]]; then
        echo "usage: $0 --merge-group-base <base-sha>" >&2
        exit 2
    fi
else
    pull_request_head="${1:-}"
fi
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
if [[ -n "${merge_group_base}" ]]; then
    draft=false
    opt_in=false
    force=false
fi
# A forced selection asks for the smoke, so it never defers a draft either.
if [[ "${force}" == true ]]; then
    opt_in=true
fi
if [[ -z "${merge_group_base}" && -z "${pull_request_head}" ]]; then
    echo "usage: $0 <pull-request-head-sha>" >&2
    exit 2
fi

if [[ -n "${merge_group_base}" ]]; then
    # A shallow checkout may lack the base.
    if ! git cat-file -e "${merge_group_base}^{commit}" 2>/dev/null \
        && ! git fetch --quiet --no-tags --depth=1 origin "${merge_group_base}" 2>/dev/null; then
        echo "Cannot read merge-group base ${merge_group_base}: running the Kind smoke." >&2
        printf 'true\n'
        exit 0
    fi
    change_base="$(git rev-parse --verify "${merge_group_base}^{commit}")"
    if [[ "${change_base}" == "$(git rev-parse --verify HEAD)" ]]; then
        echo "Merge-group base ${merge_group_base} is the commit under test: running the Kind smoke." >&2
        printf 'true\n'
        exit 0
    fi
else
    read -r base_parent head_parent extra_parents < <(git show -s --format=%P HEAD)
    if ! resolved_head="$(git rev-parse --verify "${pull_request_head}^{commit}" 2>/dev/null)" \
        || [[ -z "${base_parent}" || -z "${head_parent}" || -n "${extra_parents}" ]] \
        || [[ "${head_parent}" != "${resolved_head}" ]]; then
        echo "Kind path selection requires the synthetic merge of the expected PR head." >&2
        exit 1
    fi
    change_base="${base_parent}"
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

changed="$(git diff --name-only "${change_base}" HEAD -- "${pathspecs[@]}")"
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
