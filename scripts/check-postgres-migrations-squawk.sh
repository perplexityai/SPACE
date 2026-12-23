#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${repo_root}"

# shellcheck source=lib/migration-base.sh
source "${repo_root}/scripts/lib/migration-base.sh"
comparison_base_commit="$(migration_fork_point)"

changed_postgres_migration_files() {
  git diff --name-only --diff-filter=ACMRT "${comparison_base_commit}" HEAD -- 'db/postgres/*.up.sql' 'db/postgres/*.down.sql' || return 1
  git status --porcelain -- 'db/postgres/*.up.sql' 'db/postgres/*.down.sql' \
    | while read -r status file; do
        if [[ "${status}" == "??" || "${status:0:1}" == "A" || "${status:0:1}" == "M" || "${status:1:1}" == "M" ]]; then
          printf '%s\n' "${file}"
        fi
      done
}

run_squawk() {
  local pg_version="${SQUAWK_PG_VERSION:-17.0}"

  if [[ -n "${SQUAWK_BIN:-}" ]]; then
    "${SQUAWK_BIN}" --pg-version="${pg_version}" --assume-in-transaction "$@"
    return
  fi

  if command -v squawk >/dev/null 2>&1; then
    squawk --pg-version="${pg_version}" --assume-in-transaction "$@"
    return
  fi

  # Pinned: a squawk release can add default rules, and then fail a migration
  # that passed the day before.
  local uv_bin
  uv_bin="$(bash "${repo_root}/ci/scripts/ensure-uv.sh")"
  "${uv_bin}" tool run --from "${SQUAWK_CLI_PACKAGE:-squawk-cli==2.69.0}" squawk \
    --pg-version="${pg_version}" \
    --assume-in-transaction \
    "$@"
}

check_uuid_v4_policy() {
  local failed=0
  local file line_number line matches grep_status

  for file in "$@"; do
    if matches="$(grep -niE \
      -e 'gen_random_uuid[[:space:]]*\(' \
      -e 'uuid_generate_v4[[:space:]]*\(' \
      "${file}")"; then
      grep_status=0
    else
      grep_status=$?
    fi

    if ((grep_status == 1)); then
      continue
    fi
    if ((grep_status != 0)); then
      echo "ERROR: unable to scan ${file} for UUIDv4 generators." >&2
      return "${grep_status}"
    fi

    while IFS=: read -r line_number line; do
      [[ -n "${line_number}" ]] || continue
      if [[ "${line}" =~ space-allow-uuid-v4:[[:space:]]*[[:alnum:]] ]]; then
        continue
      fi

      echo "ERROR: ${file}:${line_number} generates UUIDv4 without a justified exception." >&2
      echo "  Durable SPACE-owned identifiers must use space_uuid_v7()." >&2
      echo "  UUIDv4 is allowed only when revealing creation time would violate a concrete" >&2
      echo "  privacy or protocol requirement. Document that reason on the same line with:" >&2
      echo "    /* space-allow-uuid-v4: <reason> */" >&2
      failed=1
    done <<<"${matches}"
  done

  return "${failed}"
}

# The initial public schema preserves inherited indexes and constraints. Pin the
# reviewed SQL: subsequent edits must pass the ordinary migration safety rules.
is_public_baseline() {
  local file="$1"
  case "$file" in
    db/postgres/20261002070625_baseline.up.sql|db/postgres/20261002070625_baseline.down.sql) ;;
    *) return 1 ;;
  esac
  case "$file:$(git hash-object --no-filters -- "$file")" in
    db/postgres/20261002070625_baseline.up.sql:7f332552a634ba1894768d1ab5815590d32f49bc|\
    db/postgres/20261002070625_baseline.down.sql:26174049e4071299749ba668484d4997863b6e82) return 0 ;;
    *) return 1 ;;
  esac
}

# Existing DDL is not being deployed again when only comments change. Use the
# PostgreSQL lexer so comment markers inside string literals remain executable.
is_comment_only_migration() {
  local file="$1" uv_bin base="${comparison_base_commit}"
  git cat-file -e "${base}:${file}" 2>/dev/null || return 1
  uv_bin="$(bash "${repo_root}/ci/scripts/ensure-uv.sh")" || return 1
  source "${repo_root}/ci/scripts/lib/uv-run.sh"
  git show "${base}:${file}" | space_uv_run "${uv_bin}" --script -- \
    "${repo_root}/scripts/check_postgres_partial_indexes.py" --comment-only "${file}"
}

export UV_CACHE_DIR="${UV_CACHE_DIR:-${TMPDIR:-/tmp}/space-uv-cache}"
export UV_TOOL_DIR="${UV_TOOL_DIR:-${TMPDIR:-/tmp}/space-uv-tools}"
changed_files=()
up_files=()
changes="$(changed_postgres_migration_files | sort -u)"
while IFS= read -r file; do
  [[ -n "${file}" ]] || continue
  [[ -f "${file}" ]] || continue
  if is_public_baseline "${file}"; then
    echo "Verified initial public baseline: ${file}"
    continue
  fi
  if is_comment_only_migration "${file}"; then
    echo "Verified unchanged executable SQL and transaction mode: ${file}"
    continue
  fi
  changed_files+=("${file}")
  if [[ "${file}" == *.up.sql ]]; then
    up_files+=("${file}")
  fi
done <<<"${changes}"

if ((${#changed_files[@]} == 0)); then
  echo "No changed Postgres migrations to check."
  exit 0
fi

echo "Checking changed Postgres migrations:"
printf '  %s\n' "${changed_files[@]}"

if ((${#up_files[@]} != 0)); then
  check_uuid_v4_policy "${up_files[@]}"
fi

uv_bin="$(bash "${repo_root}/ci/scripts/ensure-uv.sh")"
source "${repo_root}/ci/scripts/lib/uv-run.sh"
space_uv_run "${uv_bin}" --script -- "${repo_root}/scripts/check_postgres_partial_indexes.py" \
  "${changed_files[@]}"

if ((${#up_files[@]} != 0)); then
  run_squawk "${up_files[@]}"
fi
