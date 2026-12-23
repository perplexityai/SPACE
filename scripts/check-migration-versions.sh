#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${repo_root}"

shopt -s nullglob

readonly LEGACY_MAX_VERSION=93
# Existing db/postgres migrations 001..093 are legacy sequential versions.
# The guard only checks newly added Postgres files, so historical migrations
# remain valid while every additive migration must move to timestamp versions.
readonly POSTGRES_TIMESTAMP_REGEX='^(20[0-9]{2}|21[0-9]{2})(0[1-9]|1[0-2])(0[1-9]|[12][0-9]|3[01])([01][0-9]|2[0-3])[0-5][0-9][0-5][0-9]_.+\.(up|down)\.sql$'

# shellcheck source=lib/migration-base.sh
source "${repo_root}/scripts/lib/migration-base.sh"
comparison_base_commit="$(migration_fork_point)"

# Lists files under <pathspec> that this branch adds relative to the base.
# Rename detection is off throughout, so a file moved into <pathspec> is listed
# as an addition rather than hidden behind a rename entry.
newly_added_migration_files() {
  local pathspec="$1"
  git diff --name-only --no-renames --diff-filter=A "${comparison_base_commit}" HEAD -- "${pathspec}" || return 1

  git status --porcelain --no-renames -- "${pathspec}" \
    | while read -r status file; do
        if [[ "${status}" == "??" || "${status:0:1}" == "A" ]]; then
          printf '%s\n' "${file}"
        fi
      done
}

# Prints the greatest up-migration version directly in <dir> on the base, or 0.
# Subdirectories such as template-manager's history/ are not part of the
# catalog, so the listing is deliberately not recursive.
base_max_up_version() {
  local dir="$1"
  local files file filename version max_version=0
  files="$(git ls-tree --name-only "${SPACE_MIGRATION_GUARD_BASE}" -- "${dir}/")" || return 1
  while IFS= read -r file; do
    filename="${file##*/}"
    if [[ "${filename}" =~ ^([0-9]+)_.+\.up\.sql$ ]]; then
      version=$((10#${BASH_REMATCH[1]}))
      if ((version > max_version)); then
        max_version="${version}"
      fi
    fi
  done <<<"${files}"

  printf '%s\n' "${max_version}"
}

validate_new_postgres_migration_versions() {
  local file
  local filename
  local version_text
  local version
  local base_max_version
  local legacy_cutoff_files=()
  local invalid_timestamp_files=()
  local stale_postgres_files=()

  local additions
  base_max_version="$(base_max_up_version db/postgres)" || return 1
  additions="$(newly_added_migration_files 'db/postgres/*.sql' | sort -u)" || return 1

  while IFS= read -r file; do
    [[ -n "${file}" ]] || continue
    filename="${file##*/}"
    if [[ ! "${filename}" =~ ^([0-9]+)_.+\.(up|down)\.sql$ ]]; then
      invalid_timestamp_files+=("${file}")
      continue
    fi

    version_text="${BASH_REMATCH[1]}"
    version=$((10#${version_text}))

    if ((version <= LEGACY_MAX_VERSION)); then
      legacy_cutoff_files+=("${file}")
    fi

    if [[ ! "${filename}" =~ ${POSTGRES_TIMESTAMP_REGEX} ]]; then
      invalid_timestamp_files+=("${file}")
    fi

    if ((base_max_version > 0 && version <= base_max_version)); then
      stale_postgres_files+=("${file}")
    fi
  done <<<"${additions}"

  if ((${#legacy_cutoff_files[@]} == 0 && ${#invalid_timestamp_files[@]} == 0 && ${#stale_postgres_files[@]} == 0)); then
    return 0
  fi

  echo "ERROR: new Postgres migrations must use UTC timestamp versions." >&2
  echo "  Expected: db/postgres/YYYYMMDDHHMMSS_description.{up,down}.sql" >&2
  echo "  Example:  db/postgres/$(date -u +%Y%m%d%H%M%S)_add_example.up.sql" >&2
  echo "  Legacy cutoff: existing sequential migrations end at ${LEGACY_MAX_VERSION}; new numeric versions must be greater." >&2
  if ((base_max_version > 0)); then
    echo "  Base branch max Postgres version: ${base_max_version}; new versions must be greater to avoid out-of-order application." >&2
  fi

  if ((${#legacy_cutoff_files[@]} > 0)); then
    echo "  Newly added file(s) at or below the legacy cutoff:" >&2
    printf '    %s\n' "${legacy_cutoff_files[@]}" >&2
  fi

  if ((${#invalid_timestamp_files[@]} > 0)); then
    echo "  Newly added file(s) without a valid UTC YYYYMMDDHHMMSS timestamp:" >&2
    printf '    %s\n' "${invalid_timestamp_files[@]}" >&2
  fi

  if ((${#stale_postgres_files[@]} > 0)); then
    echo "  Newly added file(s) not newer than the base branch max Postgres version:" >&2
    printf '    %s\n' "${stale_postgres_files[@]}" >&2
  fi
  return 1
}

# Prints "<catalog> <max up version>" for each SQLite catalog on the base: every
# db/<store>/ directory except db/postgres.
base_sqlite_catalog_max_versions() {
  local dir dirs max
  dirs="$(git ls-tree -d --name-only "${SPACE_MIGRATION_GUARD_BASE}" -- db/)" || return 1
  while IFS= read -r dir; do
    [[ -n "${dir}" && "${dir}" != db/postgres ]] || continue
    max="$(base_max_up_version "${dir}")" || return 1
    printf '%s %s\n' "${dir}" "${max}"
  done <<<"${dirs}"
}

# Node-local SQLite catalogs are every other db/<store>/ directory.
# `space-db-migrator <store> down` reverts the newest applied version first,
# across the store's catalog and the shared db/common catalog when the store
# consumes it, and reverts the store's migration on a tie. A migration that
# merges at or below a version already on the base is therefore not the first
# one down reverts, so rolling back to the release before it reverts that
# release's own migration instead. A new db/common migration is compared with
# every catalog rather than only the consumers, which the migrator lists; a new
# migration elsewhere is compared with its catalog and db/common. A catalog
# absent from the base has no earlier release to roll back to and is skipped.
validate_new_sqlite_migration_versions() {
  local file
  local dir
  local filename
  local version
  local catalog_max
  local all_max=0
  local all_max_dir=""
  local threshold
  local -a new_files=()
  local -A base_max_versions=()
  local -A thresholds=()
  local -A threshold_dirs=()
  local -A not_newer_than_base_files=()
  local additions catalogs
  additions="$(newly_added_migration_files 'db/*/*.up.sql' | sort -u)" || return 1
  while IFS= read -r file; do
    [[ -n "${file}" ]] || continue
    dir="${file%/*}"
    if [[ ! "${dir}" =~ ^db/[^/]+$ ]] || [[ "${dir}" == db/postgres ]]; then
      continue
    fi
    # The directory checks above already report names without a numeric version.
    [[ "${file##*/}" =~ ^[0-9]+_.+\.up\.sql$ ]] || continue
    new_files+=("${file}")
  done <<<"${additions}"

  if ((${#new_files[@]} == 0)); then
    return 0
  fi

  catalogs="$(base_sqlite_catalog_max_versions)" || return 1
  while read -r dir catalog_max; do
    [[ -n "${dir}" ]] || continue
    base_max_versions["${dir}"]="${catalog_max}"
    if ((catalog_max > all_max)); then
      all_max="${catalog_max}"
      all_max_dir="${dir}"
    fi
  done <<<"${catalogs}"

  for dir in "${!base_max_versions[@]}"; do
    if [[ "${dir}" == db/common ]]; then
      thresholds["${dir}"]="${all_max}"
      threshold_dirs["${dir}"]="${all_max_dir}"
    elif ((${base_max_versions[db/common]:-0} > base_max_versions["${dir}"])); then
      thresholds["${dir}"]="${base_max_versions[db/common]}"
      threshold_dirs["${dir}"]=db/common
    else
      thresholds["${dir}"]="${base_max_versions["${dir}"]}"
      threshold_dirs["${dir}"]="${dir}"
    fi
  done

  for file in "${new_files[@]}"; do
    dir="${file%/*}"
    [[ -n "${thresholds["${dir}"]+set}" ]] || continue
    threshold="${thresholds["${dir}"]}"
    filename="${file##*/}"
    [[ "${filename}" =~ ^([0-9]+)_ ]]
    version=$((10#${BASH_REMATCH[1]}))
    if ((threshold > 0 && version <= threshold)); then
      not_newer_than_base_files["${dir}"]+="${file}"$'\n'
    fi
  done

  if ((${#not_newer_than_base_files[@]} == 0)); then
    return 0
  fi

  echo "ERROR: new SQLite migrations must be newer than the versions down could revert before them on the base branch." >&2
  echo "  A db/common migration must be newer than every SQLite catalog's max version;" >&2
  echo "  any other catalog's must be newer than the max of that catalog and db/common." >&2
  echo "  Renumber a migration overtaken by a newer one with a fresh UTC timestamp:" >&2
  echo "  Example:  db/<store>/$(date -u +%Y%m%d%H%M%S)_add_example.up.sql" >&2
  while IFS= read -r dir; do
    echo "  New ${dir} versions must be greater than ${thresholds["${dir}"]}, the base branch max version in ${threshold_dirs["${dir}"]}." >&2
    echo "  Newly added file(s) in ${dir} not newer than ${thresholds["${dir}"]}:" >&2
    while IFS= read -r file; do
      [[ -n "${file}" ]] && printf '    %s\n' "${file}" >&2
    done <<<"${not_newer_than_base_files["${dir}"]}"
  done < <(printf '%s\n' "${!not_newer_than_base_files[@]}" | sort)
  return 1
}

migration_dirs=()
for dir in db/*/; do
  up_files=("${dir}"*.up.sql)
  if ((${#up_files[@]} > 0)); then
    migration_dirs+=("${dir%/}")
  fi
done

if ((${#migration_dirs[@]} == 0)); then
  echo "No SQLx migration directories found under db/."
  exit 0
fi

overall_status=0

for dir in "${migration_dirs[@]}"; do
  unset version_counts version_files
  declare -A version_counts=()
  declare -A version_files=()
  invalid_names=()
  missing_down=()
  duplicate_versions=()
  up_files=("${dir}"/*.up.sql)

  for up_file in "${up_files[@]}"; do
    filename="${up_file##*/}"
    if [[ "${filename}" =~ ^([0-9]+)_.+\.up\.sql$ ]]; then
      version="${BASH_REMATCH[1]}"
      version_counts["${version}"]="$(( ${version_counts["${version}"]:-0} + 1 ))"
      version_files["${version}"]+="${up_file}"$'\n'
    else
      invalid_names+=("${up_file}")
    fi

    down_file="${up_file%.up.sql}.down.sql"
    if [[ ! -f "${down_file}" ]]; then
      missing_down+=("${down_file}")
    fi
  done

  for version in "${!version_counts[@]}"; do
    if ((version_counts["${version}"] > 1)); then
      duplicate_versions+=("${version}")
    fi
  done

  if ((${#invalid_names[@]} == 0 && ${#missing_down[@]} == 0 && ${#duplicate_versions[@]} == 0)); then
    echo "OK: ${dir} (${#up_files[@]} up migration(s))"
    continue
  fi

  overall_status=1
  echo "ERROR: ${dir} has invalid SQLx migration files:" >&2

  if ((${#duplicate_versions[@]} > 0)); then
    printf '  Duplicate version number(s): %s\n' "${duplicate_versions[*]}" >&2
    for version in "${duplicate_versions[@]}"; do
      printf '    version %s:\n' "${version}" >&2
      while IFS= read -r file; do
        [[ -n "${file}" ]] && printf '      %s\n' "${file}" >&2
      done <<<"${version_files["${version}"]}"
    done
  fi

  if ((${#missing_down[@]} > 0)); then
    echo "  Missing down migration(s):" >&2
    printf '    %s\n' "${missing_down[@]}" >&2
  fi

  if ((${#invalid_names[@]} > 0)); then
    echo "  Up migrations without a numeric_version_description.up.sql name:" >&2
    printf '    %s\n' "${invalid_names[@]}" >&2
  fi
done

if ! validate_new_postgres_migration_versions; then
  overall_status=1
fi
if ! validate_new_sqlite_migration_versions; then
  overall_status=1
fi

if ((overall_status != 0)); then
  exit "${overall_status}"
fi

echo "All SQLx migration directories passed duplicate-version, down-migration, Postgres timestamp, and SQLite version-order checks."
