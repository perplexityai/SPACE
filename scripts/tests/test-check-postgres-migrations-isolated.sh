#!/usr/bin/env bash
set -euo pipefail

# Ignore user Git settings when creating the local fixture.
unset SPACE_MIGRATION_GUARD_BASE
export GIT_CONFIG_NOSYSTEM=1
export GIT_CONFIG_GLOBAL=/dev/null
export GIT_CONFIG_COUNT=0
unset GIT_ASKPASS SSH_ASKPASS GIT_SSH GIT_SSH_COMMAND GIT_CONFIG_PARAMETERS

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
script="${repo_root}/scripts/check-postgres-migrations-isolated.sh"
base_helper="${repo_root}/scripts/lib/migration-base.sh"
# The guard's partial-index checker runs as a pinned Bazel py_binary through a
# uv stand-in, so this test downloads neither uv nor pglast.
uv_stand_in="${repo_root}/scripts/tests/lib/uv-stand-in.sh"
export SPACE_TEST_PARTIAL_INDEX_CHECKER="${repo_root}/scripts/tests/partial_index_checker"
bootstrap_roles_path="crates/l30_storage/db/migrate/src/bootstrap_roles.rs"
postgres_bootstrap_test_path="crates/l30_storage/db/migrate/src/bootstrap_roles/tests/postgres_bootstrap_tests.rs"
postgres_bootstrap_test_with_credential_table="fn new_credential_table_is_fenced() {}"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

write_file() {
  local path="$1"
  local body="${2:-content}"

  mkdir -p "$(dirname "${path}")"
  printf '%s\n' "${body}" >"${path}"
}

append_file() {
  local path="$1"
  local body="$2"

  printf '\n%s\n' "${body}" >>"${path}"
}

rewrite_credential_tables() {
  local path="$1"
  local action="$2"
  local table="${3:-}"
  local rewritten="${path}.rewritten"

  awk -v action="${action}" -v table="${table}" '
    /^const CREDENTIAL_TABLES: &\[&str\] = &\[$/ {
      in_credential_tables = 1
      if (action == "declaration") {
        print "pub(crate) const CREDENTIAL_TABLES: &[&str] = &["
        next
      }
    }
    in_credential_tables && /^\];$/ {
      if (action == "add") {
        print "    \"" table "\","
      } else if (action == "comment") {
        print "    // " table
      } else if (action == "unclosed") {
        print "]"
        in_credential_tables = 0
        next
      }
      in_credential_tables = 0
    }
    in_credential_tables && action == "remove" \
      && $0 == "    \"" table "\"," {
      next
    }
    in_credential_tables && action == "spaces" \
      && $0 == "    \"" table "\"," {
      print $0 "  "
      next
    }
    in_credential_tables && action == "reorder" {
      if ($0 == "    \"org_master_keys\",") {
        print "    \"org_branching_keys\","
        next
      }
      if ($0 == "    \"org_branching_keys\",") {
        print "    \"org_master_keys\","
        next
      }
    }
    { print }
  ' "${path}" >"${rewritten}"
  mv "${rewritten}" "${path}"
}

rewrite_ro_column_denylist() {
  local path="$1"
  local action="$2"
  local rewritten="${path}.rewritten"

  awk -v action="${action}" '
    /^const RO_COLUMN_DENYLIST: / { in_denylist = 1 }
    in_denylist && /^\];$/ {
      if (action == "add-table") {
        print "    (\"service_keys\", &[\"key_hash\"]),"
      } else if (action == "duplicate-table") {
        print "    (\"users\", &[\"totp_secret\"]),"
      }
      in_denylist = 0
    }
    in_denylist && $0 == "    (\"users\", &[\"password_hash\"])," {
      if (action == "add-column") {
        print "    (\"users\", &[\"password_hash\", \"totp_secret\"]),"
        next
      }
      if (action == "drop-column") {
        print "    (\"users\", &[\"totp_secret\"]),"
        next
      }
      if (action == "remove-entry") {
        next
      }
    }
    in_denylist && $0 == "    (\"sessions\", &[\"token_hash\"])," \
      && action == "remove-sessions" {
      next
    }
    { print }
  ' "${path}" >"${rewritten}"
  mv "${rewritten}" "${path}"
}

run_guard() {
  local repo="$1"
  local stdout="$2"
  local stderr="$3"

  SPACE_MIGRATION_GUARD_BASE="${SPACE_MIGRATION_GUARD_BASE:-refs/remotes/origin/main}" \
    bash "${repo}/scripts/check-postgres-migrations-isolated.sh" >"${stdout}" 2>"${stderr}"
}

expect_guard_success() {
  local repo="$1"
  local name="$2"

  if ! run_guard "${repo}" "${tmp_dir}/${name}.stdout" "${tmp_dir}/${name}.stderr"; then
    echo "expected ${name} migration isolation scenario to pass" >&2
    cat "${tmp_dir}/${name}.stdout" >&2
    cat "${tmp_dir}/${name}.stderr" >&2
    exit 1
  fi
}

expect_guard_failure() {
  local repo="$1"
  local name="$2"

  set +e
  run_guard "${repo}" "${tmp_dir}/${name}.stdout" "${tmp_dir}/${name}.stderr"
  local exit_code=$?
  set -e

  if [[ "${exit_code}" -eq 0 ]]; then
    echo "expected ${name} migration isolation scenario to fail" >&2
    cat "${tmp_dir}/${name}.stdout" >&2
    cat "${tmp_dir}/${name}.stderr" >&2
    exit 1
  fi
}

commit_scenario() {
  local repo="$1"
  local name="$2"

  git -C "${repo}" add .
  git -C "${repo}" commit --quiet -m "${name}"
}

work_repo="${tmp_dir}/repo"
mkdir -p "${work_repo}/scripts/lib"
cp "${script}" "${work_repo}/scripts/check-postgres-migrations-isolated.sh"
cp "${base_helper}" "${work_repo}/scripts/lib/migration-base.sh"
cp "${repo_root}/scripts/check_postgres_partial_indexes.py" "${work_repo}/scripts/"
mkdir -p "${work_repo}/ci/scripts"
cp "${uv_stand_in}" "${tmp_dir}/uv"
chmod +x "${tmp_dir}/uv"
cat >"${work_repo}/ci/scripts/ensure-uv.sh" <<SH
#!/usr/bin/env bash
printf '%s\n' '${tmp_dir}/uv'
SH
chmod +x "${work_repo}/ci/scripts/ensure-uv.sh"
mkdir -p "${work_repo}/ci/scripts/lib"
cp "${repo_root}/ci/scripts/lib/uv-run.sh" "${work_repo}/ci/scripts/lib/"

git -C "${work_repo}" init --quiet --initial-branch=main
git -C "${work_repo}" config user.email test@example.com
git -C "${work_repo}" config user.name "Migration Isolation Test"

write_file "${work_repo}/README.md" "base"
existing_migration="db/postgres/20260622000000_existing.up.sql"
write_file "${work_repo}/${existing_migration}" $'-- Original explanation.\nSELECT \'-- original value\';'
mkdir -p "$(dirname "${work_repo}/${bootstrap_roles_path}")"
mkdir -p "$(dirname "${work_repo}/${postgres_bootstrap_test_path}")"
cp "${repo_root}/${bootstrap_roles_path}" "${work_repo}/${bootstrap_roles_path}"
cp "${repo_root}/${postgres_bootstrap_test_path}" \
  "${work_repo}/${postgres_bootstrap_test_path}"
commit_scenario "${work_repo}" "base"
base_commit="$(git -C "${work_repo}" rev-parse HEAD)"
git -C "${work_repo}" update-ref refs/remotes/origin/main HEAD

# Local tracking refs need no remote. An unavailable pin must never fall
# back to HEAD^ or turn an empty diff into success.
if SPACE_MIGRATION_GUARD_BASE=refs/heads/missing run_guard "${work_repo}" \
    "${tmp_dir}/no-base.stdout" "${tmp_dir}/no-base.stderr"; then
  echo "expected a missing comparison base to fail closed" >&2
  exit 1
fi
grep -F "cannot establish a migration comparison" "${tmp_dir}/no-base.stderr" >/dev/null

for scenario in comments sql-literal transaction-mode added deleted mixed lexer-unavailable; do
  git -C "${work_repo}" checkout --quiet -B "migration-${scenario}-plus-app" "${base_commit}"
  write_file "${work_repo}/crates/libs/example/src/lib.rs" "pub fn example() {}"
  write_file "${work_repo}/${existing_migration}" $'/* Generic explanation. */\nSELECT \'-- original value\';'
  case "${scenario}" in
    sql-literal)
      write_file "${work_repo}/${existing_migration}" "SELECT '-- changed value';"
      ;;
    transaction-mode)
      write_file "${work_repo}/${existing_migration}" $'-- no-transaction\nSELECT \'-- original value\';'
      ;;
    added)
      write_file "${work_repo}/db/postgres/20260623000000_new.up.sql" "-- New migration."
      ;;
    deleted)
      rm "${work_repo}/${existing_migration}"
      ;;
    mixed)
      write_file "${work_repo}/db/postgres/20260623000000_new.up.sql" "SELECT 2;"
      ;;
    lexer-unavailable)
      rm "${work_repo}/scripts/check_postgres_partial_indexes.py"
      ;;
  esac
  commit_scenario "${work_repo}" "migration ${scenario} plus app"
  if [[ "${scenario}" == comments ]]; then
    expect_guard_success "${work_repo}" "migration-${scenario}-plus-app"
    grep -F "Verified unchanged executable SQL and transaction mode" \
      "${tmp_dir}/migration-${scenario}-plus-app.stdout" >/dev/null
  else
    expect_guard_failure "${work_repo}" "migration-${scenario}-plus-app"
    grep -F "split Postgres migrations from runtime app changes" \
      "${tmp_dir}/migration-${scenario}-plus-app.stderr" >/dev/null
  fi
done

echo "Comment-only migration isolation scenarios passed"

git -C "${work_repo}" checkout --quiet -B migration-only "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000000_add_column.up.sql" "ALTER TABLE widgets ADD COLUMN name TEXT;"
write_file "${work_repo}/db/postgres/20260623000000_add_column.down.sql" "ALTER TABLE widgets DROP COLUMN name;"
commit_scenario "${work_repo}" "migration only"
expect_guard_success "${work_repo}" "migration-only"
grep -F "migration isolation check passed" "${tmp_dir}/migration-only.stdout" >/dev/null

git -C "${work_repo}" checkout --quiet -B app-only "${base_commit}"
write_file "${work_repo}/crates/libs/example/src/lib.rs" "pub fn example() {}"
commit_scenario "${work_repo}" "app only"
expect_guard_success "${work_repo}" "app-only"
grep -F "No Postgres migrations changed" "${tmp_dir}/app-only.stdout" >/dev/null

git -C "${work_repo}" checkout --quiet -B bootstrap-only-invalid-fence "${base_commit}"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" comment PLA-1234
commit_scenario "${work_repo}" "bootstrap only invalid fence"
expect_guard_success "${work_repo}" "bootstrap-only-invalid-fence"
grep -F "No Postgres migrations changed" \
  "${tmp_dir}/bootstrap-only-invalid-fence.stdout" >/dev/null
if [[ -s "${tmp_dir}/bootstrap-only-invalid-fence.stderr" ]]; then
  echo "expected the no-migration path not to evaluate the credential exemption" >&2
  cat "${tmp_dir}/bootstrap-only-invalid-fence.stderr" >&2
  exit 1
fi

git -C "${work_repo}" checkout --quiet -B migration-plus-credential-fence "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000008_add_credentials.up.sql" \
  "CREATE TABLE new_credential_table (id BIGINT PRIMARY KEY);"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" add new_credential_table
append_file "${work_repo}/${postgres_bootstrap_test_path}" \
  "${postgres_bootstrap_test_with_credential_table}"
commit_scenario "${work_repo}" "migration plus credential fence"
expect_guard_success "${work_repo}" "migration-plus-credential-fence"

git -C "${work_repo}" checkout --quiet -B migration-plus-arbitrary-bootstrap-role "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000009_add_credentials.up.sql" \
  "CREATE TABLE new_credential_table (id BIGINT PRIMARY KEY);"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" add new_credential_table
append_file "${work_repo}/${bootstrap_roles_path}" \
  'const BOOTSTRAP_MARKER: &str = "changed";'
commit_scenario "${work_repo}" "migration plus arbitrary bootstrap role change"
expect_guard_failure "${work_repo}" "migration-plus-arbitrary-bootstrap-role"
grep -F "${bootstrap_roles_path}" \
  "${tmp_dir}/migration-plus-arbitrary-bootstrap-role.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B credential-fence-plus-unrelated-code "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000010_add_credentials.up.sql" \
  "CREATE TABLE new_credential_table (id BIGINT PRIMARY KEY);"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" add new_credential_table
append_file "${work_repo}/${postgres_bootstrap_test_path}" \
  "${postgres_bootstrap_test_with_credential_table}"
write_file "${work_repo}/crates/libs/example/src/lib.rs" "pub fn unrelated() {}"
commit_scenario "${work_repo}" "credential fence plus unrelated code"
expect_guard_failure "${work_repo}" "credential-fence-plus-unrelated-code"
grep -F "crates/libs/example/src/lib.rs" \
  "${tmp_dir}/credential-fence-plus-unrelated-code.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-credential-removal "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000011_unrelated.up.sql" "SELECT 1;"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" remove org_master_keys
commit_scenario "${work_repo}" "migration plus credential removal"
expect_guard_failure "${work_repo}" "migration-plus-credential-removal"
grep -F "may be removed only when" \
  "${tmp_dir}/migration-plus-credential-removal.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-dropped-credential "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000012_drop_credentials.up.sql" \
  "DROP TABLE public.org_master_keys;"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" remove org_master_keys
commit_scenario "${work_repo}" "migration plus dropped credential"
expect_guard_success "${work_repo}" "migration-plus-dropped-credential"

git -C "${work_repo}" checkout --quiet -B migration-plus-down-only-drop "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000012_drop_credentials.down.sql" \
  "DROP TABLE public.org_master_keys;"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" remove org_master_keys
commit_scenario "${work_repo}" "migration plus down-only credential drop"
expect_guard_failure "${work_repo}" "migration-plus-down-only-drop"
grep -F "may be removed only when" \
  "${tmp_dir}/migration-plus-down-only-drop.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-non-standalone-drop "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000012_mixed_drop.up.sql" \
  $'DROP TABLE public.org_master_keys;\nSELECT 1;'
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" remove org_master_keys
commit_scenario "${work_repo}" "migration plus non-standalone credential drop"
expect_guard_failure "${work_repo}" "migration-plus-non-standalone-drop"
grep -F "may be removed only when" \
  "${tmp_dir}/migration-plus-non-standalone-drop.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-rewritten-bootstrap-test "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000013_add_credentials.up.sql" \
  "CREATE TABLE new_credential_table (id BIGINT PRIMARY KEY);"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" add new_credential_table
write_file "${work_repo}/${postgres_bootstrap_test_path}" "fn replacement_stub() {}"
commit_scenario "${work_repo}" "migration plus rewritten bootstrap test"
expect_guard_failure "${work_repo}" "migration-plus-rewritten-bootstrap-test"
grep -F "must remain byte-for-byte unchanged" \
  "${tmp_dir}/migration-plus-rewritten-bootstrap-test.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-bootstrap-test-only "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000014_add_credentials.up.sql" \
  "CREATE TABLE new_credential_table (id BIGINT PRIMARY KEY);"
append_file "${work_repo}/${postgres_bootstrap_test_path}" \
  "${postgres_bootstrap_test_with_credential_table}"
commit_scenario "${work_repo}" "migration plus bootstrap test only"
expect_guard_failure "${work_repo}" "migration-plus-bootstrap-test-only"
grep -F "allowed only with a valid CREDENTIAL_TABLES change" \
  "${tmp_dir}/migration-plus-bootstrap-test-only.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-shadowed-fence-test "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000023_add_credentials.up.sql" \
  "CREATE TABLE new_credential_table (id BIGINT PRIMARY KEY);"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" add new_credential_table
append_file "${work_repo}/${postgres_bootstrap_test_path}" \
  'const CREDENTIAL_TABLES: &[&str] = &[];'
commit_scenario "${work_repo}" "migration plus shadowed fence test"
expect_guard_failure "${work_repo}" "migration-plus-shadowed-fence-test"
grep -F "may not shadow or replace fence constants" \
  "${tmp_dir}/migration-plus-shadowed-fence-test.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-shadowed-retired-fence-test "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000032_add_credentials.up.sql" \
  "CREATE TABLE new_credential_table (id BIGINT PRIMARY KEY);"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" add new_credential_table
append_file "${work_repo}/${postgres_bootstrap_test_path}" \
  'const RETIRED_CREDENTIAL_TABLES: &[&str] = &[];'
commit_scenario "${work_repo}" "migration plus shadowed retired fence test"
expect_guard_failure "${work_repo}" "migration-plus-shadowed-retired-fence-test"
grep -F "may not shadow or replace fence constants" \
  "${tmp_dir}/migration-plus-shadowed-retired-fence-test.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-reordered-fence "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000015_add_credentials.up.sql" \
  "CREATE TABLE new_credential_table (id BIGINT PRIMARY KEY);"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" reorder
commit_scenario "${work_repo}" "migration plus reordered fence"
expect_guard_failure "${work_repo}" "migration-plus-reordered-fence"
grep -F "does not add or remove CREDENTIAL_TABLES entries" \
  "${tmp_dir}/migration-plus-reordered-fence.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-whitespace-fence "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000016_add_credentials.up.sql" \
  "CREATE TABLE new_credential_table (id BIGINT PRIMARY KEY);"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" spaces org_master_keys
commit_scenario "${work_repo}" "migration plus whitespace fence"
expect_guard_failure "${work_repo}" "migration-plus-whitespace-fence"
grep -F "does not add or remove CREDENTIAL_TABLES entries" \
  "${tmp_dir}/migration-plus-whitespace-fence.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-invalid-fence-body "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000017_add_credentials.up.sql" \
  "CREATE TABLE new_credential_table (id BIGINT PRIMARY KEY);"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" comment PLA-1234
commit_scenario "${work_repo}" "migration plus invalid fence body"
expect_guard_failure "${work_repo}" "migration-plus-invalid-fence-body"
grep -F "cannot verify a CREDENTIAL_TABLES-only change" \
  "${tmp_dir}/migration-plus-invalid-fence-body.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-invalid-fence-declaration "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000018_add_credentials.up.sql" \
  "CREATE TABLE new_credential_table (id BIGINT PRIMARY KEY);"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" declaration
commit_scenario "${work_repo}" "migration plus invalid fence declaration"
expect_guard_failure "${work_repo}" "migration-plus-invalid-fence-declaration"
grep -F "Keep exactly one multiline" \
  "${tmp_dir}/migration-plus-invalid-fence-declaration.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-unclosed-fence "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000019_add_credentials.up.sql" \
  "CREATE TABLE new_credential_table (id BIGINT PRIMARY KEY);"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" unclosed
commit_scenario "${work_repo}" "migration plus unclosed fence"
expect_guard_failure "${work_repo}" "migration-plus-unclosed-fence"
grep -F "cannot verify a CREDENTIAL_TABLES-only change" \
  "${tmp_dir}/migration-plus-unclosed-fence.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-duplicate-fence "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000022_add_credentials.up.sql" \
  "CREATE TABLE new_credential_table (id BIGINT PRIMARY KEY);"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" add org_master_keys
commit_scenario "${work_repo}" "migration plus duplicate fence"
expect_guard_failure "${work_repo}" "migration-plus-duplicate-fence"
grep -F "cannot verify a CREDENTIAL_TABLES-only change" \
  "${tmp_dir}/migration-plus-duplicate-fence.stderr" >/dev/null

# RO_COLUMN_DENYLIST moves in lockstep with the migration that creates or
# renames a hash/bearer column: the bootstrap-role test requires both that every
# such column is fenced and that every fenced relation exists.
git -C "${work_repo}" checkout --quiet -B migration-plus-column-denylist "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000020_add_secret.up.sql" \
  "ALTER TABLE users ADD COLUMN totp_secret TEXT;"
rewrite_ro_column_denylist "${work_repo}/${bootstrap_roles_path}" add-column
commit_scenario "${work_repo}" "migration plus column denylist"
expect_guard_success "${work_repo}" "migration-plus-column-denylist"

git -C "${work_repo}" checkout --quiet -B migration-plus-denylist-table "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000024_rename_keys.up.sql" \
  "ALTER TABLE widgets_keys RENAME TO service_keys;"
rewrite_ro_column_denylist "${work_repo}/${bootstrap_roles_path}" add-table
append_file "${work_repo}/${postgres_bootstrap_test_path}" \
  "fn renamed_key_table_is_fenced() {}"
commit_scenario "${work_repo}" "migration plus denylist table"
expect_guard_success "${work_repo}" "migration-plus-denylist-table"

git -C "${work_repo}" checkout --quiet -B migration-plus-denylist-duplicate "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000025_add_secret.up.sql" \
  "ALTER TABLE users ADD COLUMN totp_secret TEXT;"
rewrite_ro_column_denylist "${work_repo}/${bootstrap_roles_path}" duplicate-table
commit_scenario "${work_repo}" "migration plus duplicate denylist table"
expect_guard_failure "${work_repo}" "migration-plus-denylist-duplicate"
grep -F "cannot verify a CREDENTIAL_TABLES-only change" \
  "${tmp_dir}/migration-plus-denylist-duplicate.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-denylist-column-drop "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000026_add_secret.up.sql" \
  "ALTER TABLE users ADD COLUMN totp_secret TEXT;"
rewrite_ro_column_denylist "${work_repo}/${bootstrap_roles_path}" drop-column
commit_scenario "${work_repo}" "migration plus denylist column drop"
expect_guard_failure "${work_repo}" "migration-plus-denylist-column-drop"
grep -F "may not stop fencing users.password_hash" \
  "${tmp_dir}/migration-plus-denylist-column-drop.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-denylist-removal "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000027_unrelated.up.sql" "SELECT 1;"
rewrite_ro_column_denylist "${work_repo}/${bootstrap_roles_path}" remove-sessions
commit_scenario "${work_repo}" "migration plus denylist removal"
expect_guard_failure "${work_repo}" "migration-plus-denylist-removal"
grep -F "RO_COLUMN_DENYLIST entry sessions may be removed only when" \
  "${tmp_dir}/migration-plus-denylist-removal.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-dropped-denylist-view "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000028_drop_compat_view.up.sql" \
  "DROP VIEW IF EXISTS public.sessions;"
rewrite_ro_column_denylist "${work_repo}/${bootstrap_roles_path}" remove-sessions
commit_scenario "${work_repo}" "migration plus dropped denylist view"
expect_guard_success "${work_repo}" "migration-plus-dropped-denylist-view"

git -C "${work_repo}" checkout --quiet -B migration-plus-denylist-and-code "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000029_add_secret.up.sql" \
  "ALTER TABLE users ADD COLUMN totp_secret TEXT;"
rewrite_ro_column_denylist "${work_repo}/${bootstrap_roles_path}" add-column
append_file "${work_repo}/${bootstrap_roles_path}" \
  'const BOOTSTRAP_MARKER: &str = "changed";'
commit_scenario "${work_repo}" "migration plus denylist and code"
expect_guard_failure "${work_repo}" "migration-plus-denylist-and-code"
grep -F "changes content outside CREDENTIAL_TABLES entries" \
  "${tmp_dir}/migration-plus-denylist-and-code.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-sibling-bootstrap-test "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000021_add_credentials.up.sql" \
  "CREATE TABLE new_credential_table (id BIGINT PRIMARY KEY);"
rewrite_credential_tables "${work_repo}/${bootstrap_roles_path}" add new_credential_table
write_file \
  "${work_repo}/crates/l30_storage/db/migrate/src/bootstrap_roles/tests/other_postgres_test.rs" \
  "fn unrelated_test() {}"
commit_scenario "${work_repo}" "migration plus sibling bootstrap test"
expect_guard_failure "${work_repo}" "migration-plus-sibling-bootstrap-test"
grep -F "other_postgres_test.rs" \
  "${tmp_dir}/migration-plus-sibling-bootstrap-test.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-crates "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000001_add_column.up.sql" "ALTER TABLE widgets ADD COLUMN name TEXT;"
write_file "${work_repo}/crates/libs/example/src/lib.rs" "pub fn example() {}"
commit_scenario "${work_repo}" "migration plus crates"
expect_guard_failure "${work_repo}" "migration-plus-crates"
grep -F "split Postgres migrations from runtime app changes" "${tmp_dir}/migration-plus-crates.stderr" >/dev/null
grep -F "db/postgres/20260623000001_add_column.up.sql" "${tmp_dir}/migration-plus-crates.stderr" >/dev/null
grep -F "crates/libs/example/src/lib.rs" "${tmp_dir}/migration-plus-crates.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B mixed-stack "${base_commit}"
write_file "${work_repo}/crates/libs/before/src/lib.rs" "pub fn before() {}"
commit_scenario "${work_repo}" "runtime PR before migration"
write_file "${work_repo}/db/postgres/20260623000007_add_column.up.sql" "ALTER TABLE widgets ADD COLUMN name TEXT;"
commit_scenario "${work_repo}" "migration-only PR"
write_file "${work_repo}/crates/libs/after/src/lib.rs" "pub fn after() {}"
commit_scenario "${work_repo}" "runtime PR after migration"
expect_guard_failure "${work_repo}" "mixed-stack"

git -C "${work_repo}" checkout --quiet -B migration-plus-proto "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000002_add_column.up.sql" "ALTER TABLE widgets ADD COLUMN name TEXT;"
write_file "${work_repo}/proto/example.proto" "syntax = \"proto3\";"
commit_scenario "${work_repo}" "migration plus proto"
expect_guard_failure "${work_repo}" "migration-plus-proto"
grep -F "proto/example.proto" "${tmp_dir}/migration-plus-proto.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-ui "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000003_add_column.up.sql" "ALTER TABLE widgets ADD COLUMN name TEXT;"
write_file "${work_repo}/ui/package.json" "{}"
commit_scenario "${work_repo}" "migration plus ui"
expect_guard_failure "${work_repo}" "migration-plus-ui"
grep -F "ui/package.json" "${tmp_dir}/migration-plus-ui.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-docs "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000004_add_column.up.sql" "ALTER TABLE widgets ADD COLUMN name TEXT;"
write_file "${work_repo}/docs/space/migration-note.md" "docs"
commit_scenario "${work_repo}" "migration plus docs"
expect_guard_success "${work_repo}" "migration-plus-docs"

# A test fixture's schema variant travels with the migration it follows; the
# fixture crate's code and a file below the variants directory do not.
schema_variants_dir="crates/test_support/db/test/fixtures/schema-variants"
git -C "${work_repo}" checkout --quiet -B migration-plus-schema-variant "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000007_add_column.up.sql" "ALTER TABLE widgets ADD COLUMN name TEXT;"
write_file "${work_repo}/${schema_variants_dir}/example_variant.sql" "CREATE VIEW widgets_view AS SELECT name FROM widgets;"
commit_scenario "${work_repo}" "migration plus schema variant"
expect_guard_success "${work_repo}" "migration-plus-schema-variant"
grep -F "without runtime app changes" \
  "${tmp_dir}/migration-plus-schema-variant.stdout" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-nested-schema-variant "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000008_add_column.up.sql" "ALTER TABLE widgets ADD COLUMN name TEXT;"
write_file "${work_repo}/${schema_variants_dir}/nested/example_variant.sql" "SELECT 1;"
commit_scenario "${work_repo}" "migration plus nested schema variant"
expect_guard_failure "${work_repo}" "migration-plus-nested-schema-variant"
grep -F "${schema_variants_dir}/nested/example_variant.sql" \
  "${tmp_dir}/migration-plus-nested-schema-variant.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B migration-plus-schema-variant-and-fixture-code "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000009_add_column.up.sql" "ALTER TABLE widgets ADD COLUMN name TEXT;"
write_file "${work_repo}/${schema_variants_dir}/example_variant.sql" "SELECT 1;"
write_file "${work_repo}/crates/test_support/db/test/fixtures/src/lib.rs" "pub fn fixture() {}"
commit_scenario "${work_repo}" "migration plus schema variant and fixture code"
expect_guard_failure "${work_repo}" "migration-plus-schema-variant-and-fixture-code"
grep -F "crates/test_support/db/test/fixtures/src/lib.rs" \
  "${tmp_dir}/migration-plus-schema-variant-and-fixture-code.stderr" >/dev/null
if grep -F "${schema_variants_dir}/example_variant.sql" \
  "${tmp_dir}/migration-plus-schema-variant-and-fixture-code.stderr" >/dev/null; then
  echo "a schema variant must not be reported as a runtime change" >&2
  exit 1
fi

# A file directly in the variants directory that is not .sql still counts as a runtime change.
git -C "${work_repo}" checkout --quiet -B migration-plus-non-sql-schema-variant-file "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000030_add_column.up.sql" "ALTER TABLE widgets ADD COLUMN name TEXT;"
write_file "${work_repo}/${schema_variants_dir}/loader.rs" "pub fn load() {}"
commit_scenario "${work_repo}" "migration plus non-sql file in the variants directory"
expect_guard_failure "${work_repo}" "migration-plus-non-sql-schema-variant-file"
grep -F "${schema_variants_dir}/loader.rs" \
  "${tmp_dir}/migration-plus-non-sql-schema-variant-file.stderr" >/dev/null

# A runtime file moved into the variants directory beside a migration is still a
# runtime change: its old path is a deletion.
git -C "${work_repo}" checkout --quiet -B runtime-query-seed "${base_commit}"
write_file "${work_repo}/crates/example/src/queries/widgets.sql" "SELECT name FROM widgets;"
commit_scenario "${work_repo}" "runtime query seed"
git -C "${work_repo}" update-ref refs/remotes/origin/main HEAD
git -C "${work_repo}" checkout --quiet -B migration-plus-runtime-file-moved-into-variants
mkdir -p "${work_repo}/${schema_variants_dir}"
git -C "${work_repo}" mv crates/example/src/queries/widgets.sql "${schema_variants_dir}/widgets.sql"
write_file "${work_repo}/db/postgres/20260623000031_add_column.up.sql" "ALTER TABLE widgets ADD COLUMN name TEXT;"
commit_scenario "${work_repo}" "migration plus runtime file moved into the variants directory"
expect_guard_failure "${work_repo}" "migration-plus-runtime-file-moved-into-variants"
grep -F "crates/example/src/queries/widgets.sql" \
  "${tmp_dir}/migration-plus-runtime-file-moved-into-variants.stderr" >/dev/null
git -C "${work_repo}" update-ref refs/remotes/origin/main "${base_commit}"

git -C "${work_repo}" checkout --quiet -B migration-plus-guard-maintenance "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000005_add_column.up.sql" "ALTER TABLE widgets ADD COLUMN name TEXT;"
write_file "${work_repo}/scripts/check-postgres-migrations-example.sh" "#!/usr/bin/env bash"
write_file "${work_repo}/scripts/tests/test-check-postgres-migrations-example.sh" "#!/usr/bin/env bash"
write_file "${work_repo}/.buildkite/pipeline.migration-version-guard.yml" "steps: []"
commit_scenario "${work_repo}" "migration plus guard maintenance"
expect_guard_success "${work_repo}" "migration-plus-guard-maintenance"

git -C "${work_repo}" checkout --quiet -B migration-plus-deploy-script "${base_commit}"
write_file "${work_repo}/db/postgres/20260623000006_add_column.up.sql" "ALTER TABLE widgets ADD COLUMN name TEXT;"
write_file "${work_repo}/scripts/space-deploy.py" "print('deploy')"
commit_scenario "${work_repo}" "migration plus deploy script"
expect_guard_failure "${work_repo}" "migration-plus-deploy-script"
grep -F "scripts/space-deploy.py" "${tmp_dir}/migration-plus-deploy-script.stderr" >/dev/null

echo "postgres-migrations-isolated guard scenarios passed."
