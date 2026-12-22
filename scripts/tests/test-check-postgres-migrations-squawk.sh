#!/usr/bin/env bash
set -euo pipefail

# Ignore user Git settings when creating the local fixture.
unset SPACE_MIGRATION_GUARD_BASE
export GIT_CONFIG_NOSYSTEM=1
export GIT_CONFIG_GLOBAL=/dev/null
export GIT_CONFIG_COUNT=0
unset GIT_ASKPASS SSH_ASKPASS GIT_SSH GIT_SSH_COMMAND GIT_CONFIG_PARAMETERS

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
script="${repo_root}/scripts/check-postgres-migrations-squawk.sh"
base_helper="${repo_root}/scripts/lib/migration-base.sh"
partial_index_checker="${repo_root}/scripts/check_postgres_partial_indexes.py"
fixture_dir="${repo_root}/scripts/tests/fixtures/postgres-partial-index"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

# The guard's partial-index checker runs as a pinned Bazel py_binary through a
# uv stand-in, so this test downloads neither uv nor pglast. The checker's own
# cases are //scripts/tests:test_check_postgres_partial_indexes_test.
export SPACE_TEST_PARTIAL_INDEX_CHECKER="${repo_root}/scripts/tests/partial_index_checker"
uv_bin="${tmp_dir}/uv"
cp "${repo_root}/scripts/tests/lib/uv-stand-in.sh" "${uv_bin}"
chmod +x "${uv_bin}"

write_migration_pair() {
  local repo="$1"
  local version="$2"
  local description="$3"
  local up_fixture="${4:-allow/noop.sql}"
  local down_fixture="${5:-allow/noop.sql}"

  cp "${fixture_dir}/${up_fixture}" "${repo}/db/postgres/${version}_${description}.up.sql"
  cp "${fixture_dir}/${down_fixture}" "${repo}/db/postgres/${version}_${description}.down.sql"
}

write_inline_migration_pair() {
  local repo="$1"
  local version="$2"
  local description="$3"
  local up_sql="$4"
  local down_sql="${5:-SELECT 1;}"

  printf '%s\n' "${up_sql}" >"${repo}/db/postgres/${version}_${description}.up.sql"
  printf '%s\n' "${down_sql}" >"${repo}/db/postgres/${version}_${description}.down.sql"
}

write_stub_squawk() {
  local path="$1"
  local exit_code="${2:-0}"

  cat >"${path}" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >>"${SQUAWK_ARGS_LOG}"
exit "${SQUAWK_STUB_EXIT_CODE:-0}"
SH
  chmod +x "${path}"
  SQUAWK_STUB_EXIT_CODE="${exit_code}"
  export SQUAWK_STUB_EXIT_CODE
}

run_guard() {
  local repo="$1"
  local stdout="$2"
  local stderr="$3"

  SPACE_MIGRATION_GUARD_BASE="${SPACE_MIGRATION_GUARD_BASE:-refs/remotes/origin/main}" \
    SQUAWK_BIN="${tmp_dir}/squawk-stub" \
    SQUAWK_ARGS_LOG="${tmp_dir}/squawk-args.log" \
    TEST_UV_BIN="${uv_bin}" \
    bash "${repo}/scripts/check-postgres-migrations-squawk.sh" >"${stdout}" 2>"${stderr}"
}

expect_guard_success() {
  local repo="$1"
  local name="$2"

  : >"${tmp_dir}/squawk-args.log"
  if ! run_guard "${repo}" "${tmp_dir}/${name}.stdout" "${tmp_dir}/${name}.stderr"; then
    echo "expected ${name} Squawk guard scenario to pass" >&2
    cat "${tmp_dir}/${name}.stdout" >&2
    cat "${tmp_dir}/${name}.stderr" >&2
    exit 1
  fi
}

expect_guard_failure() {
  local repo="$1"
  local name="$2"

  : >"${tmp_dir}/squawk-args.log"
  set +e
  run_guard "${repo}" "${tmp_dir}/${name}.stdout" "${tmp_dir}/${name}.stderr"
  local exit_code=$?
  set -e

  if [[ "${exit_code}" -eq 0 ]]; then
    echo "expected ${name} Squawk guard scenario to fail" >&2
    cat "${tmp_dir}/${name}.stdout" >&2
    cat "${tmp_dir}/${name}.stderr" >&2
    exit 1
  fi
}

work_repo="${tmp_dir}/repo"
mkdir -p "${work_repo}/scripts/lib" "${work_repo}/db/postgres" "${work_repo}/db/common"
cp "${script}" "${partial_index_checker}" "${work_repo}/scripts/"
cp "${base_helper}" "${work_repo}/scripts/lib/migration-base.sh"
mkdir -p "${work_repo}/ci/scripts"
cat >"${work_repo}/ci/scripts/ensure-uv.sh" <<'SH'
#!/usr/bin/env bash
printf '%s\n' "${TEST_UV_BIN:?}"
SH
chmod +x "${work_repo}/ci/scripts/ensure-uv.sh"
mkdir -p "${work_repo}/ci/scripts/lib"
cp "${repo_root}/ci/scripts/lib/uv-run.sh" "${work_repo}/ci/scripts/lib/"

git -C "${work_repo}" init --quiet --initial-branch=main
git -C "${work_repo}" config user.email test@example.com
git -C "${work_repo}" config user.name "Migration Squawk Test"

write_migration_pair "${work_repo}" "093" "baseline"
git -C "${work_repo}" add .
git -C "${work_repo}" commit --quiet -m "base migrations"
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

write_stub_squawk "${tmp_dir}/squawk-stub" 0

git -C "${work_repo}" checkout --quiet -B no-postgres-change "${base_commit}"
cp "${fixture_dir}/allow/noop.sql" "${work_repo}/db/common/001_common.up.sql"
git -C "${work_repo}" add .
git -C "${work_repo}" commit --quiet -m "common migration"
expect_guard_success "${work_repo}" "no-postgres-change"
grep -F "No changed Postgres migrations to check" "${tmp_dir}/no-postgres-change.stdout" >/dev/null
if [[ -s "${tmp_dir}/squawk-args.log" ]]; then
  echo "expected Squawk not to run when no Postgres migrations changed" >&2
  cat "${tmp_dir}/squawk-args.log" >&2
  exit 1
fi

git -C "${work_repo}" checkout --quiet -B changed-postgres "${base_commit}"
write_migration_pair "${work_repo}" "20260623000000" "changed" "allow/simple-alter.sql"
git -C "${work_repo}" add .
git -C "${work_repo}" commit --quiet -m "changed postgres migration"
expect_guard_success "${work_repo}" "changed-postgres"
grep -F "Checking changed Postgres migrations" "${tmp_dir}/changed-postgres.stdout" >/dev/null
grep -F -- "--pg-version=17.0" "${tmp_dir}/squawk-args.log" >/dev/null
grep -F -- "--assume-in-transaction" "${tmp_dir}/squawk-args.log" >/dev/null
grep -F "db/postgres/20260623000000_changed.up.sql" "${tmp_dir}/squawk-args.log" >/dev/null
if grep -F "db/postgres/20260623000000_changed.down.sql" "${tmp_dir}/squawk-args.log" >/dev/null; then
  echo "expected Squawk not to lint rollback migrations" >&2
  cat "${tmp_dir}/squawk-args.log" >&2
  exit 1
fi

git -C "${work_repo}" checkout --quiet -B uuid-v4-rejected "${base_commit}"
write_inline_migration_pair "${work_repo}" "20260623000001" "uuid_v4_rejected" \
  'ALTER TABLE widgets ALTER COLUMN id SET DEFAULT gen_random_uuid();'
git -C "${work_repo}" add .
git -C "${work_repo}" commit --quiet -m "uuid v4 default"
expect_guard_failure "${work_repo}" "uuid-v4-rejected"
grep -F "generates UUIDv4 without a justified exception" \
  "${tmp_dir}/uuid-v4-rejected.stderr" >/dev/null
grep -F "space_uuid_v7()" "${tmp_dir}/uuid-v4-rejected.stderr" >/dev/null
if [[ -s "${tmp_dir}/squawk-args.log" ]]; then
  echo "expected UUIDv4 policy failure before Squawk runs" >&2
  cat "${tmp_dir}/squawk-args.log" >&2
  exit 1
fi

git -C "${work_repo}" checkout --quiet -B uuid-v4-uppercase-rejected "${base_commit}"
write_inline_migration_pair "${work_repo}" "20260623000010" "uuid_v4_uppercase_rejected" \
  'ALTER TABLE widgets ALTER COLUMN id SET DEFAULT UUID_GENERATE_V4();'
git -C "${work_repo}" add .
git -C "${work_repo}" commit --quiet -m "uppercase uuid v4 default"
expect_guard_failure "${work_repo}" "uuid-v4-uppercase-rejected"
grep -F "generates UUIDv4 without a justified exception" \
  "${tmp_dir}/uuid-v4-uppercase-rejected.stderr" >/dev/null
if [[ -s "${tmp_dir}/squawk-args.log" ]]; then
  echo "expected uppercase UUIDv4 policy failure before Squawk runs" >&2
  cat "${tmp_dir}/squawk-args.log" >&2
  exit 1
fi

git -C "${work_repo}" checkout --quiet -B uuid-v4-empty-exception "${base_commit}"
write_inline_migration_pair "${work_repo}" "20260623000002" "uuid_v4_empty_exception" \
  'ALTER TABLE widgets ALTER COLUMN id SET DEFAULT gen_random_uuid(); /* space-allow-uuid-v4: */'
git -C "${work_repo}" add .
git -C "${work_repo}" commit --quiet -m "empty uuid v4 exception"
expect_guard_failure "${work_repo}" "uuid-v4-empty-exception"
grep -F "generates UUIDv4 without a justified exception" \
  "${tmp_dir}/uuid-v4-empty-exception.stderr" >/dev/null

git -C "${work_repo}" checkout --quiet -B uuid-v4-privacy-exception "${base_commit}"
write_inline_migration_pair "${work_repo}" "20260623000003" "uuid_v4_privacy_exception" \
  'ALTER TABLE widgets ALTER COLUMN id SET DEFAULT gen_random_uuid(); /* space-allow-uuid-v4: tenant-visible identifier must not disclose creation time */'
git -C "${work_repo}" add .
git -C "${work_repo}" commit --quiet -m "justified uuid v4 exception"
expect_guard_success "${work_repo}" "uuid-v4-privacy-exception"
grep -F "db/postgres/20260623000003_uuid_v4_privacy_exception.up.sql" \
  "${tmp_dir}/squawk-args.log" >/dev/null

git -C "${work_repo}" checkout --quiet -B squawk-failure "${base_commit}"
write_migration_pair "${work_repo}" "20260623000004" "bad" "allow/simple-alter.sql"
git -C "${work_repo}" add .
git -C "${work_repo}" commit --quiet -m "bad postgres migration"
write_stub_squawk "${tmp_dir}/squawk-stub" 27
expect_guard_failure "${work_repo}" "squawk-failure"
grep -F "db/postgres/20260623000004_bad.up.sql" "${tmp_dir}/squawk-args.log" >/dev/null

git -C "${work_repo}" checkout --quiet -B partial-index "${base_commit}"
write_migration_pair "${work_repo}" "20260623000005" "partial_index" \
  "deny/basic-partial-index.sql" \
  "deny/multiline-unique-partial-index.sql"
git -C "${work_repo}" add .
git -C "${work_repo}" commit --quiet -m "partial indexes"
write_stub_squawk "${tmp_dir}/squawk-stub" 0
expect_guard_failure "${work_repo}" "partial-index"
grep -F "idx_basic" "${tmp_dir}/partial-index.stderr" >/dev/null
grep -F "idx_unique" "${tmp_dir}/partial-index.stderr" >/dev/null
grep -F "Prefer a non-partial index or redesign the access path" "${tmp_dir}/partial-index.stderr" >/dev/null
if [[ -s "${tmp_dir}/squawk-args.log" ]]; then
  echo "expected the partial-index check to fail before Squawk runs" >&2
  cat "${tmp_dir}/squawk-args.log" >&2
  exit 1
fi

echo "postgres-migrations-squawk guard scenarios passed."
