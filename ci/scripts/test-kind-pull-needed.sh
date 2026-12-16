#!/usr/bin/env bash
# Regression test for ci/scripts/kind-pull-needed.sh against the real path list.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
selector="${repo_root}/ci/scripts/kind-pull-needed.sh"
tmp_dir="$(mktemp -d)"
trap 'rm -rf "${tmp_dir}"' EXIT

fixture="${tmp_dir}/repo"
git init -q -b main "${fixture}"
git -C "${fixture}" config user.name test
git -C "${fixture}" config user.email test@example.com
git -C "${fixture}" commit -q --allow-empty -m base
base="$(git -C "${fixture}" rev-parse HEAD)"

# Build GitHub's synthetic merge of a one-commit PR that touches $@, and leave
# it checked out. Prints the PR head.
synthetic_merge() {
    git -C "${fixture}" checkout -q --detach "${base}"
    local path
    for path in "$@"; do
        mkdir -p "${fixture}/$(dirname "${path}")"
        printf 'change\n' >"${fixture}/${path}"
        git -C "${fixture}" add -- "${path}"
    done
    git -C "${fixture}" commit -q -m pr
    local head
    head="$(git -C "${fixture}" rev-parse HEAD)"
    # A base commit the PR does not contain, as when main moved on.
    git -C "${fixture}" checkout -q --detach "${base}"
    mkdir -p "${fixture}/space_smoke"
    printf 'landed\n' >"${fixture}/space_smoke/landed-on-main.py"
    git -C "${fixture}" add space_smoke/landed-on-main.py
    git -C "${fixture}" commit -q -m main-moved
    git -C "${fixture}" merge -q --no-ff --no-edit "${head}" >/dev/null
    printf '%s\n' "${head}"
}

assert_needed() {
    local expected="$1"
    shift
    local head actual
    head="$(synthetic_merge "$@")"
    actual="$(cd "${fixture}" && env -u GITHUB_ACTIONS bash "${selector}" "${head}" 2>"${tmp_dir}/stderr")"
    if [[ "${actual}" != "${expected}" ]]; then
        echo "$*: expected ${expected}, got ${actual}" >&2
        cat "${tmp_dir}/stderr" >&2
        exit 1
    fi
}

# Directory globs cross directories; file globs stay in one. Each `false`
# below matches its entry's prefix, so a selector without glob magic, where
# `*` also crosses `/`, would answer `true`.
assert_needed true space_smoke/adapters.py
assert_needed true crates/l40_api/build/mgr/engine/src/deep/nested.rs
assert_needed true crates/l40_api/oci/guest/bundle/src/install.rs
assert_needed true crates/l10_foundation/root/command/src/lib.rs
assert_needed true crates/l10_foundation/oci/registry/src/ecr_auth.rs
assert_needed true crates/l50_app/cluster/controller/svc/src/main.rs
assert_needed true crates/l40_api/cluster/controller/server/src/leader_election.rs
assert_needed true crates/l10_foundation/kube/leader/election/src/lib.rs
assert_needed true crates/l40_api/internal/api/server/src/template_builds.rs
assert_needed true shim/telemetry_export.go
assert_needed true docs/unrelated.md crates/l40_api/template/mgr/server/src/volume.rs
assert_needed true .github/workflows/pull-ci.yml
# The spaced transport and protocol crates run in every sandbox.
assert_needed true crates/l40_api/spaced/client/src/retry_policy.rs
assert_needed true crates/l20_domain/spaced/protocol/src/lib.rs
# So does the guest's O_DIRECT upload writer, outside the spaced paths.
assert_needed true crates/l10_foundation/upload/writer/src/lib.rs
# And the guest's file watcher and its shared RPC statuses, beside guest execution.
assert_needed true crates/l40_api/spaced/guest/file/watch/src/lib.rs
assert_needed true crates/l40_api/spaced/guest/rpc/status/src/lib.rs
assert_needed false crates/l40_api/internal/api/server/src/template_x/nested.rs
assert_needed false shim/telemetry/nested.go
assert_needed false scripts/tests/smoke-kind-x/nested.sh
# Every fixture's base also gains a space_smoke file the PR does not contain,
# so these also prove base-side changes are not counted as the PR's.
assert_needed false docs/unrelated.md
assert_needed false crates/l40_api/template/mgr/server/src/service.rs

# Test-only files under a listed path select nothing, at any depth: a sibling
# test module, a module's tests/ directory, a crate's integration tests, insta
# snapshots, benchmarks, and helpers named for the tests they serve.
assert_needed false crates/l30_storage/x/src/tests.rs
assert_needed false crates/l30_storage/x/src/queue_gc_tests.rs
assert_needed false crates/l30_storage/x/src/foo/tests/bar.rs
assert_needed false crates/l30_storage/x/tests/published_state.rs
assert_needed false crates/l30_storage/x/src/snapshots/x__tests__row.snap
assert_needed false crates/l30_storage/x/benches/scan.rs
assert_needed false crates/l30_storage/x/src/k8s/ownership_test_fixture.rs
assert_needed false crates/l30_storage/x/src/db/pg_test_support.rs
assert_needed false crates/l40_api/api/src/routes/admin/test_fixtures.rs
assert_needed false crates/l40_api/cluster/controller/server/src/lifecycle_writer_test_support.rs
assert_needed false crates/l30_storage/x/src/tests.rs crates/l30_storage/x/src/foo_tests.rs \
    crates/l40_api/cluster/controller/server/src/gc/tests.rs
# The placement list excludes them too.
SPACE_KIND_PULL_PATHS="${repo_root}/ci/kind-placement-paths.txt" \
    assert_needed false crates/l40_api/cluster/controller/server/src/warm_pool/tests.rs
SPACE_KIND_PULL_PATHS="${repo_root}/ci/kind-placement-paths.txt" \
    assert_needed true crates/l40_api/cluster/controller/server/src/warm_pool/probe.rs
# So does the console list.
SPACE_KIND_PULL_PATHS="${repo_root}/ci/kind-console-paths.txt" \
    assert_needed false crates/l40_api/api/src/routes/admin/nodes/tests.rs
SPACE_KIND_PULL_PATHS="${repo_root}/ci/kind-console-paths.txt" \
    assert_needed true crates/l40_api/api/src/routes/admin/nodes.rs
SPACE_KIND_PULL_PATHS="${repo_root}/ci/kind-console-paths.txt" \
    assert_needed false crates/l40_api/api/src/routes/admin/test_fixtures.rs
# The placement list follows cluster admission's activation bucket into the
# Redis limiter helper and the sandbox admission store.
SPACE_KIND_PULL_PATHS="${repo_root}/ci/kind-placement-paths.txt" \
    assert_needed true crates/l10_foundation/redis/limiter/src/token_bucket.lua
SPACE_KIND_PULL_PATHS="${repo_root}/ci/kind-placement-paths.txt" \
    assert_needed true crates/l30_storage/sandbox/admission/store/src/activation.rs
# And cluster admission itself into the sandbox admission crate.
SPACE_KIND_PULL_PATHS="${repo_root}/ci/kind-placement-paths.txt" \
    assert_needed true crates/l40_api/sandbox/admission/src/cluster_admission/mod.rs
# An exclusion applies wherever it stands, trailing comment and all.
printf '%s\n' '!crates/**/tests.rs # test modules' 'crates/l30_storage/**' >"${tmp_dir}/exclusion-first.txt"
SPACE_KIND_PULL_PATHS="${tmp_dir}/exclusion-first.txt" \
    assert_needed false crates/l30_storage/x/src/tests.rs
SPACE_KIND_PULL_PATHS="${tmp_dir}/exclusion-first.txt" \
    assert_needed true crates/l30_storage/x/src/lib.rs
# A production file beside them still selects the smoke, and only it is named.
assert_needed true crates/l30_storage/x/src/tests.rs crates/l30_storage/x/src/lib.rs
if grep -qF "tests.rs" "${tmp_dir}/stderr"; then
    echo "an excluded file must not be named as requiring the smoke" >&2
    exit 1
fi
# Names a test file only contains, and the test support that features can
# compile into a release build, stay selected.
assert_needed true crates/l30_storage/x/src/attests.rs
assert_needed true crates/l30_storage/x/src/tests_support.rs
assert_needed true crates/l30_storage/x/src/test_support.rs
assert_needed true crates/l30_storage/x/src/test_support/x.rs
assert_needed true crates/l30_storage/x/src/snapshots/restore.rs
# test_support.rs is not excluded: here, in the sandbox store, a test-support
# feature compiles it into the library, which the exclusion check rejects.
assert_needed true crates/l30_storage/sandbox/store/src/test_support.rs
# So is every test_fixtures.rs but the two `#[cfg(test)]` ones in
# crates/l40_api/api, for the same reason: the Kubernetes adapter's builds
# behind a test-support feature.
assert_needed true crates/l30_storage/sbx/mgr/store/src/db/test_fixtures.rs
SPACE_KIND_PULL_PATHS="${repo_root}/ci/kind-placement-paths.txt" \
    assert_needed true crates/l40_api/substrate/kubernetes/src/test_fixtures.rs
# Only Rust files under tests/ and benches/ are excluded: a build script or an
# image can read a fixture there, and dep-info would not show it.
assert_needed true crates/l30_storage/x/tests/fixtures/x.json
assert_needed true crates/l30_storage/x/benches/data/rows.csv
# The Kind suite's own tests are the suite.
assert_needed true space_smoke/tests/x.py

# A draft defers the smoke unless it opted in, which Pull CI's gate fails; a
# PR that needs no Kind stays `false` either way.
SPACE_KIND_PULL_DRAFT=true assert_needed deferred space_smoke/adapters.py
grep -qF "marked ready for review" "${tmp_dir}/stderr" || {
    echo "a deferred draft must say why" >&2
    exit 1
}
SPACE_KIND_PULL_DRAFT=true SPACE_KIND_PULL_OPT_IN=true assert_needed true space_smoke/adapters.py
SPACE_KIND_PULL_DRAFT=false assert_needed true space_smoke/adapters.py
SPACE_KIND_PULL_DRAFT=true SPACE_KIND_PULL_OPT_IN=true assert_needed false docs/unrelated.md
SPACE_KIND_PULL_DRAFT=true assert_needed false docs/unrelated.md
SPACE_KIND_PULL_DRAFT=true assert_needed false crates/l30_storage/x/src/tests.rs \
    crates/l30_storage/x/src/snapshots/x__tests__row.snap
# The label's force runs the smoke when no listed path changed, draft or not;
# opting in alone does not.
SPACE_KIND_PULL_FORCE=true assert_needed true docs/unrelated.md
grep -qF "No path in kind-pull-paths.txt changed; the kind-smoke label requires the smoke anyway" "${tmp_dir}/stderr" || {
    echo "a forced selection must say why" >&2
    exit 1
}
SPACE_KIND_PULL_DRAFT=true SPACE_KIND_PULL_OPT_IN=true SPACE_KIND_PULL_FORCE=true \
    assert_needed true crates/l40_api/template/mgr/server/src/service.rs
SPACE_KIND_PULL_FORCE=false assert_needed false docs/unrelated.md
SPACE_KIND_PULL_FORCE=true assert_needed true crates/l30_storage/x/src/tests.rs
# A forced draft that changes a listed path runs it too, rather than defer.
SPACE_KIND_PULL_DRAFT=true SPACE_KIND_PULL_FORCE=true assert_needed true space_smoke/adapters.py

# Run a command in the fixture; it must fail with $1 on stderr, so an unrelated
# crash cannot pass for a refusal.
assert_refused() {
    local message="$1" description="$2"
    shift 2
    if (cd "${fixture}" && "$@" >/dev/null 2>"${tmp_dir}/stderr"); then
        echo "expected ${description} to fail" >&2
        exit 1
    fi
    if ! grep -qF -- "${message}" "${tmp_dir}/stderr"; then
        echo "expected ${description} to fail with: ${message}" >&2
        cat "${tmp_dir}/stderr" >&2
        exit 1
    fi
}

# A checkout that is not the merge of the named head must fail, not answer.
guard="requires the synthetic merge of the expected PR head"
head="$(synthetic_merge space_smoke/adapters.py)"
moved="$(git -C "${fixture}" rev-parse HEAD^1)"
assert_refused "${guard}" "an unrelated PR head" bash "${selector}" "${base}"
assert_refused "${guard}" "the merge's base parent as PR head" bash "${selector}" "${moved}"
git -C "${fixture}" checkout -q --detach "${head}"
assert_refused "${guard}" "a non-merge checkout" bash "${selector}" "${head}"
# The same two parents in the wrong order: the PR head first.
git -C "${fixture}" merge -q --no-ff --no-edit "${moved}" >/dev/null
assert_refused "${guard}" "a merge with its parents swapped" bash "${selector}" "${head}"
assert_refused "usage:" "a missing PR head" bash "${selector}"

# An empty path list must fail rather than select nothing.
printf '# nothing\n\n' >"${tmp_dir}/empty-paths.txt"
head="$(synthetic_merge space_smoke/adapters.py)"
assert_refused "lists no paths" "an empty path list" \
    env SPACE_KIND_PULL_PATHS="${tmp_dir}/empty-paths.txt" bash "${selector}" "${head}"
# So must one with only exclusions, which git would read as every other path.
printf '!crates/**/tests.rs\n' >"${tmp_dir}/exclusions-only.txt"
assert_refused "lists no paths" "a path list of exclusions only" \
    env SPACE_KIND_PULL_PATHS="${tmp_dir}/exclusions-only.txt" bash "${selector}" "${head}"

# A flag that is neither true nor false fails rather than guessing.
head="$(synthetic_merge space_smoke/adapters.py)"
assert_refused "SPACE_KIND_PULL_DRAFT must be true or false" "a malformed draft flag" \
    env SPACE_KIND_PULL_DRAFT=yes bash "${selector}" "${head}"
assert_refused "SPACE_KIND_PULL_OPT_IN must be true or false" "a malformed opt-in flag" \
    env SPACE_KIND_PULL_OPT_IN=1 bash "${selector}" "${head}"
assert_refused "SPACE_KIND_PULL_FORCE must be true or false" "a malformed force flag" \
    env SPACE_KIND_PULL_FORCE=on bash "${selector}" "${head}"

# The merge queue's form: an entry's merge group against its base_sha, tree to
# tree. Build the group of a one-commit entry that touches $@, on top of an
# entry ahead of it that changed a Kind path, and leave it checked out. Prints
# the base: the entry ahead.
merge_group() {
    git -C "${fixture}" checkout -q --detach "${base}"
    mkdir -p "${fixture}/space_smoke"
    printf 'ahead\n' >"${fixture}/space_smoke/entry-ahead.py"
    git -C "${fixture}" add space_smoke/entry-ahead.py
    git -C "${fixture}" commit -q -m entry-ahead
    local ahead path
    ahead="$(git -C "${fixture}" rev-parse HEAD)"
    for path in "$@"; do
        mkdir -p "${fixture}/$(dirname "${path}")"
        printf 'change\n' >"${fixture}/${path}"
        git -C "${fixture}" add -- "${path}"
    done
    git -C "${fixture}" commit -q -m entry
    printf '%s\n' "${ahead}"
}

assert_merge_group_needed() {
    local expected="$1"
    shift
    local group_base actual
    group_base="$(merge_group "$@")"
    actual="$(cd "${fixture}" && env -u GITHUB_ACTIONS bash "${selector}" --merge-group-base "${group_base}" 2>"${tmp_dir}/stderr")"
    if [[ "${actual}" != "${expected}" ]]; then
        echo "merge group $*: expected ${expected}, got ${actual}" >&2
        cat "${tmp_dir}/stderr" >&2
        exit 1
    fi
}

assert_merge_group_needed true space_smoke/adapters.py
assert_merge_group_needed true docs/unrelated.md crates/l40_api/template/mgr/server/src/volume.rs
# The entry ahead changed a Kind path; this entry's own change does not.
assert_merge_group_needed false docs/unrelated.md
assert_merge_group_needed false crates/l30_storage/x/src/tests.rs
SPACE_KIND_PULL_PATHS="${repo_root}/ci/kind-placement-paths.txt" \
    assert_merge_group_needed true crates/l40_api/cluster/controller/server/src/warm_pool/probe.rs
SPACE_KIND_PULL_PATHS="${repo_root}/ci/kind-placement-paths.txt" \
    assert_merge_group_needed false docs/unrelated.md
# A queued pull request is not a draft and the event has no labels: neither
# flag defers or forces a merge group.
SPACE_KIND_PULL_DRAFT=true assert_merge_group_needed true space_smoke/adapters.py
SPACE_KIND_PULL_FORCE=true assert_merge_group_needed false docs/unrelated.md

# A shallow checkout of the group fetches the base it lacks.
git -C "${fixture}" config uploadpack.allowAnySHA1InWant true
group_base="$(merge_group space_smoke/adapters.py)"
git -c advice.detachedHead=false clone -q --depth=1 "file://${fixture}" "${tmp_dir}/shallow"
if git -C "${tmp_dir}/shallow" cat-file -e "${group_base}^{commit}" 2>/dev/null; then
    echo "the shallow fixture must not already hold the merge-group base" >&2
    exit 1
fi
actual="$(cd "${tmp_dir}/shallow" && bash "${selector}" --merge-group-base "${group_base}" 2>"${tmp_dir}/stderr")"
if [[ "${actual}" != true ]]; then
    echo "a shallow merge group: expected true, got ${actual}" >&2
    cat "${tmp_dir}/stderr" >&2
    exit 1
fi
group_base="$(merge_group docs/unrelated.md)"
rm -rf "${tmp_dir}/shallow"
git -c advice.detachedHead=false clone -q --depth=1 "file://${fixture}" "${tmp_dir}/shallow"
actual="$(cd "${tmp_dir}/shallow" && bash "${selector}" --merge-group-base "${group_base}" 2>"${tmp_dir}/stderr")"
if [[ "${actual}" != false ]]; then
    echo "a shallow merge group without a Kind path: expected false, got ${actual}" >&2
    cat "${tmp_dir}/stderr" >&2
    exit 1
fi

# A base the selector cannot read, or one that is the group itself, runs the
# smoke rather than reading as "no change".
merge_group docs/unrelated.md >/dev/null
for unusable in 0123456789012345678901234567890123456789 HEAD; do
    actual="$(cd "${fixture}" && bash "${selector}" --merge-group-base "${unusable}" 2>"${tmp_dir}/stderr")"
    if [[ "${actual}" != true ]] || ! grep -qF "running the Kind smoke" "${tmp_dir}/stderr"; then
        echo "merge-group base ${unusable}: expected true with a reason, got ${actual}" >&2
        cat "${tmp_dir}/stderr" >&2
        exit 1
    fi
done
assert_refused "usage:" "a missing merge-group base" bash "${selector}" --merge-group-base
assert_refused "usage:" "an extra merge-group argument" bash "${selector}" --merge-group-base "${base}" extra

echo "kind-pull-needed: ok"
