#!/usr/bin/env bash
# Start one migrated Postgres template for all fixture-backed tests in a
# nextest run. Each test still clones its own isolated database from it.
#
# With --bare, start a second server with nothing applied, for tests that
# provision cluster-global roles on it themselves and so cannot share the
# first (the migrator's execution-record view pins, .config/nextest.toml).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib/test-deps.sh
source "${SCRIPT_DIR}/lib/test-deps.sh"

cleanup_when_nextest_exits() {
    local nextest_pid="$1"
    local container_id="$2"

    while kill -0 "${nextest_pid}" 2>/dev/null; do
        sleep 1
    done
    docker rm --force "${container_id}" >/dev/null 2>&1 || true
}

if [ "${1:-}" = "--cleanup-when-nextest-exits" ]; then
    cleanup_when_nextest_exits "$2" "$3"
    exit 0
fi

if [ -z "${NEXTEST_ENV:-}" ] || [ -z "${NEXTEST_RUN_ID:-}" ]; then
    echo "This script must be run as a nextest setup script" >&2
    exit 1
fi

bare=false
if [ "${1:-}" = "--bare" ]; then
    bare=true
fi

# Publish the given server to the tests, after migrating the template on it
# unless it is bare.
publish_postgres() {
    local admin_database_url="$1"
    if [ "${bare}" = true ]; then
        printf 'SPACE_TEST_BARE_POSTGRES_ADMIN_URL=%s\n' "${admin_database_url}" >>"${NEXTEST_ENV}"
        return
    fi
    local setup_binary="${CARGO_TARGET_DIR:-target}/debug/space-nextest-postgres-setup"
    if [ ! -x "${setup_binary}" ]; then
        echo "Nextest did not build ${setup_binary}" >&2
        exit 1
    fi
    # Cargo does not rebuild this binary for every run that needs it, so it
    # checks that the migrations it embedded are the ones on disk.
    "${setup_binary}" --check-migrations "${SCRIPT_DIR}/../../db/postgres" \
        "${admin_database_url}"
    printf 'SPACE_TEST_POSTGRES_ADMIN_URL=%s\n' "${admin_database_url}" >>"${NEXTEST_ENV}"
}

# The caller already runs a server for this nextest run and names it in
# SPACE_NEXTEST_POSTGRES_ADDRESS: there is no Docker daemon to start one, and
# the caller removes it. A bare server is
# never that one, which other tests share.
if [ "${bare}" = false ] && [ -n "${SPACE_NEXTEST_POSTGRES_ADDRESS:-}" ]; then
    publish_postgres "postgres://postgres@${SPACE_NEXTEST_POSTGRES_ADDRESS}/postgres?sslmode=disable"
    exit 0
fi

# A run that opted out of test dependencies (space_test_deps_required) and has
# no Docker daemon gets no shared server: the fixtures then try their own
# container, and the tests that may skip do, each with its own marker, while
# the pg_test_db fixtures, which never skip, fail. A run that requires them
# still fails here.
if ! space_test_deps_required && ! docker info >/dev/null 2>&1; then
    echo "SPACE-TEST-DEP-SKIP: postgres unavailable ($(space_test_deps_opted_out_by)):" \
        "Docker is not reachable, so this nextest run starts no shared Postgres." >&2
    exit 0
fi

nextest_pid="${PPID}"
container_id=""

cleanup_on_error() {
    if [ -n "${container_id}" ]; then
        docker rm --force "${container_id}" >/dev/null 2>&1 || true
    fi
}
trap cleanup_on_error EXIT

space_pull_docker_image "$(space_test_dependency_postgres_image)"
container_id="$(space_start_test_postgres --rm \
    --label "space.nextest.run-id=${NEXTEST_RUN_ID}" \
    --label "space.nextest.cleanup-id=${SPACE_NEXTEST_POSTGRES_CLEANUP_ID:-${NEXTEST_RUN_ID}}" \
    --publish 127.0.0.1::5432)"
space_wait_for_test_postgres "${container_id}"

postgres_port="$(docker inspect \
    --format '{{(index (index .NetworkSettings.Ports "5432/tcp") 0).HostPort}}' \
    "${container_id}")"
postgres_host="${TESTCONTAINERS_HOST_OVERRIDE:-127.0.0.1}"
admin_database_url="postgres://postgres@${postgres_host}:${postgres_port}/postgres?sslmode=disable"

# A published port is served by docker-proxy, a userspace process that copies
# every byte of every test's connection. Where this host can route to the
# container's bridge address, as on Linux and in CI, connect there instead.
# Anywhere it cannot, such as Docker Desktop, the probe fails within a second
# and the published port stays. An explicit host override always wins.
if [ -z "${TESTCONTAINERS_HOST_OVERRIDE:-}" ] && command -v timeout >/dev/null 2>&1; then
    container_ip="$(docker inspect \
        --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' \
        "${container_id}")"
    if [ -n "${container_ip}" ] &&
        timeout 1 bash -c "exec 3<>/dev/tcp/${container_ip}/5432" 2>/dev/null; then
        admin_database_url="postgres://postgres@${container_ip}:5432/postgres?sslmode=disable"
    fi
fi

publish_postgres "${admin_database_url}"

# Setup scripts finish before tests begin. A detached watcher provides the
# missing teardown hook without holding nextest's stdout/stderr pipes open.
nohup bash "$0" --cleanup-when-nextest-exits "${nextest_pid}" "${container_id}" \
    </dev/null >/dev/null 2>&1 &

trap - EXIT
