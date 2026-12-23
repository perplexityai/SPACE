#!/usr/bin/env bash
# Stands in for uv in the Postgres migration guard tests.
#
# The guards run scripts/check_postgres_partial_indexes.py through
# ci/scripts/lib/uv-run.sh, which calls
#   uv sync --offline --quiet --script <checker>      (prepare its environment)
#   uv run [--offline] --script <checker> [args...]   (run it)
# This runs the checker as //scripts/tests:partial_index_checker instead, a
# py_binary of the same source whose pglast is pinned in
# bazel/requirements_test.txt, so the tests need neither uv's download nor PyPI. Any other uv call fails the test, so a
# guard that starts using uv some other way is noticed here.
#
# SPACE_TEST_PARTIAL_INDEX_CHECKER is the py_binary's path.
set -euo pipefail

checker="${SPACE_TEST_PARTIAL_INDEX_CHECKER:?}"

case "${1:-}" in
  sync)
    exit 0
    ;;
  run)
    shift
    while [[ $# -gt 0 && "$1" == --* ]]; do
      shift
    done
    if [[ "${1:-}" != */check_postgres_partial_indexes.py ]]; then
      echo "uv stand-in: unexpected script: ${1:-<none>}" >&2
      exit 2
    fi
    # Like uv, fail when the guard's copy of the checker is missing.
    if [[ ! -f "$1" ]]; then
      echo "uv stand-in: no such script: $1" >&2
      exit 2
    fi
    shift
    exec "${checker}" "$@"
    ;;
esac

echo "uv stand-in: unsupported call: uv $*" >&2
exit 2
