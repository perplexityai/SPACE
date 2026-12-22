# shellcheck shell=bash
# Lefthook resolves the tip once. All guards diff from the fork point, but
# version ordering must also consider migrations landed on the tip since then.
: "${SPACE_MIGRATION_GUARD_BASE:?run lefthook pre-push migration-guards or set the base commit}"
migration_fork_point() {
  git merge-base "${SPACE_MIGRATION_GUARD_BASE}" HEAD || {
    echo "ERROR: cannot establish a migration comparison with ${SPACE_MIGRATION_GUARD_BASE}; provide complete history." >&2
    return 1
  }
}
