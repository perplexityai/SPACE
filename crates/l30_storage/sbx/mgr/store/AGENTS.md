# `pplx-space-sbx-mgr-store`

Outside `test-support`, no public item returns, exposes or re-exports a
rusqlite connection, transaction, statement, row or error. The one exception,
and the other rules the node-local SQLite stores share, are in
`.agents/plugins/pplx-space/skills/space-data-store-development/references/node-local-sqlite-stores.md`:
read it before changing this crate.

sbx-mgr's node-local SQLite store: `sandboxes` and every other sbx-mgr table
(`db/sandbox-manager`), and the shared `jobs` table (`db/common`);
`pplx-space-sbx-mgr-migrations` embeds both directories. The database
migrator's `sandbox-manager` subcommand takes this database's name, default
path and service migrations from `db::migration::target()`, and applies
`db/common` from its own copy. CI's sbx-mgr graph guard
(`ci/scripts/check-sbxmgr-dependency-graph.sh`) rejects a normal dependency of
the migrations crate on rusqlite or `pplx-space-sqlite`; see it for what it
accepts.

## Changes

- A method that hands out a rusqlite value is declared through
  `db_private_outside_tests!` (`src/db/handle.rs`), which makes it public only
  with `test-support`.
- Code outside the store reads through `db::read` (one record or a narrow
  view of it) and `db::scan` (named many-row scans). Extend those before
  adding a public reader; the readers they consolidate are declared through
  `db_private_outside_tests!`, so only tests outside the store still call them.
- A read of job rows that must run under the caller's held connection or
  transaction goes in `db::read`, as `read::cleanup_job` and
  `read::local_artifact_upload` do.
- Write `sandboxes.state` only through `update_state_from` with an explicit
  edge, or through a named specialized writer. A new edge in
  `src/db/state_write.rs` needs a kind and a doc comment naming its writer;
  a writer that hands a row to cleanup or records its failure is a cleanup
  edge, not a lifecycle edge. Add any new disagreement with
  `can_transition_to`, with a reason, to `ALLOWLIST` in
  `src/db/tests/state_write_table.rs`. Nothing checks the table
  against the writers; the `&'static Edge` argument does that at call sites. A
  refused write must leave every row unchanged.
- `sandboxes.state` holds lifecycle states only; `cleanup_state` (`required`,
  `failed`) records a cleanup that owns the row, over the teardown transition
  its intent names. The triggers allow a cleanup only over `stopping`,
  `deleting` or `suspending`. Decide a lifecycle predicate with the generated
  `unowned_state`, which is `NULL` while a cleanup owns the row, so a cleanup
  never matches it. `state` also holds a cleanup's teardown transition: read
  it to name the stored lifecycle, or in a predicate on a lifecycle no cleanup
  can be over, as the indexed `suspended` scans do. Compare `unowned_state`
  and `cleanup_state` with `IS` or `IS NOT` where a `NULL` must not turn the
  result unknown, as under `NOT`. A write of a lifecycle state clears
  `cleanup_state`, and a cleanup write sets both in one statement; the
  triggers in `db/sandbox-manager/20261105142930_sandbox_cleanup_state.up.sql`
  reject any other shape.
- Only some child tables declare `ON DELETE CASCADE`: register a new sandbox
  child table in `delete_sandbox_child_rows` (`src/db.rs`).
- Fixtures that sbx-mgr's other test suites share live in `db::fixture` and
  `db::test_fixtures`, behind `test-support`; fixtures only this crate's tests
  use stay in the test modules.

Module moves change log targets: see "Log targets" in
`docs/rust/space-conventions.md`.
