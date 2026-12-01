# `pplx-space-node-mgr-store`

Outside `test-support`, no public item returns, exposes or re-exports a
rusqlite connection, transaction, statement, row or error. The one exception,
and the other rules the node-local SQLite stores share, are in
`.agents/plugins/pplx-space/skills/space-data-store-development/references/node-local-sqlite-stores.md`:
read it before changing this crate.

node-manager's node-local SQLite store: `network_slots`, `network_pool_meta`
and `sandbox_executions` (`db/node-manager`) in node-manager's own database.
The database migrator (`pplx-space-db-migrate`) migrates it with its own copy
of the `db/node-manager` migrations; a change to how this crate migrates the
database needs the same change there.

## Changes

- `database::open` keeps `pplx_space_sqlite::open_rusqlite` with foreign
  keys enforced, and `database::open_read_only` keeps
  `SQLITE_OPEN_READ_ONLY` with a five-second busy timeout and no PRAGMAs.
  node-manager holds the one connection `open` returns behind its slot
  pool's mutex.
- `Transaction::deferred` is the only transaction node-manager opens. A
  call site that needs another kind gets its own constructor here, named for
  that kind, as `pplx-space-sbx-mgr-store`'s `Transaction::immediate` is.
