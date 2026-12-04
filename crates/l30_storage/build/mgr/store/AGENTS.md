# `pplx-space-build-mgr-store`

Outside `test-support`, no public item returns, exposes or re-exports a
rusqlite connection, transaction, statement, row or error. The one exception,
and the other rules the node-local SQLite stores share, are in
`.agents/plugins/pplx-space/skills/space-data-store-development/references/node-local-sqlite-stores.md`:
read it before changing this crate.

build-manager's node-local SQLite store: `build_job_results`
(`db/build-manager`) and the shared `jobs` table (`db/common`) in
build-manager's own database. build-manager does not migrate it: the
database migrator (`pplx-space-db-migrate`) does, with its own copy of both
directories.

## Changes

- `database::open` keeps build-manager's open: `rusqlite::Connection::open`,
  a 30 second busy timeout, then one `execute_batch` that sets
  `journal_mode=WAL`, `synchronous=NORMAL` and `foreign_keys=ON`, in that
  order. build-manager shares that one connection through
  `SharedConnection`, with its jobs worker too.
