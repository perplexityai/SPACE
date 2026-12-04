# `pplx-space-volmgr-store`

Outside `test-support`, no public item returns, exposes or re-exports a
rusqlite connection, transaction, statement, row or error. The one exception,
and the other rules the node-local SQLite stores share, are in
`.agents/plugins/pplx-space/skills/space-data-store-development/references/node-local-sqlite-stores.md`:
read it before changing this crate.

volume-manager's node-local SQLite store: `volume_attachments`
(`db/volume-manager`) and the shared `jobs` table (`db/common`) in
volume-manager's own database. The database migrator
(`pplx-space-db-migrate`) migrates it with its own copy of both directories.
A change to how this crate migrates the database needs the same change there.

## Changes

- Every function that takes the store's `Connection` fails with its `Error`
  or with an error that wraps it.
- `database::open` keeps the bare `rusqlite::Connection::open`: rusqlite's
  default busy timeout and no PRAGMAs. volume-manager shares that one
  connection through `SharedConnection`, with its jobs worker too.
- A read of job rows that must run under the caller's held connection is a
  function here that forwards to the job queue's own (as `count_active_jobs`
  does) or a named census, never SQL at a call site.
