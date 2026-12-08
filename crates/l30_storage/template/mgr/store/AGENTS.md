# `pplx-space-template-mgr-store`

Outside `test-support`, no public item returns, exposes or re-exports a
rusqlite connection, transaction, statement, row or error. The one exception,
and the other rules the node-local SQLite stores share, are in
`.agents/plugins/pplx-space/skills/space-data-store-development/references/node-local-sqlite-stores.md`:
read it before changing this crate.

template-manager's node-local SQLite store: every template-manager table
(`db/template-manager`) and the shared `jobs` table (`db/common`) in
template-manager's own database. The database migrator
(`pplx-space-db-migrate`) migrates it with its own copy of both directories;
a change to how this crate migrates it needs the same change there.

## Changes

- Where template-manager reports a failure of its own as a database error,
  it builds it with an `Error` constructor, so its text stays the same.
- `database::open` keeps `pplx-space-sqlite`'s default rusqlite open: the
  default busy timeout, WAL and `synchronous=NORMAL`. template-manager shares
  that one connection through `SharedConnection`, with its jobs worker too.
- No function outside `database` and the handle types opens a connection or a
  transaction. template-manager opens each transaction with
  `Transaction::immediate` and keeps its boundaries; a function whose
  statements are only correct together takes a `Transaction`.
