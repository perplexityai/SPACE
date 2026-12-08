# `pplx-space-node-ctl-store`

Outside `test-support`, no public item returns, exposes or re-exports a
rusqlite connection, transaction, statement, row or error. The one exception,
and the other rules the node-local SQLite stores share, are in
`.agents/plugins/pplx-space/skills/space-data-store-development/references/node-local-sqlite-stores.md`:
read it before changing this crate.

node-ctl's node-local SQLite store: `dirty_facets`, `dirty_node_state`,
`facet_sync_overrides` and `reconciliation_status` (`db/node-ctl`) in
node-ctl's own database. The database migrator (`pplx-space-db-migrate`)
migrates it with its own copy of the `db/node-ctl` migrations; a change to
how this crate migrates the database needs the same change there.

## Changes

- An error node-ctl raises itself, such as for a poisoned lock, comes from an
  `Error` constructor (`Error::invalid_query`).
- `database::open` keeps the shared open options: the default busy timeout,
  WAL and `synchronous=NORMAL`. node-ctl shares that one connection through
  `SharedConnection`.
- A transaction node-ctl opens is a `database::Transaction`, built with the
  kind it has always used (`Transaction::deferred`); its boundaries stay with
  node-ctl.
