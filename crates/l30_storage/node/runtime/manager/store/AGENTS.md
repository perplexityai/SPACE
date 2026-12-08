# `pplx-space-node-runtime-manager-store`

Outside `test-support`, no public item returns, exposes or re-exports a
rusqlite connection, transaction, statement, row or error. The one exception,
and the other rules the node-local SQLite stores share, are in
`.agents/plugins/pplx-space/skills/space-data-store-development/references/node-local-sqlite-stores.md`:
read it before changing this crate.

runtime-manager's node-local SQLite store: `operation_results`
(`db/runtime-manager`) and the shared `jobs` table (`db/common`) in
`runtime-manager.db`. The database migrator (`pplx-space-db-migrate`) takes
this database's service migrations from `database::MIGRATOR` and
`database::catalog` here, so a change to either changes what it runs; it
applies `db/common` from its own copy.
