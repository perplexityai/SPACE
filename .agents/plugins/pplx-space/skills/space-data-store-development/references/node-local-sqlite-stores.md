# Node-local SQLite stores

Rules shared by the stores that each own one node service's SQLite database;
each store's `AGENTS.md` adds its own.

## Who opens the database

- Outside tests, a service opens, migrates and queries its database only
  through its store.
- The database migrator (`pplx-space-db-migrate`) also opens each one, in the
  subcommand named for it, to apply, revert, reset or report its migrations.
  It embeds its own copy of the service migrations for build-manager,
  node-ctl, node-manager, template-manager and volume-manager, and of the
  shared `db/common` schema for every database that carries it; a change to
  how a store migrates any of these needs the same change in the migrator.
  It takes runtime-manager's service migrations and sandbox-manager's
  migration target from those stores, so a change to either changes what it
  runs.
- Tests may seed and inspect the database directly, because archcheck's
  `storage_access` does not check dev-dependencies.

## Public surface

- Outside the `test-support` feature, no public item may return, expose or
  re-export a rusqlite connection, transaction, statement, row or error
  value. The one exception is the rusqlite errors that `FromSql` and `ToSql`
  impls return by design; do not widen it.
- Callers name the store's own handle types and its `Error`, whose rusqlite
  values are never public outside `test-support`. `Error`'s `Display` and
  `source` stay rusqlite's, unchanged.
- `SKILL.md` allows no sqlx type in a store's public surface. The existing
  exception is the migration catalog (`sqlx::migrate::Migrator`), public in
  the node-manager, runtime-manager, sandbox-manager, template-manager and
  volume-manager stores for the database migrator and schema-building tests.
  It is not precedent for any other sqlx type.
- Per `SKILL.md`, verbs and record columns arrive only with their first
  caller; here that also covers a handle method, a constructor, a worker
  method and a re-export.

## Job queue

For the stores whose database holds the shared `jobs` table: build-manager,
runtime-manager, sandbox-manager, template-manager and volume-manager.

- The service reaches the job queue's worker only through the store's
  `JobWorker`. A worker operation the service does not call yet is a new
  forwarding method there that returns the worker's value or future
  unchanged. Never re-export `BackgroundWorker`.
- In the build-manager, runtime-manager, template-manager and
  volume-manager stores, re-export from the jobs module only job items that
  run no SQL and that the service names, and list each in that module's doc.
