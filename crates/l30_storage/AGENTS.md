# `crates/l30_storage`

Database and object-storage reads and writes, in two kinds. New code that
reads or writes SPACE state in either goes in a store here. The
`space-data-store-development` skill owns the store boundary and when to add
a coordinator. Beside them sit the test-fixtures crates that tests use to
write one area's rows or objects.

**Stores** (`<area>/store`, `pplx-space-<area>-store`) own their tables or
objects and hold all of their SQL; every statement writes only the store's
own tables, except where a `[rules.layers.state.co_writers]` grant allows
another store's table. Every other crate here but a test-fixtures crate is a
store, whatever its name. Each is private to the crates that own its state
(`[rules.layers.store_users]` in `ARCHITECTURE.toml`). A store depends on
Domain and Foundation crates, and on another store only when that store
lists it as a user or is in `[rules.layers] storage_handles`
(`pplx-space-postgres-pool`), which needs no entry; never on a coordinator.

- Belongs: `pplx-space-sandbox-store` (path `sandbox/store`), the
  control-plane `sandboxes` rows; `pplx-space-sbx-mgr-store` (path
  `sbx/mgr/store`), sbx-mgr's node-local SQLite database.
- A store declares the tables it owns in its `Cargo.toml`
  (`[package.metadata.space.state]`), and declares a new table before the
  migration that creates it lands (`db/README.md`).
- A store's library root never re-exports its driver.

Ask: does it read and write one owner's tables or objects, and nothing else?

**Coordinators** (`<area>/coordinator`, `pplx-space-<area>-coordinator`) run
one transaction across two or more stores. A coordinator owns no tables
(no `[package.metadata.space.state]`), holds no SQL and depends on no
driver, storage helper or codec facade (`[rules.layers.storage]` in
`ARCHITECTURE.toml`): only Domain crates, other Foundation crates, the
stores that list it as a user, and the `[rules.layers] storage_handles`
crates, such as `pplx-space-postgres-pool`, which need no entry. It runs
each store's verb, in the caller's open transaction when the split statement
is one step of it and otherwise in one it opens, for that store's own rows,
keeps which rows change together and in what lock order, and documents that
lock order. It takes the caller's decision as input. The services that use
it are listed in `[rules.layers.coordinator_users]`, as store users are.

Ask: does it keep two or more stores' rows consistent in one transaction,
owning no tables and holding no SQL?

- Does not belong, in either kind: the decision about what to write and
  when (`l40_api`); a driver wrapper that names nothing SPACE-specific
  (`l10_foundation`).

**Test-fixtures crates** (`<area>/test/fixtures`,
`pplx-space-<area>-test-fixtures`) hold fixtures that write one area's rows
or objects for tests outside the crate that owns them, beside that area's
store. archcheck checks one as test support: any other kind of crate in the
stack reaches it only through `[dev-dependencies]`; it builds only a
library; it declares no state and needs no `store_users` entry; it depends
only on `l30_storage`, Domain, Foundation and `test_support` crates, the
last as normal dependencies too. A crate named `*-fixtures` without `-test`
is a store.

- Belongs: `pplx-space-sandbox-test-fixtures` (path `sandbox/test/fixtures`),
  raw `sandboxes` and `sandbox_k8s_executions` writes for states no store
  verb can produce from a test, and the Kubernetes seeds through those verbs
  that two crates' tests share; `pplx-space-node-test-fixtures` (path
  `node/test/fixtures`), Kubernetes worker nodes registered through the
  node-registration store's writer; `pplx-space-snapshot-test-fixtures`
  (path `snapshot/test/fixtures`), raw snapshot-catalog writes for states no
  snapshot-store verb can produce from a test, one module per reason;
  `pplx-space-public-operation-test-fixtures` (path
  `public/operation/test/fixtures`), raw `public_operations` and
  `public_idempotency_records` writes for time passing and another
  release's statements; `pplx-space-template-test-fixtures` (path
  `template/test/fixtures`), raw writes of the template and template-release
  stores' tables for time passing and another release's rows.
- Does not belong: a fixture only the owning crate's tests use (those
  tests); test doubles and fixtures that are not one area's rows or objects
  (`test_support`, as `pplx-space-db-test-fixtures` holds the database setup
  every area's tests use).

archcheck's `layers` rule checks this as `direction`, `test_only`,
`store_edges`, `coordinators`, `coordinator_edges`, `driver_reexports`,
`storage_access`, `codec_features` and the `state` checks. "Layers",
"Coordinators", "Storage access" and "State ownership" in
`crates/tools/archcheck/README.md` say how to fix each finding.
