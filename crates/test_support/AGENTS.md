# `crates/test_support`

Test doubles and fixtures that several crates' tests share. A fixture that
writes one area's rows or objects for tests outside the crate that owns them
goes in that area's test-fixtures crate instead.

## Dependencies

- A crate in the stack reaches a test_support crate only through
  `[dev-dependencies]`, unless it is a test-fixtures crate, which may use one
  as a normal dependency, as a `tools` crate and another test_support crate
  may. Any other kind of crate in the stack reaches a test-fixtures crate
  only through `[dev-dependencies]` too.
- A test_support crate may depend on any layer but `tools`.

## Placement

- Belongs: `pplx-space-db-test-fixtures` (path `db/test/fixtures`), the
  PostgreSQL and Redis setup every area's tests use;
  `pplx-space-node-api-sim` (path `node/api/sim`), an in-process node API
  simulator. A crate here is test support by its directory, whatever its
  name. `pplx-space-db-test-fixtures` also holds row helpers, such as
  `insert_ready_worker_node`, `insert_suspended_sandbox` and
  `insert_uploading_snapshot`; they are there already and are not precedent
  for adding more.
- Does not belong: a fixture only one crate uses, unless it writes rows or
  objects another crate owns (keep it in that crate's tests); a fixture that
  writes one area's rows or objects for tests outside the crate that owns
  them (that area's test-fixtures crate, `<area>/test/fixtures` named
  `pplx-space-<area>-test-fixtures` in the owning crate's layer, such as
  `pplx-space-sandbox-test-fixtures` at
  `crates/l30_storage/sandbox/test/fixtures`); anything a production binary
  links.

Ask: would a deployment ever run it?

archcheck's `layers` rule checks this as `test_only`. "Layers" in
`crates/tools/archcheck/README.md` says how to fix a finding.
