# `crates/test_support`

Test doubles and fixtures that several crates' tests share.

## Dependencies

- A layer crate reaches a test_support crate only through
  `[dev-dependencies]`; a `tools` crate may use one as a normal dependency.
- A test_support crate may depend on any layer but `tools`.

## Placement

- Belongs: `pplx-space-db-test-fixtures` (path `db/test/fixtures`), the
  PostgreSQL and Redis fixtures; `pplx-space-node-api-sim` (path
  `node/api/sim`), an in-process node API simulator;
  `pplx-space-sandbox-fixtures` (path `sandbox/fixtures`), raw `sandboxes`
  and `sandbox_k8s_executions` writes for states no store verb can produce
  from a test.
- Does not belong: a fixture only one crate uses (keep it in that crate's
  tests); anything a production binary links.

Ask: would a deployment ever run it?

archcheck's `layers` rule checks this as `test_only`. "Layers" in
`crates/tools/archcheck/README.md` says how to fix a finding.
