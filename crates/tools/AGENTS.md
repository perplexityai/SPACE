# `crates/tools`

Repository tools that are never shipped: checkers, benchmarks and harnesses
run in development or CI.

## Dependencies

- Nothing depends on a tools crate.
- A tool may depend on any layer, and on test_support crates as normal
  dependencies.

## Placement

- Belongs: `pplx-space-archcheck` (path `archcheck`), `cargo arch`;
  `pplx-space-spaced-loopback-test` (path `spaced/loopback/test`), an in-VM
  smoke of the spaced guest loopback bridge.
- Does not belong: a test double that tests depend on (`test_support`); a
  binary a deployment installs (`l50_app`).

Ask: does it run only in development or CI, and does nothing need it?

archcheck's `layers` rule checks this as `test_only`. "Layers" in
`crates/tools/archcheck/README.md` says how to fix a finding.
