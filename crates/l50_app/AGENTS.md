# `crates/l50_app`

Thin mains that compose API crates into a binary: a service's `*-svc` or a
`*-cli`. "Service binaries" in `docs/rust/space-conventions.md` says what a
thin main holds.

## Dependencies

- API, Domain and Foundation crates.
- Never another app: what two apps share moves into an API crate.
- Never an `l30_storage` crate: an app goes through the API crate that owns
  the state. Existing exception: `pplx-space-db-migrator`, which applies
  every store's migrations through `pplx-space-db-migrate`
  (`[rules.layers.allowed_edges]` in `ARCHITECTURE.toml`).
- No driver, storage helper or codec facade, and no feature of another
  crate that reaches a driver: an app uses the API crate that owns the
  state.

## Placement

- Belongs: `pplx-space-api-svc` (path `api/svc`, binary `space-api-svc`);
  `pplx-space-admin-cli` (path `admin/cli`).
- Does not belong: the service itself, its configuration resolution or its
  tests (`l40_api`); code two apps share (an API crate).

Ask: is this only the seam between a process and a library?

archcheck's `layers` rule checks this as `direction`, `storage_access` and
`codec_features`.
"Layers" and "Storage access" in `crates/tools/archcheck/README.md` say how
to fix each finding.
