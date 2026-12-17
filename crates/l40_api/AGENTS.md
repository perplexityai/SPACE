# `crates/l40_api`

What happens when a request, tick or job arrives: use cases and their entry
points (handlers, loops, sweepers, jobs).

## Kinds

- **Service library:** the service itself, with its configuration
  resolution and its tests, such as `pplx-space-sbx-mgr` (path
  `sbx/mgr/server`). A service takes the `server` leaf when its client
  would nest inside it.
- **Client:** a service's `*-client`, such as `pplx-space-sbx-mgr-client`
  (path `sbx/mgr/client`).
- **Shared library:** what several services need, or one capability worth
  its own crate, such as `pplx-space-rpc-auth` (path `rpc/auth`).

## Dependencies

- API, Domain and Foundation crates.
- A store or coordinator only when it lists this crate as a user
  (`[rules.layers.store_users]` and `[rules.layers.coordinator_users]` in
  `ARCHITECTURE.toml`). A crate joins a store's list when it owns that
  state; the entry is a policy change, which `policy_changed` reports. A
  crate that only needs the data uses the owner's API.
- Don't add a library to a store's list to reach a backend for logic that
  names nothing SPACE-specific. That logic goes to `l10_foundation` behind
  a trait ("Placing code" in `crates/AGENTS.md`).
- A client depends only on Domain, Foundation and other clients, never on
  its own service or a store.
- No database or object-storage driver, storage helper or codec facade.
  Don't copy the crates that `[layers.storage_access]` in
  `architecture-baseline.toml` still lists, such as `pplx-space-api`.
- The store, client and driver rules don't apply to `[dev-dependencies]`.

## Placement

- Does not belong: `main`, flag parsing beyond the service's config
  (`l50_app`); SQL, and calls to a database or object-storage driver or a
  storage helper (`l30_storage`); wire schemas shared by a server and its
  client (`l20_domain`); a crate, or code a second crate needs, that names
  nothing SPACE-specific (`l10_foundation`).
- "API services" in the `space-rust-development` skill says which service
  owns a new background loop.

## Every crate here

- Tests follow "Privileged tests and the CI host" in
  `docs/rust/space-conventions.md`.
- Module moves change log targets and `sql!` locators: see "Log targets" in
  `docs/rust/space-conventions.md`.

Ask: does it decide what happens when a request, tick or job arrives?

archcheck's `layers` rule checks this as `direction`, `clients`,
`store_edges`, `coordinator_edges`, `storage_access` and `codec_features`.
"Layers" and "Storage access" in `crates/tools/archcheck/README.md` say how
to fix each finding.
