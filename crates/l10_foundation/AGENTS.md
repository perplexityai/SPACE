# `crates/l10_foundation`

Generic building blocks that name nothing SPACE-specific: value types, and
runtime, transport and observability plumbing.

## Kinds

- **Building block:** `pplx-space-byte-size` (path `byte/size`), byte-size
  types; `pplx-space-durations` (path `durations`), duration value types
  and parsers.
- **Storage helper:** wraps a database or object-storage driver and names
  no SPACE state, such as `pplx-space-sqlite`. `[rules.layers.storage]
  helpers` in `ARCHITECTURE.toml` lists every one; adding one is a policy
  change.
- **Codec facade:** `pplx-space-sql-codec`, which re-exports only the driver
  items a codec needs to encode and decode a value, behind features.

## Dependencies

- Other Foundation crates only.
- No driver (`[rules.layers.storage] drivers`) outside a storage helper or
  the codec facade, and no storage helper outside another storage helper.
  A type that a store binds or decodes gets its codec
  behind a feature of its own crate and an optional dependency on
  `pplx-space-sql-codec`, as `pplx-space-semver`'s `sqlx` feature does.
- These rules place the driver and the helper, not the logic that uses
  them: that logic takes its storage as a trait and stays here ("Placing
  code" in `crates/AGENTS.md`).
- A crate that requires tokio, an HTTP stack, a cloud SDK or kube (the
  packages in `[rules.layers.domain_fences]`), itself or through another
  Foundation crate, can't be used from `l20_domain`. Keep them out of a
  crate that Domain crates need.

## Placement

- Does not belong: a SPACE noun such as a sandbox, template or node, or a
  rule about one (`l20_domain`); a crate that reads or writes SPACE state
  (`l30_storage`); code that needs SPACE types and does I/O (`l40_api`).
- A part of new shared code that comes here ("Placing code" in
  `crates/AGENTS.md`) takes what its caller decides as values, such as a
  key, a quota or a timeout, and returns what happened. What a key names in
  SPACE, and which SPACE setting picks a limit or a mode, are other parts
  and stay out of this crate.
- Generic behaviour that fits a mechanism to one transport (an HTTP layer, a
  gRPC interceptor) is a part of its own: a second crate here that depends
  on the mechanism. That keeps the transport's packages out of the
  mechanism: its other users, such as a store that implements its trait,
  don't take them on, and those that `[rules.layers.domain_fences]` lists,
  such as axum and hyper, don't fence it from `l20_domain`. Don't copy the
  crates here that hold both, such as `pplx-space-grpc-rate-limiter`.
- Name a crate for what it does, not for its first caller.
- Don't copy the `pplx-space-common-*` names, which predate `crate_names`.

Ask: could another project use this crate unchanged?

archcheck's `layers` rule checks this as `direction`, `storage_access`,
`codec_features` and `domain_dependencies`. "Layers", "Storage access" and
"Domain" in `crates/tools/archcheck/README.md` say how to fix each finding.
