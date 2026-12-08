# `crates/l20_domain`

What a SPACE thing is and how it is written on the wire. No I/O, except
generating an ID in its constructor and logging.

## Kinds

- **Model:** SPACE types and the rules that keep them valid, such as
  `pplx-space-cluster-id` (path `cluster/id`).
- **Protocol:** wire schemas and the conversions between them and the
  models, such as `pplx-space-sbx-mgr-protocol` (path `sbx/mgr/protocol`).
  Name a protocol `*-protocol` or `*-proto`.

## Dependencies

- Domain and Foundation crates only. A model never depends on a protocol.
- Nothing that does I/O: no package in `[rules.layers.domain_fences]`
  (`ARCHITECTURE.toml`), and no Foundation crate that requires one, such as
  `pplx-space-tokio-runtime`. tonic and prost are allowed.
- No driver (`[rules.layers.storage] drivers`) or storage helper. A type
  that a store binds or decodes gets its codec
  here, behind a feature of this crate and an optional dependency on
  `pplx-space-sql-codec`, as `pplx-space-sandbox-model`'s `sqlx` feature
  does. The store turns the feature on.

## Placement

- Does not belong: anything that awaits a socket, file, clock-driven task
  or database (`l30_storage`, `l40_api`); a generic type with no SPACE
  meaning (`l10_foundation`).
- Don't copy `pplx-space-net-common` or `pplx-space-api-route`: each holds
  model and wire code in one crate until it is split.

Ask: does it say what a SPACE thing is, or how it is written on the wire,
without doing anything?

archcheck's `layers` rule checks this as `direction`,
`domain_dependencies`, `model_protocol`, `storage_access` and
`codec_features`. "Layers", "Domain" and "Storage access" in
`crates/tools/archcheck/README.md` say how to fix each finding.
