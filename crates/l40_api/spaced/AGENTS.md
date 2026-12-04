# The spaced host and guest crates

`crates/l20_domain/spaced/AGENTS.md` has the rules for changing the wire
contract, `proto/spaced` (additive changes, guest-side legacy endpoints and
their minimum host version, the worker protocol version), and for raising
the supported-guest floor. The guest-compatibility section of
`docs/versioning.md` is the policy.

## Changes

- Host changes must keep accepting every guest in
  `SUPPORTED_SPACED_GUEST_VERSIONS`
  (`crates/l20_domain/spaced/protocol/src/compatibility.rs`), including guests in
  templates and dormant snapshots.
- A feature that needs a newer guest answers older ones with
  `guest_capability_unsupported_status` (`crates/l10_foundation/guest/capability`,
  imported from `pplx_space_guest_capability`).
- Host fallbacks to legacy guest RPCs fall back only on `Unimplemented`; a
  transport failure never switches protocol or repeats a started stream
  (`crates/l40_api/spaced/host/server/src/compat.rs`). Mark each legacy path with
  `SPACED_COMPAT_REMOVE_WHEN_MIN_GUEST_<version>`.
- New spaced-host RPCs on the host listener are authorized by UDS peer (root
  or the sbx-mgr account) in `HostAuthorizationLayer`. New bridge-host RPCs,
  which the guest calls, call `authorize_bridge_host_peer` and keep the
  service's message-size cap.
- A telemetry-only guest dependency goes behind a non-default feature:
  release images build the guest binaries in their own `cargo build` with no
  features (`docker/Dockerfile.rust-build-common`). A service-wiring
  dependency goes behind `service-entrypoint`, which `spaced-svc` enables.

## Tests

- `SpacedHostServiceConfig::default()` and `SpacedHostService::new` use the
  production sockets; a test sets every path.
