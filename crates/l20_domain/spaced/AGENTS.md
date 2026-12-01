# The spaced protocol and update crates

The spaced crates share one wire contract, `proto/spaced`. A guest from an
older release keeps running against newer hosts; the guest-compatibility
section of `docs/versioning.md` is the policy.

- Host changes must keep accepting every guest in
  `SUPPORTED_SPACED_GUEST_VERSIONS` (`protocol/src/compatibility.rs`),
  including guests in templates and dormant snapshots. Raising the floor is
  its own change with a migration plan.
- Change `proto/spaced` additively. Keep field numbers, types and RPCs until
  every version that uses them is retired. A guest-side legacy endpoint also
  needs the minimum host version, and its marker says so, as
  `proto/spaced/bridge/guest/v1/legacy.proto` does.
- `proto/spaced/worker/v1` connects the guest service to a worker spawned
  from the explicitly selected executable. Any change to it bumps the protocol
  version the worker reports in `Ready`, which the parent checks.
- Each protocol crate's `build.rs` names the `proto/spaced` files it passes
  to the compiler.
- The host and guest services' rules are in `crates/l40_api/spaced/AGENTS.md`.
