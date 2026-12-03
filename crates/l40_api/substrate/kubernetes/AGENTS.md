# `pplx-space-substrate-kubernetes`

The Kubernetes substrate adapter, `KubernetesSubstrate`. The substrate
contract in `crates/l40_api/api/src/controllers/substrate/AGENTS.md` applies
to every change here; read it first.

## Changes

- `src/store/` calls the `l30_storage` stores' verbs; new SQL goes in the
  store that owns the rows. Map a verb's database error to `SubstrateError`
  with `DbContext::db_context`, or with `substrate_db_error` inside a typed
  error's match, so lock contention stays a 503. Warm-pool slot rows belong
  to `pplx_space_cluster_pool::WarmPoolStore`.
- `src/adapter/` implements `SubstrateAdapter`; `src/pod_ops/` holds pod
  create, read, delete, restore, wake and redrive.
- Cold create and warm-pool adoption both consume `PerSandboxSetup`
  (`src/per_sandbox_setup.rs`) by exhaustive destructure. Add per-sandbox
  setup there, not to one path.

## Tests

- Another crate's tests build a `KubernetesSubstrate` in process with
  `KubernetesSubstrate::with_seeded_caches` (`src/test_substrate.rs`) or
  `test_fixtures`, behind `test-support`, not `test-hooks`, which the test
  images turn on. Enable `test-support` only from `[dev-dependencies]`.
  `test_fixtures` names no `sqlx` and no test-support crate; a row seed that
  needs one goes in its area's test-fixtures crate.
