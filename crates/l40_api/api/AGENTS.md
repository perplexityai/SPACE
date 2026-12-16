# `pplx-space-api`

Before changing either substrate, adding a substrate operation, or changing
shared code that depends on the substrate (`capabilities()`, `as_kubernetes()`,
`managed_by()`) or names a Direct-only table, read
`src/controllers/substrate/AGENTS.md`.

## Changes

- New SQL goes in the `l30_storage` store that owns the rows, not in this
  crate; a statement still here is debt, not precedent.
- The Kubernetes adapter is `pplx-space-substrate-kubernetes`
  (`crates/l40_api/substrate/kubernetes`), which `controllers::substrate`
  re-exports as `kubernetes`; its `AGENTS.md` holds the adapter's rules.
- Native `/v1` operations come from the `pplx_space_public_api::routes`
  manifest. The JSON baselines in
  `crates/l40_api/control/plane/src/routes/public_docs/compatibility/` are
  compatibility floors, not snapshots to refresh; each newly stable surface
  adds its own baseline.
- ECW handlers live in `src/routes/e2b/` and translate at the HTTP boundary.

## Tests

- `AppState::from_pool` and the `from_env` constructors read process env.
  Test a parser through its explicit-input form where one exists
  (`from_environment`; pass `TestEnv` where it takes an `Environment`). Use
  `enter_test_process` only for tests that need the process-env constructors.
- Point clients a test must not use at a closed port with a short acquire
  timeout, not a default port the host may serve.
- Build a `KubernetesSubstrate` in a test with the adapter's
  `test_fixtures` and `KubernetesSubstrate::with_seeded_caches`, which
  `pplx-space-substrate-kubernetes`'s `test-support` feature exposes; this
  crate's `test-support` forwards it. Enable either only from
  `[dev-dependencies]`.
