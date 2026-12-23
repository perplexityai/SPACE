# Substrate task detail

The substrate contract, the rules every change to substrate code follows, is
in `crates/l40_api/api/src/controllers/substrate/AGENTS.md`. Read it first.
This reference adds what one task needs; each heading says when to read it.
Paths are relative to that crate's `src/` (`routes/`, `controllers/`) unless
they name a crate.

## Writing or running a substrate test

"Tests" in the contract file says which behavior to test on both substrates.
The helpers:

Kubernetes runs through a `Substrate::from_kubernetes` built with the
`kubernetes::test_fixtures` helpers (`substrate_with_store` and its variants,
behind the adapter's `test-support`), as
`routes/public/sandboxes/admission_test_fixture.rs` does. Direct runs through
`crate::test_support::direct_substrate` with a `SimWorkerHarness` worker, as
`controllers/sandbox/lifecycle/characterization_tests.rs` does. Tests of Direct
itself, under `crates/l40_api/substrate/direct/src/`, use the fixtures in
`crates/l40_api/substrate/direct/src/tests.rs`. Adapter tests in
`crates/l40_api/substrate/kubernetes/src/` use the apiserver double in its
`test_fixtures.rs` and the node-api double in
`pplx_space_node_api_sim::scripted_worker`, as
`adapter_characterization_tests/` does; they run with
`cargo test -p pplx-space-substrate-kubernetes`.

The `Substrate` wrapper's own tests, under
`crates/l40_api/sandbox/lifecycle/src/substrate/`, run with
`cargo test -p pplx-space-sandbox-lifecycle`. Without `--features kubernetes`
that skips two of them (`create_wait_preserves_node_work_only_on_timeout`
and `a_contended_node_group_catalog_read_is_retryable`) and runs only the
Direct case of two more (`node_drain_capability_matches_set_node_schedulability`
and `node_addressing_names_the_field_endpoint_resolution_reads`).

api's `controllers/substrate/kubernetes_tests/`, beside the re-export of the
wrapper, holds the Kubernetes tests that reach code only `pplx-space-api` has
(cluster admission, `SandboxController`, `controllers::test_fixtures`), and
two groups that reach only the wrapper and its adapters (`dispatch`, and
`direct_substrate` on Direct). They compile only with api's `kubernetes`
feature: CI's Bazel `//crates/l40_api/api:unit_test` target enables it, but
`cargo test -p pplx-space-api` silently skips them.

api's and the lifecycle crate's dev-dependencies on the adapter mean every
test build of either crate compiles the adapter and turns on the substrate
core's and placement's `kubernetes` features, even without the crate's own.
Only a lib build without `kubernetes`, such as
`cargo check -p pplx-space-api --lib --no-default-features` or
`cargo check -p pplx-space-sandbox-lifecycle --lib`, shows that crate's
Direct-only build.

## Testing Kubernetes pod rendering

Kubernetes pod rendering is owned by `pplx_space_sandbox_pod`.
Keep broad, human-readable golden snapshots for the shared pod shapes there
rather than in controller-specific tests, so reviewers can compare on-demand,
restore, and pooled manifests in one place.

Keep narrow tests only for behavior that is hard to express clearly in the broad
YAML contract test.

## Adding an operation to the adapter trait

The contract has the rules for when an operation belongs on the adapter and
when it may have a default. Also:

Every `SubstrateAdapter` operation needs its arm in `impl SubstrateAdapter
for Substrate`, even one with a default: that impl denies
`clippy::missing_trait_methods`.

## Adding a gap row

A row gives what is refused, its effect, who owns closing it, and the change
that removes it, in the table's columns: `Refused or missing`,
`Effect today`, `Owner`, `Removed by`.

## Building or debugging which substrate a process runs

`Substrate::from_env_with_lifecycle` returns Kubernetes only when built with
the `kubernetes` feature and `SPACE_K8S_CONTROL_PLANE` is truthy; an unset,
false or unrecognized value selects Direct, and a Kubernetes init failure is
an error, not a fallback. Shipped images and Kind enable the feature; a plain
`cargo build -p pplx-space-api-svc` does not.

## Adding code the archcheck rules count, or fixing their findings

The contract names these `pattern_ratchet` rules (`ARCHITECTURE.toml`) and
says what `kubernetes_access` and `capability_identity` count.
`capability_identity` skips the two files that hold the `capabilities()`
implementations whole: `crates/l40_api/substrate/direct/src/lib.rs` and
`crates/l40_api/substrate/kubernetes/src/adapter/substrate_adapter.rs`.

For the Direct tables, their store (`pplx-space-direct-store`) and
`pplx-space-direct-coordinator`: archcheck's `pattern_ratchet.direct_tables`
fails a new use, or a new mention of the store's or the coordinator's crate,
outside `crates/l40_api/substrate/direct/src/`, the store, the coordinator and
a storage crate's `direct` module (`src/direct.rs`, `src/direct/`); its
baseline lists today's.

`pattern_ratchet.substrate_literals`: "Substrate values are bound parameters"
in `docs/rust/space-conventions.md` says what it catches, and the rule's
comment lists what it misses. `crates/tools/archcheck/README.md` says how a
`pattern_ratchet` rule counts lines and how its baseline changes.

## Reading a sandbox pod

"Sandbox Pod Reads" in the contract file has the rule. Also:

Uncached reads and create responses return the same view. Annotation and
label reads go through `SandboxPodKey`, which is also the set of keys the
conversion keeps.

## Changing retry, lease or recovery code inside an adapter

The core logic that still lives in the adapters, which the contract calls
debt: Direct's worker and restore-candidate retries and its restore lease,
and Kubernetes' restore leases, started recovery and redrive.
