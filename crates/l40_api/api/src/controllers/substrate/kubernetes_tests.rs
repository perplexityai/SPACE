//! Tests of the Kubernetes adapter that reach code only this crate has, kept
//! beside the re-export of the `Substrate` wrapper so the adapter and the
//! wrapper can live in their own crates without them. Each group names what
//! keeps its tests here:
//!
//! - `cluster_admission`: the Redis-backed `ClusterSandboxAdmission` or
//!   `ClientLiveCap`.
//! - `sandbox_controller`: `SandboxController` or its helpers.
//! - `direct_substrate`: `DirectSubstrate`.
//! - `dispatch`: the `Substrate` wrapper's dispatch to the adapter; nothing
//!   keeps it here now that the wrapper is in `pplx-space-sandbox-lifecycle`.
//! - `controller_fixtures`: the fixtures `controllers::test_fixtures` seeds.
//!
//! They build the adapter with `kubernetes::test_fixtures`.

// Each file is named `*_tests.rs` so archcheck and the error-policy script
// read it as test code; `#[path]` keeps the module names.
#[path = "kubernetes_tests/cluster_admission_tests.rs"]
mod cluster_admission;
#[path = "kubernetes_tests/controller_fixtures_tests.rs"]
mod controller_fixtures;
#[path = "kubernetes_tests/direct_substrate_tests.rs"]
mod direct_substrate;
#[path = "kubernetes_tests/dispatch_tests.rs"]
mod dispatch;
#[path = "kubernetes_tests/sandbox_controller_tests.rs"]
mod sandbox_controller;
