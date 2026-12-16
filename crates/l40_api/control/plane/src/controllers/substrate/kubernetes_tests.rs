//! Tests built with this crate's `kubernetes` feature, kept beside the
//! re-export of the `Substrate` wrapper so the adapter and the wrapper can
//! live in their own crates without them. Three groups reach code only this
//! crate has:
//!
//! - `cluster_admission`: the Redis-backed `ClusterSandboxAdmission` or
//!   `ClientLiveCap`.
//! - `sandbox_controller`: `SandboxController` or its helpers.
//! - `controller_fixtures`: the fixtures `controllers::test_fixtures` seeds.
//!
//! Two reach only the wrapper and its adapters, so nothing keeps them here; a
//! later split can move them to `pplx-space-sandbox-lifecycle`:
//!
//! - `dispatch`: the `Substrate` wrapper's dispatch to the adapter.
//! - `direct_substrate`: `DirectSubstrate`, from `pplx-space-substrate-direct`.
//!
//! The Kubernetes groups build the adapter with `kubernetes::test_fixtures`.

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
