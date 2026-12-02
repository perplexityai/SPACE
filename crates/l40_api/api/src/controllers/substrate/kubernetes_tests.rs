//! Tests of the Kubernetes adapter that reach code only this crate has, kept
//! beside the `Substrate` wrapper so the adapter can move into its own crate
//! without them. Each group names what keeps its tests here:
//!
//! - `cluster_admission`: the Redis-backed `ClusterSandboxAdmission` or
//!   `ClientLiveCap`.
//! - `sandbox_controller`: `SandboxController` or its helpers.
//! - `direct_substrate`: `DirectSubstrate`.
//! - `dispatch`: the `Substrate` wrapper's dispatch to the adapter.
//!
//! They build the adapter with `kubernetes::test_fixtures`.

mod cluster_admission;
mod direct_substrate;
mod dispatch;
mod sandbox_controller;
