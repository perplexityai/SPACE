//! The metrics sbx-mgr records. The families it shares with other services
//! are in `pplx-space-sandbox-metrics` and `pplx-space-reconcile-metrics`;
//! the `sandbox.firecracker.*` families and `sandbox.vm.diagnostics` are in
//! `pplx-space-sbx-mgr-vm-diagnostics`.

pub mod reconcile;
pub mod sandbox;
pub mod sandbox_eviction;
pub mod snapshot;
pub mod stream_presence;
