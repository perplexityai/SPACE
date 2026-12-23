//! Node-local sandbox lifecycle service.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::expect_used))]

pub(crate) mod activation_seal;
pub(crate) mod btrfs_via_nodemgr;
pub(crate) mod byok;
pub(crate) mod capture_record;
pub(crate) mod config;
pub(crate) mod disk_usage;
mod earlier_release_state;
pub(crate) mod gateway_capabilities;
pub(crate) mod guest_config;
mod guest_filesystem_flush;
mod inventory_budget;
mod lifecycle_metrics;
pub mod local_artifacts;
pub mod metrics;
mod net_gateway_clients;
mod node_state_sync;
pub(crate) mod retained_source;
pub(crate) mod rootfs_encryption;
pub(crate) mod route_activation_claims;
pub(crate) mod run;
mod runtime_reconciliation;
mod runtime_via_nodemgr;
pub(crate) mod sandbox_eviction;
pub mod service;
mod sidecar;
mod sidecar_env;
pub(crate) mod snapshot_encryption;
pub(crate) mod snapshot_gc;
pub mod snapshot_restore;
pub mod snapshot_scheduler;
pub(crate) mod snapshot_upload;
pub(crate) mod snapshot_upload_jobs;
pub(crate) mod template_resolver;
mod transfer_directory;
mod usage_reports;
pub(crate) mod watchdog;

pub use pplx_space_sbx_mgr_client::{SOCKET_PATH, proto};
pub(crate) use pplx_space_sbx_mgr_node_mgr_transport as node_manager_transport;
pub(crate) use pplx_space_sbx_mgr_store::auto_lifecycle_delete_receipts;
pub(crate) use pplx_space_sbx_mgr_store::{
    auto_lifecycle, db, endpoint_proof, restore_operation, state,
};
use pplx_space_sbx_mgr_vm_diagnostics::vm_diagnostics;
pub use run::{RunSbxMgrError, SERVICE_NAME, SbxMgrExtensions, SbxMgrRunConfig, run, run_with};
