use pplx_space_btrfs::fd as btrfs;
mod cache_ownership;
mod clone_cleanup;
mod clone_tree;
mod config;
mod device_backing;
pub mod disk_admission;
pub mod disk_io_reservation;
mod encrypted_volume;
pub mod firewall;
pub mod lifecycle_limiter;
#[cfg(target_os = "linux")]
pub mod loop_devices;
pub mod memory_admission;
pub mod metrics;
pub mod net;
mod node_state_sync;
#[cfg(target_os = "linux")]
pub mod process_signals;
mod rootfs_dmcrypt;
mod run;
pub mod runtime_paths;
mod runtime_supervisor_client;
pub mod service;
pub mod slot_pool;
pub mod vcpu_admission;

pub use run::{DEFAULT_NODE_CONFIG_PATH, NodeMgrRunConfig, RunNodeMgrError, SERVICE_NAME, run};

use pplx_space_host_command as host_command;
pub use pplx_space_node_mgr_client::{SOCKET_PATH, connect, proto};
pub use pplx_space_node_runtime_core::{cgroup, fc_api, gateway_launch, launch, reflink_copy};
// Root copies into sandbox cache dirs, whose contents the unprivileged
// sandbox-manager can write, and into sandbox jails.
use pplx_space_nofollow_fs::contained_copy;

#[cfg(all(test, target_os = "linux"))]
mod netns_tests;
mod snapshot_request;
#[cfg(test)]
mod test_dirs;
