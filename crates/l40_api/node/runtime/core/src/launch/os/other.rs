use serde::{Deserialize, Serialize};
use std::net::SocketAddr;

/// Return true only if the current process at `pid` still appears to belong to `sandbox_id`.
///
/// This is intentionally checked immediately before signaling long-lived sandbox
/// processes. PIDs can be reaped and reused between a liveness check and a later
/// kill, so callers must not rely on an earlier ownership check.
pub fn pid_belongs_to_sandbox(pid: u32, sandbox_id: &str) -> bool {
    let cgroup_path = format!("/proc/{pid}/cgroup");
    if std::fs::read_to_string(&cgroup_path)
        .map(|contents| contents.contains(sandbox_id))
        .unwrap_or(false)
    {
        return true;
    }

    let cmdline_path = format!("/proc/{pid}/cmdline");
    std::fs::read(&cmdline_path)
        .map(|contents| {
            contents
                .split(|byte| *byte == 0)
                .any(|part| part == sandbox_id.as_bytes())
        })
        .unwrap_or(false)
}

/// Socket to create in the child process before dropping privileges.
/// Used for TPROXY sockets that require `CAP_NET_ADMIN` (IP_TRANSPARENT).
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PreExecSocket {
    /// Address to bind (e.g., "0.0.0.0:15001")
    pub bind_addr: SocketAddr,
    /// TCP (true) or UDP (false)
    pub tcp: bool,
    /// Set IP_TRANSPARENT (required for TPROXY)
    pub transparent: bool,
    /// Set IP_RECVORIGDSTADDR (for recovering original destination)
    pub recvorigdstaddr: bool,
    /// CLI arg name to pass the FD number (e.g., "--tcp-fd")
    pub fd_arg: String,
    /// An already-bound socket the launcher inherited for this entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inherited_fd: Option<i32>,
}

#[derive(Deserialize, Serialize)]
pub struct SidecarLauncherConfig {
    pub ns_path: String,
    pub program: String,
    pub args: Vec<String>,
    pub env: std::collections::HashMap<String, String>,
    pub uid: u32,
    pub gid: u32,
    pub cgroup_path: String,
    pub pre_exec_sockets: Vec<PreExecSocket>,
    pub grant_cap_net_admin: bool,
}

pub struct PreparedSidecarLaunch;

pub struct JailerLaunch<'a> {
    pub sandbox_id: &'a str,
    pub jailer: crate::launch::JailerExecutable<'a>,
    pub firecracker_bin: &'a str,
    pub chroot_base_dir: &'a str,
    pub ns_path: &'a str,
    pub uid: u32,
    pub gid: u32,
    pub fc_config_path: &'a str,
    pub fc_log_path: &'a str,
    pub fc_metrics_path: &'a str,
    pub fc_console_path: &'a str,
    pub cgroup_limits: &'a crate::cgroup::CgroupLimits,
    /// How long the jailer may run before it is killed and the launch fails.
    pub jailer_start_timeout: std::time::Duration,
}

pub fn launch_via_jailer(_config: JailerLaunch<'_>) -> Result<u32, String> {
    Err("launch_via_jailer is only supported on Linux".to_string())
}

pub fn prepare_sidecar_launch(
    _config: SidecarLauncherConfig,
) -> Result<PreparedSidecarLaunch, String> {
    Err("sidecar launcher is only supported on Linux".to_string())
}

impl PreparedSidecarLaunch {
    pub fn exec(self) -> Result<(), String> {
        Err("sidecar launcher is only supported on Linux".to_string())
    }
}
