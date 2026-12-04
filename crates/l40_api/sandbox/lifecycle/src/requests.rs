//! The lifecycle controller's create and update inputs:
//! [`CreateSandboxRequest`] with its [`FileChangeTrackingRequest`], and
//! [`UpdateSandboxRequest`] with its [`SandboxNetworkPolicyPatch`]. No route
//! reads them from a request body: the ECW create translation and the public
//! operation executors build them. The api re-exports them at their old
//! `models` paths.

use std::collections::BTreeMap;

use pplx_space_auto_lifecycle::{AutoLifecyclePolicy, SandboxAutoLifecyclePatch};
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_node_model::NodePoolName;
use pplx_space_sandbox_store::SandboxMetadata;
use pplx_space_template_model::TemplateReference;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSandboxRequest {
    pub name: Option<String>,
    pub template: Option<TemplateReference>,
    pub runtime: Option<String>,
    #[serde(default)]
    pub boot_mode: Option<String>, // "cold", "snapshot", "pool" (default: unspecified = fallthrough)
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub metadata: SandboxMetadata,
    #[serde(default)]
    pub vcpu: Option<u32>,
    #[serde(default)]
    pub memory_mib: Option<u32>,
    #[serde(default)]
    pub disk_mib: Option<u32>,
    #[serde(default)]
    pub file_changes: Option<FileChangeTrackingRequest>,
    #[serde(default)]
    pub auto_lifecycle: Option<AutoLifecyclePolicy>,
    #[serde(default)]
    pub wait_until_ready: bool,
    /// How long a `wait_until_ready` create on the Kubernetes substrate waits
    /// for its guest to answer before it returns the sandbox started but not
    /// yet command-ready, at most the substrate's own bound
    /// (`SPACE_CREATE_COMMAND_READY_TIMEOUT_SECS`). `None` waits that bound.
    /// Set by the caller; never read from a request body.
    #[serde(skip)]
    pub command_ready_wait: Option<std::time::Duration>,
    #[serde(default)]
    pub network_policy: Option<NetworkPolicyV1>,
    /// Internal-only: pin this sandbox to a named isolation node pool at create
    /// time. Honored only when `SPACE_ALLOW_SANDBOX_PLACEMENT` is on; set only
    /// via the admin surface. Not exposed on the public or ECW/E2B surfaces.
    #[serde(default)]
    pub node_pool: Option<NodePoolName>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileChangeTrackingRequest {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub roots: Vec<String>,
    #[serde(default)]
    pub include_globs: Vec<String>,
    #[serde(default)]
    pub exclude_globs: Vec<String>,
    #[serde(default)]
    pub use_default_excludes: Option<bool>,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateSandboxRequest {
    #[serde(default)]
    pub metadata: Option<SandboxMetadata>,
    #[serde(default)]
    pub vcpu: Option<u32>,
    #[serde(default)]
    pub memory_mib: Option<u32>,
    #[serde(default)]
    pub pids_max: Option<u32>,
    #[serde(default)]
    pub auto_lifecycle: Option<SandboxAutoLifecyclePatch>,
    #[serde(default)]
    pub network_policy: Option<SandboxNetworkPolicyPatch>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum SandboxNetworkPolicyPatch {
    Set { policy: NetworkPolicyV1 },
    InheritTemplateDefault,
}
