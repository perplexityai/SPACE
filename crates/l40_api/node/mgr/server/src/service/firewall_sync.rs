//! `SyncFirewallRules`: node-ctl delivers this node's firewall assignment,
//! which is durably accepted and then applied to every eligible slot, or asks
//! a verification round's question, or both. The binding (`fixture`) also
//! gates each runtime launch on the accepted assignment. Only
//! `SPACE_NODEMGR_FIREWALL_RULES_SYNC_ENABLED`, on Linux, binds a node;
//! without a binding the RPC refuses after authorization and launches are
//! unchanged.

use pplx_space_host_layout::identities::user_names;
use pplx_space_uds_peer_auth::UdsPeerPrincipal;
use tonic::{Request, Response, Status};

use super::NodeManagerService;
use crate::net::SlotInfo;
use crate::proto::{SyncFirewallRulesRequest, SyncFirewallRulesResponse};

#[cfg(target_os = "linux")]
mod fixture;

#[cfg(target_os = "linux")]
pub(super) use fixture::FirewallSync;

/// Off when unset or unrecognized; read once at startup.
pub(crate) const SYNC_ENABLED_ENV: &str = "SPACE_NODEMGR_FIREWALL_RULES_SYNC_ENABLED";

/// How long a launch waits for an acceptance and the node-wide pass's apply of
/// its slot together, before its own slot's apply (`fixture`'s module doc gives
/// the full bound), and a round's census for the pass, which with its 60 s
/// sweep stays under node-ctl's 100 s question budget.
#[cfg(target_os = "linux")]
const LAUNCH_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// Node-ctl alone delivers assignments; root and the admin roles don't.
const ALLOW_FIREWALL_SYNC: &[UdsPeerPrincipal] =
    &[UdsPeerPrincipal::Service(user_names::SPACE_NODECTL)];

/// The production binding, if `raw` turns the setting on.
#[cfg(target_os = "linux")]
fn binding(raw: Option<&str>) -> Option<fixture::FirewallSyncFixture> {
    use pplx_space_host_layout::paths::NODE_MANAGER_FIREWALL_ASSIGNMENT_FILE;
    let enabled = pplx_space_env_vars::env_flag(raw, false);
    enabled.then(|| fixture::FirewallSyncFixture {
        slots: fixture::BoundSlots::All,
        assignment_path: NODE_MANAGER_FIREWALL_ASSIGNMENT_FILE.into(),
        host: crate::slot_pool::firewall_rules::live_host(),
        nft: std::sync::Arc::new(crate::firewall::rules::nft),
        wait: LAUNCH_WAIT,
        manager_epoch: pplx_space_firewall_rules_model::MILESTONE_ONE_MANAGER_EPOCH,
    })
}

impl NodeManagerService {
    /// Binds this node when `raw`, the setting's startup value, is truthy, on
    /// Linux only. The launch gate is on whenever the binding is.
    pub(crate) fn with_firewall_rules_sync(self, raw: Option<&str>) -> Self {
        #[cfg(target_os = "linux")]
        let binding = binding(raw);
        #[cfg(not(target_os = "linux"))]
        let binding: Option<()> = None;
        tracing::info!(
            setting = SYNC_ENABLED_ENV,
            raw = raw.unwrap_or("<unset>"),
            binds = binding.is_some(),
            supported = cfg!(target_os = "linux"),
            "firewall rule sync binding"
        );
        #[cfg(target_os = "linux")]
        if let Some(binding) = binding {
            return self.with_firewall_sync(binding);
        }
        self.pool.decide_firewall_sync();
        self
    }

    pub async fn sync_firewall_rules(
        &self,
        request: Request<SyncFirewallRulesRequest>,
    ) -> Result<Response<SyncFirewallRulesResponse>, Status> {
        self.authorize_peer(&request, "SyncFirewallRules", ALLOW_FIREWALL_SYNC)?;
        #[cfg(target_os = "linux")]
        if let Some(sync) = self.firewall_sync.clone() {
            return sync
                .deliver(self, request.into_inner())
                .await
                .map(Response::new);
        }
        Err(Status::failed_precondition(
            "this node has no firewall rule sync binding",
        ))
    }

    /// Runs `launch`, the dispatch that lets `lease`'s guest send, once any
    /// binding admits it; `namespace` is the entry the launcher opens.
    pub(super) async fn admit_launch<T>(
        &self,
        lease: &SlotInfo,
        namespace: &str,
        launch: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        #[cfg(target_os = "linux")]
        if let Some(sync) = &self.firewall_sync {
            return sync
                .start(&self.pool, lease, namespace.as_ref(), launch)
                .await;
        }
        let _ = (lease, namespace);
        launch.await
    }
}
