//! The steps the pass-through guest RPC handlers share: the peer and route
//! token before the handler's own checks, and the wake or lookup after them.

use super::*;
use crate::service::activation_support::grpc_timeout_budget;
use crate::service::auth_lookup::SpaceApiBridgeRouteAuthorization;

/// Which peers may call a pass-through guest RPC, and how the handler reaches
/// its sandbox.
#[derive(Clone, Copy, Debug)]
pub(in crate::service) enum GuestWake {
    /// Observer peers. The sandbox must already be started: nothing wakes it.
    None,
    /// Operator peers; the sandbox is woken for read-only guest activity.
    ReadOnly,
    /// Operator peers; the sandbox is woken for authorized guest activity.
    Mutating,
}

/// A guest RPC whose peer and route token were accepted, before the handler's
/// own checks.
pub(in crate::service) struct GuestRoute<'a> {
    rpc: SpacedRpc,
    wake: GuestWake,
    sandbox_id: &'a str,
    route_auth: SpaceApiBridgeRouteAuthorization,
    wake_budget: Option<Duration>,
}

impl SandboxManagerService {
    /// Authorizes the peer for `rpc`, reads the timeout budget a wake gets,
    /// and prepares the route token for `sandbox_id`.
    pub(in crate::service) fn guest_route<'a, T>(
        &self,
        request: &Request<T>,
        rpc: SpacedRpc,
        wake: GuestWake,
        sandbox_id: &'a str,
    ) -> Result<GuestRoute<'a>, Status> {
        let allowed = match wake {
            GuestWake::None => ALLOW_SANDBOX_OBSERVER,
            GuestWake::ReadOnly | GuestWake::Mutating => ALLOW_SANDBOX_OPERATOR,
        };
        self.authorize_peer(request, rpc.as_str(), allowed)?;
        let wake_budget = match wake {
            GuestWake::None => None,
            GuestWake::ReadOnly | GuestWake::Mutating => grpc_timeout_budget(request),
        };
        let route_auth = self.prepare_space_api_bridge(request, sandbox_id, rpc)?;
        Ok(GuestRoute {
            rpc,
            wake,
            sandbox_id,
            route_auth,
            wake_budget,
        })
    }

    /// Wakes the route's sandbox, or for [`GuestWake::None`] looks up the
    /// started one, and returns it with the route authorization, which the
    /// handler checks against it.
    pub(in crate::service) async fn guest_sandbox(
        &self,
        route: GuestRoute<'_>,
    ) -> Result<(SpaceApiBridgeRouteAuthorization, crate::db::SandboxRow), Status> {
        let GuestRoute {
            rpc,
            wake,
            sandbox_id,
            route_auth,
            wake_budget,
        } = route;
        let sandbox = match wake {
            GuestWake::None => self.lookup_started_sandbox(sandbox_id)?,
            GuestWake::ReadOnly => {
                self.ensure_active_for_read_only_guest_activity(
                    Some(route_auth.clone()),
                    sandbox_id,
                    true,
                    wake_budget,
                    GuestActivityKind::Access,
                    rpc.as_str(),
                )
                .await?
            }
            GuestWake::Mutating => {
                self.ensure_active_for_authorized_guest_activity(
                    &route_auth,
                    sandbox_id,
                    true,
                    wake_budget,
                    GuestActivityKind::Access,
                )
                .await?
            }
        };
        Ok((route_auth, sandbox))
    }
}
