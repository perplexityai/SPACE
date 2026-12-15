use crate::{api::LocalApi, health::Gateway, manager::store_error, proto};
use pplx_space_local_store::policy::Target;
use pplx_space_net_common::{NetworkPolicyV1, proto as net};
use tonic::Status;

pub(super) fn target(t: &proto::NetworkPolicyTarget) -> Result<Target<'_>, Status> {
    use proto::network_policy_target::Target as Wire;
    match &t.target {
        Some(Wire::SandboxId(id)) => {
            Ok(Target::Sandbox(id.parse().map_err(|_| {
                Status::invalid_argument("invalid sandbox ID")
            })?))
        }
        Some(Wire::Template(name)) if !name.is_empty() => Ok(Target::Template(name)),
        _ => Err(Status::invalid_argument("specify a sandbox or template")),
    }
}
pub(super) fn encode(wire: &net::NetworkPolicyV1) -> Result<String, Status> {
    let policy =
        NetworkPolicyV1::try_from(wire).map_err(|e| Status::invalid_argument(e.to_string()))?;
    if !policy.egress_rules_only() {
        return Err(Status::invalid_argument(
            "local gateway supports egress rules, but not TLS interception, exemptions, or credentials",
        ));
    }
    let json =
        serde_json::to_string(&policy).map_err(|_| Status::internal("cannot encode policy"))?;
    if json.len() > 65536 {
        return Err(Status::invalid_argument("network policy exceeds 64 KiB"));
    }
    Ok(json)
}

impl LocalApi {
    async fn missing_policy(&self, t: Target<'_>) -> Status {
        if let Target::Sandbox(id) = t {
            match self.store.sandbox(id).await {
                Ok(Some(s)) if s.state != pplx_space_public_api::SandboxLifecycleState::Deleted => {
                    return Status::failed_precondition(
                        "sandbox has no managed gateway: Seatbelt and legacy VM disks do not accept network policy; use a new linux:local sandbox from a network-capable bundle",
                    );
                }
                Err(e) => return store_error(e),
                _ => (),
            }
        }
        Status::not_found("no managed network policy for this sandbox or template")
    }
    pub(super) async fn policy_view(
        &self,
        t: Target<'_>,
    ) -> Result<proto::NetworkPolicyView, Status> {
        let Some(p) = self.store.network_policy(t).await.map_err(store_error)? else {
            return Err(self.missing_policy(t).await);
        };
        let policy: NetworkPolicyV1 = serde_json::from_str(&p.policy)
            .map_err(|_| Status::internal("invalid persisted network policy"))?;
        let applied_revision = if let Target::Sandbox(id) = t
            && let Some(pid) = p.gateway_pid
            && let Some(w) = self.inventory.worker(id).await
            && matches!(*w.gateway.borrow(),Some(Gateway::Ready(live)) if live.get()==pid)
            && w.peer.gateway_child(pid)
        {
            p.gateway_revision
        } else {
            None
        };
        Ok(proto::NetworkPolicyView {
            effective: Some((&policy).into()),
            source: if p.own {
                net::NetworkPolicySource::Override
            } else {
                net::NetworkPolicySource::Template
            }
            .into(),
            desired_revision: p.revision,
            applied_revision,
        })
    }
    pub(super) async fn change_policy(
        &self,
        r: proto::SetNetworkPolicyRequest,
    ) -> Result<proto::NetworkPolicyView, Status> {
        let t = target(
            r.target
                .as_ref()
                .ok_or_else(|| Status::invalid_argument("missing target"))?,
        )?;
        use proto::set_network_policy_request::Change;
        let p = match r.change {
            Some(Change::Policy(p)) => Some(encode(&p)?),
            Some(Change::Clear(true)) if matches!(t, Target::Sandbox(_)) => None,
            _ => {
                return Err(Status::invalid_argument(
                    "set a policy or clear a sandbox override",
                ));
            }
        };
        match self.store.set_network_policy(t, p.as_deref()).await {
            Ok(()) => (),
            Err(pplx_space_local_store::StoreError::NotFound) => {
                return Err(self.missing_policy(t).await);
            }
            Err(e) => return Err(store_error(e)),
        }
        self.policy_view(t).await
    }
}
