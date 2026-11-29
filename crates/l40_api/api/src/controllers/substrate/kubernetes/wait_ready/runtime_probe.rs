use super::*;

/// Identity of the execution pod a proxy-reachability wait targets. Groups
/// the execution-row fields so `wait_for_pod_proxy_reachable`'s signature
/// stays under clippy's `too_many_arguments` ceiling as knobs are added.
#[derive(Clone, Copy)]
pub(in crate::controllers::substrate::kubernetes) struct PodProxyWaitTarget<'a> {
    pub pod_name: &'a str,
    /// Expected `metadata.uid` for the target execution when already recorded;
    /// becomes the binding's `execution_object_id` and rejects stale same-name
    /// predecessor pods on watch/poll/confirm paths (`None` when the row has
    /// not yet recorded a UID).
    pub pod_uid: Option<&'a str>,
    pub generation: i64,
}

/// Which caller phase is waiting for a sandbox pod's proxy to become reachable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::controllers::substrate::kubernetes) enum PodProxyWaitPhase {
    Create,
    CreateJoin,
    Wake,
}

impl PodProxyWaitPhase {
    pub(in crate::controllers::substrate::kubernetes) const fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::CreateJoin => "create_join",
            Self::Wake => "wake",
        }
    }

    /// Only cold-create callers (`Create` and `CreateJoin`) subscribe to
    /// retained node-level create refusals; `Wake` keeps its `pod_uid` fence
    /// without letting a retained create-time `InvalidArgument` short-circuit
    /// IP resolution of an already-created pod.
    pub(in crate::controllers::substrate::kubernetes) const fn subscribes_create_refusal(
        self,
    ) -> bool {
        matches!(self, Self::Create | Self::CreateJoin)
    }
}

impl std::fmt::Display for PodProxyWaitPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown pod proxy wait phase {0:?}")]
pub(in crate::controllers::substrate::kubernetes) struct UnknownPodProxyWaitPhase(String);

impl std::str::FromStr for PodProxyWaitPhase {
    type Err = UnknownPodProxyWaitPhase;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "create" => Ok(Self::Create),
            "create_join" => Ok(Self::CreateJoin),
            "wake" => Ok(Self::Wake),
            other => Err(UnknownPodProxyWaitPhase(other.to_owned())),
        }
    }
}

/// Whether `sandboxes` show `target`'s execution served at `pod_ip`. For a
/// kubelet-published address, a field the node does not report (an older
/// node, or a sandbox manager that has restarted since the allocation) is not
/// compared. A node-reported address is confirmed only by a node that reports
/// the target's generation, Pod UID and that address.
pub(super) fn serves_target(
    sandboxes: Vec<pplx_space_sbx_mgr_client::proto::SandboxInfo>,
    sandbox_id: SandboxId,
    target: &PodProxyWaitTarget<'_>,
    pod_ip: PodIp,
    source: PodIpSource,
) -> bool {
    let strict = source == PodIpSource::NodeReported;
    let matches = |compared: Option<bool>| compared.unwrap_or(!strict);
    let sandbox_id = sandbox_id.to_string();
    sandboxes.iter().any(|info| {
        info.sandbox_id == sandbox_id
            && matches(
                info.execution_generation
                    .map(|generation| generation == target.generation),
            )
            && match (target.pod_uid, info.pod_uid.as_deref()) {
                (Some(expected), Some(reported)) => expected == reported,
                _ => !strict,
            }
            && matches(
                info.external_address
                    .as_deref()
                    .map(|reported| PodIp::parse(reported).ok() == Some(pod_ip)),
            )
    })
}

/// `sandbox_id`'s entries as the worker behind `client` reports them, or
/// `None` when it does not answer within `wait`.
pub(in crate::controllers::substrate::kubernetes) async fn node_sandboxes(
    client: &mut crate::controllers::substrate::RuntimeClient,
    sandbox_id: SandboxId,
    wait: Duration,
) -> Option<Vec<pplx_space_sbx_mgr_client::proto::SandboxInfo>> {
    let state = timeout(
        wait,
        client.sandbox_state(pplx_space_sbx_mgr_client::proto::StateRequest {
            sandbox_ids: vec![sandbox_id.to_string()],
        }),
    )
    .await;
    match state {
        Ok(Ok(response)) => Some(response.into_inner().sandboxes),
        _ => None,
    }
}

/// What a worker's report says about `target`'s runtime there.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::controllers::substrate::kubernetes) enum RuntimeAnswer {
    /// The worker reports the target's generation and Pod UID, and `pod_ip`
    /// whenever it reports an address.
    Serves,
    /// The worker does not report the sandbox, or reports a different
    /// generation or Pod UID.
    Elsewhere,
    /// The worker reports the sandbox without its generation or Pod UID (an
    /// older node, or a sandbox manager that has restarted), or reports the
    /// target's execution at another address.
    Unconfirmed,
}

/// [`RuntimeAnswer`] for a bound pod on its assigned worker before Kubernetes
/// publishes `status.podIP`.
fn bound_pod_runtime_answer(
    sandboxes: &[pplx_space_sbx_mgr_client::proto::SandboxInfo],
    sandbox_id: SandboxId,
    target: &PodProxyWaitTarget<'_>,
) -> RuntimeAnswer {
    let sandbox_id = sandbox_id.to_string();
    let Some(info) = sandboxes.iter().find(|info| info.sandbox_id == sandbox_id) else {
        return RuntimeAnswer::Elsewhere;
    };
    let identity_differs = info
        .execution_generation
        .is_some_and(|generation| generation != target.generation)
        || info
            .pod_uid
            .as_deref()
            .zip(target.pod_uid)
            .is_some_and(|(reported, expected)| reported != expected);
    let identified =
        info.execution_generation.is_some() && info.pod_uid.is_some() && target.pod_uid.is_some();
    if identity_differs {
        RuntimeAnswer::Elsewhere
    } else if identified {
        RuntimeAnswer::Serves
    } else {
        RuntimeAnswer::Unconfirmed
    }
}

/// [`RuntimeAnswer`] for `sandboxes`. Unlike readiness ([`serves_target`]),
/// acting on a runtime that is there does not need its address reported: the
/// identity fields name the execution.
pub(in crate::controllers::substrate::kubernetes) fn runtime_answer(
    sandboxes: Vec<pplx_space_sbx_mgr_client::proto::SandboxInfo>,
    sandbox_id: SandboxId,
    target: &PodProxyWaitTarget<'_>,
    pod_ip: PodIp,
) -> RuntimeAnswer {
    match bound_pod_runtime_answer(&sandboxes, sandbox_id, target) {
        RuntimeAnswer::Serves => {
            let sandbox_id = sandbox_id.to_string();
            let address_differs = sandboxes
                .iter()
                .find(|info| info.sandbox_id == sandbox_id)
                .and_then(|info| info.external_address.as_deref())
                .is_some_and(|reported| PodIp::parse(reported).ok() != Some(pod_ip));
            if address_differs {
                RuntimeAnswer::Unconfirmed
            } else {
                RuntimeAnswer::Serves
            }
        }
        other => other,
    }
}

impl PodProxyWaitTarget<'_> {
    /// Whether `pod` is the pod this wait binds: with a target UID, only the
    /// pod that has it.
    pub(in crate::controllers::substrate::kubernetes) fn names(
        &self,
        pod: &SandboxPodView,
    ) -> bool {
        self.pod_uid.is_none_or(|uid| pod.uid() == Some(uid))
    }
}

/// The address `sandboxes` report for `sandbox_id` while its pod is `pod_uid`.
pub(super) fn node_reported_address(
    sandboxes: Vec<pplx_space_sbx_mgr_client::proto::SandboxInfo>,
    sandbox_id: SandboxId,
    generation: i64,
    pod_uid: &str,
) -> Option<PodIp> {
    let sandbox_id = sandbox_id.to_string();
    sandboxes
        .into_iter()
        .find(|info| {
            info.sandbox_id == sandbox_id
                && info.execution_generation == Some(generation)
                && info.pod_uid.as_deref() == Some(pod_uid)
        })
        .and_then(|info| PodIp::parse(info.external_address.as_deref()?).ok())
}
