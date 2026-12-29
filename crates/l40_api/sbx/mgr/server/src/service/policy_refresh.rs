//! A refresh of a sandbox's network policy, asked of node-ctl when a Start
//! or reused Create names a policy other than the one the sandbox holds.
//!
//! The caller's reference can name a policy the cluster has written but
//! node-ctl hasn't brought here yet. Rather than leaving the sandbox to the
//! next scheduled pass, node-ctl is asked to read it now, so a retry of the
//! same request can find it. A Start that restores a sandbox new to this
//! node asks as the snapshot starts downloading, so the policy can arrive
//! before the Start compares it. The request is best effort: it never
//! changes the answer to the comparison that sent it. One request per sandbox is
//! in flight at a time, and node-ctl doesn't queue a sandbox's refresh again
//! while one is waiting. Nothing is asked for a sandbox whose stored policy
//! authority is local, since the store keeps a cluster write off such a row,
//! or for an orphaned sandbox. A refusal that arrives after node-ctl
//! has read the policy but before its answer reaches Sandbox Manager sends
//! nothing, since the earlier request is still in flight; the next refusal
//! or node-ctl's scheduled pass covers it.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures_util::future::BoxFuture;
use pplx_space_sandbox_model::SandboxId;
use tokio_util::task::TaskTracker;
use tonic::Status;

/// How long one request, connection included, may take.
const REFRESH_TIMEOUT: Duration = Duration::from_secs(2);

/// Sends one sandbox's refresh request to node-ctl.
pub(crate) type SendRefresh =
    Arc<dyn Fn(SandboxId) -> BoxFuture<'static, Result<(), Status>> + Send + Sync>;

/// Refresh requests for sandboxes whose held policy didn't match a caller's
/// reference.
#[derive(Clone)]
pub(crate) struct PolicyRefresh {
    in_flight: Arc<Mutex<BTreeSet<SandboxId>>>,
    send: SendRefresh,
    tracker: TaskTracker,
}

impl PolicyRefresh {
    /// Requests sent to node-ctl, on `tracker`.
    pub(crate) fn new(tracker: TaskTracker) -> Self {
        Self::with_sender(tracker, Arc::new(|id| Box::pin(send_to_node_ctl(id))))
    }

    /// Requests sent with `send`, on `tracker`.
    pub(crate) fn with_sender(tracker: TaskTracker, send: SendRefresh) -> Self {
        Self {
            in_flight: Arc::default(),
            send,
            tracker,
        }
    }

    /// Asks for `sandbox`'s policy to be refreshed when `refusal` is a
    /// caller's reference that didn't match the policy it holds. Nothing is
    /// sent for an orphaned sandbox, for a sandbox whose stored policy
    /// authority is local (its own local override, or a row created
    /// inheriting a local template default), or while a request for the
    /// sandbox is already in flight. The authority rule mirrors the store,
    /// which skips a cluster write to a row stored under local authority,
    /// so the two stay in step. Returns without waiting; a failed or late
    /// request is logged and changes nothing else.
    pub(crate) fn after_refusal(&self, refusal: &Status, sandbox: &crate::db::SandboxRow) {
        if !pplx_space_sbx_mgr_client::is_policy_ref_mismatch(refusal)
            || sandbox.network_policy_authority == crate::db::PolicyAuthority::Local
            || super::auth_lookup::sandbox_is_orphaned(sandbox)
        {
            return;
        }
        let Ok(sandbox_id) = sandbox.id.parse::<SandboxId>() else {
            return;
        };
        let Some(in_flight) = InFlight::claim(&self.in_flight, sandbox_id) else {
            return;
        };
        let send = (self.send)(sandbox_id);
        self.tracker.spawn(async move {
            let _in_flight = in_flight;
            match tokio::time::timeout(REFRESH_TIMEOUT, send).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::warn!(
                    sandbox_id = %sandbox_id,
                    %error,
                    "node-ctl refused or failed a network policy refresh after a policy reference mismatch"
                ),
                Err(_elapsed) => tracing::warn!(
                    sandbox_id = %sandbox_id,
                    timeout_ms = REFRESH_TIMEOUT.as_millis(),
                    "network policy refresh after a policy reference mismatch timed out"
                ),
            }
        });
    }
}

/// A sandbox's request in flight, released when dropped.
struct InFlight {
    sandbox_id: SandboxId,
    in_flight: Arc<Mutex<BTreeSet<SandboxId>>>,
}

impl InFlight {
    fn claim(in_flight: &Arc<Mutex<BTreeSet<SandboxId>>>, sandbox_id: SandboxId) -> Option<Self> {
        in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(sandbox_id)
            .then(|| Self {
                sandbox_id,
                in_flight: Arc::clone(in_flight),
            })
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.sandbox_id);
    }
}

async fn send_to_node_ctl(sandbox_id: SandboxId) -> Result<(), Status> {
    let mut client = pplx_space_node_api_client::node_ctl_lazy();
    client
        .refresh_facet_state(tonic::Request::new(
            pplx_space_node_api_client::proto::RefreshFacetStateRequest {
                refs: vec![crate::node_state_sync::network_policy_sandbox_ref(
                    sandbox_id,
                )],
            },
        ))
        .await
        .map(|_| ())
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    impl PolicyRefresh {
        /// Whether a request for `sandbox_id` hasn't ended.
        pub(crate) fn is_in_flight(&self, sandbox_id: SandboxId) -> bool {
            self.in_flight
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(&sandbox_id)
        }
    }

    /// The sandboxes asked for, in order. A request answers `answer`, or
    /// never completes while `answer` is `None`.
    #[derive(Clone, Default)]
    pub(crate) struct Recorder {
        pub(crate) sent: Arc<Mutex<Vec<SandboxId>>>,
        pub(crate) answer: Option<Result<(), tonic::Code>>,
    }

    impl Recorder {
        pub(crate) fn answering(answer: Option<Result<(), tonic::Code>>) -> Self {
            Self {
                answer,
                ..Self::default()
            }
        }

        pub(crate) fn refresh(&self, tracker: TaskTracker) -> PolicyRefresh {
            PolicyRefresh::with_sender(tracker, self.sender())
        }

        /// A sender that records each request and answers `answer`.
        pub(crate) fn sender(&self) -> SendRefresh {
            let recorder = self.clone();
            Arc::new(move |sandbox_id| {
                recorder
                    .sent
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(sandbox_id);
                match recorder.answer {
                    Some(Ok(())) => Box::pin(async { Ok(()) }),
                    Some(Err(code)) => Box::pin(async move { Err(Status::new(code, "refused")) }),
                    None => Box::pin(std::future::pending()),
                }
            })
        }

        pub(crate) fn sent(&self) -> Vec<SandboxId> {
            self.sent
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }
}
