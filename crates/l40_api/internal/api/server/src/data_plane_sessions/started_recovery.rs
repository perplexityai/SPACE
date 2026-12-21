//! Asking the lifecycle owner to recover a `started` sandbox with no node
//! that a session route waits on.
//!
//! A suspend that tears the pod down without moving the lifecycle leaves a
//! `started` row with no node; nothing periodic runs started recovery for it,
//! so its attaches wait out their whole budget. Behind
//! [`SESSION_ROUTE_STARTED_RECOVERY_ENABLED_ENV`], the route asks for that
//! recovery through the existing implicit-wake request, which carries the
//! session's activity: the lifecycle owner judges eligibility and the wake
//! policy, and claims or joins the recovery. The route never decides that a
//! row is stranded. This module only paces the requests, so a session that
//! polls its route every half second asks at most once per backoff step per
//! process.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use pplx_space_node_api_client::proto::ImplicitWakeActivity;
use pplx_space_sandbox_model::SandboxId;
use tokio::time::Instant;

use crate::metrics::internal_api::{
    SessionRouteStartedRecoveryRequest, session_route_started_recovery_request,
    session_route_started_recovery_restored,
};

/// Default off. Set on the cluster API it lets a session route ask for
/// started recovery; the API's lifecycle owner, under the same name, decides
/// whether to run it. Off on either side leaves the route as it was.
pub const SESSION_ROUTE_STARTED_RECOVERY_ENABLED_ENV: &str =
    "SPACE_SESSION_ROUTE_STARTED_RECOVERY_ENABLED";

/// Whether this process's session routes ask for started recovery, read once
/// at startup.
pub fn session_route_started_recovery_enabled() -> bool {
    pplx_space_env_vars::env_flag_var(SESSION_ROUTE_STARTED_RECOVERY_ENABLED_ENV, false)
}

/// The first retry after an unanswered request; each later one doubles, up
/// to [`MAX_RETRY`].
const FIRST_RETRY: Duration = Duration::from_secs(1);
const MAX_RETRY: Duration = Duration::from_secs(15);
/// An entry nobody has asked about for this long belongs to an attach that
/// gave up; the next new entry drops it.
const IDLE_AFTER: Duration = Duration::from_mins(5);
/// The sandboxes one process paces at once. Past it, a new sandbox is not
/// asked for until an entry goes idle: a bound on the owner's load, not a
/// correctness limit.
const MAX_TRACKED: usize = 4096;

/// Per-sandbox pacing of this process's started-recovery requests: one in
/// flight at a time, and after each, a bounded exponential backoff before the
/// next. The entry is removed when the sandbox's route resolves (or when an
/// in-flight request finishes if the route resolved while it was in flight).
pub struct StartedRecoveryRequests {
    state: Mutex<PacingState>,
    first_retry: Duration,
    max_retry: Duration,
}

#[derive(Default)]
struct PacingState {
    entries: HashMap<SandboxId, Pacing>,
    next_token: u64,
}

struct Pacing {
    first_requested: Instant,
    last_seen: Instant,
    next_at: Instant,
    retry: Duration,
    /// Token of the currently in-flight permit, if any.
    in_flight: Option<u64>,
    /// Set when `restored()` ran while `in_flight` was `Some(_)`: keep the
    /// entry only to coalesce until that permit drops, then remove it instead
    /// of scheduling backoff.
    resolved_while_in_flight: bool,
}

impl Default for StartedRecoveryRequests {
    fn default() -> Self {
        Self::with_backoff(FIRST_RETRY, MAX_RETRY)
    }
}

impl StartedRecoveryRequests {
    pub fn with_backoff(first_retry: Duration, max_retry: Duration) -> Self {
        Self {
            state: Mutex::new(PacingState::default()),
            first_retry,
            max_retry: max_retry.max(first_retry),
        }
    }

    /// Ask `owner` to recover `sandbox_id`, unless a request for it is in
    /// flight or backing off. Returns once the owner answers; the owner only
    /// accepts or declines, so this does not wait on the recovery.
    pub(super) async fn request(
        &self,
        owner: &dyn crate::ingress_activation::IngressActivation,
        sandbox_id: SandboxId,
        activity: ImplicitWakeActivity,
        budget: Duration,
    ) {
        let Some(permit) = self.begin(sandbox_id, Instant::now()) else {
            return;
        };
        let outcome = match owner
            .request_started_recovery(sandbox_id, activity, budget)
            .await
        {
            Ok(_) => SessionRouteStartedRecoveryRequest::Sent,
            Err(error) => {
                tracing::info!(%sandbox_id, %error, "lifecycle owner did not take a session route's started recovery request");
                SessionRouteStartedRecoveryRequest::SendFailed
            }
        };
        session_route_started_recovery_request(outcome);
        drop(permit);
    }

    /// Take the right to send `sandbox_id`'s next request, or record why
    /// not.
    fn begin(&self, sandbox_id: SandboxId, now: Instant) -> Option<RequestPermit<'_>> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.entries.contains_key(&sandbox_id) && state.entries.len() >= MAX_TRACKED {
            state.entries.retain(|_, pacing| {
                pacing.in_flight.is_some() || now.duration_since(pacing.last_seen) < IDLE_AFTER
            });
            if state.entries.len() >= MAX_TRACKED {
                session_route_started_recovery_request(
                    SessionRouteStartedRecoveryRequest::Untracked,
                );
                return None;
            }
        }
        let next_token = state.next_token;
        let pacing = state.entries.entry(sandbox_id).or_insert(Pacing {
            first_requested: now,
            last_seen: now,
            next_at: now,
            retry: self.first_retry,
            in_flight: None,
            resolved_while_in_flight: false,
        });
        pacing.last_seen = now;
        if pacing.in_flight.is_some() {
            session_route_started_recovery_request(SessionRouteStartedRecoveryRequest::Coalesced);
            return None;
        }
        if now < pacing.next_at {
            session_route_started_recovery_request(SessionRouteStartedRecoveryRequest::BackedOff);
            return None;
        }
        let token = next_token;
        pacing.in_flight = Some(token);
        state.next_token = next_token.wrapping_add(1);
        Some(RequestPermit {
            requests: self,
            sandbox_id,
            token,
        })
    }

    /// The route of `sandbox_id` resolved. If this process had asked for its
    /// recovery, forget it and record how long it took from the first
    /// request. If a request is still in flight, keep the entry until its
    /// permit drops so concurrent callers still coalesce and the permit cannot
    /// overwrite a later entry.
    pub(super) fn restored(&self, sandbox_id: SandboxId) {
        let elapsed = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            match state.entries.get_mut(&sandbox_id) {
                Some(pacing) if pacing.in_flight.is_some() => {
                    if pacing.resolved_while_in_flight {
                        None
                    } else {
                        pacing.resolved_while_in_flight = true;
                        Some(pacing.first_requested.elapsed())
                    }
                }
                Some(_) => state
                    .entries
                    .remove(&sandbox_id)
                    .map(|pacing| pacing.first_requested.elapsed()),
                None => None,
            }
        };
        if let Some(elapsed) = elapsed {
            session_route_started_recovery_restored(elapsed);
        }
    }

    #[cfg(test)]
    pub(super) fn tracked(&self) -> usize {
        self.state.lock().unwrap().entries.len()
    }
}

/// One request in flight. Dropping it, however the request ended (answered,
/// failed, or cancelled with the resolve), either clears an entry whose route
/// already resolved or starts the backoff before the next request. Updates are
/// fenced to `token` so an old permit can never mutate a replacement entry.
struct RequestPermit<'a> {
    requests: &'a StartedRecoveryRequests,
    sandbox_id: SandboxId,
    token: u64,
}

impl Drop for RequestPermit<'_> {
    fn drop(&mut self) {
        let mut state = self
            .requests
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let remove = match state.entries.get_mut(&self.sandbox_id) {
            Some(pacing) if pacing.in_flight == Some(self.token) => {
                if pacing.resolved_while_in_flight {
                    true
                } else {
                    pacing.in_flight = None;
                    pacing.next_at = Instant::now() + pacing.retry;
                    pacing.retry = (pacing.retry * 2).min(self.requests.max_retry);
                    false
                }
            }
            _ => false,
        };
        if remove {
            state.entries.remove(&self.sandbox_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Holds every implicit-wake request until released, counting them.
    #[derive(Default)]
    struct HeldOwner {
        asked: std::sync::atomic::AtomicUsize,
        release: tokio::sync::Notify,
    }

    #[tonic::async_trait]
    impl crate::ingress_activation::IngressActivation for HeldOwner {
        async fn prepare(&self, _: SandboxId, _: Duration) -> Result<(), tonic::Status> {
            Err(tonic::Status::internal("started recovery must not prepare"))
        }
        async fn queue_implicit_wake(
            &self,
            _: SandboxId,
            _: ImplicitWakeActivity,
            _: Duration,
        ) -> Result<bool, tonic::Status> {
            Err(tonic::Status::internal(
                "started recovery must not send an ordinary implicit wake",
            ))
        }
        async fn request_started_recovery(
            &self,
            _: SandboxId,
            _: ImplicitWakeActivity,
            _: Duration,
        ) -> Result<bool, tonic::Status> {
            self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.release.notified().await;
            Ok(true)
        }
    }

    /// Concurrent resolves for one sandbox share its in-flight request, and a
    /// resolved route forgets the sandbox.
    #[tokio::test(flavor = "current_thread")]
    async fn requests_coalesce_while_in_flight_and_end_when_the_route_resolves() {
        let requests = StartedRecoveryRequests::default();
        let owner = HeldOwner::default();
        let sandbox_id = SandboxId::new();
        let first = requests.request(
            &owner,
            sandbox_id,
            ImplicitWakeActivity::Command,
            Duration::from_secs(5),
        );
        tokio::pin!(first);
        tokio::select! {
            () = &mut first => panic!("the held request must not finish"),
            () = tokio::task::yield_now() => {}
        }
        requests
            .request(
                &owner,
                sandbox_id,
                ImplicitWakeActivity::Command,
                Duration::from_secs(5),
            )
            .await;
        owner.release.notify_one();
        first.await;
        assert_eq!(owner.asked.load(std::sync::atomic::Ordering::SeqCst), 1);

        requests.restored(sandbox_id);
        assert_eq!(requests.tracked(), 0);
    }

    /// Resolving a route while a recovery request is still in flight keeps
    /// coalescing until that permit drops, then clears the entry without
    /// scheduling backoff or letting the old permit overwrite a later entry.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn restored_while_in_flight_coalesces_until_drop_then_clears() {
        let requests =
            StartedRecoveryRequests::with_backoff(Duration::from_secs(60), Duration::from_secs(60));
        let owner = HeldOwner::default();
        let sandbox_id = SandboxId::new();

        let first = requests.request(
            &owner,
            sandbox_id,
            ImplicitWakeActivity::Command,
            Duration::from_secs(5),
        );
        tokio::pin!(first);
        tokio::select! {
            () = &mut first => panic!("the held request must not finish"),
            () = tokio::task::yield_now() => {}
        }

        // Route resolves while `first` still holds its permit.
        requests.restored(sandbox_id);
        assert_eq!(requests.tracked(), 1);

        // Concurrent caller while `first` is still in flight must still coalesce.
        requests
            .request(
                &owner,
                sandbox_id,
                ImplicitWakeActivity::Command,
                Duration::from_secs(5),
            )
            .await;
        assert_eq!(owner.asked.load(std::sync::atomic::Ordering::SeqCst), 1);

        // Once `first` drops its permit, the resolved entry is removed rather
        // than backed off.
        owner.release.notify_one();
        first.await;
        assert_eq!(requests.tracked(), 0);

        // A new recovery request immediately after starts fresh (not backed off
        // by the old 60 s retry).
        owner.release.notify_one();
        requests
            .request(
                &owner,
                sandbox_id,
                ImplicitWakeActivity::Command,
                Duration::from_secs(5),
            )
            .await;
        assert_eq!(owner.asked.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    /// After each answered request the next waits out a backoff that doubles
    /// up to its bound.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn the_backoff_between_requests_doubles_up_to_its_bound() {
        let requests =
            StartedRecoveryRequests::with_backoff(Duration::from_secs(1), Duration::from_secs(2));
        let owner = HeldOwner::default();
        owner.release.notify_one();
        let sandbox_id = SandboxId::new();
        let asked = || owner.asked.load(std::sync::atomic::Ordering::SeqCst);
        let ask = || {
            owner.release.notify_one();
            requests.request(
                &owner,
                sandbox_id,
                ImplicitWakeActivity::Command,
                Duration::from_secs(5),
            )
        };
        let mut seen = Vec::new();
        // Polled every half second for six seconds: asks at 0 s, then after
        // 1 s, 2 s and 2 s.
        for _ in 0..13 {
            ask().await;
            seen.push(asked());
            tokio::time::advance(Duration::from_millis(500)).await;
        }
        assert_eq!(seen, [1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4]);
    }
}
