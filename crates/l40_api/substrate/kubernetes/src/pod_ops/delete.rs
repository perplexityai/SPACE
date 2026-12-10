//! Pod delete paths: throttling-aware deletes, UID-preconditioned blocking
//! deletes, lingering prior-generation pods, and delete-then-forget tracking.

use super::*;

pub(super) const K8S_THROTTLE_RETRY_ATTEMPTS: usize = 3;

const K8S_THROTTLE_RETRY_BASE_DELAY: Duration = Duration::from_millis(100);

const K8S_THROTTLE_RETRY_MAX_JITTER: Duration = Duration::from_millis(75);

/// Run a Kubernetes pod request, retrying it with jittered backoff while the
/// apiserver throttles it.
pub(crate) async fn retry_kube_throttling<T, Fut, F>(
    operation: &'static str,
    mut call: F,
) -> Result<T, KubeError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, KubeError>>,
{
    let mut attempt = 0;
    loop {
        attempt += 1;
        match call().await {
            Ok(value) => return Ok(value),
            Err(err)
                if is_kube_api_throttling_error(&err) && attempt < K8S_THROTTLE_RETRY_ATTEMPTS =>
            {
                let jitter_ms = rand::rng().random_range(
                    0..=K8S_THROTTLE_RETRY_MAX_JITTER
                        .as_millis()
                        .try_into()
                        .unwrap_or(u64::MAX),
                );
                let delay = K8S_THROTTLE_RETRY_BASE_DELAY
                    * u32::try_from(attempt).unwrap_or(u32::MAX)
                    + Duration::from_millis(jitter_ms);
                tracing::warn!(
                    operation,
                    attempt,
                    max_attempts = K8S_THROTTLE_RETRY_ATTEMPTS,
                    delay_ms = delay.as_millis(),
                    error = %err,
                    "retrying throttled Kubernetes pod request"
                );
                sleep(delay).await;
            }
            Err(err) => return Err(err),
        }
    }
}

pub(super) async fn delete_sandbox_pod_with_throttle_retry(
    k8s: &KubernetesState,
    pod_name: &str,
    operation: &'static str,
) -> Result<(), KubeError> {
    retry_kube_throttling(operation, || delete_sandbox_pod(k8s, pod_name)).await
}

/// Names of this sandbox's live pods from generations **strictly older** than
/// `claim_generation` — the pods a restore create must sweep before POSTing
/// its own. Matched by the sandbox-id + execution-generation annotations
/// stamped at create time. The strict generation bound is the safety
/// property: if this request's claim was superseded between its ownership
/// check and this sweep, the usurper's pod carries a generation >= ours and
/// is never selected — a name-only exclusion would delete it. Pods without a
/// parseable generation annotation are conservatively skipped.
pub(super) fn lingering_sandbox_pod_names<'a>(
    pods: impl IntoIterator<Item = &'a SandboxPodView>,
    sandbox_id: SandboxId,
    claim_generation: i64,
) -> Vec<String> {
    let sandbox_id = sandbox_id.to_string();
    pods.into_iter()
        .filter(|pod| {
            pod.annotation(SandboxPodKey::SandboxId) == Some(sandbox_id.as_str())
                && pod
                    .annotation(SandboxPodKey::ExecutionGeneration)
                    .and_then(|value| value.parse::<i64>().ok())
                    .is_some_and(|generation| generation < claim_generation)
        })
        .map(SandboxPodView::name)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .collect()
}

#[derive(Debug)]
enum AuthoritativeDeleteCheck {
    Deleted,
    ReplacedUid,
    StillPresent,
    TimedOut,
    ReadError(kube::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DetailedBlockingDeleteOutcome {
    Public(K8sBlockingDeleteOutcome),
    /// `DELETE` with `expected_pod_uid` succeeded and `GET` observed a newer replacement pod.
    ReplacedAfterDelete,
}
impl DetailedBlockingDeleteOutcome {
    fn into_public(self) -> K8sBlockingDeleteOutcome {
        match self {
            Self::Public(outcome) => outcome,
            Self::ReplacedAfterDelete => K8sBlockingDeleteOutcome::Deleted,
        }
    }
}
use DetailedBlockingDeleteOutcome::{Public, ReplacedAfterDelete};
impl KubernetesSubstrate {
    /// Delete a sandbox pod and block until its deletion is observed, bounded
    /// by `k8s_blocking_delete_timeout`. Used on suspend so the control plane
    /// does not publish `suspended` while kubelet/containerd teardown of the
    /// old execution pod can still run later.
    ///
    /// In the healthy path this rides the shared sandbox-pod reflector: after
    /// an accepted `DELETE` it waits on the reflector delete signal
    /// (`PodEvents`) and then confirms absence with one authoritative GET. The
    /// GET is required because the filtered reflector store also drops terminal
    /// pods that can still exist behind a finalizer. If the object is still
    /// present, one final GET at the deadline decides the bounded outcome.
    pub(crate) async fn k8s_blocking_delete_sandbox_pod_if_uid(
        &self,
        pod_name: &str,
        expected_uid: &PodUid,
    ) -> Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError> {
        self.k8s_blocking_delete_sandbox_pod_for_operation(
            pod_name,
            "suspend",
            Some((expected_uid.as_str(), None)),
        )
        .await
    }

    /// Delete a terminal pod that is only being kept as stale projection
    /// carrier state, then wait until absence is observed.
    pub async fn delete_sandbox_pod_for_projection_cleanup(
        &self,
        pod_name: &str,
    ) -> Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError> {
        self.k8s_blocking_delete_sandbox_pod_for_operation(pod_name, "projection_cleanup", None)
            .await
    }

    /// [`Self::delete_sandbox_pod_for_projection_cleanup`] with a UID
    /// precondition: a pod of that name with another UID is left alone, as
    /// [`K8sBlockingDeleteOutcome::PreconditionFailed`].
    pub async fn delete_sandbox_pod_for_projection_cleanup_if_uid(
        &self,
        pod_name: &str,
        expected_uid: &PodUid,
    ) -> Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError> {
        self.k8s_blocking_delete_sandbox_pod_for_operation(
            pod_name,
            "projection_cleanup",
            Some((expected_uid.as_str(), None)),
        )
        .await
    }

    /// Confirm every pod of `sandbox_id` from a generation strictly older than
    /// `generation` gone, deleting each first (see
    /// [`Self::delete_lingering_prior_generation_pod`]). A pod not confirmed
    /// gone, or a pod-reflector cache too cold to enumerate them, defers the
    /// caller with a retryable [`SubstrateError::Unavailable`].
    pub(super) async fn sweep_lingering_prior_generation_pods(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
    ) -> Result<(), SubstrateError> {
        if !self.pod_reflector_ready.is_ready() {
            return Err(SubstrateError::Unavailable {
                message: format!(
                    "deferring restore: pod reflector cache not ready to verify \
                     lingering prior-generation pods for sandbox {sandbox_id}; retry"
                ),
            });
        }
        let lingering = lingering_sandbox_pod_names(
            self.pod_store.state().iter().map(|pod| pod.as_ref()),
            sandbox_id,
            generation,
        );
        for stale_pod in lingering {
            match self.delete_lingering_prior_generation_pod(&stale_pod).await {
                Ok(K8sBlockingDeleteOutcome::Deleted | K8sBlockingDeleteOutcome::NotFound) => {
                    tracing::info!(
                        %sandbox_id,
                        stale_pod = %stale_pod,
                        successor_generation = generation,
                        "confirmed lingering prior-generation restore pod gone before create"
                    );
                }
                outcome => {
                    tracing::warn!(
                        %sandbox_id,
                        stale_pod = %stale_pod,
                        ?outcome,
                        "deferring restore: lingering prior-generation pod not confirmed \
                         gone; retry"
                    );
                    return Err(SubstrateError::Unavailable {
                        message: format!(
                            "deferring restore: lingering prior-generation pod {stale_pod} \
                             for sandbox {sandbox_id} not confirmed gone; retry"
                        ),
                    });
                }
            }
        }
        Ok(())
    }

    /// Blocking, absence-confirming delete of a lingering strictly-older-
    /// generation pod before a restore create. Name-scoped (no UID/RV
    /// precondition): selection is already generation-fenced
    /// ([`lingering_sandbox_pod_names`]) so the name targets exactly one prior
    /// generation, and — unlike the same-generation re-drive teardown — a
    /// bound/running older-generation pod is precisely the orphan hazard we
    /// must remove, so a precondition that stepped aside on a just-bound pod
    /// would defeat the fence. Confirms observed absence (delete signal +
    /// authoritative GET at the deadline) so the caller can make it a create
    /// prerequisite.
    pub(super) async fn delete_lingering_prior_generation_pod(
        &self,
        pod_name: &str,
    ) -> Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError> {
        self.k8s_blocking_delete_sandbox_pod_for_operation(
            pod_name,
            "lingering_prior_generation",
            None,
        )
        .await
    }

    /// UID + resourceVersion preconditioned blocking delete for the cross-node
    /// re-drive: only deletes the pod if it is still in the exact state the
    /// caller inspected. The UID fences a same-name successor created by a
    /// concurrent re-drive; the resourceVersion fences a concurrent scheduler
    /// bind of the *same* pod (bind keeps the UID but bumps the RV). A
    /// precondition rejection surfaces as
    /// [`K8sBlockingDeleteOutcome::PreconditionFailed`].
    pub(super) async fn delete_sandbox_pod_for_redrive(
        &self,
        pod_name: &str,
        expected_uid: &str,
        expected_resource_version: &str,
    ) -> Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError> {
        self.k8s_blocking_delete_sandbox_pod_for_operation(
            pod_name,
            "redrive",
            Some((expected_uid, Some(expected_resource_version))),
        )
        .await
    }

    pub(super) async fn k8s_blocking_delete_sandbox_pod_for_operation(
        &self,
        pod_name: &str,
        metric_operation: &'static str,
        preconditions: Option<(&str, Option<&str>)>,
    ) -> Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError> {
        self.k8s_blocking_delete_sandbox_pod_until(
            pod_name,
            metric_operation,
            preconditions,
            Instant::now() + self.k8s.k8s_blocking_delete_timeout,
        )
        .await
    }

    pub(super) async fn k8s_blocking_delete_sandbox_pod_until(
        &self,
        pod_name: &str,
        metric_operation: &'static str,
        preconditions: Option<(&str, Option<&str>)>,
        deadline: Instant,
    ) -> Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError> {
        self.k8s_blocking_delete_sandbox_pod_until_detailed(
            pod_name,
            metric_operation,
            preconditions,
            deadline,
        )
        .await
        .map(DetailedBlockingDeleteOutcome::into_public)
    }
    async fn k8s_blocking_delete_sandbox_pod_until_detailed(
        &self,
        pod_name: &str,
        metric_operation: &'static str,
        preconditions: Option<(&str, Option<&str>)>,
        deadline: Instant,
    ) -> Result<DetailedBlockingDeleteOutcome, K8sBlockingDeleteError> {
        let pods: Api<Pod> = Api::namespaced(self.k8s.client.clone(), &self.k8s.sandbox_namespace);
        let metric_started_at = std::time::Instant::now();
        let timeout_secs = deadline
            .saturating_duration_since(Instant::now())
            .as_secs()
            .max(1);
        let mut waited = false;

        let expected_pod_uid = preconditions.map(|(uid, _)| uid);
        let (initial_state, stale_uid_before_delete) =
            self.initial_pod_delete_state(pod_name, expected_pod_uid);

        let delete_params = match preconditions {
            Some((uid, resource_version)) => DeleteParams {
                preconditions: Some(kube::api::Preconditions {
                    uid: Some(uid.to_string()),
                    resource_version: resource_version.map(str::to_string),
                }),
                ..Default::default()
            },
            None => DeleteParams::default(),
        };
        let result = async {
            match timeout_at(deadline, pods.delete(pod_name, &delete_params)).await {
                Ok(Ok(_)) => {}
                Ok(Err(err)) if is_not_found_error(&err) => {
                    return Ok(Public(K8sBlockingDeleteOutcome::NotFound));
                }
                // A precondition rejection (409 Conflict) means the pod at this
                // name is no longer in the state the caller inspected —
                // replaced (UID) or mutated, e.g. bound (resourceVersion).
                Ok(Err(kube::Error::Api(response)))
                    if preconditions.is_some() && response.code == 409 =>
                {
                    return Ok(Public(K8sBlockingDeleteOutcome::PreconditionFailed));
                }
                Ok(Err(err)) => {
                    return Err(K8sBlockingDeleteError::Delete {
                        pod_name: pod_name.to_string(),
                        source: Box::new(err),
                    });
                }
                Err(_) => {
                    return Err(K8sBlockingDeleteError::DeleteTimeout {
                        pod_name: pod_name.to_string(),
                        timeout_secs,
                    });
                }
            }

            waited = true;
            self.confirm_accepted_pod_delete(
                pod_name,
                expected_pod_uid,
                stale_uid_before_delete,
                deadline,
                initial_state,
            )
            .await
        }
        .await;

        let result_tag = result
            .as_ref()
            .map(|outcome| outcome.into_public().as_str())
            .unwrap_or_else(K8sBlockingDeleteError::result_tag);
        crate::metrics::sandbox::api::k8s_blocking_delete_latency(
            "pod",
            metric_operation,
            result_tag,
            waited,
            metric_started_at,
        );

        result
    }

    fn initial_pod_delete_state(
        &self,
        pod_name: &str,
        expected_pod_uid: Option<&str>,
    ) -> (pod_reflector::InitialPodCacheState, Option<String>) {
        // Capture whether the reflector already had *this* pod cached before
        // the delete. When a UID precondition is given, require the cached UID
        // to match too so a stale predecessor pod still sitting in a lagging
        // reflector store cannot masquerade as the target pod; once `DELETE`
        // with `expected_pod_uid` succeeds, any pre-delete mismatched UID was
        // necessarily an older predecessor and can be seeded into
        // `ignored_uids` with `InitialPodCacheState::IgnoredPresent` without an
        // extra disambiguation GET.
        let cached_before_delete = self.lookup_sandbox_pod(pod_name);
        let present_before_delete = cached_before_delete
            .as_ref()
            .is_some_and(|pod| expected_pod_uid.is_none_or(|expected| pod.uid() == Some(expected)));
        let stale_uid_before_delete = cached_before_delete.and_then(|pod| {
            let expected = expected_pod_uid?;
            let uid = pod.uid()?;
            (uid != expected).then(|| uid.to_owned())
        });
        let initial_state = if present_before_delete {
            pod_reflector::InitialPodCacheState::ExpectedPresent
        } else if stale_uid_before_delete.is_some() {
            pod_reflector::InitialPodCacheState::IgnoredPresent
        } else {
            pod_reflector::InitialPodCacheState::Uncached
        };
        (initial_state, stale_uid_before_delete)
    }

    async fn authoritative_delete_check(
        &self,
        pod_name: &str,
        expected_pod_uid: Option<&str>,
    ) -> AuthoritativeDeleteCheck {
        let pod_replaced_expected_uid = |pod: &SandboxPodView| {
            expected_pod_uid.is_some_and(|uid| pod.uid().is_some_and(|cur| cur != uid))
        };
        match timeout(
            K8S_BLOCKING_DELETE_FALLBACK_GET_TIMEOUT,
            fetch_sandbox_pod_uncached(&self.k8s, pod_name),
        )
        .await
        {
            Ok(Ok(None)) => AuthoritativeDeleteCheck::Deleted,
            Ok(Ok(Some(pod))) if pod_replaced_expected_uid(&pod) => {
                AuthoritativeDeleteCheck::ReplacedUid
            }
            Ok(Ok(Some(_))) => AuthoritativeDeleteCheck::StillPresent,
            Ok(Err(err)) => AuthoritativeDeleteCheck::ReadError(err),
            Err(_) => AuthoritativeDeleteCheck::TimedOut,
        }
    }

    async fn confirm_accepted_pod_delete(
        &self,
        pod_name: &str,
        expected_pod_uid: Option<&str>,
        stale_uid_before_delete: Option<String>,
        deadline: Instant,
        mut initial_state: pod_reflector::InitialPodCacheState,
    ) -> Result<DetailedBlockingDeleteOutcome, K8sBlockingDeleteError> {
        let mut ignored_uids: Vec<String> = stale_uid_before_delete.into_iter().collect();
        let mut deadline_check = None;
        loop {
            let reflector_absence = pod_reflector::wait_for_pod_absence(
                &self.pod_store,
                &self.k8s.sandbox_namespace,
                &self.pod_events,
                pod_name,
                expected_pod_uid,
                &ignored_uids,
                deadline,
                initial_state,
            )
            .await;

            match reflector_absence {
                pod_reflector::ReflectorAbsence::ReplacedUid(observed_uid) => {
                    match self
                        .authoritative_delete_check(pod_name, expected_pod_uid)
                        .await
                    {
                        AuthoritativeDeleteCheck::Deleted => {
                            return Ok(Public(K8sBlockingDeleteOutcome::Deleted));
                        }
                        AuthoritativeDeleteCheck::ReplacedUid => return Ok(ReplacedAfterDelete),
                        AuthoritativeDeleteCheck::StillPresent => {
                            // Authoritative GET shows `expected_pod_uid` is still
                            // terminating, so `observed_uid` in the reflector store
                            // is a stale cached predecessor. Ignore that UID and
                            // keep watching the reflector for the remaining budget.
                            if !ignored_uids.iter().any(|uid| uid == &observed_uid) {
                                ignored_uids.push(observed_uid);
                            }
                            if Instant::now() < deadline {
                                initial_state = pod_reflector::InitialPodCacheState::IgnoredPresent;
                                continue;
                            }
                            deadline_check = Some(AuthoritativeDeleteCheck::StillPresent);
                        }
                        check @ (AuthoritativeDeleteCheck::ReadError(_)
                        | AuthoritativeDeleteCheck::TimedOut) => {
                            if Instant::now() < deadline {
                                tokio::time::sleep_until(deadline).await;
                            } else {
                                deadline_check = Some(check);
                            }
                        }
                    }
                    break;
                }
                pod_reflector::ReflectorAbsence::IgnoredCleared => {
                    match self
                        .authoritative_delete_check(pod_name, expected_pod_uid)
                        .await
                    {
                        AuthoritativeDeleteCheck::Deleted => {
                            return Ok(Public(K8sBlockingDeleteOutcome::Deleted));
                        }
                        AuthoritativeDeleteCheck::ReplacedUid => return Ok(ReplacedAfterDelete),
                        AuthoritativeDeleteCheck::StillPresent => {
                            // Only the stale predecessor cleared so far and
                            // `expected_pod_uid` is still terminating; resume
                            // watching the reflector until `Apply(expected)` ->
                            // `Delete(expected)` or `deadline`.
                            if Instant::now() < deadline {
                                initial_state = pod_reflector::InitialPodCacheState::Uncached;
                                continue;
                            }
                            deadline_check = Some(AuthoritativeDeleteCheck::StillPresent);
                        }
                        check @ (AuthoritativeDeleteCheck::ReadError(_)
                        | AuthoritativeDeleteCheck::TimedOut) => {
                            if Instant::now() < deadline {
                                tokio::time::sleep_until(deadline).await;
                            } else {
                                deadline_check = Some(check);
                            }
                        }
                    }
                    break;
                }
                pod_reflector::ReflectorAbsence::Absent => {
                    match self
                        .authoritative_delete_check(pod_name, expected_pod_uid)
                        .await
                    {
                        AuthoritativeDeleteCheck::Deleted => {
                            return Ok(Public(K8sBlockingDeleteOutcome::Deleted));
                        }
                        AuthoritativeDeleteCheck::ReplacedUid => return Ok(ReplacedAfterDelete),
                        check @ (AuthoritativeDeleteCheck::StillPresent
                        | AuthoritativeDeleteCheck::ReadError(_)
                        | AuthoritativeDeleteCheck::TimedOut) => {
                            // If the reflector store reported absence before the
                            // authoritative GET sees finalization complete,
                            // preserve the caller's remaining budget and let the
                            // deadline GET make the final decision.
                            if Instant::now() < deadline {
                                tokio::time::sleep_until(deadline).await;
                            } else {
                                deadline_check = Some(check);
                            }
                        }
                    }
                    break;
                }
                pod_reflector::ReflectorAbsence::Pending => break,
            }
        }

        // Single authoritative GET at the deadline: covers reflector lag /
        // watch failure so we don't publish `suspended` on a stale cache.
        let final_check = match deadline_check {
            Some(check) => check,
            None => {
                self.authoritative_delete_check(pod_name, expected_pod_uid)
                    .await
            }
        };
        match final_check {
            AuthoritativeDeleteCheck::Deleted => Ok(Public(K8sBlockingDeleteOutcome::Deleted)),
            AuthoritativeDeleteCheck::ReplacedUid => Ok(ReplacedAfterDelete),
            AuthoritativeDeleteCheck::StillPresent | AuthoritativeDeleteCheck::TimedOut => {
                Ok(Public(K8sBlockingDeleteOutcome::TimedOut))
            }
            AuthoritativeDeleteCheck::ReadError(err) => {
                tracing::warn!(
                    pod_name,
                    error = %err,
                    "failed to observe Kubernetes pod deletion after accepted delete"
                );
                Ok(Public(K8sBlockingDeleteOutcome::ObserveError))
            }
        }
    }

    pub(crate) async fn delete_pod_and_forget_tracking(
        &self,
        sandbox_id: SandboxId,
        pod_name: &str,
        generation: i64,
        cause: PodTrackingCleanupCause,
    ) -> Result<(), SubstrateError> {
        // `RecoveryFailed` and `Suspended` rows keep their DB state under
        // `PreserveRoutedOrTerminalState`, while any orphan pod at `pod_name` is deleted.
        let live_routed = |r: &crate::store::ActiveExecutionStatusRow| {
            use ActiveExecutionState::{RecoveryFailed, Suspended as ExecSusp};
            use SandboxLifecycle::{Deleting, Failed, Quarantined, Stopped, Stopping, Suspended};
            use pplx_space_sandbox_store::StoredSandboxLifecycle as StoredLc;
            let live_lc = matches!(
                r.lifecycle.parse::<StoredLc>(),
                Ok(StoredLc::Live(l))
                    if !matches!(l, Stopping | Stopped | Suspended | Deleting | Quarantined | Failed)
            );
            (r.generation, r.pod_name.as_str()) == (generation, pod_name)
                && !matches!(r.state, RecoveryFailed | ExecSusp)
                && (r.pod_uid.is_some() || r.pod_ip.is_some())
                && live_lc
        };
        let may_adopt = |r: &crate::store::ActiveExecutionStatusRow| {
            r.pod_uid.is_none()
                || matches!(
                    normalize_lifecycle(&r.lifecycle).as_str(),
                    "creating" | "starting" | "restoring"
                )
        };
        if matches!(cause, PodTrackingCleanupCause::ExplicitTeardown)
            && let Some(cur) = self.store.active_execution_status(sandbox_id).await?
            && live_routed(&cur)
        {
            if may_adopt(&cur) {
                return Ok(());
            }
            let get_fut = fetch_sandbox_pod_uncached(&self.k8s, pod_name);
            let live = match timeout(K8S_BLOCKING_DELETE_FALLBACK_GET_TIMEOUT, get_fut).await {
                Ok(Ok(pod)) => pod,
                Ok(Err(e)) => {
                    let msg = format!("failed to query Kubernetes pod {pod_name}");
                    return Err(super::kube_error_for_substrate(&msg, e));
                }
                Err(_) => {
                    let to = Ok(K8sBlockingDeleteOutcome::TimedOut);
                    return Err(terminal_pod_delete_error(pod_name, to));
                }
            };
            let Some(live_uid) = live.as_deref().and_then(SandboxPodView::uid) else {
                return Ok(());
            };
            if cur.pod_uid.as_ref().map(PodUid::as_str) == Some(live_uid) {
                return Ok(());
            }
            if let Some(now_cur) = self.store.active_execution_status(sandbox_id).await?
                && live_routed(&now_cur)
            {
                if may_adopt(&now_cur)
                    || now_cur.pod_uid.as_ref().map(PodUid::as_str) == Some(live_uid)
                {
                    return Ok(());
                }
                return self
                    .blocking_delete_projection_uid(pod_name, live_uid, None)
                    .await
                    .map(|_| ());
            }
        }
        let outcome = self
            .delete_sandbox_pod_for_projection_cleanup(pod_name)
            .await;
        self.finish_terminal_pod_cleanup_outcome(sandbox_id, pod_name, generation, cause, outcome)
            .await
    }

    /// Delete a terminal pod verified during resolution using its UID as the delete
    /// precondition, retiring the execution row only when it still matches `row`.
    pub(super) async fn delete_terminal_pod_and_forget_missing_tracking(
        &self,
        sandbox_id: SandboxId,
        row: &crate::store::ActiveExecutionStatusRow,
        authoritative_pod: Option<&SandboxPodView>,
        is_teardown: bool,
        deadline: Option<Instant>,
    ) -> Result<bool, SubstrateError> {
        let retire_missing =
            || self.retire_authoritatively_missing_pod(sandbox_id, row, None, is_teardown);
        let guard_td = |replaced: bool| async move {
            if is_teardown
                && let Some(c) = self.store.active_execution_status(sandbox_id).await?
                && !is_suspended_lifecycle(&c.lifecycle)
            {
                let message = "sandbox execution changed during terminal-pod cleanup".into();
                return Err(SubstrateError::LockContention { message });
            }
            Ok(replaced)
        };
        let Some(auth_pod) = authoritative_pod else {
            return retire_missing().await.map(|()| false);
        };
        let Some(delete_uid) = auth_pod.uid() else {
            return guard_td(false).await;
        };
        let gen_ann = auth_pod
            .annotation(SandboxPodKey::ExecutionGeneration)
            .and_then(|v| v.parse::<i64>().ok());
        let gen_mis = gen_ann.is_some_and(|g| g != row.generation);
        if auth_pod.name() != row.pod_name || gen_mis {
            return guard_td(gen_mis).await;
        }
        let uid_mis = |r: &crate::store::ActiveExecutionStatusRow| {
            r.pod_uid.as_ref().is_some_and(|u| u.as_str() != delete_uid)
        };
        if uid_mis(row) {
            return retire_missing().await.map(|()| false);
        }
        let Some(cur) = self.store.active_execution_status(sandbox_id).await? else {
            return retire_missing().await.map(|()| false);
        };
        if is_suspended_lifecycle(&cur.lifecycle) {
            return Ok(false);
        }
        let now = jiff::Timestamp::now();
        let in_grace = auth_pod.phase() == Some("Succeeded")
            && super::read::succeeded_pod_publication_grace_remaining(auth_pod, now).is_some();
        if cur.lifecycle == SandboxLifecycle::Suspending.as_str() && in_grace {
            return Err(SubstrateError::suspend_in_flight(sandbox_id));
        }
        let lc = normalize_lifecycle(&cur.lifecycle);
        if (lc == "stopped" || is_restoring_lifecycle(&cur.lifecycle))
            && auth_pod.has_annotation(SandboxPodKey::RuntimeUpgradeOperationId)
        {
            return Ok(false);
        }
        let unrec_chg = row.pod_uid.is_none()
            && cur.pod_uid.is_none()
            && (cur.updated_at != row.updated_at || cur.state != row.state);
        if cur.generation != row.generation
            || cur.pod_name != row.pod_name
            || uid_mis(&cur)
            || unrec_chg
        {
            return retire_missing().await.map(|()| false);
        }
        if self
            .blocking_delete_projection_uid(&row.pod_name, delete_uid, deadline)
            .await?
        {
            self.retire_authoritatively_missing_pod(sandbox_id, row, Some(delete_uid), is_teardown)
                .await
                .map(|()| false)
        } else {
            guard_td(true).await
        }
    }

    async fn blocking_delete_projection_uid(
        &self,
        pod_name: &str,
        uid: &str,
        deadline: Option<Instant>,
    ) -> Result<bool, SubstrateError> {
        let base_dl = Instant::now() + self.k8s.k8s_blocking_delete_timeout;
        let dl = deadline.map_or(base_dl, |d| base_dl.min(d));
        let pre = Some((uid, None));
        let out = self
            .k8s_blocking_delete_sandbox_pod_until_detailed(pod_name, "projection_cleanup", pre, dl)
            .await;
        use DetailedBlockingDeleteOutcome::{Public, ReplacedAfterDelete};
        use K8sBlockingDeleteOutcome::{Deleted, NotFound, PreconditionFailed};
        match out {
            Ok(Public(Deleted | NotFound)) => Ok(true),
            Ok(Public(PreconditionFailed) | ReplacedAfterDelete) => Ok(false),
            other => {
                let pub_o = other.map(DetailedBlockingDeleteOutcome::into_public);
                Err(terminal_pod_delete_error(pod_name, pub_o))
            }
        }
    }
    async fn finish_terminal_pod_cleanup_outcome(
        &self,
        sandbox_id: SandboxId,
        pod_name: &str,
        generation: i64,
        cause: PodTrackingCleanupCause,
        outcome: Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError>,
    ) -> Result<(), SubstrateError> {
        match outcome {
            Ok(K8sBlockingDeleteOutcome::Deleted | K8sBlockingDeleteOutcome::NotFound) => {}
            other => return Err(terminal_pod_delete_error(pod_name, other)),
        }
        self.store
            .forget_pod_tracking_after_revoked_materialization(sandbox_id, generation, cause)
            .await?;
        Ok(())
    }

    pub(super) async fn retire_authoritatively_missing_pod(
        &self,
        sandbox_id: SandboxId,
        row: &ActiveExecutionStatusRow,
        verified_deleted_uid: Option<&str>,
        is_teardown: bool,
    ) -> Result<(), SubstrateError> {
        let row_uid = row.pod_uid.as_ref().map(PodUid::as_str);
        let (expected_uid, g, pname) = (
            row_uid.or(verified_deleted_uid),
            row.generation,
            row.pod_name.as_str(),
        );
        if row.state == ActiveExecutionState::RecoveryFailed {
            let (ip, node) = (row.pod_ip.as_deref(), row.k8s_node_name.as_deref());
            let out = self
                .store
                .converge_failed_recovery_after_pod_absence_if_generation(
                    sandbox_id, g, row_uid, ip, node,
                )
                .await?;
            use FailedRecoveryPodAbsenceOutcome::{ClaimPreserved, ConvergedSuspended, NotMatched};
            match out {
                NotMatched if is_teardown => {
                    if let Some(c) = self.store.active_execution_status(sandbox_id).await?
                        && !is_suspended_lifecycle(&c.lifecycle)
                    {
                        let message = "sandbox execution changed during missing-pod cleanup".into();
                        return Err(SubstrateError::LockContention { message });
                    }
                }
                NotMatched => {}
                ClaimPreserved => {
                    tracing::debug!(%sandbox_id, generation = g, pod_name = %pname, "failed recovery pod absent; claim preserved")
                }
                ConvergedSuspended => {
                    tracing::info!(%sandbox_id, generation = g, pod_name = %pname, "failed recovery pod absent; converged suspended")
                }
            }
            return Ok(());
        }
        if row.lifecycle == SandboxLifecycle::Suspending.as_str()
            && let Some(uid) = expected_uid
            && self
                .store
                .finalize_missing_suspending_pod_with_current_snapshot(sandbox_id, g, uid)
                .await?
        {
            tracing::info!(%sandbox_id, generation = g, pod_name = %pname, "finalized suspended sandbox after pod disappeared");
            return Ok(());
        }
        use PodTrackingCleanup::{Deferred, ExecutionChanged, Retired, Unmatched};
        match self
            .store
            .forget_missing_pod_tracking_if_unchanged(sandbox_id, row, expected_uid)
            .await?
        {
            ExecutionChanged => {
                let message =
                    "sandbox execution changed concurrently during missing-pod cleanup".into();
                Err(SubstrateError::LockContention { message })
            }
            Deferred(PodTeardownOwner::NodeDrain(_)) => Ok(()),
            Retired | Unmatched | Deferred(PodTeardownOwner::Suspend) => {
                tracing::warn!(%sandbox_id, pod_name = %pname, cached_pod_ip = ?row.pod_ip, "tracked pod absent; clearing IP");
                Ok(())
            }
        }
    }

    pub(crate) async fn live_pod_tracked(&self, id: SandboxId, uid: Option<&str>) -> SubRes<bool> {
        use {ActiveExecutionState::RecoveryFailed as RF, ActiveExecutionStatusRow as Row};
        let u = |x: &Row| x.pod_uid.as_ref().map(PodUid::as_str) == uid;
        let live_lc =
            |lc: &str| crate::store::is_non_terminal_lc(lc) && !is_suspended_lifecycle(lc);
        let ok = |x: Row| x.state != RF && u(&x) && live_lc(&x.lifecycle);
        let cur = self.store.active_execution_status(id).await?;
        Ok(uid.is_some() && cur.is_some_and(ok))
    }

    pub(super) async fn persist_redrive_pod(&self, a: RedrivePod<'_>) -> SubRes<Option<()>> {
        let (skip0, ((id, g, mut ts, lc), own), (pod_name, pod)) = a;
        let pm = K8sStore::persist_materialized_pod_metadata_owned;
        let (st, pu, mut cur) = (&self.store, pod.uid(), pod.clone());
        let mut ip = assigned_pod_ip(&cur)?.map(|x| x.to_string());
        for step in usize::from(skip0)..3 {
            if step > 0 {
                let ok = |s: Option<&str>| ip.as_deref().is_none_or(|w| s == Some(w));
                let t = match st.redrive_adopt(((id, g, lc), own, pu)).await? {
                    Some((_, Some(st_ip))) if ok(st_ip.as_deref()) => return Ok(Some(())),
                    Some((t, _)) => t,
                    None => return Ok(None),
                };
                let f = fetch_sandbox_pod_uncached(&self.k8s, pod_name).await;
                let live = f.map_err(|e| kube_error_for_substrate("verify pod", e))?;
                let Some(p) = live.filter(|p| live_pod(p) && pu.is_some() && p.uid() == pu) else {
                    return Ok(None);
                };
                ip = assigned_pod_ip(&p)?.map(|x| x.to_string());
                (ts, cur) = (t, (*p).clone());
            }
            let c = cur.client_id();
            let pod_meta = (cur.uid(), ip.as_deref(), c.as_ref());
            let r = pm(st, id, (g, ts), lc, own, pod_meta);
            if r.await?.is_some() {
                return Ok(Some(()));
            }
        }
        Ok(None)
    }

    pub(super) async fn try_delete_fenced_revoked_pod(
        &self,
        ((id, g, ft), own): ((SandboxId, i64, Ts), RevOwn),
        (pn, op, uid): (&str, &'static str, &str),
    ) -> SubRes<Option<Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError>>> {
        if !self
            .store
            .can_delete_revoked_pod((id, g), uid, ft, own)
            .await?
        {
            return Ok(None);
        }
        let res = self
            .k8s_blocking_delete_sandbox_pod_for_operation(pn, op, Some((uid, None)))
            .await;
        Ok(Some(res))
    }

    /// Fence and delete a pod materialized under revoked ownership.
    pub(super) async fn fence_del_created(
        &self,
        (((id, g, ts), own), ((n, op, pfx), pod)): FenceDelArg<'_>,
        fin: RevokedFinalizer,
    ) -> SubRes<Option<FenceDel>> {
        use K8sBlockingDeleteOutcome as D;
        let inf = SubstrateError::restore_in_flight;
        let map_e = |e| {
            if pfx.is_empty() {
                e
            } else {
                inf(format!("{pfx}{e}"))
            }
        };
        let raw = pod.uid().ok_or_else(|| inf(format!("{pfx}{n} no UID")))?;
        let uid = PodUid::parse(raw).map_err(|e| inf(format!("{pfx}pod {n} UID: {e}")))?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let hd = (((id, g, ts), own), (n.to_owned(), op, uid.clone()), fin);
        let (mut guard, st) = (
            RevokedCleanupGuard::armed(self.clone(), hd, (None, Some(rx))),
            &self.store,
        );
        let Some(ft) = st
            .revoked_pre(((id, g), (Some(uid.as_str()), ts), own), tx)
            .await
            .map_err(map_e)?
        else {
            guard.disarm();
            return Ok(None);
        };
        guard.state.0 = Some(ft);
        let del = self.try_delete_fenced_revoked_pod(((id, g, ft), own), (n, op, uid.as_str()));
        let Some(res) = del.await.map_err(map_e)? else {
            guard.disarm();
            return Ok(None);
        };
        match &res {
            Ok(D::Deleted | D::NotFound) => guard.state.1 = true,
            Ok(D::PreconditionFailed) => guard.disarm(),
            Ok(D::TimedOut | D::ObserveError) | Err(_) => {}
        }
        Ok(Some((uid, ft, res.map_err(|e| e.to_string()), guard)))
    }

    pub(in super::super) async fn del_revoked_pod(&self, a: RevokedDel<'_>) -> SubRes<()> {
        use {K8sBlockingDeleteOutcome as D, SubstrateError as E};
        let ((((id, name, g), adopt_lc), pod, ts, own), st) = (a, &self.store);
        if let Some(lc) = adopt_lc {
            let mut g_ad = pod.uid().and_then(|r| PodUid::parse(r).ok()).map(|uid| {
                let tgt = (name.into(), "revoked_materialization_cleanup", uid);
                let hd = (((id, g, ts), own), tgt, RevokedFinalizer::RevokedStep);
                RevokedCleanupGuard::armed(self.clone(), hd, (Some((lc, pod.clone())), None))
            });
            let req = (true, ((id, g, ts, lc), own), (name, pod));
            let adopted = self.persist_redrive_pod(req).await?;
            if let Some(ref mut gd) = g_ad {
                gd.disarm();
            }
            if adopted.is_some() {
                return Ok(());
            }
        }
        let op = ((name, "revoked_materialization_cleanup", ""), pod);
        let fdel = self.fence_del_created((((id, g, ts), own), op), RevokedFinalizer::RevokedStep);
        let Some((uid, ft, out, mut guard)) = fdel.await? else {
            return Ok(());
        };
        let keep = |v| format!("{v} revoked pod {name}; keeping tracking");
        let unav = |message| E::Unavailable { message };
        match out {
            Ok(D::PreconditionFailed) => return Ok(()),
            Ok(D::Deleted | D::NotFound) => {}
            Ok(D::TimedOut) => {
                let message = keep("timed out deleting");
                return Err(E::Timeout {
                    message,
                    phase: None,
                });
            }
            Ok(D::ObserveError) => return Err(unav(keep("unconfirmed"))),
            Err(x) => {
                let message = format!("delete {name}: {x}");
                return Err(E::Failed { message });
            }
        }
        let step = st
            .revoked_step(((id, g), (Some(uid.as_str()), ft), own))
            .await?;
        guard.disarm();
        if matches!(step, PodTrackingCleanup::Deferred(_)) {
            return Err(unav(keep("deferred finalizing")));
        }
        st.clear_revoked_pod(id, g, uid.as_str());
        Ok(())
    }
}

fn terminal_pod_delete_error(
    pod_name: &str,
    outcome: Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError>,
) -> SubstrateError {
    let keep = format!("Kubernetes pod {pod_name} deletion; keeping execution tracking");
    match outcome {
        Ok(K8sBlockingDeleteOutcome::TimedOut) => SubstrateError::Timeout {
            message: format!("timed out waiting for terminal {keep}"),
            phase: None,
        },
        Ok(_) => SubstrateError::Unavailable {
            message: format!("could not confirm terminal {keep}"),
        },
        Err(err) => SubstrateError::Failed {
            message: format!("failed to delete terminal Kubernetes pod {pod_name}: {err}"),
        },
    }
}

#[derive(Clone, Copy)]
pub(in super::super) enum RevokedFinalizer {
    RevokedStep,
}
type GuardAdopt = (SandboxLifecycle, SandboxPodView);
type GuardCommitRx = tokio::sync::oneshot::Receiver<Option<Ts>>;
type GuardTarget = (String, &'static str, PodUid);
type GuardKey = ((SandboxId, i64, Ts), RevOwn);
type GuardHead = (GuardKey, GuardTarget, RevokedFinalizer);
type GuardExtra = (Option<GuardAdopt>, Option<GuardCommitRx>);
type GuardInner = (KubernetesSubstrate, GuardHead, GuardExtra);

pub(in super::super) struct RevokedCleanupGuard {
    inner: Option<GuardInner>,
    span: tracing::Span,
    state: (Option<Ts>, bool),
}

impl RevokedCleanupGuard {
    fn armed(sub: KubernetesSubstrate, hd: GuardHead, ex: GuardExtra) -> Self {
        let (inner, span) = (Some((sub, hd, ex)), tracing::Span::current());
        Self {
            inner,
            span,
            state: (None, false),
        }
    }
    pub(in super::super) fn disarm(&mut self) {
        self.inner = None;
    }
}

const CLEANUP_DELAYS: [Duration; 8] = [
    Duration::ZERO,
    Duration::from_millis(50),
    Duration::from_millis(200),
    Duration::from_millis(500),
    Duration::from_millis(1000),
    Duration::from_secs(5),
    Duration::from_secs(15),
    Duration::from_secs(30),
];
const CLEANUP_STEADY_DELAY: Duration = Duration::from_secs(30);
const CLEANUP_FAST_ATTEMPTS: usize = 5;

fn cleanup_delay(store: &crate::store::K8sStore, step: usize) -> Duration {
    let delay = CLEANUP_DELAYS
        .get(step)
        .copied()
        .unwrap_or(CLEANUP_STEADY_DELAY);
    #[cfg(test)]
    if let Some(cap) = store.revoked_cleanup_max_delay {
        return delay.min(cap);
    }
    let _ = store;
    delay
}

async fn bounded_cleanup<F: std::future::Future>(
    sub: &KubernetesSubstrate,
    deadline: tokio::time::Instant,
    fut: F,
) -> Option<F::Output> {
    if sub.shutdown_token.is_cancelled() || tokio::time::Instant::now() >= deadline {
        return None;
    }
    tokio::select! {
        biased;
        () = sub.shutdown_token.cancelled() => None,
        () = tokio::time::sleep_until(deadline) => None,
        out = fut => Some(out),
    }
}

async fn sleep_cleanup(
    sub: &KubernetesSubstrate,
    step: usize,
    delay: Duration,
    deadline: tokio::time::Instant,
) -> bool {
    let now = tokio::time::Instant::now();
    if sub.shutdown_token.is_cancelled()
        || now >= deadline
        || (step >= CLEANUP_FAST_ATTEMPTS && sub.task_tracker.is_closed())
    {
        return false;
    }
    if delay >= deadline.saturating_duration_since(now) {
        return false;
    }
    if delay.is_zero() {
        return true;
    }
    tokio::select! {
        biased;
        () = sub.shutdown_token.cancelled() => false,
        () = tokio::time::sleep(delay) => {
            tokio::time::Instant::now() < deadline
                && !(step >= CLEANUP_FAST_ATTEMPTS && sub.task_tracker.is_closed())
        }
    }
}

async fn run_revoked_cleanup(inner: GuardInner, (fenced_ft, absent0): (Option<Ts>, bool)) {
    use crate::store::REVOKED_POD_TTL;
    use {K8sBlockingDeleteOutcome as D, RevokedFinalizer as F};
    let (sub, (((id, g, cts), own), (pn, op, uid), fin), (adopt, rx)) = inner;
    let deadline = tokio::time::Instant::now() + REVOKED_POD_TTL;
    if let Some((lc, ap)) = adopt {
        let mut adopted = None;
        let mut step = 0usize;
        let mut att = 0usize;
        while tokio::time::Instant::now() < deadline {
            let delay = cleanup_delay(&sub.store, step);
            if !sleep_cleanup(&sub, step, delay, deadline).await {
                break;
            }
            step = step.saturating_add(1);
            let req = (true, ((id, g, cts, lc), own), (pn.as_str(), &ap));
            let Some(res) = bounded_cleanup(&sub, deadline, sub.persist_redrive_pod(req)).await
            else {
                return;
            };
            match res {
                Ok(r) => {
                    adopted = Some(r.is_some());
                    break;
                }
                Err(err) => {
                    tracing::warn!(sandbox_id = %id, generation = g, pod_name = %pn, %uid, att, %err, "revoked pod adoption retry failed");
                    att = att.saturating_add(1);
                }
            }
        }
        if adopted.is_none() && !sub.shutdown_token.is_cancelled() {
            tracing::warn!(sandbox_id = %id, generation = g, pod_name = %pn, %uid, "revoked pod adoption retry TTL elapsed before outcome confirmed");
        }
        if adopted != Some(false) {
            return;
        }
    }
    let (mut ft, mut absent, u) = (fenced_ft, absent0, uid.as_str());
    if !absent {
        if let (None, Some(rx)) = (ft, rx) {
            let Some(recv) = bounded_cleanup(&sub, deadline, rx).await else {
                return;
            };
            match recv.ok() {
                Some(Some(c)) => ft = Some(c),
                Some(None) => return,
                None => {}
            }
        }
        let mut step = usize::from(fenced_ft.is_some());
        let mut att = 0usize;
        while tokio::time::Instant::now() < deadline {
            let delay = cleanup_delay(&sub.store, step);
            if !sleep_cleanup(&sub, step, delay, deadline).await {
                break;
            }
            step = step.saturating_add(1);
            let cur_ft = match ft {
                Some(f) => f,
                None => {
                    let (tx, _) = tokio::sync::oneshot::channel();
                    let pre = sub.store.revoked_pre(((id, g), (Some(u), cts), own), tx);
                    let Some(res) = bounded_cleanup(&sub, deadline, pre).await else {
                        return;
                    };
                    match res {
                        Ok(Some(f)) => *ft.insert(f),
                        Ok(None) => return,
                        Err(err) => {
                            tracing::warn!(sandbox_id = %id, generation = g, pod_name = %pn, %uid, att, %err, "revoked pod pre-fence retry failed");
                            att = att.saturating_add(1);
                            continue;
                        }
                    }
                }
            };
            let del = sub.try_delete_fenced_revoked_pod(((id, g, cur_ft), own), (&pn, op, u));
            let Some(res) = bounded_cleanup(&sub, deadline, del).await else {
                return;
            };
            match res {
                Ok(None | Some(Ok(D::PreconditionFailed))) => return,
                Ok(Some(Ok(D::Deleted | D::NotFound))) => {
                    absent = true;
                    break;
                }
                Ok(Some(Ok(o))) => {
                    tracing::warn!(sandbox_id = %id, generation = g, pod_name = %pn, %uid, att, outcome = o.as_str(), "revoked pod delete unconfirmed; retrying")
                }
                Ok(Some(Err(err))) => {
                    tracing::warn!(sandbox_id = %id, generation = g, pod_name = %pn, %uid, att, %err, "revoked pod delete failed; retrying")
                }
                Err(err) => {
                    tracing::warn!(sandbox_id = %id, generation = g, pod_name = %pn, %uid, att, %err, "revoked pod fence check failed; retrying")
                }
            }
            att = att.saturating_add(1);
        }
        if !absent {
            if !sub.shutdown_token.is_cancelled() {
                tracing::warn!(sandbox_id = %id, generation = g, pod_name = %pn, %uid, "revoked pod cleanup TTL elapsed before deletion confirmed");
            }
            return;
        }
    }
    let Some(ft) = ft else { return };
    let mut step = usize::from(absent0);
    let mut att = 0usize;
    while tokio::time::Instant::now() < deadline {
        let delay = cleanup_delay(&sub.store, step);
        if !sleep_cleanup(&sub, step, delay, deadline).await {
            return;
        }
        step = step.saturating_add(1);
        let st = &sub.store;
        let fut = async {
            match fin {
                F::RevokedStep => st
                    .revoked_step(((id, g), (Some(u), ft), own))
                    .await
                    .map(|c| !matches!(c, PodTrackingCleanup::Deferred(_))),
            }
        };
        let Some(r) = bounded_cleanup(&sub, deadline, fut).await else {
            return;
        };
        match r {
            Ok(clr) => {
                if clr {
                    st.clear_revoked_pod(id, g, u);
                }
                return;
            }
            Err(err) => {
                tracing::warn!(sandbox_id = %id, generation = g, pod_name = %pn, %uid, att, %err, "revoked pod finalization retry failed");
                att = att.saturating_add(1);
            }
        }
    }
}

impl Drop for RevokedCleanupGuard {
    fn drop(&mut self) {
        use tracing::Instrument;
        let Some(inner) = self.inner.take() else {
            return;
        };
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let (((id, g, _), _), _, _) = inner.1;
        let (st, tracker) = (self.state, inner.0.task_tracker.clone());
        let span = tracing::info_span!(parent: &self.span, "substrate.k8s.revoked_pod_cleanup", sandbox_id = %id, generation = g);
        tracker.spawn(
            async move {
                #[cfg(test)]
                let notify = std::sync::Arc::clone(&inner.0.store.revoked_cleanup_notify);
                run_revoked_cleanup(inner, st).await;
                #[cfg(test)]
                notify.notify_waiters();
            }
            .instrument(span),
        );
    }
}
pub(super) fn live_pod(p: &SandboxPodView) -> bool {
    !p.is_deleting() && !p.is_terminal()
}

type SubRes<T> = Result<T, SubstrateError>;
type Ts = time::OffsetDateTime;
pub(super) type RevOwn = (Option<Uuid>, Option<SandboxActivationAttemptId>);
type RedriveCtx = (SandboxId, i64, Ts, SandboxLifecycle);
pub(super) type RedrivePod<'a> = (bool, (RedriveCtx, RevOwn), (&'a str, &'a SandboxPodView));
type CreatedDelOp<'a> = ((&'a str, &'static str, &'a str), &'a SandboxPodView);
type FenceDelArg<'a> = (((SandboxId, i64, Ts), RevOwn), CreatedDelOp<'a>);
type FenceDel = (
    PodUid,
    Ts,
    Result<K8sBlockingDeleteOutcome, String>,
    RevokedCleanupGuard,
);
type RevHead<'a> = ((SandboxId, &'a str, i64), Option<SandboxLifecycle>);
type RevokedDel<'a> = (RevHead<'a>, &'a SandboxPodView, Ts, RevOwn);
#[cfg(test)]
#[path = "delete/tests.rs"]
mod tests;
