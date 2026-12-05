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
    StillPresent,
    TimedOut,
    ReadError(kube::Error),
}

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
                    return Ok(K8sBlockingDeleteOutcome::NotFound);
                }
                // A precondition rejection (409 Conflict) means the pod at this
                // name is no longer in the state the caller inspected —
                // replaced (UID) or mutated, e.g. bound (resourceVersion).
                Ok(Err(kube::Error::Api(response)))
                    if preconditions.is_some() && response.code == 409 =>
                {
                    return Ok(K8sBlockingDeleteOutcome::PreconditionFailed);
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
            .map(|outcome| outcome.as_str())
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
                AuthoritativeDeleteCheck::Deleted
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
    ) -> Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError> {
        let mut ignored_uids: Vec<String> = stale_uid_before_delete.into_iter().collect();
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
                            return Ok(K8sBlockingDeleteOutcome::Deleted);
                        }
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
                        }
                        AuthoritativeDeleteCheck::ReadError(_)
                        | AuthoritativeDeleteCheck::TimedOut => {
                            tokio::time::sleep_until(deadline).await;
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
                            return Ok(K8sBlockingDeleteOutcome::Deleted);
                        }
                        AuthoritativeDeleteCheck::StillPresent => {
                            // Only the stale predecessor cleared so far and
                            // `expected_pod_uid` is still terminating; resume
                            // watching the reflector until `Apply(expected)` ->
                            // `Delete(expected)` or `deadline`.
                            if Instant::now() < deadline {
                                initial_state = pod_reflector::InitialPodCacheState::Uncached;
                                continue;
                            }
                        }
                        AuthoritativeDeleteCheck::ReadError(_)
                        | AuthoritativeDeleteCheck::TimedOut => {
                            tokio::time::sleep_until(deadline).await;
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
                            return Ok(K8sBlockingDeleteOutcome::Deleted);
                        }
                        AuthoritativeDeleteCheck::StillPresent
                        | AuthoritativeDeleteCheck::ReadError(_)
                        | AuthoritativeDeleteCheck::TimedOut => {
                            // If the reflector store reported absence before the
                            // authoritative GET sees finalization complete,
                            // preserve the caller's remaining budget and let the
                            // deadline GET make the final decision.
                            tokio::time::sleep_until(deadline).await;
                        }
                    }
                    break;
                }
                pod_reflector::ReflectorAbsence::Pending => break,
            }
        }

        // Single authoritative GET at the deadline: covers reflector lag /
        // watch failure so we don't publish `suspended` on a stale cache.
        match self
            .authoritative_delete_check(pod_name, expected_pod_uid)
            .await
        {
            AuthoritativeDeleteCheck::Deleted => Ok(K8sBlockingDeleteOutcome::Deleted),
            AuthoritativeDeleteCheck::StillPresent | AuthoritativeDeleteCheck::TimedOut => {
                Ok(K8sBlockingDeleteOutcome::TimedOut)
            }
            AuthoritativeDeleteCheck::ReadError(err) => {
                tracing::warn!(
                    pod_name,
                    error = %err,
                    "failed to observe Kubernetes pod deletion after accepted delete"
                );
                Ok(K8sBlockingDeleteOutcome::ObserveError)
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
        let outcome = self
            .delete_sandbox_pod_for_projection_cleanup(pod_name)
            .await;
        self.finish_terminal_pod_cleanup_outcome(sandbox_id, pod_name, generation, cause, outcome)
            .await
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
            Ok(K8sBlockingDeleteOutcome::TimedOut) => {
                return Err(SubstrateError::Timeout {
                    message: format!(
                        "timed out waiting for terminal Kubernetes pod {pod_name} deletion; \
                         keeping execution tracking"
                    ),
                    phase: None,
                });
            }
            Ok(
                K8sBlockingDeleteOutcome::ObserveError
                | K8sBlockingDeleteOutcome::PreconditionFailed,
            ) => {
                return Err(SubstrateError::Unavailable {
                    message: format!(
                        "could not confirm terminal Kubernetes pod {pod_name} deletion; \
                         keeping execution tracking"
                    ),
                });
            }
            Err(err) => {
                return Err(SubstrateError::Failed {
                    message: format!("failed to delete terminal Kubernetes pod {pod_name}: {err}"),
                });
            }
        }
        self.store
            .forget_pod_tracking_if_generation(sandbox_id, generation, cause)
            .await?;
        Ok(())
    }
    pub(super) async fn live_pod_tracked(&self, id: SandboxId, uid: Option<&str>) -> SubRes<bool> {
        use {ActiveExecutionState::RecoveryFailed as RF, ActiveExecutionStatusRow as Row};
        let u = |x: &Row| x.pod_uid.as_ref().map(PodUid::as_str) == uid;
        let live_lc =
            |lc: &str| crate::store::is_non_terminal_lc(lc) && !is_suspended_lifecycle(lc);
        let ok = |x: Row| x.state != RF && u(&x) && live_lc(&x.lifecycle);
        let cur = self.store.active_execution_status(id).await?;
        Ok(uid.is_some() && cur.is_some_and(ok))
    }
    async fn try_delete_fenced_revoked_pod(
        &self,
        ((id, g, ft), own): ((SandboxId, i64, Ts), RevOwn),
        (pod_name, op, uid): (&str, &'static str, &str),
    ) -> SubRes<Option<Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError>>> {
        if !self
            .store
            .can_delete_revoked_pod((id, g), uid, ft, own)
            .await?
        {
            self.store.clear_revoked_pod(id, g, uid);
            return Ok(None);
        }
        let d = self.k8s_blocking_delete_sandbox_pod_for_operation(pod_name, op, Some((uid, None)));
        let res = d.await;
        if matches!(res, Ok(K8sBlockingDeleteOutcome::PreconditionFailed)) {
            self.store.clear_revoked_pod(id, g, uid);
        }
        Ok(Some(res))
    }
    /// Fence and delete a pod materialized under revoked ownership. `revoked_pre` and
    /// `can_delete_revoked_pod` verify under row locks that no live owner adopted `uid`
    /// before `DELETE` (`rev_map` blocks same-replica adoption); `revoked_step` preserves
    /// any cross-replica adoption that commits while HTTP `DELETE` is already in flight.
    pub(super) async fn fence_del_created(
        &self,
        (((id, g, ts), own), ((n, op, pfx), pod)): FenceDelArg<'_>,
        fin: RevokedFinalizer,
    ) -> SubRes<Option<FenceDel>> {
        use K8sBlockingDeleteOutcome as D;
        let inf = SubstrateError::restore_in_flight;
        let map_e = |e: SubstrateError| {
            let msg = format!("{pfx}{e}");
            if pfx.is_empty() { e } else { inf(msg) }
        };
        let raw = pod.uid().ok_or_else(|| inf(format!("{pfx}{n} no UID")))?;
        let uid = PodUid::parse(raw).map_err(|e| inf(format!("{pfx}pod {n} UID: {e}")))?;
        let (commit_tx, commit_rx) = tokio::sync::oneshot::channel();
        let (gk, tgt) = (((id, g, ts), own), (n.to_owned(), op, uid.clone()));
        let mut guard =
            RevokedCleanupGuard::armed(self.clone(), (gk, tgt, fin), (None, Some(commit_rx)));
        let pre = K8sStore::revoked_pre(
            &self.store,
            ((id, g), (Some(uid.as_str()), ts), own),
            commit_tx,
        );
        let pre_r = pre.await.map_err(map_e).inspect_err(|_| guard.disarm())?;
        let Some(ft) = pre_r else {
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
            let mut adopt_guard = pod.uid().and_then(|r| PodUid::parse(r).ok()).map(|uid| {
                let tgt = (name.to_owned(), "revoked_materialization_cleanup", uid);
                let hd = (((id, g, ts), own), tgt, RevokedFinalizer::RevokedStep);
                RevokedCleanupGuard::armed(self.clone(), hd, (Some((lc, pod.clone())), None))
            });
            let adopt_res = self
                .persist_redrive_pod((true, ((id, g, ts, lc), own), (name, pod)))
                .await;
            if let Some(ref mut guard) = adopt_guard {
                guard.disarm();
            }
            if adopt_res?.is_some() {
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
                return Err(E::Timeout {
                    message: keep("timed out deleting"),
                    phase: None,
                });
            }
            Ok(D::ObserveError) => return Err(unav(keep("unconfirmed"))),
            Err(x) => {
                return Err(E::Failed {
                    message: format!("delete {name}: {x}"),
                });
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

#[derive(Clone, Copy)]
pub(in super::super) enum RevokedFinalizer {
    RevokedStep,
    AbandonClaim,
}

type GuardAdopt = (SandboxLifecycle, SandboxPodView);
type GuardCommitRx = tokio::sync::oneshot::Receiver<Option<Ts>>;
type GuardTarget = (String, &'static str, PodUid);
type GuardKey = ((SandboxId, i64, Ts), RevOwn);
type GuardHead = (GuardKey, GuardTarget, RevokedFinalizer);
type GuardExtra = (Option<GuardAdopt>, Option<GuardCommitRx>);

pub(in super::super) struct RevokedCleanupGuard {
    substrate: Option<KubernetesSubstrate>,
    span: tracing::Span,
    key: GuardKey,
    target: Option<GuardTarget>,
    finalizer: RevokedFinalizer,
    adopt: Option<GuardAdopt>,
    commit_rx: Option<GuardCommitRx>,
    state: (Option<Ts>, bool),
}

impl RevokedCleanupGuard {
    fn armed(
        substrate: KubernetesSubstrate,
        (key, tgt, finalizer): GuardHead,
        (adopt, commit_rx): GuardExtra,
    ) -> Self {
        let span = tracing::Span::current();
        Self {
            substrate: Some(substrate),
            span,
            key,
            target: Some(tgt),
            finalizer,
            adopt,
            commit_rx,
            state: (None, false),
        }
    }
    pub(in super::super) fn disarm(&mut self) {
        self.substrate = None;
    }
}

const CLEANUP_DELAYS: [Duration; 5] = [
    Duration::ZERO,
    Duration::from_millis(50),
    Duration::from_millis(200),
    Duration::from_millis(500),
    Duration::from_millis(1000),
];

async fn run_revoked_cleanup(
    sub: KubernetesSubstrate,
    (((id, g, claim_ts), own), (pod_name, op, uid), finalizer): GuardHead,
    (adopt, commit_rx): GuardExtra,
    (fenced_ft, already_absent): (Option<Ts>, bool),
) {
    use K8sBlockingDeleteOutcome as D;
    if let Some((lc, adopt_pod)) = adopt {
        let x = (
            true,
            ((id, g, claim_ts, lc), own),
            (pod_name.as_str(), &adopt_pod),
        );
        match sub.persist_redrive_pod(x).await {
            Ok(None) => {}
            Ok(Some(())) | Err(_) => return,
        }
    }
    let (mut ft, mut pod_absent, u) = (fenced_ft, already_absent, uid.as_str());
    if !pod_absent {
        let skip0 = usize::from(ft.is_some());
        if ft.is_none()
            && let Some(rx) = commit_rx
        {
            match rx.await.ok() {
                Some(Some(committed)) => ft = Some(committed),
                Some(None) => return,
                None => {}
            }
        }
        for (attempt, &delay) in CLEANUP_DELAYS.iter().skip(skip0).enumerate() {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let cur_ft = match ft {
                Some(f) => f,
                None => {
                    let (tx, _rx) = tokio::sync::oneshot::channel();
                    match K8sStore::revoked_pre(&sub.store, ((id, g), (Some(u), claim_ts), own), tx)
                        .await
                    {
                        Ok(Some(f)) => *ft.insert(f),
                        Ok(None) => return,
                        Err(err) => {
                            tracing::warn!(%id, g, %pod_name, %uid, attempt, %err, "revoked pre-fence failed; retrying");
                            continue;
                        }
                    }
                }
            };
            let d = sub.try_delete_fenced_revoked_pod(((id, g, cur_ft), own), (&pod_name, op, u));
            match d.await {
                Ok(None | Some(Ok(D::PreconditionFailed))) => return,
                Ok(Some(Ok(D::Deleted | D::NotFound))) => {
                    pod_absent = true;
                    break;
                }
                Ok(Some(Ok(out @ (D::TimedOut | D::ObserveError)))) => {
                    tracing::warn!(%id, g, %pod_name, %uid, attempt, outcome = out.as_str(), "detached revoked pod delete unconfirmed; retrying");
                }
                Ok(Some(Err(err))) => {
                    tracing::warn!(%id, g, %pod_name, %uid, attempt, %err, "detached revoked pod delete failed; retrying");
                }
                Err(err) => {
                    tracing::warn!(%id, g, %pod_name, %uid, attempt, %err, "revoked delete fence check failed; retrying");
                }
            }
        }
        if !pod_absent {
            tracing::warn!(%id, g, %pod_name, %uid, "exhausted detached revoked pod delete retries; keeping active tracking");
            return;
        }
    }
    let Some(ft) = ft else { return };
    for (attempt, &delay) in CLEANUP_DELAYS
        .iter()
        .skip(usize::from(already_absent))
        .enumerate()
    {
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let res = match finalizer {
            RevokedFinalizer::RevokedStep => sub
                .store
                .revoked_step(((id, g), (Some(u), ft), own))
                .await
                .map(|c| !matches!(c, PodTrackingCleanup::Deferred(_))),
            RevokedFinalizer::AbandonClaim => sub
                .store
                .abandon_claim_at(((id, g), own, Some(ft)))
                .await
                .map(|_| true),
        };
        match res {
            Ok(clear) => {
                if clear {
                    sub.store.clear_revoked_pod(id, g, u);
                }
                return;
            }
            Err(err) => {
                tracing::warn!(%id, g, %pod_name, %uid, attempt, %err, "detached revoked pod finalization failed; retrying")
            }
        }
    }
}

impl Drop for RevokedCleanupGuard {
    fn drop(&mut self) {
        use tracing::Instrument;
        let (Some(sub), Some(tgt)) = (self.substrate.take(), self.target.take()) else {
            return;
        };
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let (((id, g, _), _), hd, st) = (self.key, (self.key, tgt, self.finalizer), self.state);
        let ex = (self.adopt.take(), self.commit_rx.take());
        let span = tracing::info_span!(parent: &self.span, "substrate.k8s.revoked_pod_cleanup", sandbox_id = %id, generation = g);
        let tracker = sub.task_tracker.clone();
        tracker.spawn(
            async move {
                #[cfg(test)]
                let notify = std::sync::Arc::clone(&sub.store.revoked_cleanup_notify);
                run_revoked_cleanup(sub, hd, ex, st).await;
                #[cfg(test)]
                notify.notify_waiters();
            }
            .instrument(span),
        );
    }
}
type SubRes<T> = Result<T, SubstrateError>;
type Ts = time::OffsetDateTime;
pub(super) type RevOwn = (Option<Uuid>, Option<SandboxActivationAttemptId>);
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
