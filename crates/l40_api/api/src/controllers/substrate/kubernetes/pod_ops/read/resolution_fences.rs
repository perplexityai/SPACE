//! Execution-fence verification and missing-pod retirement helpers for
//! [`KubernetesSubstrate::resolve_pod_instance_inner`].

use super::*;

impl KubernetesSubstrate {
    pub(super) async fn retire_missing_pod_for_resolution(
        &self,
        sandbox_id: SandboxId,
        row: &ActiveExecutionStatusRow,
        observed_pod_uid: Option<&str>,
        allow_reresolve: bool,
        is_unfenced_teardown: bool,
    ) -> Result<MissingPodResolution, ResolvePodInstanceError> {
        if row.state == ActiveExecutionState::RecoveryFailed {
            match self
                .store
                .converge_failed_recovery_after_pod_absence_if_generation(
                    sandbox_id,
                    row.generation,
                    observed_pod_uid,
                    row.pod_ip.as_deref(),
                    row.k8s_node_name.as_deref(),
                )
                .await?
            {
                FailedRecoveryPodAbsenceOutcome::NotMatched if allow_reresolve => {
                    return Ok(MissingPodResolution::Reresolve);
                }
                FailedRecoveryPodAbsenceOutcome::NotMatched => {
                    self.classify_exhausted_cleanup_cas_mismatch(
                        sandbox_id,
                        "failed-recovery absence cleanup",
                    )
                    .await?;
                }
                FailedRecoveryPodAbsenceOutcome::ClaimPreserved { updated_at } => {
                    tracing::debug!(
                        sandbox_id = %sandbox_id,
                        generation = row.generation,
                        pod_name = %row.pod_name,
                        "failed recovery pod is absent; clearing cached route and preserving execution claim"
                    );
                    return Ok(MissingPodResolution::ClaimPreserved { updated_at });
                }
                FailedRecoveryPodAbsenceOutcome::ConvergedSuspended => {
                    tracing::info!(
                        sandbox_id = %sandbox_id,
                        generation = row.generation,
                        pod_name = %row.pod_name,
                        "failed recovery pod is absent; converged current durable snapshot to suspended"
                    );
                }
            }
            return Ok(MissingPodResolution::Retired);
        }
        if row.lifecycle == SandboxLifecycle::Suspending.as_str()
            && let Some(pod_uid) = observed_pod_uid
            && self
                .store
                .finalize_missing_suspending_pod_with_current_snapshot(
                    sandbox_id,
                    row.generation,
                    pod_uid,
                )
                .await?
        {
            tracing::info!(
                sandbox_id = %sandbox_id,
                generation = row.generation,
                pod_name = %row.pod_name,
                "finalized suspended sandbox after its pod disappeared with a current durable snapshot"
            );
            return Ok(MissingPodResolution::Retired);
        }
        if is_unfenced_teardown
            && observed_pod_uid.is_none()
            && execution_pod_lookup_in_flight(row.state)
        {
            if row.activation_attempt_live
                || (row.lifecycle != SandboxLifecycle::Creating.as_str() && !row.create_age_expired)
            {
                return Err(ResolvePodInstanceError::InFlightExecution {
                    generation: row.generation,
                });
            }
            if !stale_restore_execution_create(&row.lifecycle, row.state, row.create_age_expired) {
                return Ok(MissingPodResolution::ClaimPreserved {
                    updated_at: row.updated_at,
                });
            }
        }
        match self
            .store
            .forget_missing_pod_tracking_if_generation_and_pod_uid(
                sandbox_id,
                row.generation,
                observed_pod_uid,
            )
            .await?
        {
            MissingPodTrackingCleanupOutcome::Forgotten => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name = %row.pod_name,
                    cached_pod_ip = ?row.pod_ip,
                    "tracked Kubernetes sandbox pod is authoritatively absent; clearing cached pod IP"
                );
                Ok(MissingPodResolution::Retired)
            }
            MissingPodTrackingCleanupOutcome::DeferredToSuspend
            | MissingPodTrackingCleanupOutcome::SandboxAbsent => Ok(MissingPodResolution::Retired),
            MissingPodTrackingCleanupOutcome::NotMatched => {
                if allow_reresolve {
                    tracing::debug!(
                        sandbox_id = %sandbox_id,
                        generation = row.generation,
                        pod_name = %row.pod_name,
                        observed_pod_uid = ?observed_pod_uid,
                        "missing-pod cleanup skipped after concurrent execution update; re-resolving"
                    );
                    return Ok(MissingPodResolution::Reresolve);
                }
                self.classify_exhausted_cleanup_cas_mismatch(sandbox_id, "missing-pod cleanup")
                    .await?;
                Ok(MissingPodResolution::Retired)
            }
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "the sandbox, initial row, tracked pod identity/timestamp/IP/node, live UID, retry flag, and log context are distinct"
    )]
    pub(super) async fn verify_no_reachable_runtime_fence(
        &self,
        sandbox_id: SandboxId,
        row: &ActiveExecutionStatusRow,
        expected_pod_uid: Option<&str>,
        expected_updated_at: Option<time::OffsetDateTime>,
        expected_pod_ip: Option<&str>,
        expected_node_name: Option<&str>,
        live_pod_uid: Option<&str>,
        allow_reresolve: bool,
        context: &'static str,
    ) -> Result<NoReachableRuntimeFence, ResolvePodInstanceError> {
        if expected_pod_uid.is_some_and(|expected| live_pod_uid != Some(expected)) {
            if allow_reresolve {
                return Ok(NoReachableRuntimeFence::Reresolve);
            }
            self.classify_exhausted_cleanup_cas_mismatch(sandbox_id, context)
                .await?;
            return Ok(NoReachableRuntimeFence::Inactive);
        }
        let Some(current) = self.store.active_execution_status(sandbox_id).await? else {
            return Ok(NoReachableRuntimeFence::Inactive);
        };
        if is_suspended_lifecycle(&current.lifecycle) {
            return Ok(NoReachableRuntimeFence::Inactive);
        }
        let current_pod_uid = current.pod_uid.as_ref().map(PodUid::as_str);
        let entered_in_flight_lookup = current.state != row.state
            && execution_pod_lookup_in_flight(current.state)
            && !stale_restore_execution_create(
                &current.lifecycle,
                current.state,
                current.create_age_expired,
            );
        if current.generation != row.generation
            || current_pod_uid != expected_pod_uid
            || expected_updated_at.is_some_and(|ts| current.updated_at != ts)
            || current.pod_ip.as_deref() != expected_pod_ip
            || current.k8s_node_name.as_deref() != expected_node_name
            || entered_in_flight_lookup
        {
            if allow_reresolve {
                tracing::debug!(
                    sandbox_id = %sandbox_id,
                    generation = row.generation,
                    expected_pod_uid = ?expected_pod_uid,
                    current_generation = current.generation,
                    current_pod_uid = ?current_pod_uid,
                    context,
                    "no-reachable-runtime verdict lost its execution fence to a concurrent update; re-resolving"
                );
                return Ok(NoReachableRuntimeFence::Reresolve);
            }
            self.classify_exhausted_cleanup_cas_mismatch(sandbox_id, context)
                .await?;
            return Ok(NoReachableRuntimeFence::Inactive);
        }
        Ok(NoReachableRuntimeFence::Holds)
    }

    pub(super) async fn classify_exhausted_cleanup_cas_mismatch(
        &self,
        sandbox_id: SandboxId,
        context: &'static str,
    ) -> Result<(), ResolvePodInstanceError> {
        if self
            .store
            .active_execution_status(sandbox_id)
            .await?
            .is_none_or(|row| is_suspended_lifecycle(&row.lifecycle))
        {
            return Ok(());
        }
        Err(ResolvePodInstanceError::FenceLost {
            message: format!(
                "Kubernetes sandbox pod {context} lost its execution fence to a concurrent update for sandbox {sandbox_id}"
            ),
        })
    }
}

pub(super) fn no_reachable_runtime_delete_fence(
    generation: i64,
    pod_name: &str,
    tracked_pod_uid: Option<&str>,
    tracked_updated_at: Option<time::OffsetDateTime>,
    pod: &SandboxPodView,
    include_resource_version: bool,
    node_check: Option<NoRuntimeNodeCheck>,
) -> Option<Box<NoReachableRuntimeDeleteFence>> {
    let pod_name = PodName::parse(pod_name).ok()?;
    let pod_uid = pod.uid().and_then(|uid| PodUid::parse(uid).ok())?;
    let resource_version = include_resource_version
        .then(|| {
            pod.resource_version()
                .and_then(|version| PodResourceVersion::parse(version).ok())
        })
        .flatten();
    Some(Box::new(NoReachableRuntimeDeleteFence {
        generation,
        pod_name,
        pod_uid,
        tracked_pod_uid: tracked_pod_uid.and_then(|uid| PodUid::parse(uid).ok()),
        tracked_updated_at,
        resource_version,
        node_check,
    }))
}

pub(in crate::controllers::substrate::kubernetes::pod_ops) fn terminal_cleanup_phase_after_uncached_check(
    cached_phase: TerminalPodPhase,
    authoritative_pod: Option<&SandboxPodView>,
) -> Option<TerminalPodPhase> {
    match authoritative_pod {
        Some(pod) => terminal_pod_phase(pod),
        None => Some(cached_phase),
    }
}

pub(in crate::controllers::substrate::kubernetes::pod_ops) fn succeeded_pod_publication_grace_remaining(
    pod: &SandboxPodView,
    now: jiff::Timestamp,
) -> Option<Duration> {
    if terminal_pod_phase(pod) != Some(TerminalPodPhase::Succeeded) {
        return None;
    }
    let finished_at = pod
        .container_statuses()
        .all()
        .filter_map(|state| state.terminated.as_ref()?.finished_at)
        .max()?;
    let grace = jiff::SignedDuration::from_secs(
        i64::try_from(SUCCEEDED_POD_SUSPEND_PUBLICATION_GRACE.as_secs()).ok()?,
    );
    let deadline = finished_at.checked_add(grace).ok()?;
    let remaining = deadline.duration_since(now);
    Some(
        Duration::try_from(remaining)
            .ok()?
            .min(SUCCEEDED_POD_SUSPEND_PUBLICATION_GRACE),
    )
}

impl KubernetesSubstrate {
    /// Read-only counterpart to the repairing resolver. Missing, terminal, or
    /// replaced pods belong to recovery; a reachability probe cannot delete
    /// them or change execution tracking while its request can be cancelled.
    pub(in crate::controllers::substrate::kubernetes) async fn resolve_reachable_pod_ip(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<PodIp>, SubstrateError> {
        let Some(row) = self.store.active_execution_status(sandbox_id).await? else {
            return Ok(None);
        };
        // A restoring pod is not reachable for a request: see
        // `join_restore_before_dial`.
        if is_suspended_lifecycle(&row.lifecycle)
            || is_restoring_lifecycle(&row.lifecycle)
            || execution_pod_lookup_in_flight(row.state)
            || row.pod_uid.is_none()
            || row.pod_ip.is_none()
        {
            return Ok(None);
        }
        let pod = match self
            .read_cached_sandbox_pod_for_uid(
                &row.pod_name,
                row.pod_uid.as_ref().map(PodUid::as_str),
                self.budgets.reflector_wait,
                CacheTrustPolicy::SettledOrHealthyWatch,
            )
            .await
        {
            Some(pod) => pod,
            None => match self
                .fetch_sandbox_pod_bounded(&row.pod_name, "failed to read reachable sandbox pod")
                .await?
            {
                Some(pod) => pod,
                None => return Ok(None),
            },
        };
        if pod.is_deleting()
            || terminal_pod_phase(&pod).is_some()
            || unbound_unschedulable_message(&pod).is_some()
            || row.pod_uid.as_ref().map(PodUid::as_str) != pod.uid()
        {
            return Ok(None);
        }
        let address =
            current_pod_ip_with_source(&pod, row.pod_uid.as_ref(), row.pod_ip.as_deref())?;
        // Let the owned path publish changed routing evidence before returning
        // a client; otherwise ingress would repeatedly resolve stale metadata.
        if row.pod_ip != address.map(|(ip, _)| ip.to_string())
            || row.k8s_node_name.as_deref() != assigned_pod_node_name(&pod)
        {
            return Ok(None);
        }
        let Some(address) = address else {
            return Ok(None);
        };
        // An address kubelet has not published is reachable only while the
        // worker behind it reports this execution.
        let target = PodProxyWaitTarget {
            pod_name: row.pod_name.as_str(),
            pod_uid: row.pod_uid.as_ref().map(PodUid::as_str),
            generation: row.generation,
        };
        let Some(ip) = self
            .verified_runtime_pod_ip(sandbox_id, address, &target)
            .await
            .ok()
            .flatten()
        else {
            return Ok(None);
        };
        let Some(latest) = self.store.active_execution_status(sandbox_id).await? else {
            return Ok(None);
        };
        if latest.generation != row.generation
            || latest.state == ActiveExecutionState::Suspended
            || matches!(
                latest.lifecycle.as_str(),
                "suspended" | "suspending" | "restoring"
            )
            || execution_pod_lookup_in_flight(latest.state)
            || latest.pod_uid != row.pod_uid
            || latest.pod_ip.as_deref() != Some(&ip.to_string())
        {
            return Ok(None);
        }
        Ok(Some(ip))
    }
}
