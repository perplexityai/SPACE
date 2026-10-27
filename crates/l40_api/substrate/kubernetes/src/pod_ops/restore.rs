//! Restore hydration and plans: hydrating a restored execution from its pod and
//! resolving the suspend or stopped restore plan.

use super::*;

pub(crate) struct SuspendRestorePlan {
    pub source_node_name: Option<String>,
    pub storage_uri: Option<String>,
    /// The artifact `storage_uri` holds, which sandbox-manager compares its
    /// local row against. Only the stopped re-placement plan sets it; the
    /// node refuses it with any other wake target.
    pub expected_local_artifact_id: Option<pplx_space_snapshot_model::LocalArtifactId>,
}

/// Outcome of [`KubernetesSubstrate::hydrate_restored_execution`]: the
/// kube-verified repair of an active execution row whose pod metadata a dead
/// wake handler never persisted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExecutionHydrationOutcome {
    /// A live Running pod matching the active execution's generation was
    /// found and its `pod_uid`/`pod_ip` were persisted onto the execution
    /// row. The execution is now routable.
    Hydrated,
    /// The execution row was already routable (`running` + `pod_ip`) — a
    /// concurrent hydration (e.g. the real wake path) won the race.
    AlreadyRoutable,
    /// The execution is not routable: the row has no active execution, the
    /// pod is gone from the apiserver, the pod that exists does not match the
    /// active execution (wrong sandbox/generation, not Running, deleting, or
    /// no IP yet), the row is `recovering`, or the execution was retired or
    /// replaced mid-read. At most, the pod identity was recorded on an
    /// execution row that is not running, such as a `recovering` one.
    NotRoutable,
}

/// Whether `pod`'s identity annotations match this sandbox execution — the
/// sandbox-id and execution-generation stamps written at create time. Phase-
/// agnostic (unlike [`restored_pod_routability`]): used to recognize a
/// still-Pending successor a prior interrupted attempt created.
pub(crate) fn pod_matches_execution_generation(
    pod: &SandboxPodView,
    sandbox_id: SandboxId,
    generation: i64,
) -> bool {
    pod.annotation(SandboxPodKey::SandboxId) == Some(sandbox_id.to_string().as_str())
        && pod
            .annotation(SandboxPodKey::ExecutionGeneration)
            .and_then(|value| value.parse::<i64>().ok())
            == Some(generation)
}

/// Pure routability check for a pod fetched to back an active execution.
/// Returns the identity to hydrate only when **all** of these hold:
///
/// * the pod's sandbox-id and execution-generation annotations match this
///   execution ([`pod_matches_execution_generation`] — never trust a name
///   collision or a stale prior-generation pod),
/// * the pod is phase `Running` and not being deleted,
/// * the pod has a UID, an IP, and a scheduled node name.
pub(super) fn restored_pod_routability(
    pod: &SandboxPodView,
    sandbox_id: SandboxId,
    generation: i64,
) -> Option<RoutablePodIdentity> {
    if !pod_matches_execution_generation(pod, sandbox_id, generation) {
        return None;
    }
    if pod.is_deleting() {
        return None;
    }
    if pod.phase() != Some("Running") {
        return None;
    }
    let pod_uid = pod.uid().filter(|u| !u.trim().is_empty())?.to_owned();
    let pod_ip = pod.pod_ip()?.to_owned();
    let node_name = super::support::assigned_pod_node_name(pod)?.to_owned();
    Some(RoutablePodIdentity {
        pod_uid,
        pod_ip,
        node_name,
    })
}

impl KubernetesSubstrate {
    /// Kube-verified repair of an active execution row whose pod metadata was
    /// never persisted — the wake handler created the pod and the node-side
    /// restore succeeded, but the handler died before `persist_pod_metadata`
    /// ran, leaving the execution unroutable (`pod_ip` NULL / not `running`)
    /// while a healthy pod serves traffic. It answers this substrate's
    /// [`SubstrateAdapter::ensure_routable_execution`], which the cluster
    /// controller's transient-lifecycle sweeper and the api's cancelled-wake
    /// completion redrive call before converging an alive `restoring` row to
    /// `started`: in this substrate `started` is a contract that a routable
    /// execution exists, and asserting it without one wedges the sandbox
    /// behind the gen≥2 fresh-pod refusal.
    ///
    /// Truth-copying, not truth-inventing: the only write is
    /// [`K8sStore::persist_fenced_pod_metadata`] — CAS-guarded on the observed
    /// execution generation and pod fence — and only
    /// with values read from an **uncached** apiserver GET of a pod whose
    /// sandbox-id and generation annotations match the active execution
    /// ([`restored_pod_routability`]). `sandboxes` node placement is not
    /// rewritten here, while `k8s_node_name` on the execution row is hydrated
    /// from the verified pod so a replacement pod never clears it.
    ///
    /// `budget` bounds the apiserver GET so a wedged apiserver can't stall
    /// the caller's loop. A timeout or transport error is returned as an
    /// error (the caller defers and retries next tick), never as
    /// `NotRoutable`.
    ///
    /// A hydration write that no-ops because the active execution was
    /// retired or replaced between the apiserver GET and the persist (the
    /// generation-guarded `persist_pod_metadata` reports this) returns
    /// `NotRoutable`, never `Hydrated`. Even so, the returned outcome is
    /// advisory, not a fence — `Hydrated`/`AlreadyRoutable` can go stale the
    /// instant this returns. Each caller's converge CAS (the sweeper's and
    /// the redrive's) re-checks routability inside the `UPDATE` itself; do
    /// not treat this outcome as proof for any other lifecycle write.
    pub(crate) async fn hydrate_restored_execution(
        &self,
        sandbox_id: SandboxId,
        budget: Duration,
    ) -> Result<ExecutionHydrationOutcome, SubstrateError> {
        let sandbox_uuid = sandbox_id;
        let Some(execution) = self.store.active_execution_status(sandbox_uuid).await? else {
            return Ok(ExecutionHydrationOutcome::NotRoutable);
        };
        if execution.state == ActiveExecutionState::Running
            && execution.pod_ip.is_some()
            && execution.k8s_node_name.is_some()
        {
            return Ok(ExecutionHydrationOutcome::AlreadyRoutable);
        }
        // Authoritative uncached GET: DB state is about to be written from
        // this answer, so reflector lag must not stand in for the apiserver.
        let pod = match timeout(budget, self.read_sandbox_pod_uncached(&execution.pod_name)).await {
            Ok(Ok(pod)) => pod,
            Ok(Err(err)) => {
                return Err(SubstrateError::Failed {
                    message: format!(
                        "failed to fetch Kubernetes pod {} for execution hydration: {err}",
                        execution.pod_name
                    ),
                });
            }
            Err(_) => {
                return Err(SubstrateError::Timeout {
                    message: format!(
                        "timed out fetching Kubernetes pod {} for execution hydration",
                        execution.pod_name
                    ),
                    phase: None,
                });
            }
        };
        let Some(identity) = pod
            .as_ref()
            .and_then(|pod| restored_pod_routability(pod, sandbox_uuid, execution.generation))
        else {
            return Ok(ExecutionHydrationOutcome::NotRoutable);
        };
        let pod_client = pod.as_ref().and_then(|pod| pod.client_id());
        let meta = (
            Some(identity.pod_uid.as_str()),
            Some(identity.pod_ip.as_str()),
            Some(identity.node_name.as_str()),
            pod_client.as_ref(),
        );
        match self
            .store
            .persist_fenced_pod_metadata(
                sandbox_uuid,
                (execution.generation, execution.pod_fence()),
                meta,
                (None, PlacementRetryDisposition::RetryConverges),
            )
            .await?
        {
            // `Hydrated` is claimed only when the resulting row satisfies
            // the exact predicate the converge CAS checks: `running` with a
            // pod IP.
            Some((ActiveExecutionState::Running, _)) => Ok(ExecutionHydrationOutcome::Hydrated),
            // The row exists but is not `running` — e.g. `recovering`, whose
            // promote to `running` is owned by the node-side recovery flow
            // and deliberately not overridden by a metadata write. The pod
            // IP is recorded, but the execution is not routable yet.
            Some(_) => Ok(ExecutionHydrationOutcome::NotRoutable),
            // The active execution was retired or replaced (a concurrent
            // wake claimed a new generation) between the apiserver GET and
            // the persist — nothing was written and the pod we verified no
            // longer backs the active execution.
            None => Ok(ExecutionHydrationOutcome::NotRoutable),
        }
    }

    async fn existing_suspend_restore_annotations(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<SuspendRestorePlan>, SubstrateError> {
        let Some(execution) = self.store.active_execution_status(sandbox_id).await? else {
            return Ok(None);
        };
        let Some(pod) = self
            .read_sandbox_pod_settled_bounded(
                &execution.pod_name,
                execution.pod_uid.as_ref().map(PodUid::as_str),
                "failed to query Kubernetes restore pod",
            )
            .await?
        else {
            return Ok(None);
        };
        let storage_uri = pod
            .annotation(SandboxPodKey::SuspendRestoreStorageUri)
            .map(str::to_owned);
        if let Some(storage_uri) = &storage_uri {
            StorageUri::parse(storage_uri).map_err(|err| SubstrateError::Failed {
                message: format!("invalid suspend restore storage URI on Kubernetes pod: {err}"),
            })?;
        }
        let source_node_name = pod
            .annotation(SandboxPodKey::SuspendRestoreSourceNode)
            .filter(|value| !value.trim().is_empty())
            .map(str::to_owned);
        if source_node_name.is_none() && storage_uri.is_none() {
            return Ok(None);
        }
        Ok(Some(SuspendRestorePlan {
            source_node_name,
            storage_uri,
            expected_local_artifact_id: None,
        }))
    }

    pub(crate) async fn suspend_restore_plan(
        &self,
        sandbox: &Sandbox,
        snapshot: RestoreSnapshotChoice,
    ) -> Result<SuspendRestorePlan, SubstrateError> {
        if self.store.is_memory_dropped_disk_pin(sandbox.id).await? {
            return Err(super::store::memory_dropped_restore_pending());
        }
        let existing = self
            .existing_suspend_restore_annotations(sandbox.id)
            .await?;
        // An unordered history refuses a remote source. A restore on the
        // sandbox's own node can still load its local copy, the state it last
        // suspended with there, so that refusal is kept for when there's no
        // source node.
        let mut unordered = None;
        // A plan read back from the restore annotations on the active
        // execution's pod, in any phase, belongs to a restore already
        // materialized for that execution; it is never redirected.
        let from_live_pod = existing.is_some();
        let storage_uri = match existing.as_ref().and_then(|plan| plan.storage_uri.clone()) {
            Some(storage_uri) => Some(storage_uri),
            None => {
                // Evacuation restores and restore retries select the newest
                // full snapshot rather than the placement-fresh one: it waits
                // for the current suspend upload (not a stale prior-cycle
                // snapshot) and survives a failed restore attempt's placement
                // bump (see `selected_suspend_restore_storage_uri`).
                match self
                    .store
                    .selected_suspend_restore_storage_uri(sandbox, snapshot)
                    .await
                {
                    Err(error @ SubstrateError::RestoreContextUnavailable { .. })
                        if snapshot == RestoreSnapshotChoice::SourceNodeOrFresh =>
                    {
                        unordered = Some(error);
                        None
                    }
                    result => result?,
                }
            }
        };
        if snapshot == RestoreSnapshotChoice::NewestRemote {
            return storage_uri
                .map(|storage_uri| SuspendRestorePlan {
                    source_node_name: None,
                    storage_uri: Some(storage_uri),
                    expected_local_artifact_id: None,
                })
                .ok_or_else(|| SubstrateError::Conflict {
                    message: "cannot evacuate suspended sandbox without a ready remote snapshot"
                        .to_string(),
                });
        }
        let source_node_name = match existing.and_then(|plan| plan.source_node_name) {
            Some(source_node_name) => Some(source_node_name),
            None => self.store.restore_source_node_name(sandbox).await?,
        };
        // Refused remotely, the restore has only the source node's local copy:
        // a node that's gone has none, and a node-only pod there would never
        // come up. One that's registered but not ready may come back.
        let unordered_refusal = unordered.is_some();
        if storage_uri.is_none()
            && let Some(unordered) = unordered
        {
            let Some(node_name) = source_node_name.as_deref() else {
                return Err(unordered);
            };
            match self.store.restore_source_node_ready(node_name).await? {
                Some(true) => {}
                Some(false) => {
                    return Err(SubstrateError::Unavailable {
                        message: format!(
                            "{unordered}; the node holding its local copy isn't ready"
                        ),
                    });
                }
                None => return Err(unordered),
            }
        }
        if source_node_name.is_none() && storage_uri.is_none() {
            return Err(SubstrateError::Timeout {
                message: "cannot restore suspended sandbox before source node or remote snapshot is available"
                    .to_string(),
                phase: None,
            });
        }
        if !from_live_pod
            && !unordered_refusal
            && let (Some(source_node), None) = (source_node_name.as_deref(), storage_uri.as_ref())
            && let Some(redirect) = self
                .cpu_incompatible_local_source_redirect(sandbox, source_node)
                .await?
        {
            return Ok(redirect);
        }
        Ok(SuspendRestorePlan {
            source_node_name,
            storage_uri,
            expected_local_artifact_id: None,
        })
    }

    /// Resolve where a `stopped` sandbox is restarted from: its source node,
    /// or, when no node is known, its evacuated disk artifact in S3.
    ///
    /// **With the node known, the artifact is dropped**, which selects
    /// [`parse_pod_create_context`]'s node-only shape: the pod is pre-bound to
    /// that node (`spec.nodeName`) and can't land anywhere else. That's the only
    /// node the start can complete on. The artifact is a disk artifact (the
    /// selector reads only `type = 'disk'`), and sandbox-manager boots a disk
    /// artifact only where its rootfs already is (see below), so the
    /// preference-plus-fallback shape a node and a URI together would select
    /// buys no fallback. What it costs is a start the scheduler sends to
    /// another node that still holds a `stopped` row for the sandbox, such as
    /// a source a stopped evacuation released and an operator then undrained:
    /// the shim cold-starts that row, which is older than the sandbox's
    /// current disk, and the writes since are silently gone. A portable
    /// artifact would keep the fallback; a stopped sandbox has none today, and
    /// a suspended one restores through [`Self::suspend_restore_plan`], which
    /// keeps both.
    ///
    /// Both absent stays [`SubstrateError::Timeout`] -> 503 + `Retry-After`. A
    /// `start` racing the evacuation window is asked to retry, not told the
    /// sandbox is broken.
    ///
    /// ## Known asymmetry with [`Self::suspend_restore_plan`]
    ///
    /// That one consults [`Self::existing_suspend_restore_annotations`] first,
    /// reusing whatever plan is already stamped on the live pod; this one
    /// always re-derives from Postgres. The *write* half is shared — the pod
    /// builder stamps both annotations whenever the plan carries them — so on
    /// a retry against a pod a prior attempt already created for this
    /// generation, the two attempts can resolve different URIs if the pin
    /// advanced in between. The stopped evacuation's pin write
    /// (`pplx_space_sandbox_store::drain::record_stopped_evacuation_artifact`,
    /// which the cluster controller's node drain calls) lands before its
    /// teardown and refuses to replace a pin with a different id, so it does
    /// not advance the pin mid-evacuation; the read-back is still not wired.
    ///
    /// ## A stopped evacuation in flight is refused
    ///
    /// Once a drain has evacuated the sandbox and released the node holding its
    /// local copy, neither source is usable yet:
    ///
    /// * the node name `restore_source_node_name` would return is not a
    ///   source — its executions fallback still names the drained node,
    ///   because retiring an execution marks the row inactive without deleting
    ///   it, and that node is cordoned, about to disappear, and has no bytes;
    /// * the URI cannot boot it either. sandbox-manager restores a URI-only
    ///   `stopped` start through its cross-node checkpoint path, whose
    ///   finalize accepts only a full artifact
    ///   (`transition_restored_sandbox_to_suspended_parts`), so a disk
    ///   artifact stages and then fails, and the readiness wait re-drives a
    ///   pod that never comes up. That's why the plan above drops the
    ///   artifact once the node is known: until sandbox-manager can boot a
    ///   same-id disk artifact, a start cannot complete on a node other than
    ///   the source.
    ///
    /// So the plan answers [`SubstrateError::Timeout`] — 503 with
    /// `Retry-After` — for as long as the evacuation leaves the sandbox
    /// unplaced. The drain's restore sweep places it again
    /// ([`Self::stopped_evacuation_restore_plan`]), after which the row has a
    /// node and this refusal no longer applies.
    pub(super) async fn stopped_restore_plan(
        &self,
        sandbox: &Sandbox,
    ) -> Result<SuspendRestorePlan, SubstrateError> {
        let source = self.store.restore_source_plan(sandbox.id).await?;
        if source.stopped_evacuation_unplaced {
            return Err(stopped_evacuation_pending());
        }
        let source_node_name = source.node_name;
        let storage_uri = match source_node_name {
            Some(_) => None,
            None => {
                self.store
                    .selected_stopped_restore_storage_uri(sandbox)
                    .await?
            }
        };
        if source_node_name.is_none() && storage_uri.is_none() {
            return Err(SubstrateError::Timeout {
                message: "cannot restart stopped sandbox before its source node or evacuated \
                          disk artifact is available"
                    .to_string(),
                phase: None,
            });
        }
        Ok(SuspendRestorePlan {
            source_node_name,
            storage_uri,
            expected_local_artifact_id: None,
        })
    }

    /// The plan the drain's restore sweep re-places an evacuated `stopped`
    /// sandbox with: the exact URI of its durable disk artifact and the
    /// artifact id it holds, and no source node.
    ///
    /// No source node because the drain released it: its teardown's release
    /// cleared the placement, and the node is cordoned and on its way out with
    /// whatever rootfs it still holds, so the pod is placed the way any
    /// evacuation pod is, from the URI alone.
    ///
    /// No pod-annotation reuse, unlike [`Self::suspend_restore_plan`]: the
    /// annotation carries only the URI, and the node needs the artifact id too.
    /// Reading both from one Postgres row keeps them describing the same
    /// artifact. The pin they come from does not move during an evacuation
    /// (see [`Self::stopped_restore_plan`]'s asymmetry note), so a retry against
    /// a pod an earlier attempt created resolves the same pair.
    ///
    /// A row with no ready, pinned disk artifact answers
    /// [`SubstrateError::Conflict`], the same refusal a suspended evacuation
    /// without a ready remote snapshot gets. The sweep only lists a stopped
    /// evacuation once that artifact is ready, so reaching this is drift
    /// rather than a wait.
    pub(crate) async fn stopped_evacuation_restore_plan(
        &self,
        sandbox: &Sandbox,
    ) -> Result<SuspendRestorePlan, SubstrateError> {
        let source = self
            .store
            .selected_stopped_evacuation_restore_source(sandbox.id)
            .await?
            .ok_or_else(|| SubstrateError::Conflict {
                message: "cannot re-place an evacuated stopped sandbox without a ready, pinned \
                          disk artifact"
                    .to_string(),
            })?;
        Ok(SuspendRestorePlan {
            source_node_name: None,
            storage_uri: Some(source.storage_uri),
            expected_local_artifact_id: Some(source.local_artifact_id),
        })
    }
}
