//! Selected-execution wake: the wake pod IP and binding, the activation wake
//! action, and its dispatch status.

use super::*;
use crate::store::RestoreDispatch;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SelectedWakeOutcome {
    pub(crate) dispatch: WakeDispatchStatus,
    pub(crate) landed: bool,
    pub(crate) pod_ip: Option<PodIp>,
    /// The guest shape the node reported for a landed Wake.
    pub(super) effective_shape: Option<pplx_space_sbx_mgr_client::proto::SandboxEffectiveShape>,
}

impl SelectedWakeOutcome {
    pub(crate) fn applied_shape(self) -> Option<pplx_space_substrate::AppliedSandboxResources> {
        pplx_space_substrate::AppliedSandboxResources::from_proto(self.effective_shape)
    }

    pub(crate) fn record(
        self,
        details: SandboxEventDetails,
        readiness: Option<pplx_space_substrate::AppliedSandboxResources>,
    ) -> SandboxEventDetails {
        if !self.landed {
            let applied = readiness.unwrap_or_default();
            return details
                .reason("resident_route_unchanged_readiness_fallback")
                .applied_shape(applied.vcpu, applied.memory_mib);
        }
        let shape = self.effective_shape.unwrap_or_default();
        let applied = self.applied_shape().unwrap_or_default();
        details
            .effective_shape(shape.vcpu, shape.memory_mib)
            .applied_shape(applied.vcpu, applied.memory_mib)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WakeDispatchStatus {
    NotDispatched,
    /// The only Wake sent was answered with a refusal the node gives before
    /// it stages anything, so it left no work behind.
    RefusedBeforeStaging,
    MayHaveLanded,
}

impl WakeDispatchStatus {
    pub(crate) const fn was_dispatched(self) -> bool {
        matches!(self, Self::RefusedBeforeStaging | Self::MayHaveLanded)
    }

    /// An operation owner may be released after failure only when no node-side
    /// work or delayed completion receipt can exist.
    pub(crate) const fn operation_release_is_safe(self) -> bool {
        matches!(self, Self::NotDispatched | Self::RefusedBeforeStaging)
    }
}

#[derive(Debug)]
pub(crate) struct ActivationWakeFailure {
    pub(crate) error: SubstrateError,
    pub(crate) dispatch: WakeDispatchStatus,
    /// The pre-Wake dispatch check found the restore taken over, so no Wake
    /// went out from this attempt and another owner now drives the restore.
    /// Set only for that refusal, never for another `RestoreInFlight`.
    pub(crate) restore_taken_over: bool,
}

#[derive(Clone, Copy, Debug)]
struct SelectedWakeSettings {
    required_generation: Option<u64>,
    policy: WakeWaitPolicy,
    require_split_receipt_capability: bool,
    phase_deadline: Instant,
    /// The user restore lease the Wake is sent under, when the restore
    /// dispatch fence is on: ownership is confirmed under it, and its fence
    /// cleared, before the first send.
    restore_dispatch: Option<Uuid>,
}

impl ActivationWakeFailure {
    pub(crate) const fn was_dispatched(&self) -> bool {
        self.dispatch.was_dispatched()
    }

    pub(crate) const fn operation_release_is_safe(&self) -> bool {
        self.dispatch.operation_release_is_safe()
    }

    pub(crate) const fn restore_was_taken_over(&self) -> bool {
        self.restore_taken_over
    }

    pub(crate) fn into_error(self) -> SubstrateError {
        self.error
    }
}

impl KubernetesSubstrate {
    /// Resolve the dial address from an authoritative Kubernetes Pod GET, not
    /// from the execution row's cached IP. The complete route and immutable
    /// Pod UID fence both the lookup and the persistence CAS so a stale cached
    /// address or same-name replacement cannot receive node-api credentials.
    pub(crate) async fn selected_wake_pod_ip(
        &self,
        sandbox_id: SandboxId,
        expected: &pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity,
    ) -> Result<Option<PodIp>, SubstrateError> {
        let execution = self
            .store
            .active_execution_status(sandbox_id)
            .await?
            .ok_or_else(|| SubstrateError::Unavailable {
                message: "selected execution disappeared while waiting for Wake".to_string(),
            })?;
        let mut selected = k8s_execution_route_identity(&execution)?;
        // A previously unresolved node may be filled by placement publication.
        // This matches the Wake response's runtime-authoritative node contract.
        if expected.current_node_id.is_none() {
            selected.current_node_id = None;
        }
        if selected != *expected {
            return Err(SubstrateError::Unavailable {
                message: "selected route changed while waiting for Wake; retry against the current execution".to_string(),
            });
        }
        let pod_uid = execution
            .pod_uid
            .as_ref()
            .ok_or_else(|| SubstrateError::Unavailable {
                message: "selected Kubernetes route lost its Pod UID".to_string(),
            })?;
        let route_activation_id = execution
            .route_activation_id
            .or(execution.activation_attempt_id)
            .ok_or_else(|| SubstrateError::Unavailable {
                message: "selected Kubernetes route lost its activation identity".to_string(),
            })?;
        let pod = fetch_sandbox_pod_uncached(&self.k8s, &execution.pod_name)
            .await
            .map_err(|error| {
                kube_error_for_substrate("failed to resolve selected Wake pod", error)
            })?;
        let Some(pod) = pod else {
            return Ok(None);
        };
        let live_pod_uid = pod
            .uid()
            .and_then(|uid| PodUid::parse(uid).ok())
            .ok_or_else(|| SubstrateError::Unavailable {
                message: "selected Wake pod has no valid Kubernetes UID".to_string(),
            })?;
        if live_pod_uid != *pod_uid {
            return Err(SubstrateError::Unavailable {
                message: "selected Wake pod UID changed; refusing to dial a replacement pod"
                    .to_string(),
            });
        }
        if pod.is_deleting() || terminal_pod_phase(&pod).is_some() {
            // Never dial a stopped Pod, including while node-local suspend
            // finishes its backup. Only the exact selected execution may ask
            // its recovery owner to wait for that handoff and reselect.
            let generation = ExecutionGeneration::new(execution.generation).map_err(|error| {
                SubstrateError::Failed {
                    message: format!("invalid selected Wake execution generation: {error}"),
                }
            })?;
            if self
                .store
                .local_suspend_backup_pending(sandbox_id, generation, pod_uid)
                .await?
            {
                return Err(SubstrateError::suspend_in_flight(sandbox_id));
            }
            return Err(SubstrateError::Unavailable {
                message: "selected Wake pod is terminating or terminal; retry execution recovery"
                    .to_string(),
            });
        }
        let Some(pod_ip) = current_pod_ip(&pod, Some(pod_uid), execution.pod_ip.as_deref())? else {
            return Ok(None);
        };
        let live_pod_ip = pod_ip.to_string();
        // The refresh also promotes a `created` execution to `running`. It runs
        // for a `created` row that already holds this IP too, so one a start
        // left `created` before that promotion heals here.
        if (execution.pod_ip.as_deref() != Some(live_pod_ip.as_str())
            || execution.state == ActiveExecutionState::Created)
            && !self
                .store
                .persist_selected_route_pod_ip(
                    sandbox_id,
                    execution.generation,
                    &execution.pod_name,
                    route_activation_id,
                    pod_uid,
                    pod_ip,
                )
                .await?
        {
            return Err(SubstrateError::Unavailable {
                message: "selected route changed before its live pod IP could be persisted"
                    .to_string(),
            });
        }

        self.ensure_selected_wake_route_current(sandbox_id, expected, pod_ip)
            .await?;
        Ok(Some(pod_ip))
    }

    /// Re-fence cached Pod evidence before another side-effecting Wake. This
    /// is deliberately store-only: retrying against the same established
    /// connection does not need another uncached Kubernetes GET, but it must
    /// still stop if a concurrent operation superseded the selected route.
    async fn ensure_selected_wake_route_current(
        &self,
        sandbox_id: SandboxId,
        expected: &pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity,
        pod_ip: PodIp,
    ) -> Result<(), SubstrateError> {
        let current = self
            .store
            .active_execution_status(sandbox_id)
            .await?
            .ok_or_else(|| SubstrateError::Unavailable {
                message: "selected execution disappeared before Wake".to_string(),
            })?;
        let mut current_route = k8s_execution_route_identity(&current)?;
        if expected.current_node_id.is_none() {
            current_route.current_node_id = None;
        }
        let selected_pod_ip = pod_ip.to_string();
        if current_route != *expected || current.pod_ip.as_deref() != Some(selected_pod_ip.as_str())
        {
            return Err(SubstrateError::Unavailable {
                message: "selected route changed before Wake; refusing the stale pod address"
                    .to_string(),
            });
        }
        Ok(())
    }

    /// Re-fence request-local Pod evidence before publishing readiness. This
    /// is intentionally a store-only check: the authoritative Kubernetes GET
    /// and Pod-UID check happened before the authenticated connection, while
    /// this read prevents a concurrent route replacement from producing a
    /// binding that mixes the predecessor's endpoint with the successor's
    /// generation and Pod name.
    pub(crate) async fn selected_wake_binding(
        &self,
        sandbox_id: SandboxId,
        expected: &pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity,
        pod_ip: PodIp,
    ) -> Result<ExecutionBinding, SubstrateError> {
        let current = self
            .store
            .active_execution_status(sandbox_id)
            .await?
            .ok_or_else(|| SubstrateError::Unavailable {
                message: "selected execution disappeared before readiness publication".to_string(),
            })?;
        let mut current_route = k8s_execution_route_identity(&current)?;
        if expected.current_node_id.is_none() {
            current_route.current_node_id = None;
        }
        let selected_pod_ip = pod_ip.to_string();
        if current_route != *expected || current.pod_ip.as_deref() != Some(selected_pod_ip.as_str())
        {
            return Err(SubstrateError::Unavailable {
                message: "selected route changed before readiness publication; retry against the current execution".to_string(),
            });
        }
        Ok(ExecutionBinding {
            execution_object_id: current.pod_name,
            runtime_endpoint: Self::endpoint_for_pod_ip(pod_ip, self.k8s.sandbox_proxy_port)?,
            execution_generation: execution_generation_to_u64(current.generation)?,
        })
    }

    /// Build a binding for a fence whose lifecycle operation already
    /// completed. A complete route keeps the live Pod/UID/store fences; a
    /// pre-route legacy row uses the same resolver fallback that existed
    /// before route identities were introduced.
    pub(crate) async fn completed_execution_binding(
        &self,
        sandbox_id: SandboxId,
        execution: &ActiveExecutionStatusRow,
        route_identity: Option<&pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity>,
    ) -> Result<ExecutionBinding, SubstrateError> {
        if let Some(route_identity) = route_identity {
            let pod_ip = self
                .selected_wake_pod_ip(sandbox_id, route_identity)
                .await?
                .ok_or_else(|| SubstrateError::Unavailable {
                    message: "completed execution has no live Kubernetes pod IP".to_string(),
                })?;
            return self
                .selected_wake_binding(sandbox_id, route_identity, pod_ip)
                .await;
        }

        let pod_ip = match execution.pod_ip.as_deref() {
            Some(pod_ip) => PodIp::parse(pod_ip)?,
            None => self
                .resolve_pod_ip_settled(sandbox_id)
                .await?
                .ok_or_else(|| SubstrateError::Unavailable {
                    message: "completed legacy execution has no pod IP".to_string(),
                })?,
        };
        Ok(ExecutionBinding {
            execution_object_id: execution.pod_name.clone(),
            runtime_endpoint: Self::endpoint_for_pod_ip(pod_ip, self.k8s.sandbox_proxy_port)?,
            execution_generation: execution_generation_to_u64(execution.generation)?,
        })
    }

    /// Execute one already-classified activation action. Keeping this match in
    /// one place prevents individual lifecycle entry points from collapsing a
    /// completed fence into a joined operation or applying the split-receipt
    /// capability to B/B initialization.
    pub(crate) async fn execute_activation_wake_action<F, D>(
        &self,
        sandbox_id: SandboxId,
        action: ActivationWakeAction,
        phase_deadline: Instant,
        restore_dispatch: Option<Uuid>,
        build_request: F,
        on_dispatch: D,
    ) -> Result<
        (
            SelectedWakeOutcome,
            Option<pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity>,
        ),
        ActivationWakeFailure,
    >
    where
        F: FnOnce(
            &pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity,
            pplx_space_sbx_mgr_client::proto::AutoLifecyclePolicy,
        ) -> pplx_space_sbx_mgr_client::proto::WakeRequest,
        D: FnOnce(),
    {
        match action {
            ActivationWakeAction::SkipCompleted { route_identity } => Ok((
                SelectedWakeOutcome {
                    dispatch: WakeDispatchStatus::NotDispatched,
                    landed: false,
                    pod_ip: None,
                    effective_shape: None,
                },
                route_identity,
            )),
            ActivationWakeAction::Execute {
                execution_generation,
                route_identity,
                policy,
                require_split_receipt_capability,
                publish_legacy_route_after_ack,
            } => {
                let (activation_policy, required_generation) =
                    pplx_space_substrate::activation_snapshot(self.store.pool(), sandbox_id)
                        .await
                        .map_err(|error| ActivationWakeFailure {
                            error,
                            dispatch: WakeDispatchStatus::NotDispatched,
                            restore_taken_over: false,
                        })?;
                let request = build_request(&route_identity, activation_policy.into());
                let outcome = self
                    .wake_selected_execution(
                        sandbox_id,
                        request,
                        &route_identity,
                        SelectedWakeSettings {
                            required_generation,
                            policy,
                            require_split_receipt_capability,
                            phase_deadline,
                            restore_dispatch,
                        },
                        on_dispatch,
                    )
                    .await?;
                if let Some(route_activation_id) = publish_legacy_route_after_ack {
                    let expected_pod_uid =
                        route_identity
                            .pod_uid
                            .as_deref()
                            .ok_or_else(|| ActivationWakeFailure {
                                error: SubstrateError::Failed {
                                    message: "acknowledged legacy route has no Pod UID".to_string(),
                                },
                                dispatch: WakeDispatchStatus::MayHaveLanded,
                                restore_taken_over: false,
                            })?;
                    self.store
                        .publish_legacy_route_identity_after_ack(
                            sandbox_id,
                            execution_generation,
                            route_activation_id,
                            expected_pod_uid,
                            phase_deadline,
                        )
                        .await
                        .map_err(|error| ActivationWakeFailure {
                            error,
                            dispatch: WakeDispatchStatus::MayHaveLanded,
                            restore_taken_over: false,
                        })?;
                }
                Ok((outcome, Some(route_identity)))
            }
        }
    }

    /// Retry connection establishment and recoverable Wake results through
    /// the caller's readiness deadline. A pod can be materialized before its
    /// proxy or sandbox-manager runtime context is ready; neither condition is
    /// evidence that route-identity acknowledgement failed terminally.
    async fn wake_selected_execution<D>(
        &self,
        sandbox_id: SandboxId,
        request: pplx_space_sbx_mgr_client::proto::WakeRequest,
        expected_route_identity: &pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity,
        settings: SelectedWakeSettings,
        on_dispatch: D,
    ) -> Result<SelectedWakeOutcome, ActivationWakeFailure>
    where
        D: FnOnce(),
    {
        let SelectedWakeSettings {
            required_generation,
            policy,
            require_split_receipt_capability,
            phase_deadline,
            mut restore_dispatch,
        } = settings;
        let probe = policy == WakeWaitPolicy::ResidentProbe;
        let deadline = if probe {
            phase_deadline.min(Instant::now() + RESIDENT_WAKE_PROBE_TIMEOUT)
        } else {
            phase_deadline
        };
        let mut last_pod_ip = None;
        let mut dispatch = WakeDispatchStatus::NotDispatched;
        let mut last_pre_dispatch_error = None;
        let mut restore_taken_over = false;
        let mut on_dispatch = Some(on_dispatch);
        let wait = async {
            let started_at = Instant::now();
            let mut selected_pod_ip = None;
            let mut connection: Option<(PodIp, pplx_space_substrate::RuntimeInternalClient)> = None;
            loop {
                let reused_selection = selected_pod_ip.is_some();
                let mut waiting_for_pod_ip = false;
                if selected_pod_ip.is_none() {
                    match self
                        .selected_wake_pod_ip(sandbox_id, expected_route_identity)
                        .await
                    {
                        Ok(pod_ip) => {
                            selected_pod_ip = pod_ip;
                            waiting_for_pod_ip = selected_pod_ip.is_none();
                        }
                        // A lost lock race, like a slow apiserver, leaves
                        // the selected route in place: no Wake has gone out
                        // from this selection, so poll again until the
                        // deadline (a resident probe skips its Wake instead)
                        // rather than hand the race to the client.
                        Err(SubstrateError::Timeout { message, .. }) => {
                            last_pre_dispatch_error = Some(message);
                            waiting_for_pod_ip = true;
                        }
                        // `substrate_db_error` logged the statement: what
                        // may reach the client carries no database detail.
                        Err(SubstrateError::LockContention { .. }) => {
                            last_pre_dispatch_error =
                                Some(crate::SELECTED_ROUTE_LOCK_RACE.to_string());
                            waiting_for_pod_ip = true;
                        }
                        Err(error) => return Err(error),
                    }
                }
                if let Some(pod_ip) = selected_pod_ip {
                    if reused_selection {
                        self.ensure_selected_wake_route_current(
                            sandbox_id,
                            expected_route_identity,
                            pod_ip,
                        )
                        .await?;
                    }
                    last_pod_ip = Some(pod_ip);
                    if connection
                        .as_ref()
                        .is_none_or(|(connected_ip, _)| *connected_ip != pod_ip)
                    {
                        connection = match Self::pod_worker_internal_client(
                            pod_ip,
                            self.k8s.sandbox_proxy_port,
                            START_WAIT_CONNECT_TIMEOUT,
                            require_split_receipt_capability,
                        )
                        .await
                        {
                            Ok(Some(client)) => {
                                last_pre_dispatch_error = None;
                                Some((pod_ip, client))
                            }
                            Ok(None) => {
                                last_pre_dispatch_error =
                                    Some("worker node-api TCP connection is not ready".to_string());
                                // A failed connection is the point at which a
                                // once-live address may have become stale.
                                selected_pod_ip = None;
                                waiting_for_pod_ip = true;
                                None
                            }
                            Err(error) if probe => {
                                tracing::warn!(
                                    sandbox_id = %sandbox_id,
                                    %error,
                                    "resident Wake skipped because required worker capabilities could not be verified"
                                );
                                return Ok(SelectedWakeOutcome {
                                    dispatch: WakeDispatchStatus::NotDispatched,
                                    landed: false,
                                    pod_ip: Some(pod_ip),
                                    effective_shape: None,
                                });
                            }
                            Err(error) => {
                                // The capability probe's channel is discarded,
                                // so the next attempt will reconnect. Re-run
                                // the live Pod UID/IP fence before sending
                                // internal credentials to that new channel.
                                last_pre_dispatch_error = Some(error.to_string());
                                selected_pod_ip = None;
                                waiting_for_pod_ip = true;
                                None
                            }
                        };
                    }
                    if let Some((_, client)) = connection.as_mut() {
                        if let Some(required) = required_generation {
                            let observer = Self::pod_worker_client(
                                pod_ip,
                                self.k8s.sandbox_proxy_port,
                                START_WAIT_CONNECT_TIMEOUT,
                            )
                            .await
                            .ok_or_else(|| {
                                SubstrateError::Unavailable {
                                    message: "worker network projection unavailable".into(),
                                }
                            })?;
                            pplx_space_substrate::verify_projection(
                                sandbox_id, &observer, required, None,
                            )
                            .await?;
                        }
                        // The last point before this owner's Wake: a re-drive
                        // that took the restore over from an owner it judged
                        // dead has changed the token, and this Wake must not
                        // go out. The runtime this owner's pod activated may
                        // already have moved the row out of `restoring`; the
                        // Wake then reaches that runtime.
                        if let Some(restore_lease_token) = restore_dispatch.take() {
                            let dispatch = self
                                .store
                                .confirm_user_restore_dispatch(
                                    sandbox_id,
                                    expected_route_identity.execution_generation,
                                    restore_lease_token,
                                )
                                .await?;
                            if !dispatch.may_send() {
                                restore_taken_over = true;
                                return Err(SubstrateError::RestoreInFlight {
                                    message: format!(
                                        "sandbox {sandbox_id}'s restore was taken over before its Wake was sent"
                                    ),
                                    lease_remaining: None,
                                });
                            }
                            if dispatch == RestoreDispatch::ActivatedInPlace {
                                tracing::info!(
                                    %sandbox_id,
                                    "restore activated in place before its Wake was sent"
                                );
                            }
                        }
                        // Once the RPC future is polled, transport failure does
                        // not prove the server skipped the request. Preserve
                        // durable lifecycle/operation evidence on deadline.
                        if let Some(on_dispatch) = on_dispatch.take() {
                            on_dispatch();
                        }
                        let earlier_sends = dispatch;
                        dispatch = WakeDispatchStatus::MayHaveLanded;
                        match client.wake_sandbox(request.clone()).await {
                            Ok(response) => {
                                if let Err(error) = validate_wake_route_identity_if_present(
                                    response.get_ref(),
                                    &request.sandbox_id,
                                    expected_route_identity,
                                    policy.requires_route_identity(),
                                ) {
                                    // The server returned a successful Wake,
                                    // so lifecycle work may already be live
                                    // even though its route evidence is unusable.
                                    // Preserve the restoring/operation owner for
                                    // reconciliation instead of reporting a
                                    // clean pre-dispatch failure that callers
                                    // are allowed to roll back.
                                    return Err(SubstrateError::Timeout {
                                        message: format!(
                                            "Wake completed without usable route identity evidence: {error}"
                                        ),
                                        phase: None,
                                    });
                                }
                                return Ok(SelectedWakeOutcome {
                                    dispatch: WakeDispatchStatus::MayHaveLanded,
                                    landed: true,
                                    pod_ip: Some(pod_ip),
                                    effective_shape: response.get_ref().effective_shape,
                                });
                            }
                            Err(error) => match classify_wake_rpc_error(&error) {
                                WakeRpcErrorDisposition::ReadinessPoll(_) if probe => {
                                    return Ok(SelectedWakeOutcome {
                                        dispatch: WakeDispatchStatus::MayHaveLanded,
                                        landed: false,
                                        pod_ip: Some(pod_ip),
                                        effective_shape: None,
                                    });
                                }
                                WakeRpcErrorDisposition::ReadinessPoll(_) => {}
                                // The refusal is of this process's credential,
                                // which a retry here would only send again:
                                // hand the wake back for any executor to
                                // re-drive. An earlier attempt may have landed,
                                // so the dispatch status stays as it is.
                                WakeRpcErrorDisposition::CallerUnauthenticated => {
                                    return Err(SubstrateError::Unavailable {
                                        message: format!(
                                            "worker node-api did not accept this API process's credential: {error}"
                                        ),
                                    });
                                }
                                WakeRpcErrorDisposition::NodeSealed => {
                                    let orphaned = self
                                        .store
                                        .note_sealed_refusal(sandbox_id, error.message())
                                        .await;
                                    return Err(sealed_wake_refusal(orphaned, error.message()));
                                }
                                WakeRpcErrorDisposition::RestoreSourceUnordered => {
                                    // The node refused this send before
                                    // staging anything, so only an earlier
                                    // send can have left work behind.
                                    if earlier_sends == WakeDispatchStatus::NotDispatched {
                                        dispatch = WakeDispatchStatus::RefusedBeforeStaging;
                                    }
                                    return Err(SubstrateError::RestoreContextUnavailable {
                                        message: error.message().to_owned(),
                                    });
                                }
                                WakeRpcErrorDisposition::Fail => {
                                    return Err(SubstrateError::Conflict {
                                        message: format!("sandbox wake failed: {error}"),
                                    });
                                }
                            },
                        }
                    }
                }

                if probe {
                    return Ok(SelectedWakeOutcome {
                        dispatch: WakeDispatchStatus::NotDispatched,
                        landed: false,
                        pod_ip: None,
                        effective_shape: None,
                    });
                }
                // An authoritative GET is intentionally required before
                // credentials are sent, but an unassigned Pod IP does not
                // justify polling kube-apiserver four times per second.
                let delay = if waiting_for_pod_ip {
                    START_WAIT_SLOW_POLL_INTERVAL
                } else {
                    start_wait_poll_interval(started_at)
                };
                tokio::time::sleep(delay).await;
            }
        };
        // Bound selection, connect, RPC, and retries together. An optional
        // resident probe may time out, but an explicit rejection never falls back.
        let result = match tokio::time::timeout_at(deadline, wait).await {
            Ok(result) => result,
            Err(_) if probe => Ok(SelectedWakeOutcome {
                dispatch,
                landed: false,
                pod_ip: last_pod_ip, effective_shape: None,
            }),
            Err(_) if dispatch.was_dispatched() => Err(SubstrateError::Timeout {
                message: "required Wake did not complete within the readiness budget; sandbox-manager may still be completing the same activation".to_string(),
                phase: None,
            }),
            Err(_) => Err(SubstrateError::Unavailable {
                message: last_pre_dispatch_error.unwrap_or_else(|| {
                    "required Wake was not dispatched before the readiness deadline".to_string()
                }),
            }),
        };
        result.map_err(|error| ActivationWakeFailure {
            error,
            restore_taken_over,
            dispatch,
        })
    }
}
