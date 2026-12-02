use super::*;
use crate::controllers::db_contention_error;
use pplx_space_api_route::{
    ed25519::SpaceApiRouteEd25519Authority, ed25519::insert_space_api_route_ed25519_token,
};
use pplx_space_events::{SandboxEvent, SandboxEventDetails, SandboxEventSource, SandboxEventType};
use pplx_space_sandbox_model::{MAX_SANDBOX_PORT_EXPOSURES, SandboxId};
use pplx_space_state_reconciliation::ReconcileReason;

pub(super) const SANDBOX_PORT_APPLY_APPLIED: &str = "applied";
pub(super) const SANDBOX_PORT_DESIRED_OPEN: &str = "open";
const SANDBOX_PORT_BRIDGE_DIRECT: &str = "direct";
const SANDBOX_PORT_BRIDGE_LOOPBACK_FORWARDED: &str = "loopback_forwarded";
const SANDBOX_PORT_OBSERVATION_FRESHNESS_SECS: i64 = 60;
const SANDBOX_PORT_PROXY_FAILURE_BRIDGE_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

impl SandboxController {
    pub async fn list_sandbox_port_exposures(
        &self,
        db: &Db,
        sandbox: &Sandbox,
    ) -> Result<Vec<SandboxPortExposure>, ControllerError> {
        pplx_space_sandbox_store::port_exposures::list(db, sandbox.id)
            .await
            .map(|exposures| exposures.into_iter().map(Into::into).collect())
            .map_err(|err| db_contention_error("failed to list sandbox port exposures", &err))
    }

    pub async fn open_sandbox_port(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        port: u16,
        protocol: Option<SandboxPortProtocol>,
        visibility: Option<SandboxPortVisibility>,
        source: &str,
    ) -> Result<SandboxPortExposure, ControllerError> {
        let port = validate_sandbox_port(port)?;
        let protocol = normalize_sandbox_port_protocol(protocol);
        let visibility = normalize_sandbox_port_visibility(visibility);
        let event_details = || {
            SandboxEventDetails::default()
                .protocol(protocol)
                .guest_port(port.to_string())
                .visibility(visibility)
                .reason(source)
        };
        SandboxEvent::new(
            sandbox.id,
            SandboxEventType::PortExposureOpenRequested,
            SandboxEventSource::Api,
        )
        .emit_with(event_details());
        let mut tx = db.begin().await.map_err(|err| {
            let error = "failed to begin sandbox port exposure update";
            let mapped = db_contention_error(error, &err);
            // Same rule as the upsert and commit arms below: a lost race
            // wrote nothing and the caller retries, so it must not leave a
            // permanent-looking failure on the sandbox's timeline.
            if !mapped.is_lock_contention() {
                SandboxEvent::new(
                    sandbox.id,
                    SandboxEventType::PortExposureOpenFailed,
                    SandboxEventSource::Api,
                )
                .emit_with(event_details().error(error));
            }
            mapped
        })?;
        // Serialize admission per sandbox so concurrent API and internal ECW
        // opens cannot both observe the last free slot. Existing desired-open
        // rows remain idempotent and do not consume another slot.
        // Allow foreign-key checks while this transaction waits on reconciliation.
        let locked_sandbox =
            pplx_space_sandbox_store::row_locks::lock_id_no_key_update(&mut tx, sandbox.id)
                .await
                .map_err(|err| {
                    db_contention_error("failed to lock sandbox for port admission", &err)
                })?;
        if locked_sandbox.is_none() {
            return Err(ControllerError::not_found("Sandbox"));
        }
        let already_open = pplx_space_sandbox_store::port_exposures::open_exists(
            &mut tx,
            sandbox.id,
            protocol,
            port as i32,
        )
        .await
        .map_err(|err| {
            db_contention_error("failed to check existing sandbox port exposure", &err)
        })?;
        let other_open_ports = pplx_space_sandbox_store::port_exposures::count_other_open(
            &mut tx,
            sandbox.id,
            protocol,
            port as i32,
        )
        .await
        .map_err(|err| db_contention_error("failed to count sandbox port exposures", &err))?;
        if let Err(error) = enforce_sandbox_port_exposure_capacity(other_open_ports, already_open) {
            SandboxEvent::new(
                sandbox.id,
                SandboxEventType::PortExposureOpenFailed,
                SandboxEventSource::Api,
            )
            .emit_with(event_details().error(error.to_string()));
            return Err(error);
        }
        let exposure = pplx_space_sandbox_store::port_exposures::upsert_open(
            &mut tx,
            sandbox.id,
            protocol,
            port as i32,
            visibility,
            source,
        )
        .await
        .map(SandboxPortExposure::from)
        .map_err(|err| {
            let error = "failed to persist sandbox port exposure";
            // This upsert blocks on any uncommitted writer of the same
            // exposure row — node publications write it without holding the
            // sandbox row lock this transaction took. A lost race is not a
            // failed open: the caller retries and it succeeds, so it must not
            // leave a permanent-looking failure on the sandbox's timeline.
            let mapped = db_contention_error(error, &err);
            if !mapped.is_lock_contention() {
                SandboxEvent::new(
                    sandbox.id,
                    SandboxEventType::PortExposureOpenFailed,
                    SandboxEventSource::Api,
                )
                .emit_with(event_details().error(error));
            }
            mapped
        })?;

        enqueue_sandbox_reconcile_and_trigger_tx(
            &mut tx,
            sandbox.id,
            &[ReconcileRef::sandbox_desired_state(sandbox.id)],
            ReconcileReason::SandboxPortExposureUpdated,
        )
        .await
        .map_err(|error| {
            tracing::warn!(
                sandbox_id = %sandbox.id,
                %error,
                "failed to enqueue sandbox port exposure reconciliation"
            );
            let mapped = db_contention_error(
                "failed to enqueue sandbox port exposure reconciliation",
                &error,
            );
            // The failure event records a failed exposure change. A lost
            // lock race is not one — nothing was written and the caller
            // retries — so it is skipped. Branching on the mapped error
            // rather than re-running the predicate keeps this decision
            // from drifting if `db_contention_error` ever widens.
            if !mapped.is_lock_contention() {
                SandboxEvent::new(
                    sandbox.id,
                    SandboxEventType::PortExposureOpenFailed,
                    SandboxEventSource::Api,
                )
                .emit_with(event_details().error(error.to_string()).logged_by_caller());
            }
            mapped
        })?;
        tx.commit().await.map_err(|error| {
            // Unlike the upsert above, this arm *does* record a failure event,
            // and the difference is not an oversight. `COMMIT` acquires no
            // locks and runs no deferred checks — there is no `DEFERRABLE`
            // constraint in `db/`, and the transaction is READ COMMITTED — so
            // it cannot fail on contention. What reaches here is a transport or
            // backend failure, which is the permanent-looking outcome the
            // timeline should show. The `db_contention_error` below is a
            // fallthrough for that classification, not a live branch.
            SandboxEvent::new(
                sandbox.id,
                SandboxEventType::PortExposureOpenFailed,
                SandboxEventSource::Api,
            )
            .emit_with(event_details().error(error.to_string()));
            db_contention_error("failed to commit sandbox port exposure", &error)
        })?;
        SandboxEvent::new(
            sandbox.id,
            SandboxEventType::PortExposureOpenCompleted,
            SandboxEventSource::Api,
        )
        .emit_with(event_details().result("desired_open"));
        Ok(exposure)
    }

    pub async fn ensure_sandbox_port_exposure(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        port: u16,
        source: &str,
    ) -> Result<SandboxPortExposure, ControllerError> {
        let port = validate_sandbox_port(port)?;
        let existing =
            pplx_space_sandbox_store::port_exposures::get_tcp(db, sandbox.id, port as i32)
                .await
                .map(|exposure| exposure.map(SandboxPortExposure::from))
                .map_err(|err| db_contention_error("failed to load sandbox port exposure", &err))?;

        if let Some(exposure) = existing
            && exposure.desired_state == SANDBOX_PORT_DESIRED_OPEN
        {
            if sandbox_port_exposure_ready_on_node(&exposure, sandbox.active_node_id) {
                return Ok(exposure);
            }
            return self
                .reconcile_sandbox_port_exposure(db, sandbox, exposure)
                .await;
        }

        self.open_sandbox_port(
            db,
            sandbox,
            port,
            Some(SandboxPortProtocol::Tcp),
            Some(SandboxPortVisibility::Private),
            source,
        )
        .await
    }

    pub async fn ensure_sandbox_port_exposure_applied(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        port: u16,
        source: &str,
    ) -> Result<SandboxPortExposure, ControllerError> {
        let port = validate_sandbox_port(port)?;
        let exposure = self
            .ensure_sandbox_port_exposure(db, sandbox, port, source)
            .await?;

        let sandbox = fetch_sandbox(db, sandbox.id)
            .await
            .map_err(|err| db_contention_error("failed to refresh sandbox", &err))?
            .ok_or_else(|| ControllerError::not_found("Sandbox"))?;

        if sandbox_port_exposure_ready_on_node(&exposure, sandbox.active_node_id) {
            return Ok(exposure);
        }

        let active_node_id = sandbox.active_node_id.ok_or_else(|| {
            ControllerError::conflict("sandbox has no active node for port exposure")
        })?;

        super::lifecycle::user_admission::admit_user_lifecycle(
            sandbox.id,
            super::lifecycle::user_admission::UserLifecycleRequest::Action(
                super::lifecycle::SandboxAction::ImplicitWake(ExecutionActivityKind::Access),
            ),
        );
        super::lifecycle::ensure_access_path_not_blocked_by_drain(
            db,
            &sandbox,
            super::lifecycle::SandboxAction::OpenPort,
        )
        .await?;

        // Exposing a port on a dormant sandbox drives `access_runtime_client`,
        // which restores/recreates it — charge the cluster activation limiter
        // for that implicit wake (no-op for a live sandbox with a ready pod,
        // which returns early above).
        let live = crate::client_live_cap::LiveHandoff::new(
            super::lifecycle::charge_implicit_access_activation(
                self.cluster_admission.as_ref(),
                &sandbox,
                ExecutionActivityKind::Access,
            )
            .await?,
        );

        match self.apply_open_sandbox_port(&sandbox, port, &live).await {
            Ok(observation) => {
                live.keep();
                let exposure = mark_sandbox_port_exposure_applied(
                    db,
                    sandbox.id,
                    port,
                    active_node_id,
                    &observation,
                )
                .await?;
                let mut details = SandboxEventDetails::default()
                    .protocol("tcp")
                    .guest_port(port.to_string())
                    .target_node_id(active_node_id.to_string())
                    .result("applied");
                details = details.bridge_status(observation.bridge_status);
                if let Some(service_generation) = observation.service_generation {
                    details = details.service_generation(service_generation);
                }
                SandboxEvent::new(
                    sandbox.id,
                    SandboxEventType::PortExposureApplyCompleted,
                    SandboxEventSource::Api,
                )
                .emit_with(details);
                Ok(exposure)
            }
            Err(error) => {
                if let Ok(Some(current)) =
                    load_tcp_sandbox_port_exposure(db, sandbox.id, port).await
                    && sandbox_port_exposure_ready_on_node(&current, Some(active_node_id))
                {
                    return Ok(current);
                }
                mark_sandbox_port_exposure_failed(
                    db,
                    sandbox.id,
                    port,
                    active_node_id,
                    &error.error,
                    error.observation.as_ref(),
                )
                .await;
                let mut details = SandboxEventDetails::default()
                    .protocol("tcp")
                    .guest_port(port.to_string())
                    .target_node_id(active_node_id.to_string())
                    .error(error.error.to_string());
                if let Some(observation) = error.observation {
                    details = details.bridge_status(observation.bridge_status);
                    if let Some(service_generation) = observation.service_generation {
                        details = details.service_generation(service_generation);
                    }
                }
                SandboxEvent::new(
                    sandbox.id,
                    SandboxEventType::PortExposureApplyFailed,
                    SandboxEventSource::Api,
                )
                .emit_with(details);
                Err(*error.error)
            }
        }
    }

    pub async fn invalidate_sandbox_port_exposure_after_proxy_failure(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        port: u16,
        reason: &str,
    ) -> Result<(), ControllerError> {
        let port = validate_sandbox_port(port)?;
        let mut tx = db.begin().await.map_err(|err| {
            db_contention_error("failed to begin port exposure invalidation", &err)
        })?;
        let invalidated =
            pplx_space_sandbox_store::port_exposures::invalidate_open_tcp_exposure_after_proxy_failure(
                &mut tx,
                sandbox_id,
                port as i32,
                reason,
            )
            .await
            .map_err(|err| {
                db_contention_error(
                    "failed to invalidate sandbox port exposure",
                    &err,
                )
            })?;

        tx.commit().await.map_err(|error| {
            db_contention_error("failed to commit port exposure invalidation", &error)
        })?;

        if invalidated {
            let controller = self.clone();
            let db = db.clone();
            tokio::spawn(async move {
                controller
                    .recover_loopback_bridge_after_proxy_failure(db, sandbox_id, port)
                    .await;
            });
        }

        Ok(())
    }

    async fn recover_loopback_bridge_after_proxy_failure(
        &self,
        db: Db,
        sandbox_id: SandboxId,
        port: u16,
    ) {
        match tokio::time::timeout(
            SANDBOX_PORT_PROXY_FAILURE_BRIDGE_CLOSE_TIMEOUT,
            self.close_loopback_bridge_after_proxy_failure(&db, sandbox_id, port),
        )
        .await
        {
            Ok(()) => {}
            Err(_) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    port,
                    timeout_ms = SANDBOX_PORT_PROXY_FAILURE_BRIDGE_CLOSE_TIMEOUT.as_millis(),
                    "timed out closing loopback bridge after proxy failure"
                );
            }
        }

        if let Err(error) = enqueue_sandbox_reconcile_and_trigger(
            &db,
            sandbox_id,
            &[ReconcileRef::sandbox_desired_state(sandbox_id)],
            ReconcileReason::SandboxPortExposureUpdated,
        )
        .await
        {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                port,
                %error,
                "failed to enqueue sandbox port exposure invalidation"
            );
        }
    }

    async fn close_loopback_bridge_after_proxy_failure(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        port: u16,
    ) {
        let sandbox = match fetch_sandbox(db, sandbox_id).await {
            Ok(Some(sandbox)) => sandbox,
            Ok(None) => {
                tracing::debug!(
                    sandbox_id = %sandbox_id,
                    port,
                    "skipping loopback bridge close after proxy failure: sandbox not found"
                );
                return;
            }
            Err(error) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    port,
                    %error,
                    "failed to load sandbox for loopback bridge close after proxy failure"
                );
                return;
            }
        };

        if !sandbox_lifecycle_may_have_live_loopback_bridge(&sandbox.lifecycle) {
            tracing::debug!(
                sandbox_id = %sandbox_id,
                port,
                lifecycle = %sandbox.lifecycle,
                "skipping loopback bridge close after proxy failure: sandbox lifecycle is not live"
            );
            return;
        }

        let mut client = match self.substrate.reachable_runtime_client(sandbox_id).await {
            Ok(Some(client)) => client,
            Ok(None) => {
                tracing::debug!(
                    sandbox_id = %sandbox_id,
                    port,
                    "skipping loopback bridge close after proxy failure: runtime is not reachable"
                );
                return;
            }
            Err(error) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    port,
                    %error,
                    "failed to reach runtime client for loopback bridge close after proxy failure"
                );
                return;
            }
        };

        let request = match loopback_bridge_request(
            self.route_ed25519_authority.as_deref(),
            &sandbox,
            pplx_space_sbx_mgr_client::proto::SpacedCloseLoopbackBridgeRequest {
                sandbox_id: sandbox_id.to_string(),
                operation: Some(
                    pplx_space_sbx_mgr_client::operations::CloseLoopbackBridgeRequest {
                        port: u32::from(port),
                    },
                ),
            },
        ) {
            Ok(request) => request,
            Err(error) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    port,
                    %error,
                    "failed to prepare loopback bridge close request after proxy failure"
                );
                return;
            }
        };

        let close = client.spaced_close_loopback_bridge(request);
        match close.await {
            Ok(_) => {
                tracing::debug!(
                    sandbox_id = %sandbox_id,
                    port,
                    "closed loopback bridge after proxy failure"
                );
            }
            Err(error) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    port,
                    %error,
                    "failed to close loopback bridge after proxy failure"
                );
            }
        }
    }

    /// `live`: the live-cap reservation this request holds for waking a
    /// dormant sandbox, if any.
    async fn apply_open_sandbox_port(
        &self,
        sandbox: &Sandbox,
        port: u16,
        live: &crate::client_live_cap::LiveHandoff,
    ) -> Result<SandboxPortExposureApplyObservation, SandboxPortExposureApplyError> {
        let mut client = self
            .substrate
            .access_runtime_client(
                SandboxApiMetricIdentity::native("ports"),
                sandbox,
                ExecutionActivityKind::Access,
                DEFAULT_BLOCKING_WAIT_TIMEOUT,
                super::lifecycle::implicit_activation_charge(
                    self.cluster_admission.as_ref(),
                    sandbox,
                    live,
                ),
            )
            .await?;
        let sandbox_id = sandbox.id.to_string();
        let port_u32 = u32::from(port);

        client
            .allow_port(AllowPortRequest {
                sandbox_id: sandbox_id.clone(),
                port: port_u32,
                protocol: NetworkProtocol::Tcp as i32,
            })
            .await?;
        client
            .expose_port(ExposePortRequest {
                sandbox_id: sandbox_id.clone(),
                port: port_u32,
                protocol: NetworkProtocol::Tcp as i32,
                guest_port: Some(port_u32),
            })
            .await?;
        // Install the in-VM loopback bridge so guest services bound only to
        // 127.0.0.1:port are reachable via the just-installed host DNAT.
        // Status semantics:
        //   Direct / LoopbackForwarded → success, port is reachable.
        //   WaitingForListener / BindConflict / Failed → return
        //     ServiceUnavailable so the exposure row is marked failed and
        //     the reconciler retries; otherwise the caller would mark the
        //     port `applied` while clients still hit 502.
        // The bridge RPC itself: an outright RPC error is also surfaced as
        // ServiceUnavailable, since we cannot confirm the bridge is in place
        // and marking `applied` while clients hit 502 is the failure mode this
        // path is meant to prevent.
        let request = loopback_bridge_request(
            self.route_ed25519_authority.as_deref(),
            sandbox,
            pplx_space_sbx_mgr_client::proto::SpacedOpenLoopbackBridgeRequest {
                sandbox_id,
                operation: Some(
                    pplx_space_sbx_mgr_client::operations::OpenLoopbackBridgeRequest {
                        port: port_u32,
                        wait_timeout: Some(prost_types::Duration {
                            seconds: 2,
                            nanos: 0,
                        }),
                    },
                ),
            },
        )
        .map_err(|error| SandboxPortExposureApplyError::new(error, None))?;

        match client.spaced_open_loopback_bridge(request).await {
            Ok(response) => {
                let response = response.into_inner();
                tracing::debug!(
                    sandbox_id = %sandbox.id,
                    port,
                    status = response.status,
                    detail = %response.detail,
                    service_generation = %response.service_generation,
                    "loopback bridge install completed"
                );
                let status =
                    pplx_space_sbx_mgr_client::proto::SpacedLoopbackBridgeStatus::try_from(
                        response.status,
                    )
                    .unwrap_or(
                        pplx_space_sbx_mgr_client::proto::SpacedLoopbackBridgeStatus::Unspecified,
                    );
                let observation =
                    sandbox_port_bridge_observation(status, &response.service_generation);
                use pplx_space_sbx_mgr_client::proto::SpacedLoopbackBridgeStatus as S;
                match status {
                    S::Direct | S::LoopbackForwarded => observation.ok_or_else(|| {
                        SandboxPortExposureApplyError::new(
                            ControllerError::service_unavailable(format!(
                                "loopback bridge returned invalid ready status for port {port}: status={:?}",
                                status
                            )),
                            None,
                        )
                    }),
                    S::WaitingForListener | S::BindConflict | S::Failed | S::Unspecified => Err(
                        SandboxPortExposureApplyError::new(
                            ControllerError::service_unavailable(format!(
                                "loopback bridge not ready for port {port}: status={:?} detail={}",
                                status, response.detail
                            )),
                            observation,
                        ),
                    ),
                }
            }
            Err(error) => {
                // Transport failure (sbx-mgr unreachable, RPC error, etc.) —
                // we don't know the bridge's actual status, so we can't
                // claim `applied`. Surface it as `service_unavailable` so
                // the api caller marks the row `failed`; the reconciler
                // periodic tick or explicit state-reconciliation trigger
                // will re-apply once sbx-mgr is reachable again.
                // Previously we treated this as
                // success ("relying on host DNAT alone"), which silently
                // marked 127.0.0.1-only services as applied while clients
                // saw 502s.
                tracing::warn!(
                    sandbox_id = %sandbox.id,
                    port,
                    %error,
                    "loopback bridge install RPC failed"
                );
                Err(SandboxPortExposureApplyError::new(
                    ControllerError::service_unavailable(format!(
                        "loopback bridge install RPC failed for port {port}: {error}"
                    )),
                    None,
                ))
            }
        }
    }

    pub async fn close_sandbox_port(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        port: u16,
        protocol: Option<SandboxPortProtocol>,
    ) -> Result<SandboxPortExposure, ControllerError> {
        let port = validate_sandbox_port(port)?;
        let protocol = normalize_sandbox_port_protocol(protocol);
        let event_details = || {
            SandboxEventDetails::default()
                .protocol(protocol)
                .guest_port(port.to_string())
        };
        SandboxEvent::new(
            sandbox.id,
            SandboxEventType::PortExposureCloseRequested,
            SandboxEventSource::Api,
        )
        .emit_with(event_details());
        let mut tx = db.begin().await.map_err(|err| {
            let error = "failed to begin sandbox port exposure update";
            let mapped = db_contention_error(error, &err);
            // Same rule as the upsert and commit arms below: a lost race
            // wrote nothing and the caller retries, so it must not leave a
            // permanent-looking failure on the sandbox's timeline.
            if !mapped.is_lock_contention() {
                SandboxEvent::new(
                    sandbox.id,
                    SandboxEventType::PortExposureCloseFailed,
                    SandboxEventSource::Api,
                )
                .emit_with(event_details().error(error));
            }
            mapped
        })?;
        // Keep the same sandbox-row-first lock order as open admission. The
        // reconcile enqueue below also locks this row, so updating the port
        // row first would permit an open/close deadlock.
        let locked_sandbox =
            pplx_space_sandbox_store::row_locks::lock_id_no_key_update(&mut tx, sandbox.id)
                .await
                .map_err(|err| {
                    db_contention_error("failed to lock sandbox for port close", &err)
                })?;
        if locked_sandbox.is_none() {
            return Err(ControllerError::not_found("Sandbox"));
        }
        let exposure = pplx_space_sandbox_store::port_exposures::upsert_closed(
            &mut tx,
            sandbox.id,
            protocol,
            port as i32,
        )
        .await
        .map(SandboxPortExposure::from)
        .map_err(|err| {
            let error = "failed to persist sandbox port exposure";
            // This upsert blocks on any uncommitted writer of the same
            // exposure row — node publications write it without holding the
            // sandbox row lock this transaction took. A lost race is not a
            // failed close: the caller retries and it succeeds, so it must not
            // leave a permanent-looking failure on the sandbox's timeline.
            let mapped = db_contention_error(error, &err);
            if !mapped.is_lock_contention() {
                SandboxEvent::new(
                    sandbox.id,
                    SandboxEventType::PortExposureCloseFailed,
                    SandboxEventSource::Api,
                )
                .emit_with(event_details().error(error));
            }
            mapped
        })?;

        enqueue_sandbox_reconcile_and_trigger_tx(
            &mut tx,
            sandbox.id,
            &[ReconcileRef::sandbox_desired_state(sandbox.id)],
            ReconcileReason::SandboxPortExposureUpdated,
        )
        .await
        .map_err(|error| {
            tracing::warn!(
                sandbox_id = %sandbox.id,
                %error,
                "failed to enqueue sandbox port exposure reconciliation"
            );
            let mapped = db_contention_error(
                "failed to enqueue sandbox port exposure reconciliation",
                &error,
            );
            // The failure event records a failed exposure change. A lost
            // lock race is not one — nothing was written and the caller
            // retries — so it is skipped. Branching on the mapped error
            // rather than re-running the predicate keeps this decision
            // from drifting if `db_contention_error` ever widens.
            if !mapped.is_lock_contention() {
                SandboxEvent::new(
                    sandbox.id,
                    SandboxEventType::PortExposureCloseFailed,
                    SandboxEventSource::Api,
                )
                .emit_with(event_details().error(error.to_string()).logged_by_caller());
            }
            mapped
        })?;
        tx.commit().await.map_err(|error| {
            // Unlike the upsert above, this arm *does* record a failure event,
            // and the difference is not an oversight. `COMMIT` acquires no
            // locks and runs no deferred checks — there is no `DEFERRABLE`
            // constraint in `db/`, and the transaction is READ COMMITTED — so
            // it cannot fail on contention. What reaches here is a transport or
            // backend failure, which is the permanent-looking outcome the
            // timeline should show. The `db_contention_error` below is a
            // fallthrough for that classification, not a live branch.
            SandboxEvent::new(
                sandbox.id,
                SandboxEventType::PortExposureCloseFailed,
                SandboxEventSource::Api,
            )
            .emit_with(event_details().error(error.to_string()));
            db_contention_error("failed to commit sandbox port exposure", &error)
        })?;
        SandboxEvent::new(
            sandbox.id,
            SandboxEventType::PortExposureCloseCompleted,
            SandboxEventSource::Api,
        )
        .emit_with(event_details().result("desired_closed"));
        Ok(exposure)
    }

    async fn reconcile_sandbox_port_exposure(
        &self,
        db: &Db,
        _sandbox: &Sandbox,
        exposure: SandboxPortExposure,
    ) -> Result<SandboxPortExposure, ControllerError> {
        enqueue_sandbox_reconcile_and_trigger(
            db,
            exposure.sandbox_id,
            &[ReconcileRef::sandbox_desired_state(exposure.sandbox_id)],
            ReconcileReason::SandboxPortExposureUpdated,
        )
        .await
        .map_err(|error| {
            tracing::warn!(
                sandbox_id = %exposure.sandbox_id,
                %error,
                "failed to enqueue sandbox port exposure reconciliation"
            );
            db_contention_error(
                "failed to enqueue sandbox port exposure reconciliation",
                &error,
            )
        })?;
        Ok(exposure)
    }

    pub(super) async fn reconcile_open_sandbox_port_exposures_best_effort(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
    ) {
        let Ok(Some(sandbox)) = fetch_sandbox(db, sandbox_id).await else {
            return;
        };
        let Ok(exposures) =
            pplx_space_sandbox_store::port_exposures::list_open(db, sandbox_id).await
        else {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                "failed to load sandbox port exposures for reconciliation"
            );
            return;
        };

        for exposure in exposures {
            if let Err(error) = self
                .reconcile_sandbox_port_exposure(db, &sandbox, exposure.into())
                .await
            {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    %error,
                    "failed to reconcile sandbox port exposure"
                );
            }
        }
    }
}

pub(super) fn enforce_sandbox_port_exposure_capacity(
    other_open_ports: i64,
    already_open: bool,
) -> Result<(), ControllerError> {
    if !already_open && other_open_ports >= MAX_SANDBOX_PORT_EXPOSURES as i64 {
        Err(ControllerError::conflict(format!(
            "sandbox port exposure limit reached (maximum {MAX_SANDBOX_PORT_EXPOSURES})"
        )))
    } else {
        Ok(())
    }
}

fn sandbox_port_bridge_observation(
    status: pplx_space_sbx_mgr_client::proto::SpacedLoopbackBridgeStatus,
    service_generation: &str,
) -> Option<SandboxPortExposureApplyObservation> {
    use pplx_space_sbx_mgr_client::proto::SpacedLoopbackBridgeStatus as S;

    let bridge_status = match status {
        S::Direct => SANDBOX_PORT_BRIDGE_DIRECT,
        S::LoopbackForwarded => SANDBOX_PORT_BRIDGE_LOOPBACK_FORWARDED,
        S::WaitingForListener => "waiting_for_listener",
        S::BindConflict => "bind_conflict",
        S::Failed => "failed",
        S::Unspecified => return None,
    };
    let service_generation = if service_generation.trim().is_empty() {
        None
    } else {
        Some(service_generation.to_string())
    };

    Some(SandboxPortExposureApplyObservation {
        bridge_status,
        service_generation,
    })
}

pub(super) fn sandbox_lifecycle_may_have_live_loopback_bridge(lifecycle: &str) -> bool {
    !matches!(lifecycle, "paused" | "suspended" | "stopped")
}

fn loopback_bridge_request<T>(
    authority: Option<&SpaceApiRouteEd25519Authority>,
    sandbox: &Sandbox,
    message: T,
) -> Result<tonic::Request<T>, ControllerError> {
    let mut request = tonic::Request::new(message);
    if let Some(route_token) = super::spaced::space_api_bridge_route_token(authority, sandbox)? {
        insert_space_api_route_ed25519_token(request.metadata_mut(), &route_token).map_err(
            |error| {
                ControllerError::service_unavailable(format!(
                    "attach SPACE API route token to loopback bridge request: {error}"
                ))
            },
        )?;
    }
    Ok(request)
}

fn normalize_sandbox_port_protocol(protocol: Option<SandboxPortProtocol>) -> &'static str {
    protocol.unwrap_or_default().as_str()
}

fn normalize_sandbox_port_visibility(visibility: Option<SandboxPortVisibility>) -> &'static str {
    visibility.unwrap_or_default().as_str()
}

fn validate_sandbox_port(port: u16) -> Result<u16, ControllerError> {
    if port == 0 {
        return Err(ControllerError::bad_request("port must be 1-65535"));
    }
    Ok(port)
}

async fn load_tcp_sandbox_port_exposure(
    db: &Db,
    sandbox_id: SandboxId,
    port: u16,
) -> Result<Option<SandboxPortExposure>, ControllerError> {
    pplx_space_sandbox_store::port_exposures::get_tcp(db, sandbox_id, port as i32)
        .await
        .map(|exposure| exposure.map(SandboxPortExposure::from))
        .map_err(|err| db_contention_error("failed to load sandbox port exposure", &err))
}

async fn mark_sandbox_port_exposure_applied(
    db: &Db,
    sandbox_id: SandboxId,
    port: u16,
    active_node_id: NodeId,
    observation: &SandboxPortExposureApplyObservation,
) -> Result<SandboxPortExposure, ControllerError> {
    pplx_space_sandbox_store::port_exposures::mark_applied(
        db,
        sandbox_id,
        port as i32,
        active_node_id,
        observation.as_bridge_observation(),
    )
    .await
    .map_err(|err| db_contention_error("failed to mark sandbox port exposure applied", &err))?
    .map(SandboxPortExposure::from)
    .ok_or_else(|| ControllerError::conflict("sandbox port exposure is no longer open"))
}

async fn mark_sandbox_port_exposure_failed(
    db: &Db,
    sandbox_id: SandboxId,
    port: u16,
    active_node_id: NodeId,
    error: &ControllerError,
    observation: Option<&SandboxPortExposureApplyObservation>,
) {
    let error_message = error.to_string();
    if let Err(update_error) = pplx_space_sandbox_store::port_exposures::mark_failed(
        db,
        sandbox_id,
        port as i32,
        active_node_id,
        &error_message,
        observation.map(SandboxPortExposureApplyObservation::as_bridge_observation),
        SANDBOX_PORT_OBSERVATION_FRESHNESS_SECS,
    )
    .await
    {
        tracing::warn!(
            sandbox_id = %sandbox_id,
            port,
            error = %update_error,
            "failed to mark sandbox port exposure failed"
        );
    }
}

#[derive(Debug, Clone)]
struct SandboxPortExposureApplyObservation {
    bridge_status: &'static str,
    service_generation: Option<String>,
}

impl SandboxPortExposureApplyObservation {
    fn as_bridge_observation(
        &self,
    ) -> pplx_space_sandbox_store::port_exposures::BridgeObservation<'_> {
        pplx_space_sandbox_store::port_exposures::BridgeObservation {
            bridge_status: self.bridge_status,
            service_generation: self.service_generation.as_deref(),
        }
    }
}

#[derive(Debug, Clone)]
struct SandboxPortExposureApplyError {
    // Boxed: with the observation beside it, an inline `ControllerError`
    // makes this the large `Err` that `clippy::result_large_err` refuses.
    error: Box<ControllerError>,
    observation: Option<SandboxPortExposureApplyObservation>,
}

impl SandboxPortExposureApplyError {
    fn new(
        error: ControllerError,
        observation: Option<SandboxPortExposureApplyObservation>,
    ) -> Self {
        Self {
            error: Box::new(error),
            observation,
        }
    }
}

impl From<ControllerError> for SandboxPortExposureApplyError {
    fn from(error: ControllerError) -> Self {
        Self::new(error, None)
    }
}

impl From<tonic::Status> for SandboxPortExposureApplyError {
    fn from(status: tonic::Status) -> Self {
        ControllerError::from(status).into()
    }
}

pub(super) fn sandbox_port_exposure_ready_on_node(
    exposure: &SandboxPortExposure,
    node_id: Option<NodeId>,
) -> bool {
    node_id.is_some()
        && exposure.apply_state == SANDBOX_PORT_APPLY_APPLIED
        && exposure.last_applied_node_id == node_id
        && matches!(
            exposure.last_bridge_status.as_deref(),
            Some(SANDBOX_PORT_BRIDGE_DIRECT | SANDBOX_PORT_BRIDGE_LOOPBACK_FORWARDED)
        )
        && exposure
            .last_observed_at
            .is_some_and(sandbox_port_observation_is_fresh)
}

fn sandbox_port_observation_is_fresh(observed_at: time::OffsetDateTime) -> bool {
    observed_at
        >= time::OffsetDateTime::now_utc()
            - time::Duration::seconds(SANDBOX_PORT_OBSERVATION_FRESHNESS_SECS)
}
