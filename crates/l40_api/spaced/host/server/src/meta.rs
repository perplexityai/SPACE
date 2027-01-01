use super::*;
use crate::bridge::BridgeGuestOperationBudget;
use crate::protocol::*;

// Serialize guest configuration through acknowledgement, but never let an
// access generation supersede an immutable profile retry after a lost reply.
#[derive(Default)]
pub(super) struct ConfigFence {
    access_generation: u64,
    managed: Option<(u64, Vec<u8>)>,
    ceiling: Option<proto::ConfinementProfile>,
}

impl ConfigFence {
    fn begin<'a>(
        &mut self,
        grants: &'a ssh_grant::Grants,
        generation: u64,
        ssh: Option<&proto::SshAccessConfig>,
        profile: Option<&[u8]>,
    ) -> Result<Option<ssh_grant::Update<'a>>, Status> {
        if let Some(profile) = profile {
            if grants.admit().is_ok() {
                return Err(Status::failed_precondition(
                    "disable SSH before installing confinement",
                ));
            }
            if let Some((installed, current)) = &self.managed
                && (generation < *installed
                    || (generation == *installed && current != profile)
                    || (generation > *installed && self.ceiling.is_none()))
            {
                return Err(Status::failed_precondition(
                    "stale or conflicting profile revision",
                ));
            }
            return Ok(None);
        }
        if generation < self.access_generation {
            return Err(Status::aborted("superseded guest configuration"));
        }
        self.access_generation = generation;
        Ok(Some(grants.begin(ssh)))
    }
}

#[tonic::async_trait]
impl Meta for SpacedHostService {
    async fn ping(&self, _request: Request<PingRequest>) -> Result<Response<PingResponse>, Status> {
        tracing::debug!(command = "ping", "spaced host grpc command succeeded");
        Ok(Response::new(PingResponse {}))
    }

    async fn is_connected(
        &self,
        _request: Request<IsConnectedRequest>,
    ) -> Result<Response<IsConnectedResponse>, Status> {
        let guest_bridge_connected = self.bridge_guest_command_plane_connected().await;
        tracing::debug!(command = "is_connected", connected = guest_bridge_connected);
        Ok(Response::new(IsConnectedResponse {
            connected: guest_bridge_connected,
        }))
    }

    async fn ping_guest(
        &self,
        _request: Request<PingGuestRequest>,
    ) -> Result<Response<PingGuestResponse>, Status> {
        self.call_bridge_guest_ping().await?;
        tracing::debug!(command = "ping_guest", "spaced host grpc command succeeded");
        Ok(Response::new(PingGuestResponse {}))
    }

    async fn get_status(
        &self,
        _request: Request<GetStatusRequest>,
    ) -> Result<Response<GetStatusResponse>, Status> {
        let status = match self
            .refresh_guest_ready_status(Duration::from_millis(1))
            .await
        {
            Ok(status) => status,
            Err(error) => {
                tracing::trace!(%error, "bridge guest readiness status probe failed");
                None
            }
        };
        Ok(Response::new(GetStatusResponse {
            ready: status.is_some(),
            guest_uptime: status.as_ref().and_then(|status| status.guest_uptime),
            host_version: Some(proto::VersionInfo {
                version: pplx_space_spaced_protocol::spaced_version().to_string(),
                compatibility_family: pplx_space_spaced_guest_protocol::spaced_compatibility_family(
                ),
            }),
            guest_version: status.map(|status| proto::VersionInfo {
                version: status.version,
                compatibility_family: status.compatibility_family,
            }),
        }))
    }

    async fn wait_ready(
        &self,
        request: Request<WaitReadyRequest>,
    ) -> Result<Response<WaitReadyResponse>, Status> {
        let context = RetryContext::none().with_grpc_timeout_metadata(request.metadata());
        let timeout = validate_timeout(request.into_inner().timeout)?;
        let response = self.wait_guest_ready(timeout, context).await?;
        Ok(Response::new(WaitReadyResponse {
            guest_uptime: response.guest_uptime,
            mem_total_bytes: response.mem_total_bytes,
            vcpu_count: response.vcpu_count,
            guest_version: Some(proto::VersionInfo {
                version: response.version,
                compatibility_family: response.compatibility_family,
            }),
        }))
    }

    async fn discover(
        &self,
        request: Request<DiscoverRequest>,
    ) -> Result<Response<DiscoverResponse>, Status> {
        let request = request.into_inner();
        request
            .user
            .as_ref()
            .map(pplx_space_guest_process::GuestUserName::parse)
            .transpose()
            .map_err(invalid_argument_status)?;
        let mut response = self
            .call_bridge_guest_once(
                "bridge_guest_discover",
                Requirement::Operations(&[GuestOperation::Discover]),
                BridgeGuestOperationBudget::RuntimeMetadata,
                |mut client| {
                    let request = request.clone();
                    async move { client.discover(request).await }
                },
            )
            .await?;
        let wire = response
            .platform
            .take()
            .ok_or_else(|| Status::data_loss("missing discovery platform"))?;
        response.platform =
            Some(GuestPlatformObservation::filter_platform(wire, self.inner.guest_agent)?.wire());
        Ok(Response::new(response))
    }

    async fn configure_process_env(
        &self,
        request: Request<ConfigureProcessEnvRequest>,
    ) -> Result<Response<ConfigureProcessEnvResponse>, Status> {
        let request = request.into_inner();
        let env = parse_env(request.env);
        self.call_bridge_guest_once(
            "bridge_guest_configure_process_env",
            Requirement::Operations(&[GuestOperation::ProcessEnvironment]),
            BridgeGuestOperationBudget::RuntimeMetadata,
            |mut client| {
                let env = proto_env(&env);
                async move {
                    client
                        .configure_process_env(BridgeGuestConfigureProcessEnvRequest { env })
                        .await
                }
            },
        )
        .await?;
        Ok(Response::new(ConfigureProcessEnvResponse {}))
    }

    async fn configure_guest(
        &self,
        request: Request<ConfigureGuestRequest>,
    ) -> Result<Response<ConfigureGuestResponse>, Status> {
        let request = request.into_inner();
        let config = request
            .config
            .ok_or_else(|| Status::invalid_argument("guest config is required"))?;
        let access = config
            .access
            .ok_or_else(|| Status::invalid_argument("guest config access section is required"))?;
        use pplx_space_spaced_guest_protocol::proto::platform::GuestSetting;
        let confinement = config.confinement;
        let maximum = config.maximum_confinement;
        if maximum.is_some() && confinement.is_none() {
            return Err(Status::invalid_argument(
                "maximum requires a normal profile",
            ));
        }
        let digest = confinement
            .as_ref()
            .map(|p| p.profile_digest(maximum.as_ref()))
            .transpose()?;
        let required = if digest.is_some() {
            if request.generation == 0
                || access.privilege_elevation != proto::PrivilegeElevation::Disabled as i32
                || access
                    .ssh
                    .as_ref()
                    .is_some_and(|ssh| ssh.state != proto::SshAccessState::Disabled as i32)
            {
                return Err(Status::invalid_argument(
                    "confinement requires a generation, disabled elevation and disabled SSH",
                ));
            }
            Requirement::GuestConfig(&[GuestSetting::PrivilegeElevation, GuestSetting::Confinement])
        } else {
            Requirement::GuestConfig(&[GuestSetting::PrivilegeElevation])
        };
        let privilege_elevation = access.privilege_elevation;
        let mut fence = self.inner.guest_config.lock().await;
        if confinement.is_some() && fence.managed.is_some() && fence.ceiling != maximum {
            return Err(Status::failed_precondition("confinement ceiling changed"));
        }
        let mut update = fence.begin(
            &self.inner.ssh_grant,
            request.generation,
            access.ssh.as_ref(),
            digest.as_deref(),
        )?;
        let refused = update.as_ref().and_then(|update| update.refused()).cloned();
        let ssh = access.ssh.map(|ssh| {
            pplx_space_spaced_guest_protocol::proto::bridge_guest::SshAccessConfig {
                state: if refused.is_some() {
                    pplx_space_spaced_guest_protocol::proto::bridge_guest::SshAccessState::Disabled
                        as i32
                } else {
                    ssh.state
                },
                allow_root: ssh.allow_root,
                user_ca_public_key: ssh.user_ca_public_key,
                sandbox_id: ssh.sandbox_id,
            }
        });
        let generation = request.generation;
        let response = self
            .call_bridge_guest_once(
                "bridge_guest_configure_guest",
                required,
                BridgeGuestOperationBudget::RuntimeMetadata,
                |mut client| {
                    let ssh = ssh.clone();
                    let confinement = confinement.clone();
                    let maximum_confinement = maximum.clone();
                    async move {
                        client
                            .configure_guest(BridgeGuestConfigureGuestRequest {
                                config: Some(BridgeGuestConfig {
                                    confinement,
                                    maximum_confinement,
                                    access: Some(BridgeGuestAccessConfig {
                                        privilege_elevation,
                                        ssh,
                                    }),
                                }),
                                generation,
                            })
                            .await
                    }
                },
            )
            .await?;
        if response.applied_generation != generation {
            return Err(Status::aborted("guest configuration generation changed"));
        }
        if let Some(profile) = confinement {
            profile.verify_ack(
                maximum.as_ref(),
                response.confinement.as_ref(),
                generation,
                &response.service_generation,
            )?;
            fence.managed = digest.map(|digest| (generation, digest));
            fence.ceiling = maximum;
        }
        if let Some(refused) = refused {
            return Err(refused);
        }
        let ssh_grant_enforced = self
            .inner
            .ssh_listening
            .load(std::sync::atomic::Ordering::Acquire)
            && update
                .as_mut()
                .map(ssh_grant::Update::commit)
                .transpose()?
                .unwrap_or(false);
        Ok(Response::new(ConfigureGuestResponse {
            confinement: response.confinement,
            ssh_host_instance: self.inner.ssh_host_instance.to_string(),
            ssh_grant_enforced,
            applied_generation: response.applied_generation,
            service_generation: response.service_generation,
            ssh_host_key_public: response.ssh_host_key_public,
            ssh_host_key_fingerprint: response.ssh_host_key_fingerprint,
        }))
    }

    async fn notify_resume(
        &self,
        request: Request<NotifyResumeRequest>,
    ) -> Result<Response<NotifyResumeResponse>, Status> {
        self.inner.update.resume_observation();
        let request = request.into_inner();
        self.clear_guest_ready();
        let response = self
            .call_bridge_guest_once(
                "bridge_guest_notify_resume",
                Requirement::Operations(&[GuestOperation::Resume]),
                BridgeGuestOperationBudget::RuntimeMetadata,
                |mut client| async move {
                    client
                        .notify_resume(BridgeGuestNotifyResumeRequest {
                            reason: host_resume_reason_to_bridge(request.reason)?,
                            host_time: request.host_time,
                        })
                        .await
                },
            )
            .await?;
        let clock_sync_status =
            pplx_space_spaced_guest_protocol::proto::bridge_guest::ClockSyncStatus::try_from(
                response.clock_sync_status,
            )
            .map_err(|error| {
                Status::internal(format!(
                    "bridge guest returned unknown clock sync status: {error}"
                ))
            })?;
        match clock_sync_status {
            pplx_space_spaced_guest_protocol::proto::bridge_guest::ClockSyncStatus::Synced => {}
            pplx_space_spaced_guest_protocol::proto::bridge_guest::ClockSyncStatus::Failed => {
                return Err(Status::failed_precondition("guest clock sync failed"));
            }
            pplx_space_spaced_guest_protocol::proto::bridge_guest::ClockSyncStatus::Unspecified => {
                return Err(Status::internal(
                    "bridge guest returned unspecified clock sync status",
                ));
            }
        }
        Ok(Response::new(NotifyResumeResponse {
            clock_sync_status: response.clock_sync_status,
            ready: response.ready,
        }))
    }

    async fn flush_guest_filesystems(
        &self,
        request: Request<FlushGuestFilesystemsRequest>,
    ) -> Result<Response<FlushGuestFilesystemsResponse>, Status> {
        let timeout = RetryContext::with_timeout(Duration::from_secs(180))
            .with_grpc_timeout_metadata(request.metadata())
            .remaining()
            .unwrap_or(Duration::ZERO);
        self.call_bridge_guest_once(
            "bridge_guest_flush_filesystems",
            Requirement::Operations(&[GuestOperation::Flush]),
            BridgeGuestOperationBudget::FilesystemFlush(timeout),
            |mut client| async move {
                let mut request = Request::new(BridgeGuestFlushFilesystemsRequest {});
                request.set_timeout(timeout);
                client.flush_filesystems(request).await
            },
        )
        .await?;
        tracing::info!(
            command = "flush_guest_filesystems",
            "guest filesystems flushed"
        );
        Ok(Response::new(FlushGuestFilesystemsResponse {}))
    }

    async fn prepare_suspend(
        &self,
        request: Request<PrepareSuspendRequest>,
    ) -> Result<Response<PrepareSuspendResponse>, Status> {
        let _transition = self.inner.update.capture_transition()?;
        // The manager capture lock excludes Arm/Restart/Commit; this local
        // barrier drains Stage and observation. Fresh maintenance evidence is
        // required: a cached stable phase cannot exclude an intervening trial.
        // Consequently a maintenance read failure also prevents capture.
        match self.read_guest_update_status(false).await {
            Ok(status)
                if matches!(
                    pplx_space_spaced_guest_protocol::proto::update::Phase::try_from(status.phase),
                    Ok(
                        pplx_space_spaced_guest_protocol::proto::update::Phase::Armed
                            | pplx_space_spaced_guest_protocol::proto::update::Phase::Trial
                            | pplx_space_spaced_guest_protocol::proto::update::Phase::Restarting
                    )
                ) || status.running != status.committed =>
            {
                return Err(Status::failed_precondition(
                    "manager must settle guest maintenance before capture",
                ));
            }
            Ok(_) => {}
            Err(error) if error.code() == tonic::Code::Unimplemented => {}
            Err(error) => return Err(error),
        }
        let pause = self.inner.update.pause_observation().await?;
        let timeout = RetryContext::with_timeout(Duration::from_secs(180))
            .with_grpc_timeout_metadata(request.metadata())
            .remaining()
            .unwrap_or(Duration::ZERO);
        self.clear_guest_ready();
        self.clear_all_bridge_guest_clients().await;
        let flush_result = self
            .call_bridge_guest_once(
                "bridge_guest_flush_filesystems",
                Requirement::Operations(&[GuestOperation::Flush]),
                BridgeGuestOperationBudget::FilesystemFlush(timeout),
                |mut client| async move {
                    let mut request = Request::new(BridgeGuestFlushFilesystemsRequest {});
                    request.set_timeout(timeout);
                    client.flush_filesystems(request).await
                },
            )
            .await;
        self.clear_all_bridge_guest_clients().await;
        flush_result?;
        pause.keep_paused();
        tracing::info!(
            command = "prepare_suspend",
            "guest filesystems flushed and spaced host bridge guest clients cleared before suspend"
        );
        Ok(Response::new(PrepareSuspendResponse {}))
    }
}

#[tonic::async_trait]
impl BridgeHostMeta for SpacedHostService {
    async fn set_activity_state(
        &self,
        request: Request<BridgeHostSetActivityStateRequest>,
    ) -> Result<Response<BridgeHostSetActivityStateResponse>, Status> {
        self.authorize_bridge_host_peer(&request)?;
        self.check_guest_signal_rate("bridge_host_set_activity_state")?;
        let state = require_activity_state(request.into_inner().state())?;
        if let Err(error) = self
            .call_host_control("host_control_set_activity_state", |mut client| async move {
                client
                    .set_activity_state(HostControlSetActivityStateRequest {
                        state: state as i32,
                    })
                    .await
            })
            .await
        {
            tracing::warn!(
                %error,
                command = "bridge_host_set_activity_state",
                "host control guest signal relay failed; returning opaque response"
            );
        }
        Ok(Response::new(BridgeHostSetActivityStateResponse {
            outcome: None,
        }))
    }

    async fn request_active_for(
        &self,
        request: Request<BridgeHostRequestActiveForRequest>,
    ) -> Result<Response<BridgeHostRequestActiveForResponse>, Status> {
        self.authorize_bridge_host_peer(&request)?;
        self.check_guest_signal_rate("bridge_host_request_active_for")?;
        let hold_for = validate_duration("hold_for", request.into_inner().hold_for)?;
        if let Err(error) = self
            .call_host_control("host_control_request_active_for", |mut client| async move {
                client
                    .request_active_for(HostControlRequestActiveForRequest {
                        hold_for: Some(pplx_space_spaced_guest_protocol::duration_to_proto(
                            hold_for,
                        )?),
                    })
                    .await
            })
            .await
        {
            tracing::warn!(
                %error,
                command = "bridge_host_request_active_for",
                "host control guest signal relay failed; returning opaque response"
            );
        }
        Ok(Response::new(BridgeHostRequestActiveForResponse {
            outcome: None,
        }))
    }

    async fn request_shutdown(
        &self,
        request: Request<BridgeHostShutdownRequest>,
    ) -> Result<Response<BridgeHostShutdownResponse>, Status> {
        self.authorize_bridge_host_peer(&request)?;
        self.check_guest_signal_rate("bridge_host_request_shutdown")?;
        let reason = request.into_inner().reason;
        if matches!(reason.as_deref(), Some("")) {
            return Err(Status::invalid_argument(
                "reason must not be empty when provided",
            ));
        }
        if let Some(reason) = reason.as_deref() {
            Self::validate_guest_text_field("reason", reason, MAX_GUEST_SHUTDOWN_REASON_BYTES)?;
        }
        tracing::debug!(
            command = "bridge_host_request_shutdown",
            "guest-requested shutdown ignored"
        );
        Ok(Response::new(BridgeHostShutdownResponse { outcome: None }))
    }
}

fn require_activity_state(
    state: BridgeHostActivityState,
) -> Result<BridgeHostActivityState, Status> {
    match state {
        BridgeHostActivityState::Idle | BridgeHostActivityState::Active => Ok(state),
        BridgeHostActivityState::Unspecified => {
            Err(Status::invalid_argument("activity_state is required"))
        }
    }
}

#[cfg(test)]
#[test]
fn profile_retries_neither_revoke_ssh_nor_compete_with_access_generations() {
    let mut fence = ConfigFence::default();
    let grants = ssh_grant::Grants::default();
    let ssh = proto::SshAccessConfig {
        state: proto::SshAccessState::Enabled as i32,
        sandbox_id: uuid::Uuid::from_u128(1).to_string(),
        user_ca_public_key: "configured".into(),
        ..Default::default()
    };
    let profile = proto::ConfinementProfile::default()
        .profile_digest(None)
        .unwrap();
    fence
        .begin(&grants, 1, Some(&ssh), None)
        .unwrap()
        .unwrap()
        .commit()
        .unwrap();
    assert!(fence.begin(&grants, 7, None, Some(&profile)).is_err());
    grants.admit().unwrap();
    fence.begin(&grants, 2, None, None).unwrap();
    assert!(grants.admit().is_err());
    // Lost reply, then newer access reconciliation, then an identical retry.
    fence.begin(&grants, 7, None, Some(&profile)).unwrap();
    fence.begin(&grants, 9, None, None).unwrap();
    fence.begin(&grants, 7, None, Some(&profile)).unwrap();
    fence.managed = Some((7, profile.clone()));
    assert!(matches!(fence.begin(&grants, 7, None, Some(&[1; 32])),
        Err(status) if status.code() == tonic::Code::FailedPrecondition));
    assert!(fence.begin(&grants, 8, None, None).is_err());
    assert!(fence.begin(&grants, 8, None, Some(&profile)).is_err());
    fence.ceiling = Some(proto::ConfinementProfile::default());
    fence.begin(&grants, 8, None, Some(&profile)).unwrap();
    fence.begin(&grants, 8, None, Some(&[1; 32])).unwrap();
    assert!(fence.begin(&grants, 6, None, Some(&profile)).is_err());
    assert!(fence.begin(&grants, 7, None, Some(&[1; 32])).is_err());
}
