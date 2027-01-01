use super::*;
use pplx_space_spaced_guest_protocol::proto::bridge_guest::{DiscoverRequest, DiscoverResponse};

const GUEST_MEMORY_READ_TIMEOUT: Duration = Duration::from_millis(100);

/// Wait at most 100 ms for optional memory telemetry, leaving room in Ping's
/// health-probe budget. A busy reader skips the sample without waiting.
async fn read_guest_memory(
    slots: Arc<Semaphore>,
    read: impl FnOnce() -> Option<u64> + Send + 'static,
) -> Option<u64> {
    let permit = slots.try_acquire_owned().ok()?;
    // Timeout or RPC cancellation cannot stop an active blocking read.
    // Keep admission with the worker so later Pings cannot pile up readers.
    let task = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        read()
    });
    tokio::time::timeout(GUEST_MEMORY_READ_TIMEOUT, task)
        .await
        .ok()?
        .ok()
        .flatten()
}

#[cfg(target_os = "linux")]
fn flush_filesystem_at_path_with_syncfs(
    path: &str,
    syncfs: impl FnOnce(&std::fs::File) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let root = std::fs::File::open(path)?;
    syncfs(&root)
}

async fn run_filesystem_flush(
    slots: Arc<Semaphore>,
    flush: impl FnOnce() -> Result<(), Status> + Send + 'static,
) -> Result<(), Status> {
    let permit = slots.try_acquire_owned().map_err(|_| {
        Status::resource_exhausted("guest filesystem flush already in progress; retry with backoff")
    })?;
    // A cancelled RPC cannot cancel syncfs. The worker owns admission until
    // the syscall actually returns, including during host retries.
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        flush()
    })
    .await
    .map_err(|error| Status::internal(format!("guest filesystem flush task failed: {error}")))?
}

fn flush_guest_filesystems() -> Result<(), Status> {
    #[cfg(target_os = "linux")]
    {
        flush_filesystem_at_path_with_syncfs("/", |root| {
            nix::unistd::syncfs(root).map_err(Into::into)
        })
        .map_err(|error| Status::internal(format!("syncfs / failed: {error}")))?;
        Ok(())
    }

    #[cfg(not(target_os = "linux"))]
    {
        Err(Status::failed_precondition(
            "guest filesystem flush is not supported on this platform",
        ))
    }
}

fn sync_guest_clock(host_time: Option<prost_types::Timestamp>) -> Result<ClockSyncStatus, Status> {
    let Some(host_time) = host_time else {
        return Err(Status::invalid_argument("host_time is required"));
    };
    sync_guest_clock_impl(host_time)
}

#[cfg(unix)]
fn sync_guest_clock_impl(host_time: prost_types::Timestamp) -> Result<ClockSyncStatus, Status> {
    if host_time.nanos < 0 || host_time.nanos >= 1_000_000_000 {
        return Err(Status::invalid_argument("host_time nanos out of range"));
    }
    let timespec = nix::sys::time::TimeSpec::new(host_time.seconds, host_time.nanos.into());
    match nix::time::clock_settime(nix::time::ClockId::CLOCK_REALTIME, timespec) {
        Ok(()) => Ok(ClockSyncStatus::Synced),
        Err(error) => {
            tracing::warn!(%error, "failed to sync guest clock to host timestamp");
            Ok(ClockSyncStatus::Failed)
        }
    }
}

#[cfg(not(unix))]
fn sync_guest_clock_impl(_host_time: prost_types::Timestamp) -> Result<ClockSyncStatus, Status> {
    Err(Status::failed_precondition(
        "guest clock sync is not supported on this platform",
    ))
}

/// The first `/proc/meminfo` line starting with `label`, a count of `kB`, in
/// bytes.
fn parse_meminfo_bytes(meminfo: &str, label: &str) -> Option<u64> {
    let mut fields = meminfo
        .lines()
        .find(|line| line.starts_with(label))?
        .split_ascii_whitespace();
    let _label = fields.next()?;
    let kibibytes = fields.next()?.parse::<u64>().ok()?;
    (fields.next()? == "kB")
        .then(|| kibibytes.checked_mul(1024))
        .flatten()
}

fn parse_mem_total_bytes(meminfo: &str) -> Option<u64> {
    parse_meminfo_bytes(meminfo, "MemTotal:")
}

/// `MemTotal - MemAvailable` of one read, in bytes. `None` when either is
/// missing or malformed, the total is zero, or more is available than the
/// total.
fn parse_memory_used_bytes(meminfo: &str) -> Option<u64> {
    let total = parse_mem_total_bytes(meminfo).filter(|&total| total > 0)?;
    let available = parse_meminfo_bytes(meminfo, "MemAvailable:")?;
    total.checked_sub(available)
}

fn read_meminfo() -> Option<String> {
    std::fs::read_to_string("/proc/meminfo").ok()
}

pub(crate) fn guest_mem_total_bytes() -> Option<u64> {
    read_meminfo().and_then(|meminfo| parse_mem_total_bytes(&meminfo))
}

pub(crate) fn guest_memory_used_bytes() -> Option<u64> {
    read_meminfo().and_then(|meminfo| parse_memory_used_bytes(&meminfo))
}

fn guest_vcpu_count() -> Option<u32> {
    std::thread::available_parallelism()
        .ok()
        .and_then(|count| u32::try_from(count.get()).ok())
}

#[cfg(test)]
mod guest_specs_tests;

impl SpacedGuestService {
    fn advertised_platform(
        &self,
    ) -> pplx_space_spaced_guest_protocol::proto::platform::GuestPlatformDescriptor {
        let platform =
            pplx_space_spaced_guest_protocol::platform::GuestPlatform::for_target().wire();
        #[cfg(target_os = "linux")]
        if self.inner.execution.requires_confinement() {
            use pplx_space_spaced_guest_protocol::proto::platform::{GuestOperation, GuestSetting};
            let mut platform = platform;
            platform
                .operations
                .push(GuestOperation::ProcessConfinement as i32);
            platform
                .supported_settings
                .push(GuestSetting::Confinement as i32);
            return platform;
        }
        platform
    }

    fn current_wait_ready_response(&self) -> BridgeGuestWaitReadyResponse {
        let ready = *self.inner.ready.borrow();
        BridgeGuestWaitReadyResponse {
            platform: Some(self.advertised_platform()),
            ready,
            guest_uptime: ready.then(|| (self.inner.guest_uptime_source)()).flatten(),
            version: pplx_space_spaced_protocol::spaced_version().to_string(),
            compatibility_family: pplx_space_spaced_guest_protocol::spaced_compatibility_family(),
            mem_total_bytes: ready.then(guest_mem_total_bytes).flatten(),
            vcpu_count: ready.then(guest_vcpu_count).flatten(),
        }
    }

    async fn wait_until_ready(&self, timeout: Duration) -> bool {
        if *self.inner.ready.borrow() {
            return true;
        }
        let mut ready_events = self.inner.ready_events.subscribe();
        let deadline = tokio::time::sleep(timeout);
        tokio::pin!(deadline);
        loop {
            if *self.inner.ready.borrow() {
                return true;
            }
            tokio::select! {
                result = ready_events.changed() => {
                    if result.is_err() {
                        return *self.inner.ready.borrow();
                    }
                }
                _ = self.inner.shutdown.cancelled() => {
                    return *self.inner.ready.borrow();
                }
                _ = &mut deadline => {
                    return *self.inner.ready.borrow();
                }
            }
        }
    }
}

#[tonic::async_trait]
impl LocalMeta for SpacedGuestService {
    async fn ping(&self, _request: Request<PingRequest>) -> Result<Response<PingResponse>, Status> {
        tracing::debug!(command = "ping", "spaced guest grpc command succeeded");
        Ok(Response::new(PingResponse {}))
    }

    async fn set_activity_state(
        &self,
        request: Request<LocalSetActivityStateRequest>,
    ) -> Result<Response<LocalSetActivityStateResponse>, Status> {
        let state = require_activity_state(request.into_inner().state())?;
        let _ = self.set_host_activity_state(state).await?;
        tracing::debug!(
            command = "set_activity_state",
            state = ?state,
            "spaced guest grpc command succeeded"
        );
        Ok(Response::new(LocalSetActivityStateResponse {
            outcome: None,
        }))
    }

    async fn request_active_for(
        &self,
        request: Request<LocalRequestActiveForRequest>,
    ) -> Result<Response<LocalRequestActiveForResponse>, Status> {
        let hold_for = validate_duration("hold_for", request.into_inner().hold_for)?;
        let response = self.request_host_active_for(hold_for).await?;
        tracing::debug!(
            command = "request_active_for",
            hold_for_secs = hold_for.as_secs_f64(),
            "spaced guest grpc command succeeded"
        );
        Ok(Response::new(LocalRequestActiveForResponse {
            outcome: response.outcome,
        }))
    }

    async fn request_shutdown(
        &self,
        request: Request<LocalShutdownRequest>,
    ) -> Result<Response<LocalShutdownResponse>, Status> {
        let reason = validate_optional_reason(request.into_inner().reason)?;
        let response = self.request_host_shutdown(reason).await?;
        tracing::debug!(
            command = "request_shutdown",
            outcome = ?response.outcome,
            "spaced guest grpc command succeeded"
        );
        Ok(Response::new(LocalShutdownResponse {
            outcome: response.outcome,
        }))
    }
}

fn require_activity_state(state: LocalActivityState) -> Result<LocalActivityState, Status> {
    match state {
        LocalActivityState::Idle | LocalActivityState::Active => Ok(state),
        LocalActivityState::Unspecified => {
            Err(Status::invalid_argument("activity_state is required"))
        }
    }
}

#[tonic::async_trait]
impl BridgeGuestMeta for SpacedGuestService {
    async fn ping(
        &self,
        request: Request<BridgeGuestPingRequest>,
    ) -> Result<Response<BridgeGuestPingResponse>, Status> {
        tracing::debug!(
            command = "bridge_guest_ping",
            "spaced bridge guest command succeeded"
        );
        if !request.into_inner().drain_diagnostics {
            return Ok(Response::new(BridgeGuestPingResponse::default()));
        }
        // Only the watchdog requests diagnostics; readiness and connection
        // checks need no memory read. Unavailable telemetry never fails Ping.
        let read_memory = self.inner.guest_memory_used_source;
        let memory_used_bytes =
            read_guest_memory(self.inner.guest_memory_read_slots.clone(), read_memory).await;
        let drained = pplx_space_observability::warning_tap::drain();
        Ok(Response::new(BridgeGuestPingResponse {
            memory_used_bytes,
            diagnostics: drained
                .callsites
                .into_iter()
                .map(|callsite| GuestDiagnosticCallsite {
                    level: callsite.level.as_str().to_string(),
                    target: callsite.target.to_string(),
                    file: callsite.file.to_string(),
                    line: callsite.line,
                    count: callsite.count,
                })
                .collect(),
            diagnostics_dropped: drained.dropped,
        }))
    }

    async fn wait_ready(
        &self,
        request: Request<BridgeGuestWaitReadyRequest>,
    ) -> Result<Response<BridgeGuestWaitReadyResponse>, Status> {
        let request = request.into_inner();
        pplx_space_spaced_guest_protocol::platform::require_host_contract(
            pplx_space_spaced_guest_protocol::platform::target_os(),
            request.host_contract_revision,
        )?;
        let timeout = validate_timeout(request.timeout)?;
        let ready = self.wait_until_ready(timeout.as_duration()).await;
        let response = self.current_wait_ready_response();
        if ready {
            self.emit_ready_event();
        }
        tracing::debug!(
            command = "bridge_guest_wait_ready",
            ready = response.ready,
            "spaced bridge guest readiness wait completed"
        );
        Ok(Response::new(response))
    }

    async fn discover(
        &self,
        request: Request<DiscoverRequest>,
    ) -> Result<Response<DiscoverResponse>, Status> {
        let mut response = self
            .inner
            .execution
            .discover(request.into_inner().user)
            .await?;
        response.platform = Some(self.advertised_platform());
        Ok(Response::new(response))
    }

    async fn configure_process_env(
        &self,
        request: Request<ConfigureProcessEnvRequest>,
    ) -> Result<Response<ConfigureProcessEnvResponse>, Status> {
        let env = parse_env(request.into_inner().env);
        let env_len = env.as_map().len();
        self.inner.execution.configure_process_env(env).await?;
        tracing::info!(
            command = "bridge_guest_configure_process_env",
            env_len,
            "configured sandbox process env"
        );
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
        let privilege_elevation =
            match ProtoPrivilegeElevation::try_from(access.privilege_elevation) {
                Ok(ProtoPrivilegeElevation::Disabled) => {
                    pplx_space_guest_config::PrivilegeElevation::Disabled
                }
                Ok(ProtoPrivilegeElevation::Enabled) => {
                    pplx_space_guest_config::PrivilegeElevation::Enabled
                }
                Ok(ProtoPrivilegeElevation::Unspecified) | Err(_) => {
                    return Err(Status::invalid_argument(
                        "access.privilege_elevation must be disabled or enabled",
                    ));
                }
            };
        // A manager that predates SSH omits it and could never revoke it.
        let ssh_config = access.ssh.unwrap_or_else(|| {
            pplx_space_spaced_guest_protocol::proto::bridge_guest::SshAccessConfig {
                state:
                    pplx_space_spaced_guest_protocol::proto::bridge_guest::SshAccessState::Disabled
                        as i32,
                ..Default::default()
            }
        });
        #[cfg(target_os = "linux")]
        let managed = self.inner.execution.requires_confinement();
        #[cfg(not(target_os = "linux"))]
        let managed = false;
        let installing = config.confinement.is_some();
        if !installing && config.maximum_confinement.is_some() {
            return Err(Status::invalid_argument(
                "maximum requires a normal profile",
            ));
        }
        if installing && !managed {
            return Err(Status::failed_precondition(
                "guest confinement mode mismatch",
            ));
        }
        if let Some(profile) = &config.confinement {
            profile.validate()?;
        }
        if managed {
            use pplx_space_spaced_guest_protocol::proto::bridge_guest::SshAccessState;
            if (installing && request.generation == 0)
                || privilege_elevation != pplx_space_guest_config::PrivilegeElevation::Disabled
                || ssh_config.state != SshAccessState::Disabled as i32
            {
                return Err(Status::invalid_argument(
                    "confinement requires a generation, disabled elevation and disabled SSH",
                ));
            }
        }
        #[cfg(target_os = "linux")]
        let execution = self.inner.execution.clone();
        #[cfg(target_os = "linux")]
        let service_generation = self.inner.service_generation.clone();
        let ssh = std::sync::Arc::clone(&self.inner.ssh);
        use super::guest_config::Generation;
        let revision = if installing {
            Generation::Confinement(request.generation)
        } else {
            Generation::Access(request.generation)
        };
        let applied_generation = self
            .inner
            .guest_config
            .apply(privilege_elevation, revision, move |elevation_changed| {
                if !elevation_changed {
                    return ssh.apply_revocations(&ssh_config);
                }
                ssh.apply_config(&ssh_config)?;
                #[cfg(target_os = "linux")]
                if let Some(profile) = config.confinement {
                    execution.install_confinement(
                        profile,
                        config.maximum_confinement,
                        request.generation,
                        service_generation,
                    )?;
                }
                Ok(())
            })
            .await?;
        if managed && applied_generation != request.generation {
            return Err(Status::aborted("guest configuration generation changed"));
        }
        // Already applied, so a missing key is not a failure. An enabled policy
        // has one; the node keeps the identity it pinned when this has none.
        let ssh_identity = match self.inner.ssh.ensure_host_key() {
            Ok((_, identity)) => identity,
            Err(error) => {
                tracing::warn!(%error, "no SSH host key to report");
                Default::default()
            }
        };
        tracing::info!(
            command = "bridge_guest_configure_guest",
            privilege_elevation = privilege_elevation.as_str(),
            ssh_enabled = self.inner.ssh.is_enabled(),
            ssh_host_key_fingerprint = %ssh_identity.fingerprint_sha256,
            applied_generation,
            "configured sandbox guest settings"
        );
        Ok(Response::new(ConfigureGuestResponse {
            #[cfg(target_os = "linux")]
            confinement: if installing {
                self.inner.execution.confinement_ack()?
            } else {
                None
            },
            #[cfg(not(target_os = "linux"))]
            confinement: None,
            applied_generation,
            service_generation: self.inner.service_generation.clone(),
            ssh_host_key_public: ssh_identity.public_key_openssh,
            ssh_host_key_fingerprint: ssh_identity.fingerprint_sha256,
        }))
    }

    async fn notify_resume(
        &self,
        request: Request<NotifyResumeRequest>,
    ) -> Result<Response<NotifyResumeResponse>, Status> {
        let request = request.into_inner();
        let reason = pplx_space_spaced_guest_protocol::proto::bridge_guest::ResumeReason::try_from(
            request.reason,
        )
        .map_err(|_| Status::invalid_argument("unknown resume_reason"))?;
        if reason
            == pplx_space_spaced_guest_protocol::proto::bridge_guest::ResumeReason::Unspecified
        {
            return Err(Status::invalid_argument("resume_reason is required"));
        }
        // A restored guest's diagnostics record came with the snapshot: they
        // happened in the sandbox it was taken from.
        if reason
            == pplx_space_spaced_guest_protocol::proto::bridge_guest::ResumeReason::SnapshotRestore
        {
            pplx_space_observability::warning_tap::discard();
        }
        let clock_sync_status = sync_guest_clock(request.host_time)?;
        let ready = *self.inner.ready.borrow();
        if ready {
            self.emit_ready_event();
        }
        Ok(Response::new(NotifyResumeResponse {
            clock_sync_status: clock_sync_status.into(),
            ready,
        }))
    }

    async fn flush_filesystems(
        &self,
        _request: Request<FlushFilesystemsRequest>,
    ) -> Result<Response<FlushFilesystemsResponse>, Status> {
        run_filesystem_flush(
            self.inner.filesystem_flush_slots.clone(),
            flush_guest_filesystems,
        )
        .await?;
        tracing::info!(
            command = "bridge_guest_flush_filesystems",
            "guest filesystems flushed"
        );
        Ok(Response::new(FlushFilesystemsResponse {}))
    }
}

use pplx_space_spaced_guest_protocol::{validate_optional_reason, validate_timeout};

#[cfg(test)]
mod tests;
