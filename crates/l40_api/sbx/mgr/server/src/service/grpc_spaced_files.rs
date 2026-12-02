use std::collections::HashMap;

use futures_util::StreamExt as _;

use super::activation_support::{
    GuestActivityKind, configure_process_env_via_spaced_host, grpc_timeout_budget,
};
use super::create_support::sanitize_process_env;
use super::spaced_bridge::*;
use super::tail_support::*;
use super::*;

/// How long a failed `Stats` inspect stays quiet before it is logged again:
/// per node while node-manager is not listening, and per sandbox for every
/// other failure. Kubelet polls every sandbox's stats, so either would
/// otherwise log once per poll.
const STATS_INSPECT_WARN_INTERVAL: Duration = Duration::from_secs(60);

static STATS_INSPECT_WARNINGS: std::sync::LazyLock<PerSandboxWarnings> =
    std::sync::LazyLock::new(|| PerSandboxWarnings::new(STATS_INSPECT_WARN_INTERVAL));

static STATS_NODE_MANAGER_OUTAGE: std::sync::LazyLock<NodeManagerOutage> =
    std::sync::LazyLock::new(|| NodeManagerOutage::new(STATS_INSPECT_WARN_INTERVAL));

/// Whether `Stats` inspects find node-manager not listening, logged once per
/// node rather than once per sandbox: a WARN when inspects start finding it
/// unreachable, again at most once per interval while they keep doing so, and
/// an INFO when one is answered again. Unreachable inspects further apart than
/// the interval are separate outages, so a sparse caller's next inspect, hours
/// later, starts a new one rather than continuing the last. An unreachable
/// inspect that started before the latest answered one is ignored, because it
/// may have dialed before node-manager came back; the outage is logged by the
/// first unreachable inspect that started after it. Each line is logged under
/// the lock that decided it, so the lines come out in the order the decisions
/// were made.
struct NodeManagerOutage {
    interval: Duration,
    state: Mutex<OutageState>,
}

#[derive(Default)]
struct OutageState {
    outage: Option<Outage>,
    last_answered: Option<Instant>,
}

struct Outage {
    /// The first unreachable inspect.
    since: Instant,
    /// The latest unreachable inspect.
    last_seen: Instant,
    last_logged: Instant,
}

impl NodeManagerOutage {
    fn new(interval: Duration) -> Self {
        Self {
            interval,
            state: Mutex::new(OutageState::default()),
        }
    }

    /// An inspect that started at `inspect_started` found node-manager
    /// unreachable for `cause`, failing with `error`.
    fn unreachable(
        &self,
        inspect_started: Instant,
        cause: pplx_space_common_grpc::ClientConnectFailureCause,
        error: &Status,
    ) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // An inspect answered after this one started may have been answered
        // after this one dialed: the failure may predate the recovery, so it
        // neither starts nor continues an outage. The answered inspect's own
        // start is no bound: its retries may have succeeded only after
        // node-manager came back.
        if state.last_answered.is_some_and(|at| at >= inspect_started) {
            return;
        }
        let now = Instant::now();
        match state.outage.as_mut() {
            Some(outage) if now.saturating_duration_since(outage.last_seen) < self.interval => {
                outage.last_seen = now;
                if now.saturating_duration_since(outage.last_logged) >= self.interval {
                    outage.last_logged = now;
                    tracing::warn!(
                        %cause,
                        %error,
                        unreachable_for = ?now.saturating_duration_since(outage.since),
                        "node-manager still unreachable; every sandbox's Stats answers without cgroup figures until it is back"
                    );
                }
            }
            _ => {
                state.outage = Some(Outage {
                    since: now,
                    last_seen: now,
                    last_logged: now,
                });
                tracing::warn!(
                    %cause,
                    %error,
                    "node-manager unreachable; every sandbox's Stats answers without cgroup figures until it is back"
                );
            }
        }
    }

    /// An inspect was answered.
    fn answered(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        state.last_answered = Some(now);
        if let Some(outage) = state.outage.take() {
            tracing::info!(
                unreachable_for = ?outage.last_seen.saturating_duration_since(outage.since),
                last_unreachable_ago = ?now.saturating_duration_since(outage.last_seen),
                "node-manager answering inspects again"
            );
        }
    }
}

/// When each sandbox last had a warning let through. Entries older than the
/// interval are dropped whenever one is let through, so the map holds only
/// sandboxes warned about within the last interval.
struct PerSandboxWarnings {
    interval: Duration,
    last_warned: Mutex<HashMap<String, Instant>>,
}

impl PerSandboxWarnings {
    fn new(interval: Duration) -> Self {
        Self {
            interval,
            last_warned: Mutex::new(HashMap::new()),
        }
    }

    /// Whether a warning for `sandbox_id` at `now` should be logged.
    fn admit(&self, sandbox_id: &str, now: Instant) -> bool {
        let mut last_warned = self
            .last_warned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if last_warned
            .get(sandbox_id)
            .is_some_and(|at| now.saturating_duration_since(*at) < self.interval)
        {
            return false;
        }
        last_warned.retain(|_, at| now.saturating_duration_since(*at) < self.interval);
        last_warned.insert(sandbox_id.to_owned(), now);
        true
    }
}

fn cpu_stat_usage_usec(content: &str) -> Option<u64> {
    content.lines().find_map(|line| {
        line.strip_prefix("usage_usec ")
            .and_then(|value| value.trim().parse::<u64>().ok())
    })
}

fn parse_operation_user(user: Option<String>) -> Result<Option<GuestUserName>, Status> {
    user.map(GuestUserName::parse)
        .transpose()
        .map_err(|error| Status::invalid_argument(error.to_string()))
}

fn required_operation<T: Clone>(operation: &Option<T>) -> Result<T, Status> {
    operation
        .clone()
        .ok_or_else(|| Status::invalid_argument("spaced operation payload is required"))
}

/// Concurrent Stats calls one sandbox-manager serves. Container stats polls
/// beyond it are rejected, not queued: each poll repeats on the next period.
pub(super) const STATS_CONCURRENCY_CAP: usize = 16;

impl SandboxManagerService {
    pub(super) async fn stats(
        &self,
        request: Request<StatsRequest>,
    ) -> Result<Response<StatsResponse>, Status> {
        self.authorize_peer(&request, "Stats", ALLOW_SANDBOX_OBSERVER)?;
        let _admitted = self
            .stats_admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                Status::resource_exhausted(
                    "sandbox-manager stats capacity exhausted; retry on the next poll",
                )
            })?;
        let sandbox = self.lookup_sandbox(&request.get_ref().sandbox_id)?;
        let id = &sandbox.id;
        let uid = sandbox
            .uid
            .ok_or_else(|| Status::failed_precondition("sandbox has no allocated uid"))?;
        let slot = sandbox
            .slot
            .ok_or_else(|| Status::failed_precondition("sandbox has no allocated network slot"))?;

        // A read made for every `Stats` call: it shares the service's kept
        // node-manager channel and retries as a replay-safe read, rather than
        // dialing node-manager for each call. `STATS_INSPECT_TIMEOUT` bounds
        // the whole read, the kept channel's dial included, so a node-manager
        // that accepts but never answers cannot hold `Stats` open; the
        // caller's deadline, when it sent one, ends the read sooner. When it
        // still fails, as through a node-manager restart, the answer goes out
        // without the cgroup figures only inspect supplies, left at their
        // unset defaults, rather than failing the whole call.
        let node_manager = self.node_manager.lazy();
        let inspect_request = pplx_space_node_mgr_client::proto::InspectSandboxRequest {
            sandbox_id: id.clone(),
            uuid8: sandbox.uuid8.to_string(),
            uid: Some(uid),
            slot: Some(slot),
            template: Some(sandbox.template.clone()),
            execution_only: false,
            // Stats reads only cgroup figures. A node-manager without this
            // mode answers the full inspection from the identity above.
            cgroup_only: true,
        };
        let inspect_started = Instant::now();
        let inspect = match pplx_space_common_grpc::retry_grpc_status_with_context(
            "node-manager",
            "InspectSandbox",
            pplx_space_common_grpc::DEFAULT_LOCAL_GRPC_RETRY_POLICY,
            pplx_space_common_grpc::GrpcRetryContext::with_timeout(STATS_INSPECT_TIMEOUT)
                .with_grpc_timeout_metadata(request.metadata()),
            || {
                let mut client = node_manager.clone();
                // A dial node-manager never answers is reported below, once
                // per node, rather than by each attempt's client trace.
                let mut inspect_request = tonic::Request::new(inspect_request.clone());
                pplx_space_common_grpc::ExpectedConnectFailure.mark(&mut inspect_request);
                async move { client.inspect_sandbox(inspect_request).await }
            },
        )
        .await
        {
            Ok(response) => {
                STATS_NODE_MANAGER_OUTAGE.answered();
                response.into_inner()
            }
            Err(error) => {
                // An error that proves the dial never reached node-manager (its
                // socket absent or refusing the dial, as through every
                // node-manager restart) is one fact about the node, logged once
                // per node. Any other failure, such as a slow inspect or a
                // reset stream, stays a per-sandbox warning.
                if let Some(cause) = pplx_space_common_grpc::client_connect_failure_cause(&error) {
                    tracing::debug!(
                        sandbox_id = %id,
                        %cause,
                        %error,
                        "node-manager unreachable; answering Stats without cgroup figures"
                    );
                    STATS_NODE_MANAGER_OUTAGE.unreachable(inspect_started, cause, &error);
                } else if STATS_INSPECT_WARNINGS.admit(id, Instant::now()) {
                    tracing::warn!(
                        sandbox_id = %id,
                        %error,
                        "node-manager inspect failed; answering Stats without cgroup figures"
                    );
                }
                pplx_space_node_mgr_client::proto::InspectSandboxResponse::default()
            }
        };

        // CPU time comes from the cgroup inspect reads `cpu_max` from. Stats
        // reads it through node-manager's inspect, which sees the host cgroup
        // tree on every install. Sandbox-manager sees that tree only when it
        // runs on the host or its deployment mounts the sandbox cgroup parent;
        // the watchdog's evidence sample reads the VM cgroup directly in those
        // cases. A sandbox without a cgroup has no running VM to account for.
        // An inspected cgroup without a usage line is logged: a silent zero is
        // how a wrong cgroup path once went unnoticed.
        let cpu_usage_usec = if inspect.cgroup_exists {
            cpu_stat_usage_usec(&inspect.cgroup_cpu_stat).unwrap_or_else(|| {
                tracing::warn!(sandbox_id = %id, "inspected cgroup has no cpu.stat usage_usec");
                0
            })
        } else {
            0
        };
        let health = self.watchdog.get_health(id).await;
        let network_tx_bytes = health
            .as_ref()
            .map(|health| health.network_tx_bytes)
            .unwrap_or(sandbox.network_tx_bytes);
        let network_rx_bytes = health
            .as_ref()
            .map(|health| health.network_rx_bytes)
            .unwrap_or(sandbox.network_rx_bytes);
        let probe_net_gateway =
            sandbox.netgtw_pid.is_some() || health.as_ref().is_some_and(|h| h.netgtw_alive);
        let net_gateway_stats = self
            .collect_net_gateway_stats(
                id,
                probe_net_gateway,
                sandbox.netgtw_pid,
                network_tx_bytes,
                network_rx_bytes,
            )
            .await;

        Ok(Response::new(StatsResponse {
            sandbox_id: id.clone(),
            cpu_max: inspect.cgroup_cpu_max,
            memory_max: inspect.cgroup_memory_max.trim().parse().unwrap_or(0),
            memory_current: inspect.cgroup_memory_current.trim().parse().unwrap_or(0),
            pids_max: inspect.cgroup_pids_max.trim().parse().unwrap_or(0),
            pids_current: inspect.cgroup_pids_current.trim().parse().unwrap_or(0),
            cpu_usage_usec,
            network_tx_bytes: net_gateway_stats.network_tx_bytes,
            network_rx_bytes: net_gateway_stats.network_rx_bytes,
            net_gateway_reachable: net_gateway_stats.reachable,
            tcp_active_connections: net_gateway_stats.tcp_active_connections,
            tcp_total_connections: net_gateway_stats.tcp_total_connections,
            tcp_denied_connections: net_gateway_stats.tcp_denied_connections,
            udp_active_mappings: net_gateway_stats.udp_active_mappings,
            bytes_forwarded: net_gateway_stats.bytes_forwarded,
        }))
    }

    pub(super) async fn update(
        &self,
        request: Request<UpdateRequest>,
    ) -> Result<Response<UpdateResponse>, Status> {
        let peer = self.authorize_peer(&request, "Update", ALLOW_SANDBOX_OPERATOR)?;
        let req = request.get_ref();
        let sandbox = self.lookup_sandbox(&req.sandbox_id)?;
        if req.replace_process_env || !req.process_env.is_empty() {
            super::guest_image::require_agent(&sandbox)?;
        }

        if !sandbox.state.is_unowned(SandboxState::Started)
            && !sandbox.state.is_unowned(SandboxState::Paused)
        {
            return Err(Status::failed_precondition(format!(
                "cannot update: sandbox is {}, not started or paused",
                sandbox.state
            )));
        }

        let updates_owner = req.expected_current_owner.is_some() || req.owner.is_some();
        let updates_resources =
            req.vcpu.is_some() || req.memory_mib.is_some() || req.pids_max.is_some();
        let process_env = if req.replace_process_env {
            Some(sanitize_process_env(
                req.process_env.clone().into_iter().collect(),
                "sandbox_update",
            ))
        } else {
            if !req.process_env.is_empty() {
                return Err(Status::invalid_argument(
                    "replace_process_env must be true when process_env is provided",
                ));
            }
            None
        };
        let updates_process_env = process_env.is_some();
        let supports_process_env = if process_env.is_some() {
            let profile = pplx_space_execution_catalog::guest::GuestProfile::for_existing(
                sandbox.execution_metadata.as_ref(),
                sandbox.guest_image,
            )
            .map_err(|error| Status::failed_precondition(error.to_string()))?;
            if !profile.supports_process_environment() && !req.process_env.is_empty() {
                return Err(Status::failed_precondition(
                    "guest profile does not support process environment configuration",
                ));
            }
            profile.supports_process_environment()
        } else {
            false
        };
        if updates_resources && (updates_owner || updates_process_env) {
            return Err(Status::invalid_argument(
                "resource and metadata updates must be sent separately",
            ));
        }

        match (&req.expected_current_owner, &req.owner) {
            (Some(expected_current_owner), Some(owner)) => {
                let expected_current_owner = SandboxOwner::parse(expected_current_owner.clone())
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
                let owner = Self::authorize_sandbox_owner_label(&peer, owner)?;
                let previous = {
                    let db = self.db_conn()?;
                    crate::db::set_sandbox_owner_if_current(
                        &db,
                        &sandbox.id,
                        &expected_current_owner,
                        &owner,
                    )
                    .map_err(|e| Status::internal(format!("db set_sandbox_owner: {e}")))?
                }
                .ok_or_else(|| {
                    Status::failed_precondition(format!(
                        "sandbox {} owner is not {}",
                        sandbox.id,
                        expected_current_owner.as_str()
                    ))
                })?;
                mark_sandbox_dirty(&self.db, &previous.id);
            }
            (None, None) => {}
            _ => {
                return Err(Status::invalid_argument(
                    "expected_current_owner and owner must be provided together",
                ));
            }
        }

        if let Some(process_env) = process_env {
            let env_count = process_env.len();
            {
                let db = self.db_conn()?;
                crate::db::update_process_env(&db, &sandbox.id, &process_env)
                    .map_err(|e| Status::internal(format!("db update_process_env: {e}")))?;
            }
            mark_sandbox_dirty(&self.db, &sandbox.id);
            if sandbox.state.is_unowned(SandboxState::Started) && supports_process_env {
                configure_process_env_via_spaced_host(&sandbox.id, &process_env)
                    .await
                    .map_err(|error| {
                        tracing::warn!(
                            sandbox_id = %sandbox.id,
                            "failed to replace process env in running sandbox guest"
                        );
                        Status::internal(format!(
                            "sandbox process env was persisted, but live guest replacement failed: {error}"
                        ))
                    })?;
            }
            tracing::info!(
                sandbox_id = %sandbox.id,
                env_count,
                "updated sandbox process env"
            );
        }

        if updates_resources {
            let mut node_client = connect_node(&self.node_manager)
                .await
                .map_err(|e| Status::unavailable(format!("cannot connect to node-manager: {e}")))?;
            // The request names guest memory; node-manager takes the host
            // cgroup limit, which launch sets to the guest's memory plus the
            // node's headroom. Sending the guest's value would leave the VM
            // no headroom.
            let cgroup_memory_mib = match req.memory_mib {
                Some(guest_memory_mib) => {
                    let policy = Self::node_sandbox_memory_policy(&mut node_client).await?;
                    let limit = self
                        .resolve_sandbox_memory_policy(guest_memory_mib, policy)
                        .cgroup_memory_mib;
                    Some(u32::try_from(limit).map_err(|_| {
                        Status::internal(format!("sandbox cgroup memory exceeds u32: {limit} MiB"))
                    })?)
                }
                None => None,
            };

            node_client
                .update_cgroup(pplx_space_node_mgr_client::proto::UpdateCgroupRequest {
                    execution_fence: sandbox.node_execution_fence(),
                    sandbox_id: sandbox.id.clone(),
                    vcpu_count: req.vcpu,
                    memory_mib: cgroup_memory_mib,
                    pids_max: req.pids_max,
                })
                .await
                .map_err(|e| {
                    Status::new(e.code(), format!("update cgroup failed: {}", e.message()))
                })?;
        }

        Ok(Response::new(UpdateResponse {}))
    }

    pub(super) async fn spaced_ping_guest(
        &self,
        request: Request<SpacedPingGuestRequest>,
    ) -> Result<Response<SpacedPingGuestResponse>, Status> {
        self.authorize_peer(
            &request,
            SpacedRpc::PingGuest.as_str(),
            ALLOW_SANDBOX_OBSERVER,
        )?;
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::PingGuest)?;
        let sandbox = self.lookup_started_sandbox(&req.sandbox_id)?;
        route_auth.authorize_sandbox(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        client.ping_guest().await?;
        Ok(Response::new(SpacedPingGuestResponse {}))
    }

    pub(super) async fn spaced_get_status(
        &self,
        request: Request<SpacedGetStatusRequest>,
    ) -> Result<Response<SpacedGetStatusResponse>, Status> {
        self.authorize_peer(
            &request,
            SpacedRpc::GetStatus.as_str(),
            ALLOW_SANDBOX_OBSERVER,
        )?;
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::GetStatus)?;
        let sandbox = self.lookup_started_sandbox(&req.sandbox_id)?;
        route_auth.authorize_sandbox(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        let status = client.get_status().await?;
        Ok(Response::new(SpacedGetStatusResponse {
            ready: status.ready,
            guest_uptime: status.guest_uptime,
            host_version: spaced_version_info(status.host_version),
            guest_version: spaced_version_info(status.guest_version),
        }))
    }

    pub(super) async fn spaced_wait_ready(
        &self,
        request: Request<SpacedWaitReadyRequest>,
    ) -> Result<Response<SpacedWaitReadyResponse>, Status> {
        let peer = self.authorize_peer(
            &request,
            SpacedRpc::WaitReady.as_str(),
            ALLOW_SANDBOX_OPERATOR,
        )?;
        let req = request.get_ref();
        let route_auth = self.prepare_classified_space_api_bridge(
            &request,
            &req.sandbox_id,
            SpacedRpc::WaitReady,
            &peer,
        )?;
        let timeout = proto_duration_to_std(req.timeout)
            .unwrap_or_else(|| Duration::from_secs(DEFAULT_BLOCKING_READY_TIMEOUT_SECS as u64));
        let started_at = tokio::time::Instant::now();
        // A sandbox still being created or started is waited for, for up to
        // half the timeout: the caller learns it is ready when it is, rather
        // than on its next poll, and a start that takes longer is still
        // refused in time for the caller to try again.
        let sandbox = self
            .lookup_started_sandbox_after_start(&req.sandbox_id, started_at + timeout / 2)
            .await?;
        if let Some(route_auth) = &route_auth {
            route_auth.authorize_sandbox(&sandbox)?;
        }
        let endpoint_proof_policy = if route_auth.is_none() {
            SpacedEndpointProofPolicy::AllowIdentityFreePoolDonor
        } else {
            SpacedEndpointProofPolicy::Required
        };
        let client = self
            .connect_spaced_host_with_policy(&sandbox, endpoint_proof_policy)
            .await?;
        let response = client
            .wait_ready(timeout.saturating_sub(started_at.elapsed()))
            .await?;
        Ok(Response::new(SpacedWaitReadyResponse {
            guest_uptime: response.guest_uptime,
        }))
    }

    pub(super) async fn spaced_stat(
        &self,
        request: Request<SpacedStatRequest>,
    ) -> Result<Response<SpacedStatResponse>, Status> {
        self.authorize_peer(&request, SpacedRpc::Stat.as_str(), ALLOW_SANDBOX_OPERATOR)?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::Stat)?;
        let operation = required_operation(&req.operation)?;
        let sandbox = self
            .ensure_active_for_read_only_guest_activity(
                Some(route_auth.clone()),
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
                "SpacedStat",
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        let response = client
            .stat_as_user(operation.path, parse_operation_user(operation.user)?)
            .await
            .map_err(pplx_space_rpc_status_protocol::mark_guest_path_not_found)?;
        Ok(Response::new(stat_to_file_info(response)?))
    }

    pub(super) async fn spaced_list(
        &self,
        request: Request<SpacedListRequest>,
    ) -> Result<Response<BoxedStatusStream<SpacedFileInfo>>, Status> {
        self.authorize_peer(&request, SpacedRpc::List.as_str(), ALLOW_SANDBOX_OPERATOR)?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::List)?;
        let operation = required_operation(&req.operation)?;
        let sandbox = self
            .ensure_active_for_read_only_guest_activity(
                Some(route_auth.clone()),
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
                "SpacedList",
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let identity_token = self.route_stream_identity_token(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        let stream = client
            .list_stream_with_depth_as_user(
                operation.path,
                operation.depth,
                parse_operation_user(operation.user)?,
            )
            .await
            .map_err(pplx_space_rpc_status_protocol::mark_guest_path_not_found)?;
        // A missing directory can surface on the first entry rather than on
        // open, so entries get the same marking.
        let stream = futures_util::StreamExt::map(stream, |entry| {
            entry.map_err(pplx_space_rpc_status_protocol::mark_guest_path_not_found)
        });
        Ok(Response::new(fence_status_stream(
            forward_host_stream(stream, Ok),
            identity_token,
        )))
    }

    pub(super) async fn spaced_read(
        &self,
        request: Request<SpacedReadRequest>,
    ) -> Result<Response<BoxedStatusStream<SpacedFileChunk>>, Status> {
        self.authorize_peer(&request, SpacedRpc::Read.as_str(), ALLOW_SANDBOX_OPERATOR)?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::Read)?;
        let operation = required_operation(&req.operation)?;
        let sandbox = self
            .ensure_active_for_read_only_guest_activity(
                Some(route_auth.clone()),
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
                "SpacedRead",
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let identity_token = self.route_stream_identity_token(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        let stream = client
            .read_stream_as_user(
                operation.path,
                operation.offset,
                operation.length,
                parse_operation_user(operation.user)?,
            )
            .await
            .map_err(pplx_space_rpc_status_protocol::mark_guest_path_not_found)?;
        Ok(Response::new(fence_status_stream(
            forward_host_stream(stream, |chunk| Ok(SpacedFileChunk { data: chunk.data })),
            identity_token,
        )))
    }

    pub(super) async fn spaced_write(
        &self,
        request: Request<tonic::Streaming<SpacedWriteRequest>>,
    ) -> Result<Response<SpacedWriteResponse>, Status> {
        self.authorize_peer(&request, SpacedRpc::Write.as_str(), ALLOW_SANDBOX_OPERATOR)?;
        let route_metadata = request.metadata().clone();
        let wake_budget = grpc_timeout_budget(&request);
        let mut request_stream = request.into_inner();
        let Some(first) = request_stream.message().await? else {
            return Err(Status::invalid_argument("write open message is required"));
        };
        let first_operation = required_operation(&first.operation)?;
        let route_auth = self.prepare_space_api_bridge_metadata(
            &route_metadata,
            &first.sandbox_id,
            SpacedRpc::Write,
        )?;
        let open = match first_operation.message {
            Some(spaced_write_request::Message::Open(open)) => open,
            Some(spaced_write_request::Message::Data(_)) => {
                return Err(Status::invalid_argument("write open message must be first"));
            }
            None => return Err(Status::invalid_argument("write message is required")),
        };

        let sandbox = self
            .ensure_active_for_authorized_guest_activity(
                &route_auth,
                &first.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let identity_token = self.route_stream_identity_token(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        let sandbox_id = first.sandbox_id;
        // Every failure is an `Err` item rather than the end of the stream:
        // the host client completes the write only when its input ends, so a
        // failed input must not end it.
        let data = request_stream.map(move |message| {
            let message = message.map_err(|status| {
                Status::new(
                    status.code(),
                    format!("write request stream failed: {}", status.message()),
                )
            })?;
            if message.sandbox_id != sandbox_id {
                return Err(Status::invalid_argument(
                    "write stream changed sandbox target",
                ));
            }
            match message.operation.and_then(|operation| operation.message) {
                Some(spaced_write_request::Message::Data(data)) => Ok(data),
                Some(spaced_write_request::Message::Open(_)) => {
                    Err(Status::invalid_argument("write open message must be first"))
                }
                None => Err(Status::invalid_argument("write message is required")),
            }
        });
        // Parse the wire-shaped user into the typed wrapper at the proto
        // boundary, mirroring how `path` and `idempotency_key` are validated
        // before crossing into the host client (and the bridge below it).
        let user = parse_operation_user(open.user)?;
        let write = client.write_stream_with_idempotency(
            open.path,
            open.append,
            open.idempotency_key,
            user,
            data,
        );
        // Dropping the write on an identity change cancels it, so the guest
        // doesn't commit what it received.
        let response = tokio::select! {
            response = write => response.map_err(pplx_space_rpc_status_protocol::mark_guest_path_not_found)?,
            _ = identity_token.cancelled() => {
                return Err(Status::aborted(
                    "sandbox execution identity changed while write was open",
                ));
            }
        };
        Ok(Response::new(SpacedWriteResponse {
            bytes_written: response.bytes_written,
        }))
    }

    pub(super) async fn spaced_write_batch(
        &self,
        request: Request<SpacedWriteBatchRequest>,
    ) -> Result<Response<SpacedWriteBatchResponse>, Status> {
        self.authorize_peer(
            &request,
            SpacedRpc::WriteBatch.as_str(),
            ALLOW_SANDBOX_OPERATOR,
        )?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::WriteBatch)?;
        let operation = required_operation(&req.operation)?;
        if operation.entries.len() > MAX_WRITE_BATCH_ENTRIES {
            return Err(Status::invalid_argument(format!(
                "entries has {} items, max is {MAX_WRITE_BATCH_ENTRIES}",
                operation.entries.len()
            )));
        }
        let sandbox = self
            .ensure_active_for_authorized_guest_activity(
                &route_auth,
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        let entries = operation
            .entries
            .into_iter()
            .map(write_batch_entry_to_host)
            .collect();
        let response = client
            .write_batch_as_user(
                entries,
                operation.idempotency_key,
                parse_operation_user(operation.user)?,
            )
            .await
            .map_err(pplx_space_rpc_status_protocol::mark_guest_path_not_found)?;
        Ok(Response::new(SpacedWriteBatchResponse {
            files_written: response.files_written,
        }))
    }

    pub(super) async fn spaced_mkdir(
        &self,
        request: Request<SpacedMkdirRequest>,
    ) -> Result<Response<SpacedMkdirResponse>, Status> {
        self.authorize_peer(&request, SpacedRpc::Mkdir.as_str(), ALLOW_SANDBOX_OPERATOR)?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::Mkdir)?;
        let operation = required_operation(&req.operation)?;
        let sandbox = self
            .ensure_active_for_authorized_guest_activity(
                &route_auth,
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        client
            .mkdir(
                operation.path,
                operation.parents,
                operation.exist_ok,
                parse_operation_user(operation.user)?,
            )
            .await
            .map_err(pplx_space_rpc_status_protocol::mark_guest_path_not_found)?;
        Ok(Response::new(SpacedMkdirResponse {}))
    }

    pub(super) async fn spaced_remove(
        &self,
        request: Request<SpacedRemoveRequest>,
    ) -> Result<Response<SpacedRemoveResponse>, Status> {
        self.authorize_peer(&request, SpacedRpc::Remove.as_str(), ALLOW_SANDBOX_OPERATOR)?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::Remove)?;
        let operation = required_operation(&req.operation)?;
        let sandbox = self
            .ensure_active_for_authorized_guest_activity(
                &route_auth,
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        client
            .remove_as_user(
                operation.path,
                operation.recursive,
                operation.missing_ok,
                parse_operation_user(operation.user)?,
            )
            .await
            .map_err(pplx_space_rpc_status_protocol::mark_guest_path_not_found)?;
        Ok(Response::new(SpacedRemoveResponse {}))
    }

    pub(super) async fn spaced_rename(
        &self,
        request: Request<SpacedRenameRequest>,
    ) -> Result<Response<SpacedRenameResponse>, Status> {
        self.authorize_peer(&request, SpacedRpc::Rename.as_str(), ALLOW_SANDBOX_OPERATOR)?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::Rename)?;
        let operation = required_operation(&req.operation)?;
        let sandbox = self
            .ensure_active_for_authorized_guest_activity(
                &route_auth,
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        client
            .rename_as_user(
                operation.old_path,
                operation.new_path,
                operation.idempotency_key,
                parse_operation_user(operation.user)?,
            )
            .await
            .map_err(pplx_space_rpc_status_protocol::mark_guest_path_not_found)?;
        Ok(Response::new(SpacedRenameResponse {}))
    }

    pub(super) async fn spaced_watch(
        &self,
        request: Request<SpacedWatchRequest>,
    ) -> Result<Response<BoxedStatusStream<SpacedFileEvent>>, Status> {
        self.authorize_peer(&request, SpacedRpc::Watch.as_str(), ALLOW_SANDBOX_OPERATOR)?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::Watch)?;
        let operation = required_operation(&req.operation)?;
        let sandbox = self
            .ensure_active_for_read_only_guest_activity(
                Some(route_auth.clone()),
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
                "SpacedWatch",
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let identity_token = self.route_stream_identity_token(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        let stream = client
            .watch_stream_with_options(
                operation.path,
                pplx_space_spaced_host_client::WatchOptions {
                    recursive: operation.recursive,
                    include_metadata_events: operation.include_metadata_events,
                    include_globs: pplx_space_spaced_guest_protocol::parse_globs(
                        operation.include_globs,
                    )?,
                    exclude_globs: pplx_space_spaced_guest_protocol::parse_globs(
                        operation.exclude_globs,
                    )?,
                    use_default_excludes: operation.use_default_excludes,
                    user: parse_operation_user(operation.user)?,
                },
            )
            .await?;
        Ok(Response::new(fence_status_stream(
            forward_host_stream(stream, file_event_to_spaced),
            identity_token,
        )))
    }

    pub(super) async fn spaced_create_watcher(
        &self,
        request: Request<SpacedCreateWatcherRequest>,
    ) -> Result<Response<SpacedCreateWatcherResponse>, Status> {
        self.authorize_peer(
            &request,
            SpacedRpc::CreateWatcher.as_str(),
            ALLOW_SANDBOX_OPERATOR,
        )?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::CreateWatcher)?;
        let operation = required_operation(&req.operation)?;
        let sandbox = self
            .ensure_active_for_authorized_guest_activity(
                &route_auth,
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        let response = client
            .create_watcher_with_options(
                operation.root,
                pplx_space_spaced_host_client::WatchOptions {
                    recursive: operation.recursive,
                    include_metadata_events: operation.include_metadata_events,
                    include_globs: pplx_space_spaced_guest_protocol::parse_globs(
                        operation.include_globs,
                    )?,
                    exclude_globs: pplx_space_spaced_guest_protocol::parse_globs(
                        operation.exclude_globs,
                    )?,
                    use_default_excludes: operation.use_default_excludes,
                    user: parse_operation_user(operation.user)?,
                },
            )
            .await?;
        Ok(Response::new(SpacedCreateWatcherResponse {
            watcher_id: response.watcher_id,
            root: response.root,
        }))
    }

    pub(super) async fn spaced_normalize_watch_root(
        &self,
        request: Request<SpacedNormalizeWatchRootRequest>,
    ) -> Result<Response<SpacedNormalizeWatchRootResponse>, Status> {
        self.authorize_peer(
            &request,
            SpacedRpc::NormalizeWatchRoot.as_str(),
            ALLOW_SANDBOX_OPERATOR,
        )?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth = self.prepare_space_api_bridge(
            &request,
            &req.sandbox_id,
            SpacedRpc::NormalizeWatchRoot,
        )?;
        let operation = required_operation(&req.operation)?;
        let sandbox = self
            .ensure_active_for_read_only_guest_activity(
                Some(route_auth.clone()),
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
                "SpacedNormalizeWatchRoot",
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        let response = client
            .normalize_watch_root_as_user(operation.path, parse_operation_user(operation.user)?)
            .await?;
        Ok(Response::new(SpacedNormalizeWatchRootResponse {
            root: response.root,
        }))
    }

    pub(super) async fn spaced_get_watcher_events(
        &self,
        request: Request<SpacedGetWatcherEventsRequest>,
    ) -> Result<Response<SpacedGetWatcherEventsResponse>, Status> {
        self.authorize_peer(
            &request,
            SpacedRpc::GetWatcherEvents.as_str(),
            ALLOW_SANDBOX_OPERATOR,
        )?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::GetWatcherEvents)?;
        let operation = required_operation(&req.operation)?;
        let sandbox = self
            .ensure_active_for_read_only_guest_activity(
                Some(route_auth.clone()),
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
                "SpacedGetWatcherEvents",
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        let response = client.get_watcher_events(operation.watcher_id).await?;
        Ok(Response::new(SpacedGetWatcherEventsResponse {
            events: response
                .events
                .into_iter()
                .map(file_event_to_spaced)
                .collect::<Result<_, Status>>()?,
        }))
    }

    pub(super) async fn spaced_remove_watcher(
        &self,
        request: Request<SpacedRemoveWatcherRequest>,
    ) -> Result<Response<SpacedRemoveWatcherResponse>, Status> {
        self.authorize_peer(
            &request,
            SpacedRpc::RemoveWatcher.as_str(),
            ALLOW_SANDBOX_OPERATOR,
        )?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::RemoveWatcher)?;
        let operation = required_operation(&req.operation)?;
        let sandbox = self
            .ensure_active_for_authorized_guest_activity(
                &route_auth,
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        client.remove_watcher(operation.watcher_id).await?;
        Ok(Response::new(SpacedRemoveWatcherResponse {}))
    }

    pub(super) async fn spaced_enable_file_changes(
        &self,
        request: Request<SpacedEnableFileChangesRequest>,
    ) -> Result<Response<SpacedEnableFileChangesResponse>, Status> {
        self.authorize_peer(
            &request,
            SpacedRpc::EnableFileChanges.as_str(),
            ALLOW_SANDBOX_OPERATOR,
        )?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::EnableFileChanges)?;
        let operation = required_operation(&req.operation)?;
        let sandbox = self
            .ensure_active_for_authorized_guest_activity(
                &route_auth,
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        let response = client
            .enable_file_changes_with_options_as_user(
                operation.roots,
                pplx_space_spaced_guest_protocol::parse_globs(operation.include_globs)?,
                pplx_space_spaced_guest_protocol::parse_globs(operation.exclude_globs)?,
                operation.use_default_excludes,
                parse_operation_user(operation.user)?,
            )
            .await?;
        Ok(Response::new(SpacedEnableFileChangesResponse {
            observed_since: response.observed_since,
        }))
    }

    pub(super) async fn spaced_disable_file_changes(
        &self,
        request: Request<SpacedDisableFileChangesRequest>,
    ) -> Result<Response<SpacedDisableFileChangesResponse>, Status> {
        self.authorize_peer(
            &request,
            SpacedRpc::DisableFileChanges.as_str(),
            ALLOW_SANDBOX_OPERATOR,
        )?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth = self.prepare_space_api_bridge(
            &request,
            &req.sandbox_id,
            SpacedRpc::DisableFileChanges,
        )?;
        let operation = required_operation(&req.operation)?;
        let sandbox = self
            .ensure_active_for_authorized_guest_activity(
                &route_auth,
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        client
            .disable_file_changes_as_user(parse_operation_user(operation.user)?)
            .await?;
        Ok(Response::new(SpacedDisableFileChangesResponse {}))
    }

    pub(super) async fn spaced_get_modified_files(
        &self,
        request: Request<SpacedGetModifiedFilesRequest>,
    ) -> Result<Response<SpacedGetModifiedFilesResponse>, Status> {
        self.authorize_peer(
            &request,
            SpacedRpc::GetModifiedFiles.as_str(),
            ALLOW_SANDBOX_OPERATOR,
        )?;
        let wake_budget = grpc_timeout_budget(&request);
        let req = request.get_ref();
        let route_auth =
            self.prepare_space_api_bridge(&request, &req.sandbox_id, SpacedRpc::GetModifiedFiles)?;
        let operation = required_operation(&req.operation)?;
        let sandbox = self
            .ensure_active_for_read_only_guest_activity(
                Some(route_auth.clone()),
                &req.sandbox_id,
                true,
                wake_budget,
                GuestActivityKind::Access,
                "SpacedGetModifiedFiles",
            )
            .await?;
        route_auth.authorize_sandbox(&sandbox)?;
        let client = self.connect_spaced_host(&sandbox).await?;
        let response = client
            .get_modified_files_as_user(
                operation.window,
                operation.since,
                operation.cursor,
                parse_operation_user(operation.user)?,
            )
            .await?;
        Ok(Response::new(SpacedGetModifiedFilesResponse {
            files: response
                .files
                .into_iter()
                .map(|file| {
                    Ok(SpacedModifiedFile {
                        path: file.path,
                        root: file.root,
                        last_modified_at: file.last_modified_at,
                        kinds: file
                            .kinds
                            .into_iter()
                            .map(file_event_kind_to_spaced)
                            .collect::<Result<_, Status>>()?,
                    })
                })
                .collect::<Result<_, Status>>()?,
            observed_since: response.observed_since,
            retained_since: response.retained_since,
            cursor: response.cursor,
            monitoring_enabled: response.monitoring_enabled,
            overflowed: response.overflowed,
        }))
    }
}

#[cfg(test)]
mod tests;
