//! [`SandboxController`]'s one-line delegates to [`GuestAccess`], so its
//! callers keep calling the controller: one for every `pub` method, and for
//! every other method that something outside guest access calls.

use super::SandboxController;
use super::guest_access::GuestAccess;
use super::spaced::{
    SpacedFileChunkStream, SpacedFileEventStream, SpacedFileInfoStream, SpacedListOptions,
    SpacedProcessEventStream, runtime_grant::SpacedRuntimeGrant,
};
use crate::controllers::ControllerError;
use crate::controllers::substrate::ExecutionActivityKind;
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::models::{Sandbox, SandboxPortExposure, SandboxPortProtocol, SandboxPortVisibility};
use futures_core::Stream;
use pplx_space_guest_process::{GuestUserName, ProcessId};
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::proto::{
    SpacedConnectProcessRequest, SpacedCreateWatcherRequest, SpacedCreateWatcherResponse,
    SpacedDisableFileChangesRequest, SpacedDisableFileChangesResponse,
    SpacedEnableFileChangesRequest, SpacedEnableFileChangesResponse, SpacedGetModifiedFilesRequest,
    SpacedGetModifiedFilesResponse, SpacedGetWatcherEventsRequest, SpacedGetWatcherEventsResponse,
    SpacedKillProcessRequest, SpacedKillProcessResponse, SpacedListProcessesResponse,
    SpacedMkdirRequest, SpacedMkdirResponse, SpacedNormalizeWatchRootRequest,
    SpacedNormalizeWatchRootResponse, SpacedReadRequest, SpacedRemoveRequest, SpacedRemoveResponse,
    SpacedRemoveWatcherRequest, SpacedRemoveWatcherResponse, SpacedRenameRequest,
    SpacedRenameResponse, SpacedSendSignalRequest, SpacedSendSignalResponse,
    SpacedStartProcessRequest, SpacedStatResponse, SpacedWaitReadyResponse, SpacedWatchRequest,
    SpacedWriteBatchRequest, SpacedWriteBatchResponse, SpacedWriteRequest, SpacedWriteResponse,
};
use std::time::Duration;

impl SandboxController {
    /// The guest-access view of this controller.
    pub(super) fn guest_access(&self) -> GuestAccess<'_> {
        GuestAccess::new(&self.lifecycle, &self.route_ed25519_authority)
    }

    /// Forwards to [`GuestAccess::spaced_wait_ready`]; see its contract.
    pub async fn spaced_wait_ready(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        id: SandboxId,
        timeout: Option<prost_types::Duration>,
    ) -> Result<SpacedWaitReadyResponse, ControllerError> {
        self.guest_access()
            .spaced_wait_ready(db, sandbox, metric_identity, id, timeout)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_stat`]; see its contract.
    pub async fn spaced_stat(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        id: SandboxId,
        path: String,
        user: Option<GuestUserName>,
    ) -> Result<SpacedStatResponse, ControllerError> {
        self.guest_access()
            .spaced_stat(db, sandbox, metric_identity, id, path, user)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_list`]; see its contract.
    pub async fn spaced_list(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        id: SandboxId,
        options: SpacedListOptions,
    ) -> Result<SpacedFileInfoStream, ControllerError> {
        self.guest_access()
            .spaced_list(db, sandbox, metric_identity, id, options)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_read`]; see its contract.
    pub async fn spaced_read(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedReadRequest,
    ) -> Result<SpacedFileChunkStream, ControllerError> {
        self.guest_access()
            .spaced_read(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_write`]; see its contract.
    pub async fn spaced_write(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: impl Stream<Item = SpacedWriteRequest> + Send + 'static,
    ) -> Result<SpacedWriteResponse, ControllerError> {
        self.guest_access()
            .spaced_write(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_write_batch`]; see its contract.
    pub async fn spaced_write_batch(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedWriteBatchRequest,
    ) -> Result<SpacedWriteBatchResponse, ControllerError> {
        self.guest_access()
            .spaced_write_batch(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_mkdir`]; see its contract.
    pub async fn spaced_mkdir(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedMkdirRequest,
    ) -> Result<SpacedMkdirResponse, ControllerError> {
        self.guest_access()
            .spaced_mkdir(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_remove`]; see its contract.
    pub async fn spaced_remove(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedRemoveRequest,
    ) -> Result<SpacedRemoveResponse, ControllerError> {
        self.guest_access()
            .spaced_remove(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_rename`]; see its contract.
    pub async fn spaced_rename(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedRenameRequest,
    ) -> Result<SpacedRenameResponse, ControllerError> {
        self.guest_access()
            .spaced_rename(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_watch`]; see its contract.
    pub async fn spaced_watch(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedWatchRequest,
    ) -> Result<SpacedFileEventStream, ControllerError> {
        self.guest_access()
            .spaced_watch(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_create_watcher`]; see its contract.
    pub async fn spaced_create_watcher(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedCreateWatcherRequest,
    ) -> Result<SpacedCreateWatcherResponse, ControllerError> {
        self.guest_access()
            .spaced_create_watcher(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_normalize_watch_root`]; see its contract.
    pub async fn spaced_normalize_watch_root(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedNormalizeWatchRootRequest,
    ) -> Result<SpacedNormalizeWatchRootResponse, ControllerError> {
        self.guest_access()
            .spaced_normalize_watch_root(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_get_watcher_events`]; see its contract.
    pub async fn spaced_get_watcher_events(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedGetWatcherEventsRequest,
    ) -> Result<SpacedGetWatcherEventsResponse, ControllerError> {
        self.guest_access()
            .spaced_get_watcher_events(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_remove_watcher`]; see its contract.
    pub async fn spaced_remove_watcher(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedRemoveWatcherRequest,
    ) -> Result<SpacedRemoveWatcherResponse, ControllerError> {
        self.guest_access()
            .spaced_remove_watcher(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_enable_file_changes`]; see its contract.
    pub async fn spaced_enable_file_changes(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedEnableFileChangesRequest,
    ) -> Result<SpacedEnableFileChangesResponse, ControllerError> {
        self.guest_access()
            .spaced_enable_file_changes(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_disable_file_changes`]; see its contract.
    pub async fn spaced_disable_file_changes(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedDisableFileChangesRequest,
    ) -> Result<SpacedDisableFileChangesResponse, ControllerError> {
        self.guest_access()
            .spaced_disable_file_changes(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_get_modified_files`]; see its contract.
    pub async fn spaced_get_modified_files(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedGetModifiedFilesRequest,
    ) -> Result<SpacedGetModifiedFilesResponse, ControllerError> {
        self.guest_access()
            .spaced_get_modified_files(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_start_process`]; see its contract.
    pub async fn spaced_start_process(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedStartProcessRequest,
        open_timeout: Duration,
    ) -> Result<SpacedProcessEventStream, ControllerError> {
        self.guest_access()
            .spaced_start_process(db, sandbox, metric_identity, request, open_timeout)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_connect_process`]; see its contract.
    pub async fn spaced_connect_process(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedConnectProcessRequest,
        open_timeout: Duration,
    ) -> Result<SpacedProcessEventStream, ControllerError> {
        self.guest_access()
            .spaced_connect_process(db, sandbox, metric_identity, request, open_timeout)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_list_processes`]; see its contract.
    ///
    /// Running processes, and with `include_exited` also the exited ones the
    /// sandbox still retains. With `process_id`, only that one, from a
    /// sandbox whose guest supports the filter; an older guest lists all.
    pub async fn spaced_list_processes(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        id: SandboxId,
        include_exited: bool,
        process_id: Option<&ProcessId>,
    ) -> Result<SpacedListProcessesResponse, ControllerError> {
        self.guest_access()
            .spaced_list_processes(db, sandbox, metric_identity, id, include_exited, process_id)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_send_signal`]; see its contract.
    pub async fn spaced_send_signal(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedSendSignalRequest,
    ) -> Result<SpacedSendSignalResponse, ControllerError> {
        self.guest_access()
            .spaced_send_signal(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_kill_process`]; see its contract.
    pub async fn spaced_kill_process(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedKillProcessRequest,
    ) -> Result<SpacedKillProcessResponse, ControllerError> {
        self.guest_access()
            .spaced_kill_process(db, sandbox, metric_identity, request)
            .await
    }

    /// Forwards to [`GuestAccess::spaced_runtime_grant`]; see its contract.
    ///
    /// Connect to `sandbox`'s runtime for one request, waking it as the
    /// request's `activity` allows: the drain gate, the activation charge and
    /// the wake run here, in that order. The grant names the runtime and
    /// carries the route token minted over its authoritative identity.
    pub(crate) async fn spaced_runtime_grant(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        activity: Option<ExecutionActivityKind>,
    ) -> Result<SpacedRuntimeGrant, ControllerError> {
        self.guest_access()
            .spaced_runtime_grant(db, sandbox, metric_identity, activity)
            .await
    }

    /// Forwards to [`GuestAccess::list_sandbox_port_exposures`]; see its contract.
    pub async fn list_sandbox_port_exposures(
        &self,
        db: &Db,
        sandbox: &Sandbox,
    ) -> Result<Vec<SandboxPortExposure>, ControllerError> {
        self.guest_access()
            .list_sandbox_port_exposures(db, sandbox)
            .await
    }

    /// Forwards to [`GuestAccess::open_sandbox_port`]; see its contract.
    pub async fn open_sandbox_port(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        port: u16,
        protocol: Option<SandboxPortProtocol>,
        visibility: Option<SandboxPortVisibility>,
        source: &str,
    ) -> Result<SandboxPortExposure, ControllerError> {
        self.guest_access()
            .open_sandbox_port(db, sandbox, port, protocol, visibility, source)
            .await
    }

    /// Forwards to [`GuestAccess::ensure_sandbox_port_exposure`]; see its contract.
    pub async fn ensure_sandbox_port_exposure(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        port: u16,
        source: &str,
    ) -> Result<SandboxPortExposure, ControllerError> {
        self.guest_access()
            .ensure_sandbox_port_exposure(db, sandbox, port, source)
            .await
    }

    /// Forwards to [`GuestAccess::ensure_sandbox_port_exposure_applied`]; see its contract.
    pub async fn ensure_sandbox_port_exposure_applied(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        port: u16,
        source: &str,
    ) -> Result<SandboxPortExposure, ControllerError> {
        self.guest_access()
            .ensure_sandbox_port_exposure_applied(db, sandbox, port, source)
            .await
    }

    /// Forwards to [`GuestAccess::invalidate_sandbox_port_exposure_after_proxy_failure`]; see its contract.
    pub async fn invalidate_sandbox_port_exposure_after_proxy_failure(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        port: u16,
        reason: &str,
    ) -> Result<(), ControllerError> {
        self.guest_access()
            .invalidate_sandbox_port_exposure_after_proxy_failure(db, sandbox_id, port, reason)
            .await
    }

    /// Forwards to [`GuestAccess::close_sandbox_port`]; see its contract.
    pub async fn close_sandbox_port(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        port: u16,
        protocol: Option<SandboxPortProtocol>,
    ) -> Result<SandboxPortExposure, ControllerError> {
        self.guest_access()
            .close_sandbox_port(db, sandbox, port, protocol)
            .await
    }
}
