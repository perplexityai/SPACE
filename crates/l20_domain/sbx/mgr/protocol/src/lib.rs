//! The sandbox-manager wire contract: the generated `space.sandbox.manager.v1`
//! protos and their descriptor set, the metadata keys, reasons and capability
//! names carried beside them, and the conversions between the wire and model
//! types. It is its own crate so a crate that needs only the contract does not
//! link the connection code in `pplx-space-sbx-mgr-client`, which re-exports
//! everything here under its old paths.

use uuid::Uuid;

pub mod operations {
    pub use pplx_space_spaced_guest_protocol::proto::operations::*;
}

#[allow(clippy::large_enum_variant)]
pub mod proto {
    tonic::include_proto!("space.sandbox.manager.v1");
    pub use pplx_space_net_gateway_protocol::proto::{SandboxSubstrateKind, SpaceApiRouteIdentity};

    pub const FILE_DESCRIPTOR_SET: &[u8] =
        tonic::include_file_descriptor_set!("sandbox_manager_descriptor");

    pub use super::operations::{
        CloseLoopbackBridgeResponse as SpacedCloseLoopbackBridgeResponse,
        CloseStdinResponse as SpacedCloseStdinResponse,
        CreateWatcherResponse as SpacedCreateWatcherResponse,
        DisableFileChangesResponse as SpacedDisableFileChangesResponse,
        EnableFileChangesResponse as SpacedEnableFileChangesResponse, FileChunk as SpacedFileChunk,
        FileEvent as SpacedFileEvent, FileEventKind as SpacedFileEventKind,
        FileInfo as SpacedFileInfo, FileType as SpacedFileType,
        GetModifiedFilesResponse as SpacedGetModifiedFilesResponse,
        GetWatcherEventsResponse as SpacedGetWatcherEventsResponse,
        KillResponse as SpacedKillProcessResponse,
        LoopbackBridgeStatus as SpacedLoopbackBridgeStatus, MkdirResponse as SpacedMkdirResponse,
        ModifiedFile as SpacedModifiedFile,
        NormalizeWatchRootResponse as SpacedNormalizeWatchRootResponse,
        OpenLoopbackBridgeResponse as SpacedOpenLoopbackBridgeResponse,
        ProcessConnected as SpacedProcessConnected, ProcessEvent as SpacedProcessEvent,
        ProcessExit as SpacedProcessExit, ProcessExited as SpacedProcessExited,
        ProcessInfo as SpacedProcessInfo, ProcessOutput as SpacedProcessOutput,
        ProcessSignaled as SpacedProcessSignaled, ProcessStarted as SpacedProcessStarted,
        ProcessTimedOut as SpacedProcessTimedOut, ProcessUnknown as SpacedProcessUnknown,
        ReadRequest as SpacedReadOperation, RemoveResponse as SpacedRemoveResponse,
        RemoveWatcherResponse as SpacedRemoveWatcherResponse,
        RenameResponse as SpacedRenameResponse, ResizePtyResponse as SpacedResizePtyResponse,
        SendInputResponse as SpacedSendInputResponse,
        SendSignalResponse as SpacedSendSignalResponse, StatResponse as SpacedStatResponse,
        WatchRequest as SpacedWatchOperation, WriteBatchEntry as SpacedWriteBatchEntry,
        WriteBatchResponse as SpacedWriteBatchResponse, WriteOpen as SpacedWriteOpen,
        WriteResponse as SpacedWriteResponse, process_event as spaced_process_event,
        process_exit as spaced_process_exit, write_request as spaced_write_request,
    };

    /// The canonical home for the core -> proto artifact-kind mapping.
    ///
    /// Every caller that puts an artifact kind on the wire needs it, and the
    /// crate that owns the generated enum is the only place a single copy
    /// can live: `pplx-space-snapshot-model`, a model, cannot depend on a
    /// protocol crate.
    /// Several sites in `pplx-space-sbx-mgr` still inline the same two-arm
    /// match; they can move onto this without any behavior change.
    impl From<pplx_space_snapshot_model::ArtifactKind> for ArtifactKind {
        fn from(artifact_kind: pplx_space_snapshot_model::ArtifactKind) -> Self {
            match artifact_kind {
                pplx_space_snapshot_model::ArtifactKind::Disk => Self::Disk,
                pplx_space_snapshot_model::ArtifactKind::Full => Self::Full,
            }
        }
    }
}

pub mod auto_lifecycle;
pub mod lifecycle;

/// Set only on a request refused before it was served, so a successor may
/// replay it. The shim relies on that to read a marked Stop as refused
/// (`shim/space.go`).
pub const RESTART_RETRY_ON_SUCCESSOR_METADATA: &str = "x-space-retry-on-successor";
const TEMPLATE_POLICY_DEPENDENCY_METADATA: &str = "x-space-template-policy-dependency";

/// Policy-owner readiness is not evidence of worker transport or capacity failure.
/// Preserve the status code so callers can distinguish retryable dependency
/// failures from conflicting hints without parsing error text.
pub fn template_policy_dependency_status(mut status: tonic::Status) -> tonic::Status {
    status.metadata_mut().insert(
        TEMPLATE_POLICY_DEPENDENCY_METADATA,
        tonic::metadata::MetadataValue::from_static("true"),
    );
    status
}

pub fn is_template_policy_dependency(status: &tonic::Status) -> bool {
    status
        .metadata()
        .get(TEMPLATE_POLICY_DEPENDENCY_METADATA)
        .is_some_and(|value| value == "true")
}

const POLICY_REF_MISMATCH_METADATA: &str = "x-space-policy-ref-mismatch";

/// `status`, keeping its code, marked as a network policy update refused
/// because its policy doesn't match the expected policy reference it carried.
/// The refusal concerns one sandbox's update, not the caller's connection.
pub fn policy_ref_mismatch_status(mut status: tonic::Status) -> tonic::Status {
    status.metadata_mut().insert(
        POLICY_REF_MISMATCH_METADATA,
        tonic::metadata::MetadataValue::from_static("true"),
    );
    status
}

pub fn is_policy_ref_mismatch(status: &tonic::Status) -> bool {
    status
        .metadata()
        .get(POLICY_REF_MISMATCH_METADATA)
        .is_some_and(|value| value == "true")
}

const UNGUARDED_FORWARD_RULES_METADATA: &str = "x-space-unguarded-forward-rules";

/// `status`, keeping its code, marked as a network policy update refused
/// because it would replace or install forward rules without an expected
/// policy reference. The refusal concerns one sandbox's update, not the
/// caller's connection.
pub fn unguarded_forward_rules_refusal_status(mut status: tonic::Status) -> tonic::Status {
    status.metadata_mut().insert(
        UNGUARDED_FORWARD_RULES_METADATA,
        tonic::metadata::MetadataValue::from_static("true"),
    );
    status
}

pub fn is_unguarded_forward_rules_refusal(status: &tonic::Status) -> bool {
    status
        .metadata()
        .get(UNGUARDED_FORWARD_RULES_METADATA)
        .is_some_and(|value| value == "true")
}

/// Sandbox Manager's and Template Manager's setting that refuses a
/// cluster-authority network policy write without an expected policy
/// reference. Off by default; an unrecognized value reads as off.
pub const REQUIRE_GUARDED_CLUSTER_POLICY_WRITES_ENV: &str =
    "SPACE_REQUIRE_GUARDED_CLUSTER_POLICY_WRITES";

const GUARDED_POLICY_WRITE_REQUIRED_METADATA: &str = "x-space-guarded-policy-write-required";

/// `status`, keeping its code, marked as a cluster network policy write
/// refused because it carried no expected policy reference while
/// [`REQUIRE_GUARDED_CLUSTER_POLICY_WRITES_ENV`] is on. Nothing launched, no
/// policy was written and no donor was claimed; a Start on a node without the
/// sandbox's row may have restored the row and its disk first. The refusal
/// says nothing about whether the sandbox runs.
pub fn guarded_policy_write_required_status(mut status: tonic::Status) -> tonic::Status {
    status.metadata_mut().insert(
        GUARDED_POLICY_WRITE_REQUIRED_METADATA,
        tonic::metadata::MetadataValue::from_static("true"),
    );
    status
}

pub fn is_guarded_policy_write_required(status: &tonic::Status) -> bool {
    status
        .metadata()
        .get(GUARDED_POLICY_WRITE_REQUIRED_METADATA)
        .is_some_and(|value| value == "true")
}

const MEMORY_POLICY_REFUSAL_PREFIX: &str = "requested memory_mib ";
const MEMORY_POLICY_REFUSAL_INFIX: &str = " exceeds this node's allowed ";

/// A fresh start's declared guest memory is above what this node's policy
/// allows. The message is the contract: it reaches the Kubernetes substrate
/// only as text inside a kubelet event, with no gRPC metadata.
pub fn memory_policy_refusal_status(requested_mib: u32, allowed_mib: u32) -> tonic::Status {
    tonic::Status::failed_precondition(format!(
        "{MEMORY_POLICY_REFUSAL_PREFIX}{requested_mib}{MEMORY_POLICY_REFUSAL_INFIX}{allowed_mib} MiB"
    ))
}

pub fn is_memory_policy_refusal_message(message: &str) -> bool {
    message
        .strip_prefix(MEMORY_POLICY_REFUSAL_PREFIX)
        .is_some_and(|rest| rest.contains(MEMORY_POLICY_REFUSAL_INFIX))
}

/// Set on a Stop, StopExecution or DeleteExecution error sandbox-manager
/// answered before admitting the cleanup. `Unavailable` also reports a
/// connection that dropped after admission, so a caller that tracks whether
/// its own call owns the sandbox reads only a marked error as a refusal. The
/// mark means this call admitted nothing; it says nothing about an earlier
/// call. The key names Stop, and these methods share it: on DeleteExecution it
/// marks a delete that was not admitted. The shim reads it by name
/// (`shim/space.go`), as it reads `RESTART_RETRY_ON_SUCCESSOR_METADATA`, which
/// the restart drain sets on a Stop it refuses before the handler runs.
pub const STOP_NOT_ADMITTED_METADATA: &str = "x-space-stop-not-admitted";

/// `status`, keeping its code, marked as a Stop, StopExecution or
/// DeleteExecution refused before admission.
pub fn stop_not_admitted_status(mut status: tonic::Status) -> tonic::Status {
    status.metadata_mut().insert(
        STOP_NOT_ADMITTED_METADATA,
        tonic::metadata::MetadataValue::from_static("true"),
    );
    status
}

pub fn is_stop_not_admitted(status: &tonic::Status) -> bool {
    status
        .metadata()
        .get(STOP_NOT_ADMITTED_METADATA)
        .is_some_and(|value| value == "true")
}

pub const CLEANUP_REFUSAL_REASON_METADATA: &str = "x-space-cleanup-refusal-reason";
pub const AUTHORITATIVE_ROUTE_IDENTITY_REQUIRED_METADATA: &str =
    "x-space-authoritative-route-identity-required";
pub const SUSPEND_PUBLICATION_PENDING_REASON: &str = "suspend_publication_pending";
pub const RETAINED_FILESYSTEM_ONLY_COPY_REASON: &str = "retained_filesystem_only_copy";
/// `failure_reason` sandbox-manager stamps on a `suspending` row whose
/// teardown suspend staged its artifact locally but had the durable backup
/// permanently refused by the cluster. No further upload attempt is made for
/// that artifact, so the suspend can never publish and the row cannot leave
/// `suspending` on its own.
///
/// This lives here, not in sandbox-manager, because node-ctl matches it
/// exactly when choosing which cluster-deleted ids to offer for eviction: it
/// is the only `suspending` shape whose teardown is provably finished
/// failing, and other `suspending` failure reasons describe suspends that are
/// still recoverable. The marker proves terminality, never deletion — the
/// cluster's absent-row report remains the sole authority for that.
pub const TEARDOWN_SUSPEND_BACKUP_PERMANENTLY_FAILED_REASON: &str =
    "teardown_suspend_backup_permanently_failed";
/// `failure_reason` sandbox-manager stamps on a sandbox it quarantined
/// because a suspend lost its runtime without a usable capture of its own:
/// the retained instance filesystem may be the sandbox's only copy.
pub const SUSPEND_PUBLISH_FAILED_NO_ARTIFACT_RUNTIME_GONE: &str =
    "suspend_publish_failed_no_artifact_runtime_gone";
/// `failure_reason` for an admitted capture with no conclusive completion
/// evidence. Its runtime may still be live; deleting its files is not a safe
/// recovery action.
pub const SUSPEND_CAPTURE_UNRESOLVED: &str = "suspend_capture_unresolved";
/// Reserved `failure_reason` prefix recognized on a sandbox held with an
/// unretired restore-upgrade backup (`d-operation-restore-upgrade-*`).
/// Like suspend retention evidence, ordinary delete and cluster-deleted
/// eviction refuse the row until an operator explicitly discards it.
pub const RESTORE_UPGRADE_RETAINED_BACKUP: &str = "restore_upgrade_retained_backup";

/// Response header on `State` advertising that this sandbox-manager recognizes
/// [`RESTORE_UPGRADE_RETAINED_BACKUP`] in erase-safety and discard admission.
/// Absent on older managers, including pre-discard servers that ignore
/// `DeleteRequest.discard_retained_filesystem_reason` and run an ordinary
/// delete (which refuses only the two legacy suspend sentinels).
pub const RESTORE_UPGRADE_RETENTION_SUPPORTED_METADATA: &str =
    "x-space-restore-upgrade-retention-supported";

pub fn response_supports_restore_upgrade_retention(
    metadata: &tonic::metadata::MetadataMap,
) -> bool {
    metadata
        .get(RESTORE_UPGRADE_RETENTION_SUPPORTED_METADATA)
        .is_some_and(|value| value == "true")
}

/// Whether `failure_reason` matches one of the two legacy exact suspend
/// sentinels. Used by store quarantine classification so only suspend
/// capture/publish failures receive `SuspendSnapshotPublicationFailed`.
pub fn legacy_suspend_evidence_requires_retention(failure_reason: Option<&str>) -> bool {
    matches!(
        failure_reason,
        Some(SUSPEND_PUBLISH_FAILED_NO_ARTIFACT_RUNTIME_GONE | SUSPEND_CAPTURE_UNRESOLVED)
    )
}

/// Whether `failure_reason` carries the restore-upgrade retained-backup marker.
pub fn is_restore_upgrade_retained_backup_reason(failure_reason: Option<&str>) -> bool {
    matches!(failure_reason, Some(RESTORE_UPGRADE_RETAINED_BACKUP))
        || failure_reason.is_some_and(|reason| {
            reason
                .strip_prefix(RESTORE_UPGRADE_RETAINED_BACKUP)
                .is_some_and(|rest| {
                    rest.starts_with(':') || rest.starts_with(';') || rest.starts_with(' ')
                })
        })
}

/// The shared retention policy for erase safety: whether a quarantined or
/// failed sandbox with this `failure_reason` keeps its retained filesystem
/// (either suspend capture/publish evidence or a restore-upgrade retained
/// backup). An ordinary delete refuses such a row, and so does the eviction
/// that follows a cluster-deleted report. Only an operator's discard delete
/// (`DeleteRequest.discard_retained_filesystem_reason`) removes it.
pub fn suspend_evidence_requires_retention(failure_reason: Option<&str>) -> bool {
    legacy_suspend_evidence_requires_retention(failure_reason)
        || is_restore_upgrade_retained_backup_reason(failure_reason)
}
pub const PROCESS_OUTPUT_CURSOR_HEALTH_SERVICE: &str =
    "space.sandbox-manager.capability.process-output-cursor.v1";
/// Start can install the supplied cluster policy before runtime activation.
pub const ACTIVATION_POLICY_HEALTH_SERVICE: &str =
    "space.sandbox-manager.capability.activation-policy.v1";
/// Create honors `CreateRequest.required_environment`, which an older
/// sandbox-manager ignores.
pub const CREATE_REQUIRED_ENVIRONMENT_HEALTH_SERVICE: &str =
    "space.sandbox-manager.capability.create-required-environment.v1";
pub const OPERATION_ACTIVATION_RECEIPT_HEALTH_SERVICE: &str =
    "space.sandbox-manager.capability.operation-activation-receipt.v1";
/// Serving only while the node's installed net-gateway binary reports that it
/// enforces egress forward rules.
pub const EGRESS_FORWARD_RULES_HEALTH_SERVICE: &str =
    "space.sandbox-manager.capability.egress-forward-rules.v1";
/// Serving only while Sandbox Manager accepts network policies with egress
/// forward rules. Whether the node enforces them is the service above;
/// Sandbox Manager answers a policy it accepts but can't enforce with
/// UNSUPPORTED.
pub const EGRESS_FORWARD_RULES_POLICIES_HEALTH_SERVICE: &str =
    "space.sandbox-manager.capability.egress-forward-rules-policies.v1";
/// Serving while Create, Start and pool adoption check the expected policy
/// reference (or digest) a caller sends and answer the reference they
/// accepted in `accepted_policy_ref`, independently of whether forward rules
/// are accepted. Start's answer names the policy its check read: a
/// concurrent network policy update may already have replaced it, and the
/// gateway enforces the newer one once it is delivered. A caller that finds
/// the service missing or not serving treats the node as unguarded.
pub const GUARDED_POLICY_DELIVERY_HEALTH_SERVICE: &str =
    "space.sandbox-manager.capability.guarded-policy-delivery.v1";
/// Serving while Sandbox Manager serves GuardedCreate, GuardedStart,
/// StopExecution and DeleteExecution. A caller that finds the service missing
/// or not serving sends none of them to the node.
pub const GUARDED_LIFECYCLE_HEALTH_SERVICE: &str =
    "space.sandbox-manager.capability.guarded-lifecycle.v1";
/// Serving while Sandbox Manager serves everything
/// [`GUARDED_LIFECYCLE_HEALTH_SERVICE`] names, plus GuardedWake, the pod UID
/// compare when GuardedCreate reuses a sandbox, and the pod UID compare in
/// PrepareTeardownSuspend that sets `pod_uid_rule_applied`. A caller that finds
/// the service missing or not serving relies on none of these on the node.
pub const GUARDED_LIFECYCLE_V2_HEALTH_SERVICE: &str =
    "space.sandbox-manager.capability.guarded-lifecycle.v2";

pub fn restart_retry_on_successor_status(message: impl Into<String>) -> tonic::Status {
    mark_restart_retry_on_successor(tonic::Status::unavailable(message))
}

/// `status`, keeping its code, marked as a call refused before it was served.
/// Only an `Unavailable` status reads as the marker
/// ([`is_restart_retry_on_successor`]).
pub fn mark_restart_retry_on_successor(mut status: tonic::Status) -> tonic::Status {
    status.metadata_mut().insert(
        RESTART_RETRY_ON_SUCCESSOR_METADATA,
        tonic::metadata::MetadataValue::from_static("true"),
    );
    status
}

pub fn is_restart_retry_on_successor(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::Unavailable
        && status
            .metadata()
            .get(RESTART_RETRY_ON_SUCCESSOR_METADATA)
            .is_some_and(|value| value == "true")
}

pub fn authoritative_route_identity_required_status(message: impl Into<String>) -> tonic::Status {
    let mut status = tonic::Status::failed_precondition(message);
    status.metadata_mut().insert(
        AUTHORITATIVE_ROUTE_IDENTITY_REQUIRED_METADATA,
        tonic::metadata::MetadataValue::from_static("true"),
    );
    status
}

pub fn is_authoritative_route_identity_required(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::FailedPrecondition
        && status
            .metadata()
            .get(AUTHORITATIVE_ROUTE_IDENTITY_REQUIRED_METADATA)
            .is_some_and(|value| value == "true")
}

pub fn suspend_publication_pending_status(message: impl Into<String>) -> tonic::Status {
    let mut status = tonic::Status::aborted(message);
    status.metadata_mut().insert(
        CLEANUP_REFUSAL_REASON_METADATA,
        tonic::metadata::MetadataValue::from_static(SUSPEND_PUBLICATION_PENDING_REASON),
    );
    status
}

pub fn is_suspend_publication_pending_status(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::Aborted
        && status
            .metadata()
            .get(CLEANUP_REFUSAL_REASON_METADATA)
            .is_some_and(|value| value == SUSPEND_PUBLICATION_PENDING_REASON)
}

pub fn retained_filesystem_only_copy_status(message: impl Into<String>) -> tonic::Status {
    let mut status = tonic::Status::failed_precondition(message);
    status.metadata_mut().insert(
        CLEANUP_REFUSAL_REASON_METADATA,
        tonic::metadata::MetadataValue::from_static(RETAINED_FILESYSTEM_ONLY_COPY_REASON),
    );
    status
}

pub fn is_retained_filesystem_only_copy_status(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::FailedPrecondition
        && status
            .metadata()
            .get(CLEANUP_REFUSAL_REASON_METADATA)
            .is_some_and(|value| value == RETAINED_FILESYSTEM_ONLY_COPY_REASON)
}

pub fn encode_optional_sandbox_id(id: Option<Uuid>) -> String {
    id.map(|id| id.to_string()).unwrap_or_default()
}

pub fn direct_restore_start_request(
    sandbox_id: String,
    blocking: bool,
    ready_timeout_secs: Option<u32>,
    suspend_restore_storage_uri: Option<String>,
    suspend_restore_source_node: Option<String>,
) -> proto::StartRequest {
    proto::StartRequest {
        expected_policy_ref: String::new(),
        activation_auto_lifecycle: None,
        operation_activation_attempt_id: None,
        restore_artifact_as_new: None,
        expected_local_artifact_id: None,
        cold_boot_target_environment: None,
        sandbox_id,
        vcpu: None,
        memory_mib: None,
        memory_declared: false,
        checkpoint: Some("suspend".to_string()),
        from_warm: false,
        blocking,
        netns_path: None,
        ready_timeout_secs,
        target_state: 0,
        suspend_restore_storage_uri,
        suspend_restore_source_node,
        route_identity: None,
    }
}

#[cfg(test)]
mod tests;

/// Proof that the worker processed AccessIdleUpdate, rather than an ordinary touch.
/// Kept in response metadata so deployment checks do not expand the protobuf API.
pub const ACCESS_IDLE_UPDATE_ACK_METADATA: &str = "x-space-access-idle-update";
