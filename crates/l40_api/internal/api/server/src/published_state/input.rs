use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::StoredSandboxLifecycle;
use pplx_space_sandbox_teardown::direct::observed_publication::PublishedObservedState;
use uuid::Uuid;

use super::ArtifactComponentProjection;
use super::published_status::serialize_published_lifecycle;

/// Checked publication evidence, including the original spelling of open labels.
/// The legacy JSON batch keeps nullable fields explicit for existing SQL readers.
#[derive(serde::Serialize)]
pub(super) struct PublishedSandboxRow {
    pub(super) sandbox_id: SandboxId,
    /// The node's spelling, trimmed, as `sandbox_observed_states` records it.
    pub(super) status: Option<String>,
    /// The status's canonical lifecycle, which every ingest decision compares.
    #[serde(serialize_with = "serialize_published_lifecycle")]
    pub(super) published_lifecycle: Option<StoredSandboxLifecycle>,
    pub(super) template: Option<String>,
    pub(super) runtime: Option<String>,
    pub(super) spaced_version: Option<String>,
    pub(super) runtime_version: Option<String>,
    pub(super) guest_os: Option<String>,
    pub(super) guest_arch: Option<String>,
    pub(super) state_format_name: Option<String>,
    pub(super) state_format_version: Option<String>,
    pub(super) execution_metadata: Option<serde_json::Value>,
    pub(super) execution_components: Vec<ArtifactComponentProjection>,
    pub(super) pid: Option<i32>,
    pub(super) namespace: Option<String>,
    pub(super) uptime: Option<String>,
    pub(super) sandbox_owner: Option<String>,
    pub(super) sandbox_user: Option<String>,
    pub(super) image_hash: Option<String>,
    pub(super) snapshots_enabled: bool,
    pub(super) pool_template: Option<String>,
    pub(super) failure_reason: Option<String>,
    pub(super) observed_created_at: Option<String>,
    pub(super) last_used_at: Option<String>,
    pub(super) last_access_at: Option<String>,
    pub(super) last_command_at: Option<String>,
    pub(super) next_auto_event_at: Option<String>,
    pub(super) network_tx_bytes: Option<i64>,
    pub(super) network_rx_bytes: Option<i64>,
    pub(super) disk_usage_bytes: Option<i64>,
    pub(super) observed_network_policy_json: Option<NetworkPolicyV1>,
    pub(super) observed_network_policy_generation: Option<i64>,
    pub(super) observed_network_policy_source: Option<&'static str>,
    pub(super) observed_network_policy_authority: Option<&'static str>,
    pub(super) auto_lifecycle_authority: Option<&'static str>,
    pub(super) quarantine_reason_code: Option<String>,
    pub(super) transition_receipt_id: Option<Uuid>,
    pub(super) transition_receipt_kind: Option<&'static str>,
    pub(super) transition_receipt_target_state: Option<&'static str>,
    pub(super) transition_receipt_execution_generation: Option<i64>,
    pub(super) transition_receipt_reason_code: Option<&'static str>,
    pub(super) transition_receipt_activation_attempt_id: Option<Uuid>,
    pub(super) quarantine_recovery_payload: Option<serde_json::Value>,
    pub(super) quarantine_recovery_observation_degraded: bool,
    pub(super) transition_receipt_recovery_policy: Option<String>,
    pub(super) current_local_artifact_id: Option<String>,
    pub(super) current_local_artifact_kind: Option<String>,
    pub(super) current_local_artifact_origin: Option<String>,
    pub(super) state_changed_at: Option<String>,
    pub(super) execution_generation: Option<i64>,
    pub(super) pod_uid: Option<String>,
}

impl PublishedSandboxRow {
    /// The columns the observed-state write records.
    pub(super) fn observed_state(&self) -> PublishedObservedState<'_> {
        PublishedObservedState {
            sandbox_id: self.sandbox_id,
            status: self.status.as_deref(),
            state_changed_at: self.state_changed_at.as_deref(),
            template: self.template.as_deref(),
            runtime: self.runtime.as_deref(),
            spaced_version: self.spaced_version.as_deref(),
            runtime_version: self.runtime_version.as_deref(),
            guest_os: self.guest_os.as_deref(),
            guest_arch: self.guest_arch.as_deref(),
            state_format_name: self.state_format_name.as_deref(),
            state_format_version: self.state_format_version.as_deref(),
            execution_metadata: self.execution_metadata.as_ref(),
            pid: self.pid,
            namespace: self.namespace.as_deref(),
            uptime: self.uptime.as_deref(),
            sandbox_owner: self.sandbox_owner.as_deref(),
            sandbox_user: self.sandbox_user.as_deref(),
            image_hash: self.image_hash.as_deref(),
            snapshots_enabled: self.snapshots_enabled,
            pool_template: self.pool_template.as_deref(),
            failure_reason: self.failure_reason.as_deref(),
            observed_created_at: self.observed_created_at.as_deref(),
            network_tx_bytes: self.network_tx_bytes,
            network_rx_bytes: self.network_rx_bytes,
            disk_usage_bytes: self.disk_usage_bytes,
            auto_lifecycle_authority: self.auto_lifecycle_authority,
            execution_generation: self.execution_generation,
            pod_uid: self.pod_uid.as_deref(),
        }
    }
}

/// A narrow SQL projection of the published lifecycle.
#[derive(serde::Serialize)]
pub(super) struct PublishedLifecycleRow {
    sandbox_id: SandboxId,
    #[serde(serialize_with = "serialize_published_lifecycle")]
    published_lifecycle: Option<StoredSandboxLifecycle>,
}

/// The published lifecycle with the node's state-change time and execution
/// identity, which a resident-resume-failed recovery fences on.
#[derive(serde::Serialize)]
pub(super) struct PublishedRecoveryRow<'a> {
    sandbox_id: SandboxId,
    #[serde(serialize_with = "serialize_published_lifecycle")]
    published_lifecycle: Option<StoredSandboxLifecycle>,
    state_changed_at: Option<&'a str>,
    execution_generation: Option<i64>,
    pod_uid: Option<&'a str>,
}

impl PublishedSandboxRow {
    pub(super) fn recovery_projection(&self) -> PublishedRecoveryRow<'_> {
        PublishedRecoveryRow {
            sandbox_id: self.sandbox_id,
            published_lifecycle: self.published_lifecycle,
            state_changed_at: self.state_changed_at.as_deref(),
            execution_generation: self.execution_generation,
            pod_uid: self.pod_uid.as_deref(),
        }
    }
}

impl PublishedSandboxRow {
    pub(super) fn reports_lifecycle(&self, expected: SandboxLifecycle) -> bool {
        self.published_lifecycle == Some(StoredSandboxLifecycle::Live(expected))
    }

    pub(super) fn lifecycle_projection(&self) -> PublishedLifecycleRow {
        PublishedLifecycleRow {
            sandbox_id: self.sandbox_id,
            published_lifecycle: self.published_lifecycle,
        }
    }
}

/// Checked activity timestamps retain their serialized RFC3339 spelling so the
/// existing PostgreSQL timestamp casts and update thresholds remain authoritative.
#[derive(serde::Serialize)]
pub(super) struct PublishedActivityRow<'a> {
    sandbox_id: SandboxId,
    last_used_at: Option<&'a str>,
    last_access_at: Option<&'a str>,
    last_command_at: Option<&'a str>,
}

impl PublishedSandboxRow {
    pub(super) fn activity_projection(&self) -> PublishedActivityRow<'_> {
        PublishedActivityRow {
            sandbox_id: self.sandbox_id,
            last_used_at: self.last_used_at.as_deref(),
            last_access_at: self.last_access_at.as_deref(),
            last_command_at: self.last_command_at.as_deref(),
        }
    }
}

/// The published idle deadline, in its serialized RFC3339 spelling for the
/// PostgreSQL timestamp cast.
#[derive(serde::Serialize)]
pub(super) struct PublishedIdleDeadlineRow<'a> {
    sandbox_id: SandboxId,
    next_auto_event_at: Option<&'a str>,
}

impl PublishedSandboxRow {
    pub(super) fn idle_deadline_projection(&self) -> PublishedIdleDeadlineRow<'_> {
        PublishedIdleDeadlineRow {
            sandbox_id: self.sandbox_id,
            next_auto_event_at: self.next_auto_event_at.as_deref(),
        }
    }
}

#[derive(serde::Serialize)]
pub(super) struct PublishedRestoreRow {
    sandbox_id: SandboxId,
    #[serde(serialize_with = "serialize_published_lifecycle")]
    published_lifecycle: Option<StoredSandboxLifecycle>,
    transition_receipt_kind: Option<&'static str>,
}

impl PublishedSandboxRow {
    pub(super) fn restore_projection(&self) -> PublishedRestoreRow {
        PublishedRestoreRow {
            sandbox_id: self.sandbox_id,
            published_lifecycle: self.published_lifecycle,
            transition_receipt_kind: self.transition_receipt_kind,
        }
    }
}

#[derive(serde::Serialize)]
pub(super) struct PublishedRecoveryObservationRow<'a> {
    sandbox_id: SandboxId,
    quarantine_recovery_payload: Option<&'a serde_json::Value>,
    quarantine_recovery_observation_degraded: bool,
}

impl PublishedSandboxRow {
    /// jsonb_to_recordset treats JSON null and an absent value as SQL NULL.
    pub(super) fn has_recovery_observation(&self) -> bool {
        self.quarantine_recovery_payload
            .as_ref()
            .is_some_and(|payload| !payload.is_null())
    }

    pub(super) fn recovery_observation_projection(&self) -> PublishedRecoveryObservationRow<'_> {
        PublishedRecoveryObservationRow {
            sandbox_id: self.sandbox_id,
            quarantine_recovery_payload: self.quarantine_recovery_payload.as_ref(),
            quarantine_recovery_observation_degraded: self.quarantine_recovery_observation_degraded,
        }
    }
}
