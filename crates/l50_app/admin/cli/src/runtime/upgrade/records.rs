//! Canonical persisted record types stored inside [`super::state::UpgradeState`].

use std::{str::FromStr, time::Duration};

use jiff::{SignedDuration, Timestamp};
use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_template_model::{
    BuildRunId, SystemTemplate, TemplateBuildJobState, TemplateName, TemplateReference, TemplateTag,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::admin_client::{CliError, WarmPoolConfigResponse};

pub(super) fn parse_duration_arg(raw: &str) -> Result<Duration, String> {
    let signed: SignedDuration = raw
        .parse()
        .map_err(|err| format!("invalid '{raw}': {err}"))?;
    Duration::try_from(signed)
        .ok()
        .filter(|duration| !duration.is_zero())
        .ok_or_else(|| format!("'{raw}' must be > 0"))
}

mod rfc3339_timestamp {
    use super::*;

    pub(super) fn serialize<S: Serializer>(ts: &Timestamp, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&ts.to_string())
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Timestamp, D::Error> {
        String::deserialize(d)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

/// Pre-upgrade warm-pool config saved for rollback through `PUT /admin/api/v1/warm-pools`
/// (`content_hash` keeps the exact stored `r.hash` spelling for `named_release`).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SavedWarmPoolConfig {
    pub(super) id: Uuid,
    pub(super) template_release_id: Uuid,
    pub(super) template_name: TemplateName,
    pub(super) content_hash: String,
    pub(super) vcpu: u32,
    pub(super) memory_mib: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) disk_mib: Option<u32>,
    pub(super) target_ready_slots: u32,
    pub(super) refill_per_tick: u32,
    pub(super) max_warming_slots: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) namespace: Option<String>,
    pub(super) enabled: bool,
    #[serde(default)]
    pub(super) encryptable: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) retired: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) pending_retirement: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) retirement_attempted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) replacement_twin_pool_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) retired_shape: Option<FencedPoolShape>,
}

impl TryFrom<WarmPoolConfigResponse> for SavedWarmPoolConfig {
    type Error = CliError;

    fn try_from(row: WarmPoolConfigResponse) -> Result<Self, Self::Error> {
        let template_name = TemplateName::from_str(&row.template_name).map_err(|err| {
            CliError::Decode(format!(
                "invalid warm-pool template_name {:?}: {err}",
                row.template_name
            ))
        })?;
        Ok(Self {
            id: row.id,
            template_release_id: row.template_release_id,
            template_name,
            content_hash: row.content_hash,
            vcpu: row.vcpu,
            memory_mib: row.memory_mib,
            disk_mib: row.disk_mib,
            target_ready_slots: row.target_ready_slots,
            refill_per_tick: row.refill_per_tick,
            max_warming_slots: row.max_warming_slots,
            namespace: (!row.namespace.is_empty()).then_some(row.namespace),
            enabled: row.enabled,
            encryptable: row.encryptable,
            retired: false,
            pending_retirement: false,
            retirement_attempted: false,
            replacement_twin_pool_id: None,
            retired_shape: None,
        })
    }
}

impl SavedWarmPoolConfig {
    pub(super) fn to_upsert_body(&self) -> Value {
        json!({
            "template_name": self.template_name.as_str(),
            "content_hash": (!self.content_hash.is_empty()).then_some(&self.content_hash),
            "template_release_id": self.template_release_id,
            "vcpu": self.vcpu,
            "memory_mib": self.memory_mib,
            "disk_mib": self.disk_mib,
            "reset_disk_to_template_default": self.disk_mib.is_none(),
            "target_ready_slots": self.target_ready_slots,
            "refill_per_tick": self.refill_per_tick,
            "max_warming_slots": self.max_warming_slots,
            "namespace": self.namespace.as_deref().filter(|ns| !ns.is_empty()),
            "enabled": self.enabled,
            "encryptable": self.encryptable,
        })
    }
}

/// Custom warm-pool policy disk-I/O ceiling saved as an atomic pair.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SavedDiskIoLimits {
    pub(super) max_operations_per_sec: u64,
    pub(super) max_bandwidth_mib_per_sec: u64,
}

/// Pre-upgrade cluster warm-pool policy saved for `PUT /admin/api/v1/warm-pool-policies`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SavedWarmPoolPolicy {
    pub(super) template_name: TemplateName,
    pub(super) vcpu: u32,
    pub(super) memory_mib: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) disk_mib: Option<u32>,
    pub(super) min_ready_slots: u32,
    pub(super) max_ready_slots: u32,
    pub(super) refill_per_tick: u32,
    pub(super) max_warming_slots: u32,
    pub(super) retain_releases: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) disk_io: Option<SavedDiskIoLimits>,
    pub(super) enabled: bool,
}

impl SavedWarmPoolPolicy {
    pub(super) fn to_upsert_body(&self) -> Value {
        json!({
            "template_name": self.template_name.as_str(),
            "vcpu": self.vcpu,
            "memory_mib": self.memory_mib,
            "disk_mib": self.disk_mib,
            "reset_disk_to_template_default": self.disk_mib.is_none(),
            "min_ready_slots": self.min_ready_slots,
            "max_ready_slots": self.max_ready_slots,
            "refill_per_tick": self.refill_per_tick,
            "max_warming_slots": self.max_warming_slots,
            "retain_releases": self.retain_releases,
            "disk_io_max_operations_per_sec": self.disk_io.map(|io| io.max_operations_per_sec),
            "disk_io_max_bandwidth_mib_per_sec": self.disk_io.map(|io| io.max_bandwidth_mib_per_sec),
            "reset_disk_io_to_default": self.disk_io.is_none(),
            "enabled": self.enabled,
        })
    }
}

fn default_fc_runtime() -> String {
    "fc".to_string()
}

/// Wire representation returned by `GET /admin/api/v1/warm-pool-policies`.
#[derive(Clone, Debug, Deserialize)]
pub(super) struct WireWarmPoolPolicy {
    #[serde(default = "default_fc_runtime")]
    pub(super) runtime: String,
    pub(super) template_name: TemplateName,
    pub(super) vcpu: u32,
    pub(super) memory_mib: u32,
    #[serde(default)]
    pub(super) disk_mib: Option<u32>,
    pub(super) min_ready_slots: u32,
    pub(super) max_ready_slots: u32,
    pub(super) refill_per_tick: u32,
    pub(super) max_warming_slots: u32,
    pub(super) retain_releases: u32,
    #[serde(default)]
    pub(super) disk_io_max_operations_per_sec: Option<u64>,
    #[serde(default)]
    pub(super) disk_io_max_bandwidth_mib_per_sec: Option<u64>,
    pub(super) enabled: bool,
}

impl WireWarmPoolPolicy {
    pub(super) fn into_saved(self) -> Result<SavedWarmPoolPolicy, CliError> {
        let disk_io = match (
            self.disk_io_max_operations_per_sec,
            self.disk_io_max_bandwidth_mib_per_sec,
        ) {
            (None, None) => None,
            (Some(max_operations_per_sec), Some(max_bandwidth_mib_per_sec)) => {
                Some(SavedDiskIoLimits {
                    max_operations_per_sec,
                    max_bandwidth_mib_per_sec,
                })
            }
            _ => {
                return Err(CliError::Decode(format!(
                    "warm-pool policy {} ({}x{} MiB) returned partial disk_io limits",
                    self.template_name, self.vcpu, self.memory_mib
                )));
            }
        };
        Ok(SavedWarmPoolPolicy {
            template_name: self.template_name,
            vcpu: self.vcpu,
            memory_mib: self.memory_mib,
            disk_mib: self.disk_mib,
            min_ready_slots: self.min_ready_slots,
            max_ready_slots: self.max_ready_slots,
            refill_per_tick: self.refill_per_tick,
            max_warming_slots: self.max_warming_slots,
            retain_releases: self.retain_releases,
            disk_io,
            enabled: self.enabled,
        })
    }
}

/// Template release tag saved for rollback (`PUT .../tag` or `DELETE .../tags/{tag}`).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SavedTemplateTag {
    pub(super) template_name: TemplateName,
    pub(super) tag: TemplateTag,
    pub(super) release_id: Uuid,
}

/// Non-encryptable warm-pool shape converted to a `0`-slot manual fence by `guards fence-release`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FencedPoolShape {
    pub(super) template_release_id: Uuid,
    pub(super) template_name: TemplateName,
    pub(super) vcpu: u32,
    pub(super) memory_mib: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) disk_mib: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) namespace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) encryptable: Option<bool>,
}

/// Persisted system-template build reservation and recovery state.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PendingBuildJob {
    pub(super) idempotency_key: Uuid,
    pub(super) template_name: SystemTemplate,
    pub(super) environment: EnvironmentReference,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) base: Option<TemplateReference>,
    #[serde(default)]
    pub(super) force: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) publish_tags: Vec<TemplateTag>,
    #[serde(default)]
    pub(super) drill: bool,
    #[serde(with = "rfc3339_timestamp")]
    pub(super) submitted_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) job_id: Option<BuildRunId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) terminal_state: Option<TemplateBuildJobState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) content_hash: Option<ContentHash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) prior_release_ids: Option<Vec<Uuid>>,
}
