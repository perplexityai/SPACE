//! The admin API's cluster pool config models, which the substrate's pool
//! config operations take and return.

use std::{fmt, str::FromStr};

use pplx_space_cluster_pool::PoolConfigOwner;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const POOL_CONFIG_DISABLE_SCOPE_CASCADE_TWINS: &str = "cascade_twins";
const POOL_CONFIG_DISABLE_SCOPE_SINGLE_CONFIG: &str = "single_config";

/// Which configs [`crate::SubstrateAdapter::disable_pool_config`] disables.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum PoolConfigDisableScope {
    /// Disable `id` and, when its release is in its build's original
    /// environment, every twin's config for the same shape.
    CascadeTwins,
    /// Retire only `id`, leaving every twin's config untouched so active twins
    /// keep warming and serving creates while the retired release drains.
    SingleConfig,
}

#[derive(Debug, Clone, Eq, PartialEq, thiserror::Error)]
#[error("unsupported pool config disable scope '{0}'")]
pub struct PoolConfigDisableScopeParseError(String);

impl PoolConfigDisableScope {
    pub const ALL: &'static [Self] = &[Self::CascadeTwins, Self::SingleConfig];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CascadeTwins => POOL_CONFIG_DISABLE_SCOPE_CASCADE_TWINS,
            Self::SingleConfig => POOL_CONFIG_DISABLE_SCOPE_SINGLE_CONFIG,
        }
    }

    pub const fn cascades_to_twins(self) -> bool {
        matches!(self, Self::CascadeTwins)
    }
}

impl fmt::Display for PoolConfigDisableScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for PoolConfigDisableScope {
    type Err = PoolConfigDisableScopeParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            POOL_CONFIG_DISABLE_SCOPE_CASCADE_TWINS => Ok(Self::CascadeTwins),
            POOL_CONFIG_DISABLE_SCOPE_SINGLE_CONFIG => Ok(Self::SingleConfig),
            other => Err(PoolConfigDisableScopeParseError(other.to_string())),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ClusterPoolConfigResponse {
    pub id: Uuid,
    pub template_release_id: Uuid,
    pub template_name: String,
    pub content_hash: String,
    pub vcpu: u32,
    pub memory_mib: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disk_mib: Option<u32>,
    pub target_ready_slots: u32,
    pub refill_per_tick: u32,
    pub max_warming_slots: u32,
    pub namespace: String,
    pub enabled: bool,
    pub encryptable: bool,
    pub managed_by: PoolConfigOwner,
    pub warming_slots: u32,
    pub ready_slots: u32,
    pub claimed_slots: u32,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterPoolConfigRequest {
    pub template_name: String,
    #[serde(default)]
    pub content_hash: Option<String>,
    pub vcpu: u32,
    pub memory_mib: u32,
    #[serde(default)]
    pub disk_mib: Option<u32>,
    // Omission preserves an existing override. Clearing is explicit so older
    // admin clients cannot silently resize a pool back to the template default.
    #[serde(default)]
    pub reset_disk_to_template_default: bool,
    pub target_ready_slots: u32,
    pub refill_per_tick: u32,
    pub max_warming_slots: u32,
    #[serde(default)]
    pub namespace: Option<String>,
    #[serde(default = "default_cluster_pool_enabled")]
    pub enabled: bool,
    /// Members of an encryptable config serve only encrypted creates.
    #[serde(default)]
    pub encryptable: bool,
    /// The release whose config this changes, for an edit of an existing
    /// pool: the change goes to that release's config, not to the release
    /// `template_name` and `content_hash` resolve to now. A twin named here
    /// keeps the change to itself. The release must be one of
    /// `template_name`'s, and `content_hash`, when given, its own spelling of
    /// the hash.
    #[serde(default)]
    pub template_release_id: Option<Uuid>,
}

pub fn default_cluster_pool_enabled() -> bool {
    true
}

#[cfg(feature = "kubernetes")]
mod pool_config_rows {
    use pplx_space_cluster_pool::PoolConfigWithCounts;

    use super::ClusterPoolConfigResponse;
    use crate::ControllerError;

    fn i32_to_u32(value: i32, field: &'static str) -> Result<u32, ControllerError> {
        u32::try_from(value).map_err(|err| {
            ControllerError::internal(format!("cluster pool config has invalid {field}: {err}"))
        })
    }

    fn i64_count_to_u32(value: i64, field: &'static str) -> Result<u32, ControllerError> {
        u32::try_from(value).map_err(|err| {
            ControllerError::internal(format!("cluster pool count has invalid {field}: {err}"))
        })
    }

    impl TryFrom<PoolConfigWithCounts> for ClusterPoolConfigResponse {
        type Error = ControllerError;

        fn try_from(row: PoolConfigWithCounts) -> Result<Self, Self::Error> {
            Ok(Self {
                id: row.id,
                template_release_id: row.template_release_id,
                template_name: row.template_name,
                content_hash: row.content_hash,
                vcpu: i32_to_u32(row.vcpu, "vcpu")?,
                memory_mib: i32_to_u32(row.memory_mib, "memory_mib")?,
                disk_mib: row
                    .disk_mib
                    .map(|value| i32_to_u32(value, "disk_mib"))
                    .transpose()?,
                target_ready_slots: i32_to_u32(row.target_ready_slots, "target_ready_slots")?,
                refill_per_tick: i32_to_u32(row.refill_per_tick, "refill_per_tick")?,
                max_warming_slots: i32_to_u32(row.max_warming_slots, "max_warming_slots")?,
                namespace: row.namespace,
                enabled: row.enabled,
                encryptable: row.encryptable,
                managed_by: row.managed_by,
                warming_slots: i64_count_to_u32(
                    row.warming_slots.unwrap_or_default(),
                    "warming_slots",
                )?,
                ready_slots: i64_count_to_u32(row.ready_slots.unwrap_or_default(), "ready_slots")?,
                claimed_slots: i64_count_to_u32(
                    row.claimed_slots.unwrap_or_default(),
                    "claimed_slots",
                )?,
                created_at: row
                    .created_at
                    .format(&time::format_description::well_known::Rfc3339)
                    .unwrap_or_default(),
                updated_at: row
                    .updated_at
                    .format(&time::format_description::well_known::Rfc3339)
                    .unwrap_or_default(),
            })
        }
    }
}
