use std::{fmt, str::FromStr};

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use pplx_space_cluster_pool::WarmPoolPolicyRecord;
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_postgres_pool::{Db, DbError};
use serde::Serialize;
use uuid::Uuid;

use crate::controllers::ControllerError;
use crate::middleware::auth::AuthUser;
use crate::models::{ClusterPoolConfigRequest, WarmPoolPolicyRequest, WarmPoolPolicyResponse};
use crate::routes::AppState;
use crate::routes::admin::support::{self, ContentionScope, db_error, require_managing_org_admin};

pub async fn list_warm_pools(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
) -> axum::response::Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }

    match state.template_controller.list_cluster_pool_configs().await {
        Ok(configs) => Json(configs).into_response(),
        Err(error) => controller_error(error).into_response(),
    }
}

pub async fn upsert_warm_pool(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Json(request): Json<ClusterPoolConfigRequest>,
) -> axum::response::Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }

    match state
        .template_controller
        .upsert_cluster_pool_config(request)
        .await
    {
        Ok(config) => Json(config).into_response(),
        Err(error) => controller_error(error).into_response(),
    }
}

pub async fn disable_warm_pool(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Path(pool_id): Path<Uuid>,
) -> axum::response::Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }

    match state
        .template_controller
        .disable_cluster_pool_config(pool_id)
        .await
    {
        Ok(config) => Json(config).into_response(),
        Err(error) => controller_error(error).into_response(),
    }
}

/// Custom actions dispatched on `POST /admin/api/v1/warm-pools/{pool_id}:<action>`.
///
/// Separate from `DELETE /warm-pools/{pool_id}` so rolling deploys fail closed:
/// older API replicas ignore query parameters on `DELETE` and would cascade-disable
/// active twins on the target environment, whereas `POST .../warm-pools/{pool_id}:retire`
/// returns `405 Method Not Allowed` on any replica that predates non-cascading
/// retirement.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(super) enum WarmPoolAction {
    Retire,
}

#[derive(Debug, Clone, Eq, PartialEq, thiserror::Error)]
#[error("unknown warm-pool action {0:?}; expected retire")]
pub(super) struct UnknownWarmPoolAction(String);

impl WarmPoolAction {
    #[cfg(test)]
    pub(super) const ALL: &'static [Self] = &[Self::Retire];

    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Retire => "retire",
        }
    }
}

impl fmt::Display for WarmPoolAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for WarmPoolAction {
    type Err = UnknownWarmPoolAction;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "retire" => Ok(Self::Retire),
            other => Err(UnknownWarmPoolAction(other.to_string())),
        }
    }
}

pub(super) fn parse_warm_pool_action(
    spec: &str,
) -> Result<(Uuid, WarmPoolAction), (StatusCode, Json<serde_json::Value>)> {
    let Some((raw_id, raw_action)) = spec.split_once(':') else {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "warm-pool action path must be /warm-pools/{pool_id}:retire",
        ));
    };
    let pool_id = Uuid::parse_str(raw_id).map_err(|err| {
        api_error(
            StatusCode::BAD_REQUEST,
            format!("invalid warm-pool id {raw_id:?}: {err}"),
        )
    })?;
    let action = raw_action
        .parse::<WarmPoolAction>()
        .map_err(|err| api_error(StatusCode::NOT_FOUND, err.to_string()))?;
    Ok((pool_id, action))
}

pub async fn dispatch_warm_pool_action(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Path(spec): Path<String>,
) -> axum::response::Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let (pool_id, action) = match parse_warm_pool_action(&spec) {
        Ok(parsed) => parsed,
        Err(err) => return err.into_response(),
    };
    match action {
        WarmPoolAction::Retire => match state
            .template_controller
            .retire_cluster_pool_config(pool_id)
            .await
        {
            Ok(config) => Json(config).into_response(),
            Err(error) => controller_error(error).into_response(),
        },
    }
}

#[derive(Debug, Serialize)]
pub struct WarmPoolPolicyCapabilitiesResponse {
    disk_capacity: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    disk_io: Option<WarmPoolDiskIoCapability>,
}

#[derive(Debug, Serialize)]
struct WarmPoolDiskIoCapability {
    max_operations_per_sec: u64,
    max_bandwidth_mib_per_sec: u64,
    default_operations_per_sec: u64,
    default_bandwidth_mib_per_sec: u64,
}

pub async fn list_warm_pool_policies(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
) -> axum::response::Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }

    match pplx_space_cluster_pool::fc_warm_pool_policies(&state.pool).await {
        Ok(policies) => Json(
            policies
                .into_iter()
                .map(WarmPoolPolicyResponse::from)
                .collect::<Vec<_>>(),
        )
        .into_response(),
        // `ReadOnly`: the gate above already classifies its own preflight, but
        // this `SELECT` is a second statement that can block behind DDL on
        // `warm_pool_policies` on its own. It wrote nothing, so every
        // contention SQLSTATE answers a retryable 503 and none takes the
        // write-specific 409 — see `support::contention_disposition`.
        Err(error) => match support::contention_disposition(ContentionScope::ReadOnly, &error) {
            Some((status, message)) => api_error(status, message).into_response(),
            None => {
                tracing::warn!(%error, "failed to load warm-pool policies");
                api_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to load warm-pool policies",
                )
                .into_response()
            }
        },
    }
}

pub async fn get_warm_pool_policy_capabilities(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
) -> axum::response::Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }

    match configured_disk_io_policy_capability() {
        Ok(capabilities) => Json(capabilities).into_response(),
        Err(err) => err.into_response(),
    }
}

pub async fn upsert_warm_pool_policy(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Json(request): Json<WarmPoolPolicyRequest>,
) -> axum::response::Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let disk_io_ceiling = match configured_disk_io_ceiling() {
        Ok(ceiling) => ceiling,
        Err(err) => return err.into_response(),
    };
    if let Err(err) = validate_policy_request(&request, disk_io_ceiling) {
        return err.into_response();
    }

    match store_policy(&state.pool, &request).await {
        Ok(policy) => Json(WarmPoolPolicyResponse::from(policy)).into_response(),
        // Through `db_error` like the other guarded admin writes: this is an
        // `INSERT ... ON CONFLICT`, so it blocks on a concurrent unfinished
        // upsert of the same key and on DDL, and answering that with a 500
        // while a template-visibility flip answers 503 for the same SQLSTATE
        // on the same surface is the inconsistency a reader copies.
        Err(error) => db_error(error).into_response(),
    }
}

fn controller_error(error: ControllerError) -> (StatusCode, Json<serde_json::Value>) {
    let status = error.status();
    if status.is_server_error() {
        tracing::warn!(error = %error, "admin warm-pool request failed");
    }
    api_error(status, error.to_string())
}

fn api_error(
    status: StatusCode,
    message: impl Into<String>,
) -> (StatusCode, Json<serde_json::Value>) {
    (status, Json(serde_json::json!({"error": message.into()})))
}

async fn store_policy(
    db: &Db,
    request: &WarmPoolPolicyRequest,
) -> Result<WarmPoolPolicyRecord, DbError> {
    pplx_space_cluster_pool::upsert_fc_warm_pool_policy(
        db,
        &pplx_space_cluster_pool::WarmPoolPolicyUpsert {
            template_name: request.template_name.trim(),
            vcpu: request.vcpu as i32,
            memory_mib: request.memory_mib as i32,
            disk_mib: request.disk_mib.map(|value| value as i32),
            min_ready_slots: request.min_ready_slots as i32,
            max_ready_slots: request.max_ready_slots as i32,
            refill_per_tick: request.refill_per_tick as i32,
            max_warming_slots: request.max_warming_slots as i32,
            retain_releases: request.retain_releases as i32,
            disk_io_max_operations_per_sec: request.disk_io_max_operations_per_sec.map(u64_to_i64),
            disk_io_max_bandwidth_mib_per_sec: request
                .disk_io_max_bandwidth_mib_per_sec
                .map(u64_to_i64),
            enabled: request.enabled,
            reset_disk_to_template_default: request.reset_disk_to_template_default,
            reset_disk_io_to_default: request.reset_disk_io_to_default,
        },
    )
    .await
}

fn validate_policy_request(
    request: &WarmPoolPolicyRequest,
    disk_io_ceiling: DiskIoLimits,
) -> Result<(), ControllerError> {
    if request.template_name.trim().is_empty() {
        return Err(ControllerError::bad_request("template_name is required"));
    }
    if request.vcpu == 0 || request.memory_mib == 0 {
        return Err(ControllerError::bad_request(
            "vcpu and memory_mib must be greater than 0",
        ));
    }
    if let Some(disk_mib) = request.disk_mib {
        pplx_space_sandbox_model::sandbox_storage::validate_rootfs_mib(disk_mib)
            .map_err(|error| ControllerError::bad_request(format!("disk_mib: {error}")))?;
    }
    if request.reset_disk_to_template_default && request.disk_mib.is_some() {
        return Err(ControllerError::bad_request(
            "reset_disk_to_template_default cannot be combined with disk_mib",
        ));
    }
    if request.max_ready_slots < request.min_ready_slots {
        return Err(ControllerError::bad_request(
            "max_ready_slots must be greater than or equal to min_ready_slots",
        ));
    }
    if request.retain_releases == 0 {
        return Err(ControllerError::bad_request(
            "retain_releases must be greater than 0",
        ));
    }
    if request.enabled && request.max_ready_slots > 0 && request.refill_per_tick == 0 {
        return Err(ControllerError::bad_request(
            "refill_per_tick must be greater than 0 for an enabled non-empty policy",
        ));
    }
    if request.enabled && request.max_ready_slots > 0 && request.max_warming_slots == 0 {
        return Err(ControllerError::bad_request(
            "max_warming_slots must be greater than 0 for an enabled non-empty policy",
        ));
    }
    if request.refill_per_tick > request.max_warming_slots {
        return Err(ControllerError::bad_request(
            "refill_per_tick must be less than or equal to max_warming_slots",
        ));
    }
    if request.reset_disk_io_to_default
        && (request.disk_io_max_operations_per_sec.is_some()
            || request.disk_io_max_bandwidth_mib_per_sec.is_some())
    {
        return Err(ControllerError::bad_request(
            "reset_disk_io_to_default cannot be combined with disk I/O limits",
        ));
    }
    match (
        request.disk_io_max_operations_per_sec,
        request.disk_io_max_bandwidth_mib_per_sec,
    ) {
        (None, None) => {}
        (Some(operations), Some(bandwidth)) => {
            if operations == 0 || bandwidth == 0 {
                return Err(ControllerError::bad_request(
                    "disk I/O limits must be greater than 0",
                ));
            }
            if operations > disk_io_ceiling.max_operations_per_sec()
                || bandwidth > disk_io_ceiling.max_bandwidth_mib_per_sec()
            {
                return Err(ControllerError::bad_request(format!(
                    "disk I/O limits exceed this cluster's safety ceiling of {} IOPS and {} MiB/s",
                    disk_io_ceiling.max_operations_per_sec(),
                    disk_io_ceiling.max_bandwidth_mib_per_sec(),
                )));
            }
            if i64::try_from(operations).is_err() || i64::try_from(bandwidth).is_err() {
                return Err(ControllerError::bad_request(
                    "disk I/O limits exceed the supported range",
                ));
            }
        }
        _ => {
            return Err(ControllerError::bad_request(
                "disk_io_max_operations_per_sec and disk_io_max_bandwidth_mib_per_sec must be set together",
            ));
        }
    }
    if [
        request.vcpu,
        request.memory_mib,
        request.min_ready_slots,
        request.max_ready_slots,
        request.refill_per_tick,
        request.max_warming_slots,
        request.retain_releases,
    ]
    .into_iter()
    .any(|value| i32::try_from(value).is_err())
    {
        return Err(ControllerError::bad_request(
            "warm-pool policy values exceed the supported range",
        ));
    }
    if request
        .disk_mib
        .is_some_and(|value| i32::try_from(value).is_err())
    {
        return Err(ControllerError::bad_request(
            "disk_mib exceeds the supported range",
        ));
    }
    Ok(())
}

fn configured_disk_io_ceiling() -> Result<DiskIoLimits, ControllerError> {
    configured_disk_io_policy_capability()?
        .disk_io
        .map(|capability| {
            DiskIoLimits::try_new(
                capability.max_operations_per_sec,
                capability.max_bandwidth_mib_per_sec,
            )
            .map_err(|error| {
                ControllerError::internal(format!(
                    "invalid configured disk I/O safety ceiling: {error}"
                ))
            })
        })
        .transpose()
        .map(Option::unwrap_or_default)
}

fn configured_disk_io_policy_capability()
-> Result<WarmPoolPolicyCapabilitiesResponse, ControllerError> {
    let operations = std::env::var("SPACE_DISK_IO_SAFETY_MAX_OPERATIONS_PER_SEC").ok();
    let bandwidth = std::env::var("SPACE_DISK_IO_SAFETY_MAX_BANDWIDTH_MIB_PER_SEC").ok();
    disk_io_policy_capability_from_values(operations.as_deref(), bandwidth.as_deref())
}

fn disk_io_policy_capability_from_values(
    operations: Option<&str>,
    bandwidth: Option<&str>,
) -> Result<WarmPoolPolicyCapabilitiesResponse, ControllerError> {
    let disk_io = match (operations, bandwidth) {
        (None, None) => None,
        (Some(operations), Some(bandwidth)) => {
            let defaults = DiskIoLimits::default();
            // Inheriting policies, resets and unassigned creates all receive the
            // platform default, so the ceiling never admits less than it. A
            // configured value only raises a dimension above the default.
            let limits = DiskIoLimits::try_new(
                parse_positive_u64("SPACE_DISK_IO_SAFETY_MAX_OPERATIONS_PER_SEC", operations)?
                    .max(defaults.max_operations_per_sec()),
                parse_positive_u64("SPACE_DISK_IO_SAFETY_MAX_BANDWIDTH_MIB_PER_SEC", bandwidth)?
                    .max(defaults.max_bandwidth_mib_per_sec()),
            )
            .map_err(|error| {
                ControllerError::internal(format!(
                    "invalid configured disk I/O safety ceiling: {error}"
                ))
            })?;
            Some(WarmPoolDiskIoCapability {
                max_operations_per_sec: limits.max_operations_per_sec(),
                max_bandwidth_mib_per_sec: limits.max_bandwidth_mib_per_sec(),
                default_operations_per_sec: defaults.max_operations_per_sec(),
                default_bandwidth_mib_per_sec: defaults.max_bandwidth_mib_per_sec(),
            })
        }
        _ => {
            return Err(ControllerError::internal(
                "disk I/O safety ceiling must configure both operations and bandwidth",
            ));
        }
    };
    Ok(WarmPoolPolicyCapabilitiesResponse {
        disk_capacity: true,
        disk_io,
    })
}

fn parse_positive_u64(name: &str, raw: &str) -> Result<u64, ControllerError> {
    let parsed = raw
        .parse::<u64>()
        .map_err(|_| ControllerError::internal(format!("{name} must be a positive integer")))?;
    if parsed == 0 {
        return Err(ControllerError::internal(format!(
            "{name} must be a positive integer"
        )));
    }
    Ok(parsed)
}

fn u64_to_i64(value: u64) -> i64 {
    i64::try_from(value).expect("disk I/O request was range validated")
}

impl From<WarmPoolPolicyRecord> for WarmPoolPolicyResponse {
    fn from(row: WarmPoolPolicyRecord) -> Self {
        let disk_io_limits = row
            .disk_io_max_operations_per_sec
            .zip(row.disk_io_max_bandwidth_mib_per_sec)
            .and_then(|(operations, bandwidth)| {
                Some((
                    u64::try_from(operations).ok()?,
                    u64::try_from(bandwidth).ok()?,
                ))
            });
        Self {
            template_name: row.template_name,
            runtime: row.runtime,
            vcpu: row.vcpu.cast_unsigned(),
            memory_mib: row.memory_mib.cast_unsigned(),
            disk_mib: row.disk_mib.and_then(|value| u32::try_from(value).ok()),
            min_ready_slots: row.min_ready_slots.cast_unsigned(),
            max_ready_slots: row.max_ready_slots.cast_unsigned(),
            refill_per_tick: row.refill_per_tick.cast_unsigned(),
            max_warming_slots: row.max_warming_slots.cast_unsigned(),
            retain_releases: row.retain_releases.cast_unsigned(),
            retain_shape_on_miss: true,
            disk_io_max_operations_per_sec: disk_io_limits.map(|limits| limits.0),
            disk_io_max_bandwidth_mib_per_sec: disk_io_limits.map(|limits| limits.1),
            disk_io_source: disk_io_limits.map(|_| "warm_pool"),
            enabled: row.enabled,
            created_at: row
                .created_at
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap_or_default(),
            updated_at: row
                .updated_at
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap_or_default(),
        }
    }
}

#[cfg(test)]
mod tests;
