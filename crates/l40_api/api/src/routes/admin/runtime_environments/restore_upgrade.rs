//! `/runtime-environments/restore-upgrade`: read, enable or pause the
//! cluster's permission for a suspended sandbox to restore onto a newer
//! runtime environment.
//!
//! The flag is the `upgrade_on_restore_enabled` key of the policy row's
//! typed `config`, read with [`policy_store::get_upgrade_on_restore_enabled`]
//! and written with [`policy_store::set_upgrade_on_restore_enabled`], which
//! sets only that key. A write bumps the
//! policy generation like every other policy write. Nothing on the restore
//! path reads the flag yet: enabling it changes no restore until that reader
//! lands.
//!
//! Enabling takes `If-Match`, so an operator enables the policy they read.
//! Pausing doesn't need it, so a pause always goes through without a reread;
//! one that names a generation is still refused at any other.
//!
//! A write still queues a `runtime-provisioning` reconcile on every worker and
//! builder, as the other policy writes do. Nodes don't read this flag, but
//! they report the generation they applied, and operator tooling compares
//! that with the policy's generation (the runtime upgrade preflight refuses
//! while they differ). Without the reconcile, nodes would report the previous
//! generation until their periodic reconcile.

use axum::{
    Extension, Json,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use pplx_space_runtime_environment_policy_store::{
    self as policy_store, GetRuntimeEnvironmentConfigError, PolicyChange, SetUpgradeOnRestoreError,
};
use serde::{Deserialize, Serialize};

use super::{
    QUEUE_RECONCILE_FAILED, RecordedChangeResponse, enqueue_policy_reconcile, expected_generation,
    policy_change, policy_read_error,
};
use crate::middleware::auth::AuthUser;
use crate::models::User;
use crate::routes::AppState;
use crate::routes::admin::audit::{
    self, AdminAuditRequestEntry, AdminRuntimeEnvironmentAuditEntry, record_request_with_executor,
};
use crate::routes::admin::support::{
    ApiError, api_error, db_error, parse_json_body, read_db_error, require_managing_org_admin,
};
use crate::routes::admin::{
    AdminAuditPersisted, AdminRequestAuditContext, log_audit_persist_failure,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RestoreUpgradeAction {
    Enable,
    Pause,
}

impl RestoreUpgradeAction {
    const fn enabled(self) -> bool {
        matches!(self, Self::Enable)
    }

    const fn audit_action(self) -> &'static str {
        match self {
            Self::Enable => "runtime-environment-restore-upgrade-enable",
            Self::Pause => "runtime-environment-restore-upgrade-pause",
        }
    }
}

/// The wire name of the flag's value: `paused` covers never enabled too.
const fn state_name(enabled: bool) -> &'static str {
    if enabled { "enabled" } else { "paused" }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SetRestoreUpgradeRequest {
    action: RestoreUpgradeAction,
    reason: String,
}

/// `GET /runtime-environments/restore-upgrade`.
#[derive(Debug, Serialize)]
struct RestoreUpgradeStatusResponse {
    state: &'static str,
    enabled: bool,
    /// The generation `state` was read at, for a later write's `If-Match`.
    generation: u64,
    /// The policy row's last change, by any policy write, not only this
    /// flag's. `null` at the bootstrap generation.
    policy_last_change: Option<RecordedChangeResponse>,
}

/// `PUT /runtime-environments/restore-upgrade`.
#[derive(Debug, Serialize)]
struct SetRestoreUpgradeResponse {
    state: &'static str,
    enabled: bool,
    /// The generation this write raised the policy to.
    generation: u64,
}

/// `GET /runtime-environments/restore-upgrade`: the flag and the generation,
/// read in one snapshot so the generation is a valid `If-Match` for the state.
pub(in crate::routes::admin) async fn get_restore_upgrade(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let mut tx = match state.pool.begin_snapshot().await {
        Ok(tx) => tx,
        Err(err) => return read_db_error(err),
    };
    let record = match policy_store::get_record(&mut tx).await {
        Ok(record) => record,
        Err(error) => return policy_read_error(error),
    };
    let enabled = match policy_store::get_upgrade_on_restore_enabled(&mut tx).await {
        Ok(enabled) => enabled,
        Err(error) => return config_read_error(error),
    };
    drop(tx);
    Json(RestoreUpgradeStatusResponse {
        state: state_name(enabled),
        enabled,
        generation: record.policy.generation,
        policy_last_change: record
            .last_change
            .as_ref()
            .map(RecordedChangeResponse::from),
    })
    .into_response()
}

/// The response for a config read that failed. A stored value of the wrong
/// type needs a cluster administrator, like an unreadable policy value.
fn config_read_error(error: GetRuntimeEnvironmentConfigError) -> Response {
    match error {
        GetRuntimeEnvironmentConfigError::Database(err) => read_db_error(err),
        error @ (GetRuntimeEnvironmentConfigError::PolicyRowMissing
        | GetRuntimeEnvironmentConfigError::InvalidConfig(_)) => {
            tracing::error!(%error, "read runtime environment config");
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("runtime environment policy can't be read: {error}"),
            )
            .into_response()
        }
    }
}

/// What a write's audit log entry needs besides its outcome.
struct WriteAudit<'a> {
    actor: &'a User,
    action: RestoreUpgradeAction,
    change: &'a PolicyChange,
}

impl WriteAudit<'_> {
    fn record(&self, generation: Option<u64>, error: Option<&str>) {
        audit::record_runtime_environment(AdminRuntimeEnvironmentAuditEntry {
            actor: self.actor,
            action: self.action.audit_action(),
            // The flag is cluster-wide: no environment.
            environment_ref: "",
            requested_state: state_name(self.action.enabled()),
            reason: self.change.reason.as_str(),
            strand: false,
            generation,
            success: error.is_none(),
            error,
        });
    }

    fn fail(&self, what: &str, response: Response) -> Response {
        self.record(None, Some(what));
        response
    }

    fn refuse(&self, status: StatusCode, message: String) -> Response {
        self.record(None, Some(&message));
        api_error(status, message).into_response()
    }

    fn refuse_store_error(&self, error: SetUpgradeOnRestoreError) -> Response {
        use SetUpgradeOnRestoreError as E;
        match error {
            E::StaleGeneration { expected, current } => self.refuse(
                StatusCode::PRECONDITION_FAILED,
                format!(
                    "the policy is at generation {current}, not {expected} as If-Match expects; \
                     read it again and retry"
                ),
            ),
            e @ E::SchemaNotMigrated => self.refuse(StatusCode::SERVICE_UNAVAILABLE, e.to_string()),
            // No key to set in it, and replacing it would drop what it holds.
            e @ E::ConfigNotObject(_) => {
                tracing::error!(error = %e, "set restore upgrade");
                self.refuse(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("the stored policy config isn't an object ({e}); repair it by hand"),
                )
            }
            e @ (E::PolicyRowMissing | E::InvalidGeneration(_)) => {
                tracing::error!(error = %e, "set restore upgrade");
                self.refuse(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
            }
            E::Database(err) => self.fail("the write failed", db_error(err).into_response()),
        }
    }
}

async fn validate_request(
    state: &AppState,
    actor: &User,
    headers: &HeaderMap,
    body: &Bytes,
) -> Result<(Option<u64>, RestoreUpgradeAction, PolicyChange), ApiError> {
    require_managing_org_admin(&state.pool, actor).await?;
    let expected = expected_generation(headers)?;
    let request: SetRestoreUpgradeRequest = parse_json_body(body, "restore upgrade")?;
    let change = policy_change(actor, request.reason)?;
    Ok((expected, request.action, change))
}

/// `PUT /runtime-environments/restore-upgrade`: enable or pause. Writing the
/// value already stored still bumps the generation and records the reason.
pub(in crate::routes::admin) async fn set_restore_upgrade(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    request_audit: Option<Extension<AdminRequestAuditContext>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (expected, action, change) = match validate_request(&state, &actor, &headers, &body).await {
        Ok(valid) => valid,
        Err(err) => return err.into_response(),
    };
    let audit = WriteAudit {
        actor: &actor,
        action,
        change: &change,
    };
    if action.enabled() && expected.is_none() {
        return audit.refuse(
            StatusCode::PRECONDITION_REQUIRED,
            "enabling restore upgrades requires If-Match with the generation you read".into(),
        );
    }
    let mut tx = match state.pool.begin().await {
        Ok(tx) => tx,
        Err(err) => return audit.fail("the write failed", db_error(err).into_response()),
    };
    let generation = match policy_store::set_upgrade_on_restore_enabled(
        &mut tx,
        action.enabled(),
        expected,
        &change,
    )
    .await
    {
        Ok(generation) => generation,
        Err(err) => return audit.refuse_store_error(err),
    };
    if let Err(err) = enqueue_policy_reconcile(&mut tx).await {
        return audit.fail(QUEUE_RECONCILE_FAILED, db_error(err).into_response());
    }
    let persisted_in_tx = if let Some(Extension(ref ctx)) = request_audit {
        let code = StatusCode::OK.as_u16();
        let duration_ms = i64::try_from(ctx.started_at.elapsed().as_millis()).unwrap_or(i64::MAX);
        let entry = AdminAuditRequestEntry {
            id: Some(ctx.event_id),
            actor: &actor,
            method: &ctx.method,
            path: &ctx.path,
            status_code: code,
            duration_ms,
            target: None,
        };
        if let Err(err) = record_request_with_executor(&mut tx, entry).await {
            log_audit_persist_failure(&err, &ctx.method, &ctx.path, code, "in_tx");
            drop(tx);
            let response = db_error(err).into_response();
            return audit.fail("failed to persist admin audit event", response);
        }
        true
    } else {
        false
    };
    match tx.commit().await {
        Ok(()) => {
            state.sandbox_controller.invalidate_runtime_policy_cache();
            audit.record(Some(generation), None);
            let enabled = action.enabled();
            let mut response = Json(SetRestoreUpgradeResponse {
                state: state_name(enabled),
                enabled,
                generation,
            })
            .into_response();
            if persisted_in_tx {
                response.extensions_mut().insert(AdminAuditPersisted);
            }
            response
        }
        Err(err) => {
            state.sandbox_controller.invalidate_runtime_policy_cache();
            let response = db_error(err).into_response();
            audit.fail("the commit failed; the write may have landed", response)
        }
    }
}
