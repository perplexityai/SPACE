//! `/firewall-rules` and `/firewall-rollouts`: read the adopted firewall
//! revision, start a rollout of a reviewed candidate or a former default
//! against it, and pause, resume, promote or abort that rollout.
//!
//! `pplx_space_firewall_rules_store` compares the precondition under its lock
//! and owns every write. A started rollout adopts nothing.
//!
//! A phase change needs `If-Match` with the generation the operator read
//! (428 without one) and a reason, which its own `space.admin.audit` entry
//! carries. Every refusal answers the rollout's phase and generation as
//! locked: 409 for the phase's own refusal, which comes before a stale
//! generation's 412, and 409 for a canary that can't be promoted, which comes
//! after it. Promotion trusts the canary's done item and confirms only its
//! node's assignment.

use axum::{
    Extension, Json,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use pplx_space_accounts::NodeId;
use pplx_space_cluster_trigger_queue::enqueue_triggers_tx;
use pplx_space_firewall_rules_model::RuleChange;
use pplx_space_firewall_rules_protocol::{decode_revision, encode_revision};
use pplx_space_firewall_rules_store::{
    self as store, AdoptedRevision, ChangePhaseError, PhaseChange, PhaseRefusal, Review,
    RevisionId, RolloutId, StartError, StartRollback, StartRollout, StartedRollout,
    StoredStateError,
};
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_state_reconciliation::ReconcileReason;
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue};

use super::audit::{self, AdminFirewallRollbackAuditEntry, AdminFirewallRolloutAuditEntry};
use super::support::{
    ApiError, api_error, db_error, parse_if_match_generation, parse_json_body, read_db_error,
    require_managing_org_admin,
};
use crate::middleware::auth::AuthUser;
use crate::models::User;
use crate::routes::AppState;

mod status;
pub(super) use status::{get_revision, get_rollout, list_items, list_rollouts};

#[derive(Debug, Serialize)]
struct AdoptedResponse {
    adopted_revision_id: Option<uuid::Uuid>,
    /// The canonical document.
    revision: Option<Box<RawValue>>,
}

/// `GET /firewall-rules`: the adopted revision, or nulls when none is.
pub(super) async fn get_adopted(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let adopted = match store::read_adopted(&state.pool).await {
        Ok(adopted) => adopted,
        Err(error) => return stored_state_error(error, read_db_error),
    };
    let (adopted_revision_id, revision) = match adopted {
        None => (None, None),
        Some((RevisionId(id), revision)) => {
            let document = RawValue::from_string(encode_revision(&revision));
            match document {
                Ok(document) => (Some(id), Some(document)),
                Err(error) => return internal(&error),
            }
        }
    };
    Json(AdoptedResponse {
        adopted_revision_id,
        revision,
    })
    .into_response()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StartRequest {
    /// Required though nullable: `null` expects that nothing is adopted.
    #[serde(deserialize_with = "Option::deserialize")]
    expected_adopted_revision_id: Option<uuid::Uuid>,
    reason: String,
    /// Raw, so the strict decoder sees any duplicate key.
    revision: Box<RawValue>,
}

#[derive(Debug, Serialize)]
struct StartedResponse {
    revision_id: uuid::Uuid,
    rollout_id: uuid::Uuid,
    generation: u64,
    review: ReviewResponse,
}

/// The change by rule ID: the caller holds both documents.
#[derive(Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ReviewResponse {
    FirstPush,
    Against {
        base_revision_id: uuid::Uuid,
        changes: Vec<ChangeResponse>,
        reordered: bool,
    },
}

#[derive(Debug, Serialize)]
struct ChangeResponse {
    change: &'static str,
    rule_id: String,
}

fn started_response(started: StartedRollout) -> StartedResponse {
    let review = match started.review {
        Review::FirstPush => ReviewResponse::FirstPush,
        Review::Against { base, diff } => ReviewResponse::Against {
            base_revision_id: base.0,
            changes: diff
                .changes()
                .iter()
                .map(|change| {
                    let (change, rule) = match change {
                        RuleChange::Added(rule) => ("added", rule),
                        RuleChange::Replaced { after, .. } => ("replaced", after),
                        RuleChange::Removed(rule) => ("removed", rule),
                    };
                    ChangeResponse {
                        change,
                        rule_id: rule.id().to_string(),
                    }
                })
                .collect(),
            reordered: diff.reordered(),
        },
    };
    StartedResponse {
        revision_id: started.revision_id.0,
        rollout_id: started.rollout_id.0,
        generation: started.generation,
        review,
    }
}

/// `POST /firewall-rollouts`: start rolling out a complete candidate if the
/// adopted revision is still the one it was reviewed against.
pub(super) async fn start_rollout(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    body: Bytes,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let request: StartRequest = match parse_json_body(&body, "firewall rollout") {
        Ok(request) => request,
        Err(err) => return err.into_response(),
    };
    let revision = match decode_revision(request.revision.get()) {
        Ok(revision) => revision,
        Err(error) => return start_error(StartError::Invalid(error)),
    };
    let start = StartRollout {
        actor: actor.id,
        reason: request.reason,
        revision,
        expected_adopted: request.expected_adopted_revision_id.map(RevisionId).into(),
    };
    match store::start_rollout(&state.pool, &start, state.firewall_enrollment).await {
        Ok(started) => (StatusCode::CREATED, Json(started_response(started))).into_response(),
        Err(error) => start_error(error),
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RollbackRequest {
    /// Required though nullable, as a push's.
    #[serde(deserialize_with = "Option::deserialize")]
    expected_adopted_revision_id: Option<uuid::Uuid>,
    reason: String,
    /// The former default to roll back to; absent or `null` derives it.
    revision_id: Option<uuid::Uuid>,
}

/// `POST /firewall-rollouts:rollback`: start rolling a former default out as
/// a push rolls out its candidate, if the adopted revision is still the one
/// it was reviewed against.
pub(super) async fn start_rollback(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    body: Bytes,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let request: RollbackRequest = match parse_json_body(&body, "firewall rollback") {
        Ok(request) => request,
        Err(err) => return err.into_response(),
    };
    let rollback = StartRollback {
        actor: actor.id,
        reason: request.reason,
        target: request.revision_id.map(RevisionId),
        expected_adopted: request.expected_adopted_revision_id.map(RevisionId).into(),
    };
    let started = store::start_rollback(&state.pool, &rollback, state.firewall_enrollment).await;
    let audit = |rollout_id: &str,
                 revision_id: Option<RevisionId>,
                 generation: Option<u64>,
                 error: Option<&str>| {
        audit::record_firewall_rollback(AdminFirewallRollbackAuditEntry {
            actor: &actor,
            rollout_id,
            revision_id: &revision_id.map(|id| id.to_string()).unwrap_or_default(),
            named: rollback.target.is_some(),
            reason: &rollback.reason,
            generation,
            success: error.is_none(),
            error,
        });
    };
    match started {
        Ok(started) => {
            audit(
                &started.rollout_id.to_string(),
                Some(started.revision_id),
                Some(started.generation),
                None,
            );
            (StatusCode::CREATED, Json(started_response(started))).into_response()
        }
        // Not audited, as a phase change's bad reason isn't.
        Err(error @ StartError::InvalidReason) => start_error(error),
        Err(error) => {
            // Not "the write failed", as a phase change says: the target is read too.
            let message = match &error {
                StartError::Stored(_) => "the store failed".to_owned(),
                error => error.to_string(),
            };
            audit("", rollback.target, None, Some(&message));
            start_error(error)
        }
    }
}

fn start_error(error: StartError) -> Response {
    match error {
        error @ (StartError::Invalid(_) | StartError::InvalidReason) => {
            api_error(StatusCode::BAD_REQUEST, error.to_string()).into_response()
        }
        error @ StartError::Stale { adopted } => {
            let adopted_revision_id = match adopted {
                AdoptedRevision::NoRevision => None,
                AdoptedRevision::Revision(RevisionId(id)) => Some(id),
            };
            let body = json!({
                "error": format!("{error}; read GET /firewall-rules and review the candidate again"),
                "adopted_revision_id": adopted_revision_id,
            });
            (StatusCode::CONFLICT, Json(body)).into_response()
        }
        error @ StartError::RolloutInProgress(id) => {
            let body = json!({ "error": error.to_string(), "rollout_id": id.0 });
            (StatusCode::CONFLICT, Json(body)).into_response()
        }
        error @ StartError::UnknownRevision(_) => {
            api_error(StatusCode::NOT_FOUND, error.to_string()).into_response()
        }
        error @ (StartError::SlotTaken
        | StartError::Unqualified(_)
        | StartError::NoLiveWorkers
        | StartError::NotEnabled
        | StartError::NeverAdopted(_)
        | StartError::NoFormerDefault) => {
            api_error(StatusCode::CONFLICT, error.to_string()).into_response()
        }
        StartError::Stored(error) => stored_state_error(error, |err| db_error(err).into_response()),
    }
}

/// A database error through `db`; any other fault without detail.
fn stored_state_error(error: StoredStateError, db: impl FnOnce(DbError) -> Response) -> Response {
    match error {
        StoredStateError::Database(err) => db(err),
        error => internal(&error),
    }
}

/// A fault, logged and answered without detail.
fn internal(error: &dyn std::error::Error) -> Response {
    tracing::error!(error = %error, "firewall rules admin route fault");
    api_error(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error").into_response()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReasonRequest {
    reason: String,
}

#[derive(Debug, Serialize)]
struct PhaseResponse {
    id: uuid::Uuid,
    phase: &'static str,
    generation: u64,
}

/// The phase changes: `{rollout_id}:pause`, `:resume`, `:promote` and
/// `:abort`.
#[derive(Clone, Copy, Debug)]
enum Action {
    Pause,
    Resume,
    Promote,
    Abort,
}

impl Action {
    const ALL: [Self; 4] = [Self::Pause, Self::Resume, Self::Promote, Self::Abort];

    const fn verb(self) -> &'static str {
        match self {
            Self::Pause => "pause",
            Self::Resume => "resume",
            Self::Promote => "promote",
            Self::Abort => "abort",
        }
    }

    const fn audit_action(self) -> &'static str {
        match self {
            Self::Pause => "firewall-rollout-pause",
            Self::Resume => "firewall-rollout-resume",
            Self::Promote => "firewall-rollout-promote",
            Self::Abort => "firewall-rollout-abort",
        }
    }
}

fn parse_action(spec: &str) -> Result<(RolloutId, Action), ApiError> {
    let usage = "rollout action path must be /firewall-rollouts/{rollout_id}:pause, :resume, \
                 :promote or :abort";
    let Some((rollout_id, verb)) = spec.rsplit_once(':') else {
        return Err(api_error(StatusCode::BAD_REQUEST, usage));
    };
    let rollout_id = uuid::Uuid::parse_str(rollout_id)
        .map(RolloutId)
        .map_err(|_| api_error(StatusCode::BAD_REQUEST, usage))?;
    let action = Action::ALL
        .into_iter()
        .find(|action| action.verb() == verb)
        .ok_or_else(|| {
            api_error(
                StatusCode::NOT_FOUND,
                format!(
                    "unknown rollout action {verb:?}; expected pause, resume, promote or abort"
                ),
            )
        })?;
    Ok((rollout_id, action))
}

/// What a phase change's audit entry needs besides its outcome.
struct AuditContext<'a> {
    actor: &'a User,
    action: Action,
    rollout_id: RolloutId,
    reason: &'a str,
}

impl AuditContext<'_> {
    fn record(&self, generation: Option<u64>, error: Option<&str>) {
        audit::record_firewall_rollout(AdminFirewallRolloutAuditEntry {
            actor: self.actor,
            action: self.action.audit_action(),
            rollout_id: &self.rollout_id.to_string(),
            reason: self.reason,
            generation,
            success: error.is_none(),
            error,
        });
    }

    fn refuse(&self, status: StatusCode, error: &str, body: serde_json::Value) -> Response {
        self.record(None, Some(error));
        (status, Json(body)).into_response()
    }
}

/// The name a refusal answers with, for callers that branch on it.
const fn refusal_name(refusal: PhaseRefusal) -> &'static str {
    match refusal {
        PhaseRefusal::Finished => "finished",
        PhaseRefusal::AlreadyPaused => "already_paused",
        PhaseRefusal::NotResumable => "not_resumable",
        PhaseRefusal::NotCanary => "not_canary",
        PhaseRefusal::Stale { .. } => "stale",
        PhaseRefusal::CanaryNotDone => "canary_not_done",
        PhaseRefusal::Superseded => "superseded",
    }
}

/// 412 only for a stale generation, which the store reports once the phase
/// allowed the change; every other refusal is the rollout's own, 409.
const fn refusal_status(refusal: PhaseRefusal) -> StatusCode {
    match refusal {
        PhaseRefusal::Stale { .. } => StatusCode::PRECONDITION_FAILED,
        _ => StatusCode::CONFLICT,
    }
}

fn change_error(audit: &AuditContext<'_>, error: ChangePhaseError) -> Response {
    match error {
        ChangePhaseError::NotFound => {
            let message = format!("no firewall rules rollout {}", audit.rollout_id);
            audit.refuse(StatusCode::NOT_FOUND, &message, json!({ "error": message }))
        }
        ChangePhaseError::Refused {
            refusal,
            phase,
            generation,
        } => {
            let message = format!("{}: {error}", refusal_name(refusal));
            audit.refuse(
                refusal_status(refusal),
                &message,
                json!({
                    "error": message,
                    "refusal": refusal_name(refusal),
                    "phase": store::rollout_phase(phase),
                    "generation": generation,
                }),
            )
        }
        ChangePhaseError::Database(err) => {
            audit.record(None, Some("the write failed"));
            db_error(err).into_response()
        }
    }
}

/// `POST /firewall-rollouts/{rollout_id}:pause`, `:resume`, `:promote` and
/// `:abort`.
pub(super) async fn dispatch_rollout_action(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Path(spec): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let (rollout_id, action) = match parse_action(&spec) {
        Ok(parsed) => parsed,
        Err(err) => return err.into_response(),
    };
    let expected_generation = match parse_if_match_generation(&headers) {
        Ok(Some(expected)) => expected,
        Ok(None) => {
            return api_error(
                StatusCode::PRECONDITION_REQUIRED,
                "If-Match is required: the rollout generation the change was decided on",
            )
            .into_response();
        }
        Err(message) => return api_error(StatusCode::BAD_REQUEST, message).into_response(),
    };
    let what = format!("rollout {}", action.verb());
    let request: ReasonRequest = match parse_json_body(&body, &what) {
        Ok(request) => request,
        Err(err) => return err.into_response(),
    };
    if !store::valid_reason(&request.reason) {
        return api_error(
            StatusCode::BAD_REQUEST,
            format!(
                "the reason must be 1 to {} characters with no NUL",
                store::REASON_MAX_CHARS
            ),
        )
        .into_response();
    }
    let audit = AuditContext {
        actor: &actor,
        action,
        rollout_id,
        reason: &request.reason,
    };
    let change = PhaseChange {
        actor: Some(actor.id),
        expected_generation,
    };
    let changed = match action {
        Action::Pause => store::pause_rollout(&state.pool, rollout_id, &change).await,
        Action::Resume => store::resume_rollout(&state.pool, rollout_id, &change).await,
        Action::Promote => store::promote_rollout(&state.pool, rollout_id, &change).await,
        Action::Abort => {
            store::abort_rollout(&state.pool, rollout_id, &change, &mut RevivingWakeup).await
        }
    };
    match changed {
        Ok(changed) => {
            audit.record(Some(changed.generation), None);
            Json(PhaseResponse {
                id: rollout_id.0,
                phase: store::rollout_phase(changed.phase),
                generation: changed.generation,
            })
            .into_response()
        }
        Err(error) => change_error(&audit, error),
    }
}

/// Queues each node's reconcile trigger with `FirewallRulesChanged`, reviving
/// a held one: nothing asks an aborted rollout's nodes again once it clears.
struct RevivingWakeup;

impl store::AbortWakeup for RevivingWakeup {
    async fn wake_all<C>(&mut self, tx: &mut C, nodes: &[NodeId]) -> Result<u64, DbError>
    where
        for<'a> &'a mut C: Executor<'a>,
    {
        enqueue_triggers_tx(
            tx,
            nodes.iter().copied(),
            ReconcileReason::FirewallRulesChanged,
        )
        .await
    }
}

#[cfg(test)]
mod tests;
