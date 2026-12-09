//! `GET /firewall-rollouts`, `/firewall-rollouts/{rollout_id}`, its
//! `/items`, and `/firewall-rules/revisions/{revision_id}`: a rollout's
//! progress out of its frozen targets, and the revisions it names. Each view
//! is one store read; none locks, writes or starts work.

use std::num::NonZeroU32;

use axum::{
    Extension, Json,
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use pplx_space_accounts::{NodeId, UserId};
use pplx_space_firewall_rules_protocol::encode_revision;
use pplx_space_firewall_rules_store::{
    self as store, ItemPhase, RevisionId, RolloutId, RolloutItem, RolloutStatus,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::super::support::{ApiError, api_error, read_db_error, require_managing_org_admin};
use super::{internal, stored_state_error};
use crate::middleware::auth::AuthUser;
use crate::routes::AppState;

#[cfg(test)]
mod tests;

/// Rollouts or items per page.
const PAGE_SIZE: NonZeroU32 = NonZeroU32::new(100).unwrap();

#[derive(Debug, Serialize)]
struct ItemCountsResponse {
    unissued: u64,
    awaiting_proof: u64,
    in_flight: u64,
    done: u64,
    failed: u64,
}

/// Skipped targets by reason. Only pending items count.
#[derive(Debug, Serialize)]
struct SkipsResponse {
    node_offline: u64,
    node_unregistered: u64,
    node_fenced: u64,
    /// Of a completed rollout's `skipped`, those with no recorded reason: it
    /// completed before reasons were recorded.
    unrecorded: u64,
}

#[derive(Debug, Serialize)]
struct RolloutResponse {
    id: uuid::Uuid,
    to_revision_id: uuid::Uuid,
    phase: &'static str,
    generation: u64,
    reason: String,
    created_at: String,
    created_by_user_id: Option<UserId>,
    updated_at: String,
    updated_by_user_id: Option<UserId>,
    finished_at: Option<String>,
    /// The rollout's items as frozen at its start: the denominator.
    targets: u64,
    items: ItemCountsResponse,
    /// Of `items.unissued` and `items.awaiting_proof`, the targets a completed
    /// rollout skipped; 0 in any other phase.
    skipped: u64,
    /// The skipped targets by reason, in any phase: while rolling, those
    /// skipped as offline so far.
    skips: SkipsResponse,
    adopted: bool,
    awaiting_promotion: bool,
}

fn rollout_response(status: &RolloutStatus) -> RolloutResponse {
    let counts = status.items;
    RolloutResponse {
        id: status.id.0,
        to_revision_id: status.to_revision_id.0,
        phase: store::rollout_phase(status.phase),
        generation: status.generation,
        reason: status.reason.clone(),
        created_at: status.created_at.to_string(),
        created_by_user_id: status.created_by_user_id,
        updated_at: status.updated_at.to_string(),
        updated_by_user_id: status.updated_by_user_id,
        finished_at: status.finished_at.map(|at| at.to_string()),
        targets: counts.targets(),
        items: ItemCountsResponse {
            unissued: counts.unissued,
            awaiting_proof: counts.awaiting_proof,
            in_flight: counts.in_flight,
            done: counts.done,
            failed: counts.failed,
        },
        skipped: status.skipped(),
        skips: SkipsResponse {
            node_offline: counts.skipped.node_offline,
            node_unregistered: counts.skipped.node_unregistered,
            node_fenced: counts.skipped.node_fenced,
            unrecorded: status.unrecorded_skips(),
        },
        adopted: status.adopted,
        awaiting_promotion: status.awaiting_promotion(),
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::routes::admin) struct ListQuery {
    /// Only canary, rolling and paused rollouts.
    #[serde(default)]
    unfinished: bool,
    after: Option<uuid::Uuid>,
}

#[derive(Debug, Serialize)]
struct RolloutPageResponse {
    rollouts: Vec<RolloutResponse>,
    /// Pass as `after` for the next page; `null` on the last page.
    next_after: Option<uuid::Uuid>,
}

/// `GET /firewall-rollouts`: rollouts newest first, a page at a time, to
/// find one by its reason when the push reply was lost.
pub(in crate::routes::admin) async fn list_rollouts(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Query(query): Query<ListQuery>,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let after = query.after.map(RolloutId);
    match store::list_rollouts(&state.pool, query.unfinished, after, PAGE_SIZE).await {
        Ok(page) => Json(RolloutPageResponse {
            rollouts: page.rollouts.iter().map(rollout_response).collect(),
            next_after: page.next_after.map(|id| id.0),
        })
        .into_response(),
        Err(error) => stored_state_error(error, read_db_error),
    }
}

fn parse_rollout_id(value: &str) -> Result<RolloutId, ApiError> {
    value.parse().map(RolloutId).map_err(|_| {
        api_error(
            StatusCode::BAD_REQUEST,
            format!("invalid rollout id {value:?}"),
        )
    })
}

fn rollout_not_found(id: RolloutId) -> Response {
    api_error(
        StatusCode::NOT_FOUND,
        format!("no firewall rules rollout {id}"),
    )
    .into_response()
}

/// `GET /firewall-rollouts/{rollout_id}`. The body's generation is what a
/// phase change names in `If-Match`. It isn't sent as an `ETag`: leasing a
/// target changes the counts but not the generation.
pub(in crate::routes::admin) async fn get_rollout(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Path(spec): Path<String>,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let id = match parse_rollout_id(&spec) {
        Ok(id) => id,
        Err(err) => return err.into_response(),
    };
    match store::read_rollout(&state.pool, id).await {
        Ok(Some(status)) => Json(rollout_response(&status)).into_response(),
        Ok(None) => rollout_not_found(id),
        Err(error) => stored_state_error(error, read_db_error),
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::routes::admin) struct ItemsQuery {
    phase: Option<String>,
    after: Option<uuid::Uuid>,
}

#[derive(Debug, Serialize)]
struct ItemPageResponse {
    items: Vec<ItemResponse>,
    /// Pass as `after` for the next page; `null` on the last page.
    next_after: Option<NodeId>,
}

#[derive(Debug, Serialize)]
struct ItemResponse {
    node_id: NodeId,
    phase: &'static str,
    attempts: u64,
    last_error: Option<String>,
    /// `null` until the rollout issues the node its assignment.
    issued: Option<IssuedResponse>,
    next_check_at: Option<String>,
    lease_expires_at: Option<String>,
    updated_at: String,
    current_assignment: Option<AssignmentResponse>,
    assignment_changed_since_issue: Option<bool>,
    evidence: Option<EvidenceResponse>,
    /// Why the rollout skipped this pending target; `null` if it didn't.
    skip: Option<SkipResponse>,
    /// The target's node now.
    node: NodeResponse,
    blocker: Option<&'static str>,
}

#[derive(Debug, Serialize)]
struct SkipResponse {
    reason: &'static str,
    skipped_at: String,
    /// For `node_offline`, since when its node had been offline.
    offline_since: Option<String>,
}

#[derive(Debug, Serialize)]
struct NodeResponse {
    registered: bool,
    fenced: bool,
    online: bool,
    /// For a registered node that isn't online, when it went offline.
    offline_since: Option<String>,
}

#[derive(Debug, Serialize)]
struct IssuedResponse {
    assignment_generation: u64,
    issued_at: String,
}

#[derive(Debug, Serialize)]
struct AssignmentResponse {
    assignment_generation: u64,
    revision_id: uuid::Uuid,
}

#[derive(Debug, Serialize)]
struct EvidenceResponse {
    accepted_round: u64,
    round_issued_at: String,
    age_seconds: i64,
    within_report_window: bool,
}

fn item_response(item: &RolloutItem) -> ItemResponse {
    ItemResponse {
        node_id: item.node_id,
        phase: item.phase.as_str(),
        attempts: item.attempts,
        last_error: item.last_error.clone(),
        issued: item.issued.map(|issued| IssuedResponse {
            assignment_generation: issued.assignment_generation,
            issued_at: issued.issued_at.to_string(),
        }),
        next_check_at: item.next_check_at.map(|at| at.to_string()),
        lease_expires_at: item.lease_expires_at.map(|at| at.to_string()),
        updated_at: item.updated_at.to_string(),
        current_assignment: item.current_assignment.map(|current| AssignmentResponse {
            assignment_generation: current.assignment_generation,
            revision_id: current.revision_id.0,
        }),
        assignment_changed_since_issue: item.assignment_changed_since_issue(),
        evidence: item.evidence.map(|evidence| EvidenceResponse {
            accepted_round: evidence.accepted_round,
            round_issued_at: evidence.round_issued_at.to_string(),
            age_seconds: evidence.age_seconds,
            within_report_window: evidence.within_report_window(),
        }),
        skip: item.skip.map(|skip| SkipResponse {
            reason: skip.reason.as_str(),
            skipped_at: skip.skipped_at.to_string(),
            offline_since: skip.offline_since.map(|at| at.to_string()),
        }),
        node: NodeResponse {
            registered: item.node.registered,
            fenced: item.node.fenced,
            online: item.node.online,
            offline_since: item.node.offline_since.map(|at| at.to_string()),
        },
        blocker: item.blocker.map(store::Blocker::as_str),
    }
}

/// `GET /firewall-rollouts/{rollout_id}/items`: its targets in node order, a
/// page at a time.
pub(in crate::routes::admin) async fn list_items(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Path(spec): Path<String>,
    Query(query): Query<ItemsQuery>,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let id = match parse_rollout_id(&spec) {
        Ok(id) => id,
        Err(err) => return err.into_response(),
    };
    let phase = match query.phase.as_deref() {
        None => None,
        Some(value) => match ItemPhase::ALL.into_iter().find(|p| p.as_str() == value) {
            Some(phase) => Some(phase),
            None => {
                return api_error(
                    StatusCode::BAD_REQUEST,
                    format!(
                        "unknown item phase {value:?}; expected pending, in_flight, done or failed"
                    ),
                )
                .into_response();
            }
        },
    };
    let after = query.after.map(NodeId::from_uuid);
    match store::list_rollout_items(&state.pool, id, phase, after, PAGE_SIZE).await {
        Ok(Some(page)) => Json(ItemPageResponse {
            items: page.items.iter().map(item_response).collect(),
            next_after: page.next_after,
        })
        .into_response(),
        Ok(None) => rollout_not_found(id),
        Err(error) => stored_state_error(error, read_db_error),
    }
}

#[derive(Debug, Serialize)]
struct RevisionResponse {
    revision_id: uuid::Uuid,
    created_at: String,
    /// The canonical document.
    revision: Box<RawValue>,
}

/// `GET /firewall-rules/revisions/{revision_id}`: any stored revision, as
/// `GET /firewall-rules` encodes the adopted one.
pub(in crate::routes::admin) async fn get_revision(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Path(spec): Path<String>,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let Ok(id) = spec.parse().map(RevisionId) else {
        return api_error(
            StatusCode::BAD_REQUEST,
            format!("invalid revision id {spec:?}"),
        )
        .into_response();
    };
    let (revision, created_at) = match store::read_revision_by_id(&state.pool, id).await {
        Ok(Some(revision)) => revision,
        Ok(None) => {
            return api_error(
                StatusCode::NOT_FOUND,
                format!("no firewall rules revision {id}"),
            )
            .into_response();
        }
        Err(error) => return stored_state_error(error, read_db_error),
    };
    match RawValue::from_string(encode_revision(&revision)) {
        Ok(revision) => Json(RevisionResponse {
            revision_id: id.0,
            created_at: created_at.to_string(),
            revision,
        })
        .into_response(),
        Err(error) => internal(&error),
    }
}
