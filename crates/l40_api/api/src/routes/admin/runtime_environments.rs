//! `/runtime-environments` operator surface: the cluster's execution
//! environment policy, what each node reports enforcing, and which
//! environments sandboxes and template releases are bound to.
//!
//! Every write goes through `pplx_space_runtime_environment_policy_store`,
//! which locks the policy row, enforces the rules that span writes (the
//! default stays `allowed`, blocking needs a default) and increments the
//! generation in the same transaction. This module adds two checks. A write
//! that names a generation in `If-Match` applies only at that generation. And
//! one from observed state, which the store can't make: a write that stops an
//! environment executing needs `strand: true` while work is bound to it, or
//! while a sandbox's environment can't be told. Blocking stops the blocked
//! environment; the first default stops every environment with no state.
//!
//! A write that commits also queues a `runtime-provisioning` reconcile on
//! every worker and builder ([`enqueue_policy_reconcile`]).
//!
//! A block also needs `strand: true` while an unfinished template runtime
//! upgrade campaign moves the environment's releases: blocking it mid-campaign
//! stops the releases the campaign hasn't given a twin on its target yet. As
//! for bound work, a block of an environment that already doesn't execute
//! stops nothing new and needs no `strand`, unless another policy write lands
//! while it waits, when the check runs in full. The first default needs
//! `strand: true` the same way while such a campaign moves any environment it
//! stops.
//!
//! Not yet checked: that every node can run a new default (per-node usable
//! environments are recorded, but a default change doesn't consult them yet),
//! that no unfinished template runtime upgrade campaign moves releases onto
//! the environment a block stops (a block checks a campaign's source, not its
//! target), and which nodes can't enforce a block (node status reports each
//! node's applied generation; refusing on it is a later change).

use std::collections::BTreeSet;
use std::time::Duration;

use axum::{
    Extension, Json,
    body::Bytes,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use pplx_space_accounts::{NodeId, UserId};
use pplx_space_admin_protocol::ListAdminNodesFilters;
use pplx_space_execution_spec::{EnvironmentReference, ExecutionPolicyObservation};
use pplx_space_node_model::NodeRole;
use pplx_space_postgres_pool::{DbError, DbErrorKind};
use pplx_space_runtime_environment_policy_store::{
    self as policy_store, GetPolicyError, PolicyChange, PolicyChangeReason, RecordedChange,
    RuntimeEnvironmentPolicy, RuntimeEnvironmentPolicyRecord, RuntimeEnvironmentState,
    SetDefaultError, SetEnvironmentStateError,
};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use pplx_space_runtime_upgrade_campaign_store::{self as campaign_store, CampaignId, CampaignKind};

use super::audit::{self, AdminRuntimeEnvironmentAuditEntry};
use super::node_store::{self, AdminNodeRow, AdminNodeStore};
use super::runtime_environment_store as store;
use super::runtime_upgrade_campaigns::campaign_read_error;
use super::support::{
    ApiError, api_error, db_error, format_time, parse_environment_ref, parse_if_match_generation,
    parse_json_body, read_db_error, require_managing_org_admin,
};
use super::templates::requeue_reconcile_targets_tx;
use crate::middleware::auth::AuthUser;
use crate::models::User;
use crate::reconcile_queue::{ReconcileFacet, ReconcileReason, ReconcileRef};
use crate::routes::AppState;

mod population;

pub(super) use population::get_runtime_environment_population;
use population::*;

/// Rows per `GET /runtime-environments/nodes` page, matching
/// `GET /nodes/{node_id}/sandboxes`.
const NODE_PAGE_SIZE: usize = 100;

#[derive(Debug, Serialize)]
struct RecordedChangeResponse {
    updated_at: String,
    updated_by_user_id: Option<UserId>,
    reason: String,
}

impl From<&RecordedChange> for RecordedChangeResponse {
    fn from(change: &RecordedChange) -> Self {
        Self {
            updated_at: format_time(change.updated_at),
            updated_by_user_id: change.updated_by,
            reason: change.reason.clone(),
        }
    }
}

#[derive(Debug, Serialize)]
struct EnvironmentStateResponse {
    environment_ref: EnvironmentReference,
    state: &'static str,
    executes: bool,
    is_default: bool,
    last_change: Option<RecordedChangeResponse>,
}

/// `GET /runtime-environments`.
#[derive(Debug, Serialize)]
struct PolicyResponse {
    generation: u64,
    /// `null` until a default is first set: nodes keep their configured one.
    default_environment_ref: Option<EnvironmentReference>,
    /// `null` until first set: nodes keep their configured permission.
    legacy_unbound_allowed: Option<bool>,
    /// `null` at the bootstrap generation.
    last_change: Option<RecordedChangeResponse>,
    environments: Vec<EnvironmentStateResponse>,
}

fn policy_response(record: &RuntimeEnvironmentPolicyRecord) -> PolicyResponse {
    let policy = &record.policy;
    PolicyResponse {
        generation: policy.generation,
        default_environment_ref: policy.default_environment,
        legacy_unbound_allowed: policy.legacy_unbound_allowed,
        last_change: record
            .last_change
            .as_ref()
            .map(RecordedChangeResponse::from),
        environments: policy
            .environments
            .iter()
            .map(|(environment, state)| EnvironmentStateResponse {
                environment_ref: *environment,
                state: state.as_str(),
                executes: state.executes(),
                is_default: policy.default_environment == Some(*environment),
                last_change: record
                    .environment_changes
                    .get(environment)
                    .map(RecordedChangeResponse::from),
            })
            .collect(),
    }
}

pub(super) fn policy_read_error(error: GetPolicyError) -> Response {
    match error {
        GetPolicyError::Database(err) => read_db_error(err),
        // A stored value this build can't read. The message names it; an
        // unknown state is repaired with `PUT .../{ref}/state`, the rest need
        // a cluster administrator.
        error @ (GetPolicyError::PolicyRowMissing
        | GetPolicyError::InvalidGeneration(_)
        | GetPolicyError::InvalidEnvironmentReference { .. }
        | GetPolicyError::UnknownState { .. }) => {
            tracing::error!(%error, "read runtime environment policy");
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("runtime environment policy can't be read: {error}"),
            )
            .into_response()
        }
    }
}

/// `GET /runtime-environments`: the whole policy, with who last changed each
/// row and why.
pub(super) async fn get_runtime_environments(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    match policy_store::get_record(&state.pool).await {
        Ok(record) => Json(policy_response(&record)).into_response(),
        Err(error) => policy_read_error(error),
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SetDefaultRequest {
    environment_ref: String,
    reason: String,
    /// Set the first default even though work may depend on an environment
    /// it stops (see [`AtRisk::of_first_default`]), or an unfinished template
    /// campaign moves one.
    #[serde(default)]
    strand: bool,
}

#[derive(Debug, Serialize)]
struct SetDefaultResponse {
    generation: u64,
    default_environment_ref: EnvironmentReference,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SetStateRequest {
    state: String,
    reason: String,
    /// Block even though work is still bound to the environment. Only
    /// meaningful with `state: blocked`.
    #[serde(default)]
    strand: bool,
}

#[derive(Debug, Serialize)]
struct SetStateResponse {
    generation: u64,
    environment_ref: EnvironmentReference,
    state: &'static str,
}

fn parse_state(value: &str) -> Result<RuntimeEnvironmentState, ApiError> {
    value.parse().map_err(|_| {
        let accepted = RuntimeEnvironmentState::ALL
            .map(RuntimeEnvironmentState::as_str)
            .join(", ");
        api_error(
            StatusCode::BAD_REQUEST,
            format!("unknown runtime environment state {value:?}; expected one of: {accepted}"),
        )
    })
}

fn policy_change(actor: &User, reason: String) -> Result<PolicyChange, ApiError> {
    let reason = PolicyChangeReason::new(reason)
        .map_err(|err| api_error(StatusCode::BAD_REQUEST, err.to_string()))?;
    Ok(PolicyChange {
        actor: Some(actor.id),
        reason,
    })
}

/// The generation an optional `If-Match` header names. Absent, the write is
/// unconditional.
fn expected_generation(headers: &HeaderMap) -> Result<Option<u64>, ApiError> {
    parse_if_match_generation(headers)
        .map_err(|message| api_error(StatusCode::BAD_REQUEST, message))
}

/// Whether a write that raised the policy to `generation` applied at the one
/// its `If-Match` named. The store write holds the policy row lock and adds
/// exactly one, so this compares under the lock with no second read.
fn precondition_holds(expected: Option<u64>, generation: u64) -> bool {
    expected.is_none_or(|expected| expected.checked_add(1) == Some(generation))
}

/// Whether the policy has already moved past the generation a conditional
/// write names, read before the write within `deadline`. Every write adds one,
/// so such a write can't apply, and its strand check's scan is skipped: the
/// handler then answers 412 under the lock, unless the store refuses the write
/// first. (Only a schema rollback and reapply restarts the generation, which no
/// live request spans.) A failed or timed-out read decides nothing, leaving the
/// check or the deadline-bounded lock step to answer.
async fn already_stale_within(
    pool: &sqlx::PgPool,
    expected: Option<u64>,
    deadline: &PopulationDeadline,
) -> bool {
    let Some(expected) = expected else {
        return false;
    };
    tokio::time::timeout_at(deadline.until(), policy_store::get_generation(pool))
        .await
        .ok()
        .and_then(Result::ok)
        .is_some_and(|generation| generation > expected)
}

/// The audit outcome of a write whose node reconcile enqueue failed, which
/// rolls the write back.
const QUEUE_RECONCILE_FAILED: &str =
    "couldn't queue the node reconciles; the write was rolled back";

/// What a write's audit entry needs besides its outcome.
struct AuditContext<'a> {
    actor: &'a User,
    action: &'static str,
    environment: EnvironmentReference,
    requested_state: &'static str,
    change: &'a PolicyChange,
    /// The caller waived the strand check.
    strand: bool,
}

impl AuditContext<'_> {
    fn record(&self, generation: Option<u64>, error: Option<&str>) {
        audit::record_runtime_environment(AdminRuntimeEnvironmentAuditEntry {
            actor: self.actor,
            action: self.action,
            environment_ref: &self.environment.to_string(),
            requested_state: self.requested_state,
            reason: self.change.reason.as_str(),
            strand: self.strand,
            generation,
            success: error.is_none(),
            error,
        });
    }

    /// Audit a write that failed rather than being refused, and give its
    /// response.
    fn fail(&self, what: &str, response: Response) -> Response {
        self.record(None, Some(what));
        response
    }

    /// Audit and answer a write refused because it could strand `at_risk`.
    fn refuse_strand(&self, at_risk: AtRisk) -> Response {
        let message = "this write would stop environments that work may still depend on; pass \
             strand: true to make it anyway. Sandboxes whose environment this server can't \
             tell are counted too: legacy work with no binding executes as the environment it \
             matches, and a sandbox with no observation from its node may be bound to one that stops";
        self.record(None, Some(message));
        (
            StatusCode::CONFLICT,
            Json(serde_json::json!({ "error": message, "at_risk": at_risk })),
        )
            .into_response()
    }

    /// Audit and answer a write refused because an unfinished template
    /// campaign still moves the releases of `environment`, which the write
    /// stops. `at_risk` is the work the write would also stop, if any, since
    /// the `strand: true` that overrides this refusal waives that check too.
    fn refuse_template_campaign(
        &self,
        campaign_id: CampaignId,
        environment: EnvironmentReference,
        write: StoppingWrite,
        at_risk: Option<AtRisk>,
    ) -> Response {
        // A first default the campaign waits on (its target) can't wait for
        // the campaign to complete, so the way through is keeping the source
        // executing: a state for it.
        let (stops, remedy, verb) = match write {
            StoppingWrite::Block => ("", "let it complete or abort it first".to_owned(), "block"),
            StoppingWrite::FirstDefault => (
                ", which the cluster's first default stops",
                format!(
                    "record a state for {environment} first (allowed or deprecated keeps it \
                     executing), or abort the campaign"
                ),
                "set the default",
            ),
        };
        let message = format!(
            "template runtime upgrade campaign {campaign_id} still moves environment \
             {environment}'s releases{stops}; {remedy}, or pass strand: true to {verb} \
             anyway{}",
            if at_risk.is_some() {
                ", which also stops the work at_risk counts"
            } else {
                ""
            }
        );
        self.record(None, Some(&message));
        let body = match at_risk {
            Some(at_risk) => serde_json::json!({ "error": message, "at_risk": at_risk }),
            None => serde_json::json!({ "error": message }),
        };
        (StatusCode::CONFLICT, Json(body)).into_response()
    }

    /// Audit and answer a write whose `If-Match` named a generation other than
    /// the policy's, usually one it has moved past. `generation` is the one
    /// this write raised it to.
    fn refuse_stale(&self, expected: u64, generation: u64) -> Response {
        self.refuse(
            StatusCode::PRECONDITION_FAILED,
            format!(
                "the policy is at generation {}, not {expected} as If-Match expects; \
                 read it again and retry",
                generation - 1
            ),
        )
    }

    /// Audit a refusal and answer it.
    fn refuse(&self, status: StatusCode, message: String) -> Response {
        self.record(None, Some(&message));
        api_error(status, message).into_response()
    }
}

/// Queue a whole-facet `runtime-provisioning` ref and a reconcile trigger on
/// every worker and builder in the policy write's transaction, so the enqueue
/// commits or rolls back with the write and nodes fetch the new policy within
/// trigger latency. The enqueue lives in the handlers rather than the store's
/// verbs: which nodes a change reconciles is a use-case decision, and the
/// policy store writes only the policy's tables.
///
/// A ref already queued on a node, even one backing off after failures, is
/// queued again as a new request and is due at once
/// ([`requeue_reconcile_targets_tx`]). One a node holds a claim on keeps the
/// claim and runs again once the claim is released or goes stale.
///
/// The trigger reuses `node_updated` rather than a new
/// `state_reconciliation_reason` value. A controller that decodes the reasons
/// strictly fails every claim batch holding a value it doesn't know, which
/// would stall triggers across the fleet during a rolling deploy or after a
/// rollback. Claims tolerate unknown values from this change on, so a
/// dedicated reason is safe once no controller you could roll back to
/// predates it. The reason is diagnostic only; the queued ref decides what the
/// node reconciles.
async fn enqueue_policy_reconcile(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<(), DbError> {
    requeue_reconcile_targets_tx(
        tx,
        &[ReconcileRef::full(ReconcileFacet::RuntimeProvisioning)],
        ReconcileReason::NodeUpdated,
    )
    .await
}

/// A policy write that stops environments executing, as a refusal names it.
#[derive(Clone, Copy)]
enum StoppingWrite {
    Block,
    FirstDefault,
}

/// The unfinished template campaign, and its source, that moves an
/// environment the cluster's first default `default` stops, if any. Runs on
/// the write's transaction after the store's write within `deadline`, so it
/// reads the policy as the write leaves it: every environment with no executing
/// state, other than `default`, stops.
///
/// The candidate sources are every environment a template release is bound
/// to, and every unfinished template campaign's source. Each one that stops
/// is read under the advisory lock every campaign start for it takes
/// ([`campaign_store::unfinished_from_locked`]), so none can start between the
/// read and the commit.
async fn first_default_template_campaign(
    tx: &mut sqlx::PgConnection,
    default: EnvironmentReference,
    deadline: &PopulationDeadline,
) -> Result<Option<(CampaignId, EnvironmentReference)>, Box<Response>> {
    let policy = deadline
        .run_policy(
            "reading the runtime environment policy",
            policy_store::get(&mut *tx),
        )
        .await?;
    // An environment reference that doesn't parse can't be a campaign's
    // source.
    let mut sources: BTreeSet<EnvironmentReference> = deadline
        .run_read_db(
            "listing template release environments",
            pplx_space_template_release_store::lookup::release_environments(
                &mut *tx,
                pplx_space_execution_catalog::catalog::initial_environment_reference(),
            ),
        )
        .await?
        .iter()
        .filter_map(|environment| environment.parse().ok())
        .collect();
    let campaigns =
        match tokio::time::timeout_at(deadline.until(), campaign_store::list_unfinished(&mut *tx))
            .await
        {
            Ok(Ok(campaigns)) => campaigns,
            Ok(Err(campaign_store::ReadCampaignError::Database(err))) => {
                return Err(Box::new(
                    deadline.classify_read_db("listing unfinished campaigns", err),
                ));
            }
            Ok(Err(error)) => return Err(Box::new(campaign_read_error(error))),
            Err(_) => {
                return Err(Box::new(
                    deadline.expired_response("listing unfinished campaigns"),
                ));
            }
        };
    sources.extend(
        campaigns
            .into_iter()
            .filter(|campaign| campaign.kind == CampaignKind::Templates)
            .map(|campaign| campaign.from),
    );
    for source in sources {
        let stops = source != default
            && policy
                .environments
                .get(&source)
                .is_none_or(|state| !state.executes());
        if !stops {
            continue;
        }
        if let Some(campaign_id) = deadline
            .run_write_db(
                "checking unfinished template campaigns",
                campaign_store::unfinished_from_locked(&mut *tx, CampaignKind::Templates, source),
            )
            .await?
        {
            return Ok(Some((campaign_id, source)));
        }
    }
    Ok(None)
}

/// Lock-free pre-check of `sandboxes` before `PUT /runtime-environments/default`
/// acquires the policy row lock. `Ok(Some(rows))` when no default is set yet;
/// `Ok(None)` when a default already exists (`default_environment_ref` never
/// reverts to `NULL`). Non-timeout decode errors are deferred so store refusals
/// on `set_default` still take precedence; `503` timeouts return immediately.
async fn precheck_first_default_sandboxes(
    pool: &sqlx::PgPool,
    deadline: &PopulationDeadline,
) -> Result<Option<Vec<store::SandboxPopulationRow>>, Box<Response>> {
    let existing =
        match tokio::time::timeout_at(deadline.until(), policy_store::get_default(pool)).await {
            Ok(Ok(existing)) => existing,
            Ok(Err(GetPolicyError::Database(err))) => {
                return Err(Box::new(
                    deadline.classify_read_db("reading the current default", err),
                ));
            }
            Ok(Err(error)) => return Err(Box::new(policy_read_error(error))),
            Err(_) => {
                return Err(Box::new(
                    deadline.expired_response("reading the current default"),
                ));
            }
        };
    if existing.is_some() {
        return Ok(None);
    }
    deadline.scan_sandbox_population(pool).await.map(Some)
}

/// `PUT /runtime-environments/default`: make an environment the cluster
/// default. It's recorded as `allowed` if it isn't already, and the old
/// default stays `allowed`.
pub(super) async fn set_default_runtime_environment(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let expected = match expected_generation(&headers) {
        Ok(expected) => expected,
        Err(err) => return err.into_response(),
    };
    let request: SetDefaultRequest = match parse_json_body(&body, "runtime environment default") {
        Ok(request) => request,
        Err(err) => return err.into_response(),
    };
    let environment = match parse_environment_ref(&request.environment_ref) {
        Ok(environment) => environment,
        Err(err) => return err.into_response(),
    };
    let change = match policy_change(&actor, request.reason) {
        Ok(change) => change,
        Err(err) => return err.into_response(),
    };
    set_default_within(
        &state,
        &actor,
        expected,
        environment,
        change,
        request.strand,
        POPULATION_DEADLINE,
    )
    .await
}

pub(super) async fn set_default_within(
    state: &AppState,
    actor: &User,
    expected: Option<u64>,
    environment: EnvironmentReference,
    change: PolicyChange,
    strand: bool,
    budget: Duration,
) -> Response {
    let audit = AuditContext {
        actor,
        action: "runtime-environment-set-default",
        environment,
        requested_state: RuntimeEnvironmentState::Allowed.as_str(),
        change: &change,
        strand,
    };
    let deadline = PopulationDeadline::start(budget);
    let boots_template_twins = state.sandbox_controller.boots_template_twins();

    // Scan `sandboxes` outside the policy row lock in a read-only snapshot so
    // `share_lock_default` readers never queue behind a fleet scan and
    // PostgreSQL can use parallel workers. `template_release_population` runs
    // later on the `READ COMMITTED` write transaction under `lock_generation`
    // so tags or pool configs committed while `sandboxes` was scanning still
    // gate the write.
    let precheck = if strand || already_stale_within(&state.pool, expected, &deadline).await {
        Ok(None)
    } else {
        match precheck_first_default_sandboxes(&state.pool, &deadline).await {
            Err(response) if response.status() == StatusCode::SERVICE_UNAVAILABLE => {
                return audit.fail("couldn't check what the write would stop", *response);
            }
            other => other,
        }
    };

    let mut tx = match deadline.begin_write_tx(&state.pool).await {
        Ok(tx) => tx,
        Err(response) => return audit.fail("the write failed", *response),
    };

    // Acquire the policy row lock before inspecting `get_default`, `get`, and
    // `template_release_population`, and before `set_default` mutates
    // `default_environment_ref`. Non-database decode errors on the policy stay
    // deferred until after `set_default` so the store's own refusals still take
    // precedence.
    let (first_default, at_risk) = if strand {
        (Ok(false), Ok(None))
    } else {
        match tokio::time::timeout_at(deadline.until(), policy_store::lock_generation(&mut *tx))
            .await
        {
            Err(_) => {
                drop(tx);
                return audit.fail(
                    "the write failed",
                    deadline.expired_response("locking the runtime environment policy"),
                );
            }
            Ok(Err(GetPolicyError::Database(err))) => {
                drop(tx);
                return audit.fail(
                    "the write failed",
                    deadline.classify_write_db("locking the runtime environment policy", err),
                );
            }
            Ok(Err(GetPolicyError::PolicyRowMissing)) => (Ok(false), Ok(None)),
            Ok(Err(error)) => (Err(Box::new(policy_read_error(error))), Ok(None)),
            Ok(Ok(current_generation)) => {
                match tokio::time::timeout_at(deadline.until(), policy_store::get_default(&mut *tx))
                    .await
                {
                    Err(_) => {
                        drop(tx);
                        return audit.fail(
                            "couldn't check what the write would stop",
                            deadline.expired_response("reading the current default"),
                        );
                    }
                    Ok(Err(GetPolicyError::Database(err))) => {
                        drop(tx);
                        return audit.fail(
                            "couldn't check what the write would stop",
                            deadline.classify_read_db("reading the current default", err),
                        );
                    }
                    Ok(Err(error)) => (Err(Box::new(policy_read_error(error))), Ok(None)),
                    Ok(Ok(Some(_))) => (Ok(false), Ok(None)),
                    Ok(Ok(None))
                        if expected.is_some_and(|expected| expected != current_generation) =>
                    {
                        (Ok(true), Ok(None))
                    }
                    Ok(Ok(None)) => match precheck {
                        Err(response) => (Ok(true), Err(response)),
                        Ok(None) => (Ok(true), Ok(None)),
                        Ok(Some(sandbox_rows)) => {
                            match tokio::time::timeout_at(
                                deadline.until(),
                                policy_store::get(&mut *tx),
                            )
                            .await
                            {
                                Err(_) => {
                                    drop(tx);
                                    return audit.fail(
                                        "couldn't check what the write would stop",
                                        deadline.expired_response(
                                            "reading the runtime environment policy",
                                        ),
                                    );
                                }
                                Ok(Err(GetPolicyError::Database(err))) => {
                                    drop(tx);
                                    return audit.fail(
                                        "couldn't check what the write would stop",
                                        deadline.classify_read_db(
                                            "reading the runtime environment policy",
                                            err,
                                        ),
                                    );
                                }
                                Ok(Err(error)) => {
                                    (Ok(true), Err(Box::new(policy_read_error(error))))
                                }
                                Ok(Ok(policy)) => {
                                    let template_releases = match deadline
                                        .run_read_db(
                                            "counting template releases",
                                            store::template_release_population(
                                                &mut *tx,
                                                boots_template_twins,
                                            ),
                                        )
                                        .await
                                    {
                                        Ok(rows) => rows,
                                        Err(response) => {
                                            drop(tx);
                                            return audit.fail(
                                                "couldn't check what the write would stop",
                                                *response,
                                            );
                                        }
                                    };
                                    let population =
                                        Population::from_rows(sandbox_rows, template_releases);
                                    let at_risk = Some(AtRisk::of_first_default(
                                        &population,
                                        &policy,
                                        environment,
                                    ))
                                    .filter(|at_risk| !at_risk.is_empty());
                                    (Ok(true), Ok(at_risk))
                                }
                            }
                        }
                    },
                }
            }
        }
    };

    let set_result = tokio::time::timeout_at(
        deadline.until(),
        policy_store::set_default(&mut *tx, environment, &change),
    )
    .await;
    let generation = match set_result {
        Err(_) => {
            drop(tx);
            return audit.fail(
                "the write failed",
                deadline.expired_response("writing the default runtime environment"),
            );
        }
        Ok(Ok(generation)) => generation,
        Ok(Err(SetDefaultError::Blocked(environment))) => {
            return audit.refuse(
                StatusCode::CONFLICT,
                format!(
                    "environment {environment} is blocked and can't become the default; \
                     allow it first"
                ),
            );
        }
        Ok(Err(SetDefaultError::UnknownState { environment, .. })) => {
            return audit.refuse(
                StatusCode::CONFLICT,
                format!(
                    "environment {environment} has a stored state this server doesn't \
                     recognize; set its state with PUT /runtime-environments/{environment}/state \
                     first"
                ),
            );
        }
        Ok(Err(error @ SetDefaultError::PolicyRowMissing)) => {
            tracing::error!(%error, "set runtime environment default");
            return audit.refuse(StatusCode::INTERNAL_SERVER_ERROR, error.to_string());
        }
        Ok(Err(SetDefaultError::Database(err))) => {
            return audit.fail(
                "the write failed",
                deadline.classify_write_db("writing the default runtime environment", err),
            );
        }
    };
    // After the store's own refusals, which describe the policy as it is
    // now, and before the strand check, which a stale caller would answer
    // for a policy it hasn't seen. Dropping the transaction rolls the write
    // back.
    if let Some(expected) = expected.filter(|_| !precondition_holds(expected, generation)) {
        drop(tx);
        return audit.refuse_stale(expected, generation);
    }
    let at_risk = match at_risk {
        Ok(at_risk) => at_risk,
        Err(response) => {
            drop(tx);
            return audit.fail("couldn't check what the write would stop", *response);
        }
    };
    let template_campaign = match first_default {
        Ok(true) => first_default_template_campaign(&mut tx, environment, &deadline).await,
        Ok(false) => Ok(None),
        Err(response) => Err(response),
    };
    match template_campaign {
        Ok(None) => {}
        Ok(Some((campaign_id, source))) => {
            drop(tx);
            return audit.refuse_template_campaign(
                campaign_id,
                source,
                StoppingWrite::FirstDefault,
                at_risk,
            );
        }
        Err(response) => {
            drop(tx);
            return audit.fail(
                "couldn't check for an unfinished template campaign",
                *response,
            );
        }
    }
    if let Some(at_risk) = at_risk {
        drop(tx);
        return audit.refuse_strand(at_risk);
    }
    // Enqueue goes last so a refused write doesn't do it at all, and the
    // trigger rows it locks are held only until the commit.
    if let Err(response) = deadline
        .run_write_db(
            "queueing node reconciles",
            enqueue_policy_reconcile(&mut tx),
        )
        .await
    {
        return audit.fail(QUEUE_RECONCILE_FAILED, *response);
    }
    if let Err(err) = tx.commit().await {
        let err = DbError::from(err);
        let response = if matches!(err.kind(), DbErrorKind::QueryCanceled) {
            deadline.classify_write_db("committing the policy write", err)
        } else {
            db_error(err).into_response()
        };
        return audit.fail("the commit failed; the write may have landed", response);
    }
    audit.record(Some(generation), None);
    Json(SetDefaultResponse {
        generation,
        default_environment_ref: environment,
    })
    .into_response()
}

/// Lock-free `sandboxes` scan state for `PUT /runtime-environments/{ref}/state`.
enum BlockSandboxScan {
    /// Skipped before locking because `environment` already didn't execute (or
    /// the policy would cause the store to refuse the block). If a concurrent
    /// write makes `environment` execute before `lock_generation` acquires
    /// `FOR UPDATE`, the handler drops `tx` and scans `sandboxes` once outside
    /// the policy row lock.
    DeferredUntilLock,
    Scanned(Vec<store::SandboxPopulationRow>),
}

async fn precheck_block_sandboxes(
    pool: &sqlx::PgPool,
    environment: EnvironmentReference,
    deadline: &PopulationDeadline,
) -> Result<BlockSandboxScan, Box<Response>> {
    match tokio::time::timeout_at(deadline.until(), policy_store::get(pool)).await {
        Err(_) => Err(Box::new(
            deadline.expired_response("reading the runtime environment policy"),
        )),
        Ok(Err(GetPolicyError::Database(err))) => Err(Box::new(
            deadline.classify_read_db("reading the runtime environment policy", err),
        )),
        Ok(Ok(policy)) => {
            let store_will_refuse = policy.default_environment.is_none()
                || policy.default_environment == Some(environment);
            let executes = match policy.environments.get(&environment) {
                Some(state) => state.executes(),
                None => policy.default_environment.is_none(),
            };
            if store_will_refuse || !executes {
                return Ok(BlockSandboxScan::DeferredUntilLock);
            }
            deadline
                .scan_sandbox_population(pool)
                .await
                .map(BlockSandboxScan::Scanned)
        }
        // A stored value this build can't read, possibly this environment's own
        // state row, which this write repairs. Scan `sandboxes` outside the
        // lock so a valid repair doesn't have to drop and re-lock.
        Ok(Err(error)) => {
            tracing::warn!(%error, "runtime environment policy unreadable; scanning sandboxes for block check");
            deadline
                .scan_sandbox_population(pool)
                .await
                .map(BlockSandboxScan::Scanned)
        }
    }
}

/// `PUT /runtime-environments/{environment_ref}/state`: record `allowed`,
/// `deprecated` or `blocked` for an environment.
pub(super) async fn set_runtime_environment_state(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Path(environment_ref): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let expected = match expected_generation(&headers) {
        Ok(expected) => expected,
        Err(err) => return err.into_response(),
    };
    let environment = match parse_environment_ref(&environment_ref) {
        Ok(environment) => environment,
        Err(err) => return err.into_response(),
    };
    let request: SetStateRequest = match parse_json_body(&body, "runtime environment state") {
        Ok(request) => request,
        Err(err) => return err.into_response(),
    };
    let requested = match parse_state(&request.state) {
        Ok(requested) => requested,
        Err(err) => return err.into_response(),
    };
    if request.strand && requested != RuntimeEnvironmentState::Blocked {
        return api_error(
            StatusCode::BAD_REQUEST,
            "strand applies only to state 'blocked'",
        )
        .into_response();
    }
    let change = match policy_change(&actor, request.reason) {
        Ok(change) => change,
        Err(err) => return err.into_response(),
    };
    set_state_within(
        &state,
        &actor,
        expected,
        environment,
        requested,
        change,
        request.strand,
        POPULATION_DEADLINE,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn set_state_within(
    state: &AppState,
    actor: &User,
    expected: Option<u64>,
    environment: EnvironmentReference,
    requested: RuntimeEnvironmentState,
    change: PolicyChange,
    strand: bool,
    budget: Duration,
) -> Response {
    let audit = AuditContext {
        actor,
        action: "runtime-environment-set-state",
        environment,
        requested_state: requested.as_str(),
        change: &change,
        strand,
    };
    let deadline = PopulationDeadline::start(budget);
    let boots_template_twins = state.sandbox_controller.boots_template_twins();
    let needs_block_check = requested == RuntimeEnvironmentState::Blocked
        && !strand
        && !already_stale_within(&state.pool, expected, &deadline).await;

    let mut scan_state = if needs_block_check {
        match precheck_block_sandboxes(&state.pool, environment, &deadline).await {
            Err(response) if response.status() == StatusCode::SERVICE_UNAVAILABLE => {
                return audit.fail("couldn't check what the write would stop", *response);
            }
            other => other,
        }
    } else {
        Ok(BlockSandboxScan::DeferredUntilLock)
    };

    // Acquire the policy row lock and evaluate template releases on the write
    // transaction (`READ COMMITTED`) before writing `Blocked`, so both
    // concurrent policy shifts (twin resolution under `boots_template_twins`)
    // and newly committed `template_release_tags` / `kubernetes_pool_configs`
    // rows are visible.
    // If `scan_state` deferred `sandboxes` because `environment` was stopped
    // before the lock and a concurrent write unblocked it, drop `tx` first so
    // the single `sandboxes` scan still runs outside the policy row lock.
    let (mut tx, stops_nothing_new, at_risk) = loop {
        let mut tx = match deadline.begin_write_tx(&state.pool).await {
            Ok(tx) => tx,
            Err(response) => return audit.fail("the write failed", *response),
        };
        if !needs_block_check {
            break (tx, false, Ok(None));
        }

        let current_generation = match tokio::time::timeout_at(
            deadline.until(),
            policy_store::lock_generation(&mut *tx),
        )
        .await
        {
            Err(_) => {
                drop(tx);
                return audit.fail(
                    "the write failed",
                    deadline.expired_response("locking the runtime environment policy"),
                );
            }
            Ok(Err(GetPolicyError::Database(err))) => {
                drop(tx);
                return audit.fail(
                    "the write failed",
                    deadline.classify_write_db("locking the runtime environment policy", err),
                );
            }
            Ok(Err(GetPolicyError::PolicyRowMissing)) => break (tx, false, Ok(None)),
            Ok(Err(error)) => break (tx, false, Err(Box::new(policy_read_error(error)))),
            Ok(Ok(generation)) => generation,
        };

        let (store_will_refuse, executes) = match tokio::time::timeout_at(
            deadline.until(),
            policy_store::get(&mut *tx),
        )
        .await
        {
            Err(_) => {
                drop(tx);
                return audit.fail(
                    "couldn't check what the write would stop",
                    deadline.expired_response("reading the runtime environment policy"),
                );
            }
            Ok(Err(GetPolicyError::Database(err))) => {
                drop(tx);
                return audit.fail(
                    "couldn't check what the write would stop",
                    deadline.classify_read_db("reading the runtime environment policy", err),
                );
            }
            Ok(Ok(policy)) => {
                let refuses = policy.default_environment.is_none()
                    || policy.default_environment == Some(environment);
                let executes = match policy.environments.get(&environment) {
                    Some(state) => state.executes(),
                    None => policy.default_environment.is_none(),
                };
                (refuses, executes)
            }
            Ok(Err(error)) => {
                tracing::warn!(%error, "runtime environment policy unreadable under lock; checking the block in full");
                let refuses = match tokio::time::timeout_at(
                    deadline.until(),
                    policy_store::get_default(&mut *tx),
                )
                .await
                {
                    Ok(Ok(None)) => true,
                    Ok(Ok(Some(default))) => default == environment,
                    _ => false,
                };
                (refuses, true)
            }
        };

        if store_will_refuse || expected.is_some_and(|expected| expected != current_generation) {
            break (tx, false, Ok(None));
        }
        if !executes {
            break (tx, true, Ok(None));
        }

        let sandbox_rows = match scan_state {
            Err(response) => break (tx, false, Err(response)),
            Ok(BlockSandboxScan::DeferredUntilLock) => {
                drop(tx);
                match deadline.scan_sandbox_population(&state.pool).await {
                    Ok(rows) => {
                        scan_state = Ok(BlockSandboxScan::Scanned(rows));
                        continue;
                    }
                    Err(response) => {
                        return audit.fail("couldn't check what the write would stop", *response);
                    }
                }
            }
            Ok(BlockSandboxScan::Scanned(rows)) => rows,
        };

        let template_releases = match deadline
            .run_read_db(
                "counting template releases",
                store::template_release_population(&mut *tx, boots_template_twins),
            )
            .await
        {
            Ok(rows) => rows,
            Err(response) => {
                drop(tx);
                return audit.fail("couldn't check what the write would stop", *response);
            }
        };
        let population = Population::from_rows(sandbox_rows, template_releases);
        let at_risk =
            Some(AtRisk::of_block(&population, environment)).filter(|at_risk| !at_risk.is_empty());
        break (tx, false, Ok(at_risk));
    };

    let set_result = tokio::time::timeout_at(
        deadline.until(),
        policy_store::set_environment_state(&mut *tx, environment, requested, &change),
    )
    .await;
    let generation = match set_result {
        Err(_) => {
            drop(tx);
            return audit.fail(
                "the write failed",
                deadline.expired_response("writing the runtime environment state"),
            );
        }
        Ok(Ok(generation)) => generation,
        Ok(Err(SetEnvironmentStateError::DefaultMustStayAllowed {
            environment,
            requested,
        })) => {
            return audit.refuse(
                StatusCode::CONFLICT,
                format!(
                    "environment {environment} is the cluster default and must stay \
                         allowed, not {requested}; make another environment the default first"
                ),
            );
        }
        Ok(Err(SetEnvironmentStateError::BlockRequiresDefault(environment))) => {
            return audit.refuse(
                StatusCode::CONFLICT,
                format!(
                    "blocking environment {environment} requires a cluster default; set \
                         one with PUT /runtime-environments/default first"
                ),
            );
        }
        Ok(Err(error @ SetEnvironmentStateError::PolicyRowMissing)) => {
            tracing::error!(%error, "set runtime environment state");
            return audit.refuse(StatusCode::INTERNAL_SERVER_ERROR, error.to_string());
        }
        Ok(Err(SetEnvironmentStateError::Database(err))) => {
            return audit.fail(
                "the write failed",
                deadline.classify_write_db("writing the runtime environment state", err),
            );
        }
    };

    // As for the default: after the store's refusals, before the strand check.
    if let Some(expected) = expected.filter(|_| !precondition_holds(expected, generation)) {
        drop(tx);
        return audit.refuse_stale(expected, generation);
    }
    let at_risk = match at_risk {
        Ok(at_risk) => at_risk,
        Err(response) => {
            drop(tx);
            return audit.fail("couldn't check what the write would stop", *response);
        }
    };
    // Read inside the write's transaction under the advisory lock every
    // template campaign start for this environment takes, so no campaign can
    // start between this read and the block's commit.
    let template_campaign =
        if requested == RuntimeEnvironmentState::Blocked && !strand && !stops_nothing_new {
            deadline
                .run_write_db(
                    "checking unfinished template campaigns",
                    campaign_store::unfinished_from_locked(
                        &mut *tx,
                        CampaignKind::Templates,
                        environment,
                    ),
                )
                .await
        } else {
            Ok(None)
        };
    match template_campaign {
        Ok(None) => {}
        Ok(Some(campaign_id)) => {
            drop(tx);
            return audit.refuse_template_campaign(
                campaign_id,
                environment,
                StoppingWrite::Block,
                at_risk,
            );
        }
        Err(response) => {
            drop(tx);
            return audit.fail(
                "couldn't check for an unfinished template campaign",
                *response,
            );
        }
    }
    if let Some(at_risk) = at_risk {
        drop(tx);
        return audit.refuse_strand(at_risk);
    }
    // As for the default: last before the commit.
    if let Err(response) = deadline
        .run_write_db(
            "queueing node reconciles",
            enqueue_policy_reconcile(&mut tx),
        )
        .await
    {
        return audit.fail(QUEUE_RECONCILE_FAILED, *response);
    }
    if let Err(err) = tx.commit().await {
        let err = DbError::from(err);
        let response = if matches!(err.kind(), DbErrorKind::QueryCanceled) {
            deadline.classify_write_db("committing the policy write", err)
        } else {
            db_error(err).into_response()
        };
        return audit.fail("the commit failed; the write may have landed", response);
    }
    audit.record(Some(generation), None);
    Json(SetStateResponse {
        generation,
        environment_ref: environment,
        state: requested.as_str(),
    })
    .into_response()
}

/// How a node's published execution policy compares with the cluster
/// policy. This compares content, not generations: a node that conforms
/// enforces what the current policy asks for, whichever write it applied, and
/// a node on its startup policy, which publishes no generation, is judged the
/// same way.
#[derive(Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "conformance", rename_all = "snake_case")]
enum NodePolicyConformance {
    /// The node hasn't published a readable policy, or reports it couldn't
    /// read the cluster policy it persisted (and so refuses everything).
    Unknown,
    Conforms,
    Diverges {
        /// The node resolves unbound work to a different default.
        default_differs: bool,
        /// The node executes environments the cluster policy doesn't, for
        /// example one that was blocked.
        executes_outside_policy: Vec<EnvironmentReference>,
        /// The node allows unbound legacy work the cluster revoked.
        allows_revoked_legacy_unbound: bool,
    },
}

/// A node narrows to the cluster's executing set, never widens past what its
/// build certifies, so its allowlist may be a strict subset. Until a default
/// is set the cluster asks for nothing, and every published policy conforms
/// on the default and allowlist. The rules nodes apply are in
/// `docs/execution-environments.md`, "Cluster desired policy".
fn conformance(
    policy: &RuntimeEnvironmentPolicy,
    observed: Option<&ExecutionPolicyObservation>,
) -> NodePolicyConformance {
    // A node that couldn't read the cluster policy it persisted refuses
    // everything; that's no evidence of which policy it would enforce.
    let Some(observed) = observed.filter(|observed| !observed.cluster_policy_unreadable()) else {
        return NodePolicyConformance::Unknown;
    };
    let (default_differs, executes_outside_policy) = match policy.default_environment {
        None => (false, Vec::new()),
        Some(default) => {
            let executing: BTreeSet<_> = policy.executing().collect();
            (
                observed.default_environment_reference() != Some(default),
                observed
                    .allowed_environment_references()
                    .iter()
                    .copied()
                    .filter(|environment| !executing.contains(environment))
                    .collect(),
            )
        }
    };
    // The cluster can revoke the legacy permission, never grant it, so a
    // node that refuses legacy work the cluster permits is only stricter.
    let allows_revoked_legacy_unbound =
        policy.legacy_unbound_allowed == Some(false) && observed.legacy_unbound_allowed();
    if !default_differs && executes_outside_policy.is_empty() && !allows_revoked_legacy_unbound {
        return NodePolicyConformance::Conforms;
    }
    NodePolicyConformance::Diverges {
        default_differs,
        executes_outside_policy,
        allows_revoked_legacy_unbound,
    }
}

#[derive(Debug, Serialize)]
struct NodeRuntimePolicyStatus {
    node_id: NodeId,
    name: Option<String>,
    role: NodeRole,
    substrate_node_id: Option<String>,
    /// Whether the node's status snapshot is within its `stale_after`.
    /// `null` when the node has never reported status. A stale node's
    /// conformance describes what it last published, not what it runs now.
    status_fresh: Option<bool>,
    /// Control-plane receipt time of the published policy.
    policy_received_at: Option<String>,
    /// The policy the node reports enforcing.
    enforced: Option<ExecutionPolicyObservation>,
    /// The cluster policy generation the node reports applying. `null` for a
    /// node enforcing its startup policy only (an older build, or the cluster
    /// serving no policy), or one that couldn't read the policy it persisted.
    applied_generation: Option<u64>,
    /// Whether `applied_generation` is the generation compared with. A node
    /// behind can still conform, when nothing it would change has changed.
    applied_current: Option<bool>,
    #[serde(flatten)]
    conformance: NodePolicyConformance,
}

#[derive(Debug, Serialize)]
struct NodeRuntimePolicyPage {
    /// The cluster policy each node was compared with.
    generation: u64,
    default_environment_ref: Option<EnvironmentReference>,
    nodes: Vec<NodeRuntimePolicyStatus>,
    /// Pass as `after` for the next page; `null` on the last page.
    next_after: Option<NodeId>,
}

#[derive(Debug, Deserialize)]
pub(super) struct NodeRuntimePolicyQuery {
    after: Option<NodeId>,
}

/// A snapshot is stale from `stale_after` on, as the node listing's `stale`
/// flag counts it.
fn status_fresh(stale_after: OffsetDateTime, now: OffsetDateTime) -> bool {
    stale_after > now
}

fn node_status(
    policy: &RuntimeEnvironmentPolicy,
    row: AdminNodeRow,
    now: OffsetDateTime,
) -> NodeRuntimePolicyStatus {
    let enforced = node_store::execution_policy(&row);
    let applied_generation = enforced
        .as_ref()
        .and_then(|(policy, _)| policy.applied_generation());
    NodeRuntimePolicyStatus {
        node_id: row.id,
        name: row.name,
        role: row.role,
        substrate_node_id: row.substrate_node_id,
        status_fresh: row
            .status_stale_after
            .map(|stale_after| status_fresh(stale_after, now)),
        policy_received_at: enforced
            .as_ref()
            .and_then(|(_, received_at)| *received_at)
            .map(format_time),
        conformance: conformance(policy, enforced.as_ref().map(|(policy, _)| policy)),
        enforced: enforced.map(|(policy, _)| policy),
        applied_generation,
        applied_current: applied_generation.map(|applied| applied == policy.generation),
    }
}

/// The page of `rows` after `after`, in node id order, and the cursor for
/// the next page when one follows.
fn node_page(
    mut rows: Vec<AdminNodeRow>,
    after: Option<NodeId>,
) -> (Vec<AdminNodeRow>, Option<NodeId>) {
    rows.sort_unstable_by_key(|row| row.id);
    rows.retain(|row| after.is_none_or(|after| row.id > after));
    let next_after = if rows.len() > NODE_PAGE_SIZE {
        rows.truncate(NODE_PAGE_SIZE);
        rows.last().map(|row| row.id)
    } else {
        None
    };
    (rows, next_after)
}

/// `GET /runtime-environments/nodes`: each node's published execution
/// policy and how it compares with the cluster policy, a page at a time in
/// node id order.
///
/// Reads the admin node listing, which already joins the Direct-only node
/// table for names and soft deletion, and pages it here: shared code reads
/// that table only through an existing query (`controllers/substrate/AGENTS.md`).
/// That costs one full node listing per page, the same read `list-nodes`
/// makes without occupancy counts.
pub(super) async fn list_runtime_environment_nodes(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Query(query): Query<NodeRuntimePolicyQuery>,
) -> Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let policy = match policy_store::get(&state.pool).await {
        Ok(policy) => policy,
        Err(error) => return policy_read_error(error),
    };
    let rows = match AdminNodeStore::new(state.pool.clone())
        .list(&ListAdminNodesFilters::default())
        .await
    {
        Ok(rows) => rows,
        Err(err) => return read_db_error(err),
    };
    let (rows, next_after) = node_page(rows, query.after);
    let now = OffsetDateTime::now_utc();
    Json(NodeRuntimePolicyPage {
        generation: policy.generation,
        default_environment_ref: policy.default_environment,
        nodes: rows
            .into_iter()
            .map(|row| node_status(&policy, row, now))
            .collect(),
        next_after,
    })
    .into_response()
}

#[cfg(test)]
mod tests;
