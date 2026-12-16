//! `PUT /runtime-environments/{environment_ref}/memory`: retire or unretire an
//! environment's checkpoint memory, gated on restore-time memory-drop coverage.

use axum::{
    Extension, Json,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_postgres_pool::{Db, DbError, Tx};
use pplx_space_runtime_environment_catalog_store as catalog_store;
use pplx_space_runtime_environment_policy_store::{
    self as policy_store, PolicyChange, RuntimeEnvironmentState, SetEnvironmentMemoryError,
};
use pplx_space_sandbox_store::memory_drop::coverage::{
    COVERS_ENCRYPTED_ROWS, COVERS_NODE_HELD_ROWS, MemoryDropCoverageGroup,
    MemoryDropEndpointPolicy, coverage_groups,
};
use serde::{Deserialize, Serialize};

use super::{
    AuditContext, PopulationExecutor, QUEUE_RECONCILE_FAILED, enqueue_policy_reconcile,
    expected_generation, policy_change, policy_read_error, precondition_holds,
};
use crate::controllers::substrate::runtime_upgrade::{
    CatalogEnvironment, RecordedExecution, attribute,
};
use crate::middleware::auth::AuthUser;
use crate::models::User;
use crate::routes::AppState;
use crate::routes::admin::audit::{AdminAuditRequestEntry, record_request_with_executor};
use crate::routes::admin::support::{
    ApiError, api_error, db_error, parse_environment_ref, parse_json_body, read_db_error,
    require_managing_org_admin,
};
use crate::routes::admin::{
    AdminAuditPersisted, AdminRequestAuditContext, log_audit_persist_failure,
};

type RouteResult<T> = Result<T, Box<Response>>;

fn db_read<T>(res: Result<T, DbError>) -> RouteResult<T> {
    res.map_err(|err| Box::new(read_db_error(err)))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum MemoryAction {
    Retire,
    Unretire,
}

impl MemoryAction {
    const fn is_retire(self) -> bool {
        matches!(self, Self::Retire)
    }
    const fn requested_state(self) -> &'static str {
        if self.is_retire() {
            "memory_retired"
        } else {
            "memory_active"
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SetMemoryRequest {
    action: MemoryAction,
    reason: String,
    #[serde(default)]
    strand: bool,
}

#[derive(Debug, Serialize)]
struct SetMemoryResponse {
    generation: u64,
    environment_ref: EnvironmentReference,
    memory_retired: bool,
}

/// Counts of runnable non-already-dropped sandboxes that restore-time memory
/// drop can't convert if `environment` retires its memory now.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub(super) struct UncoveredMemoryDropCounts {
    pub(super) not_kubernetes: u64,
    pub(super) encrypted: u64,
    pub(super) node_held: u64,
    pub(super) unpinned_or_not_ready: u64,
    pub(super) unattributed: u64,
}

impl UncoveredMemoryDropCounts {
    pub(super) const fn attributed_total(&self) -> u64 {
        self.not_kubernetes + self.encrypted + self.node_held + self.unpinned_or_not_ready
    }
    pub(super) const fn total(&self) -> u64 {
        self.attributed_total() + self.unattributed
    }
    pub(super) const fn blocks_retirement(&self, strand: bool) -> bool {
        if strand {
            self.attributed_total() > 0
        } else {
            self.total() > 0
        }
    }
}

fn parse_catalog(
    rows: Vec<catalog_store::CatalogEnvironmentRow>,
) -> RouteResult<Vec<CatalogEnvironment>> {
    let parse_ref = |v: &str| -> RouteResult<EnvironmentReference> {
        v.parse().map_err(|error| {
            tracing::error!(%error, reference = v, "invalid catalog reference");
            let msg = format!("runtime_environments holds an invalid reference {v:?}: {error}");
            Box::new(api_error(StatusCode::INTERNAL_SERVER_ERROR, msg).into_response())
        })
    };
    let parse_set = |s: &[String]| s.iter().map(|e| parse_ref(e)).collect::<RouteResult<_>>();
    rows.into_iter()
        .map(|r| {
            let (reference, up, mem) = (
                parse_ref(&r.environment_ref)?,
                parse_set(&r.upgrade_edges)?,
                parse_set(&r.memory_edges)?,
            );
            Ok(CatalogEnvironment {
                reference,
                runtime: r.runtime,
                runtime_version: r.runtime_version,
                kernel_version: r.kernel_version,
                state_format_name: r.state_format_name,
                state_format_version: r.state_format_version,
                upgrade_edges: up,
                memory_edges: mem,
            })
        })
        .collect()
}

pub(super) fn classify_coverage(
    environment: EnvironmentReference,
    legacy_unbound_allowed: Option<bool>,
    catalog: &[CatalogEnvironment],
    groups: &[MemoryDropCoverageGroup],
) -> UncoveredMemoryDropCounts {
    let mut out = UncoveredMemoryDropCounts::default();
    for g in groups.iter().filter(|g| g.sandboxes > 0) {
        let attributed = g.recorded.then(|| {
            let rec = RecordedExecution::from_record(
                g.execution_metadata.as_ref(),
                g.runtime.clone(),
                g.runtime_version.clone(),
                g.state_format_name.clone(),
                g.state_format_version.clone(),
            );
            attribute(&rec, catalog, legacy_unbound_allowed)
        });
        let node_held =
            !g.needs_droppable_pin || (!g.unplaced_on_gone_node && !COVERS_NODE_HELD_ROWS);
        match attributed.flatten() {
            None => out.unattributed += g.sandboxes,
            Some(other) if other != environment => {}
            Some(_) if !g.kubernetes => out.not_kubernetes += g.sandboxes,
            Some(_) if g.encrypted && !COVERS_ENCRYPTED_ROWS => out.encrypted += g.sandboxes,
            Some(_) if node_held => out.node_held += g.sandboxes,
            Some(_) if !g.droppable_pin => out.unpinned_or_not_ready += g.sandboxes,
            Some(_) => {}
        }
    }
    out
}

#[derive(Clone, Copy)]
struct CoverageCtx {
    env: EnvironmentReference,
    strand: bool,
    boots_twins: bool,
    endpoint_policy: MemoryDropEndpointPolicy,
}

enum RetirementBlock {
    NoEdgeToDefault(EnvironmentReference),
    TemplateReleasesInUse { bound: u64, unattributed: u64 },
    Uncovered(UncoveredMemoryDropCounts),
}

fn has_edge(
    cat: &[CatalogEnvironment],
    from: EnvironmentReference,
    to: EnvironmentReference,
) -> bool {
    cat.iter().any(|e| e.reference == to)
        && cat
            .iter()
            .any(|e| e.reference == from && e.upgrade_edges.contains(&to))
}

/// First `deprecated` or `blocked` environment with `memory_retired = true`
/// that lacks a certified `upgrade_edges` entry to `default`.
pub(super) async fn memory_retired_missing_edge_to_default(
    tx: &mut Tx<'_>,
    default: EnvironmentReference,
) -> RouteResult<Option<EnvironmentReference>> {
    let retired = policy_store::memory_retired_environments(&mut *tx)
        .await
        .map_err(|err| Box::new(policy_read_error(err)))?;
    if retired.is_empty() {
        return Ok(None);
    }
    db_read(catalog_store::hold_certified_edges_shared(tx).await)?;
    let catalog = parse_catalog(db_read(
        catalog_store::unretired_environments(&mut *tx).await,
    )?)?;
    Ok(retired
        .into_iter()
        .find(|&from| !has_edge(&catalog, from, default)))
}

async fn check_coverage_with_policy(
    mut ex: impl PopulationExecutor,
    policy: &policy_store::RuntimeEnvironmentPolicy,
    ctx: CoverageCtx,
) -> RouteResult<Option<RetirementBlock>> {
    let catalog = parse_catalog(db_read(
        catalog_store::unretired_environments(ex.reborrow()).await,
    )?)?;
    if let Some(d) = policy.default_environment
        && !has_edge(&catalog, ctx.env, d)
    {
        return Ok(Some(RetirementBlock::NoEdgeToDefault(d)));
    }
    let initial = pplx_space_execution_catalog::catalog::initial_environment_reference();
    let releases =
        db_read(super::store::template_release_population(ex.reborrow(), ctx.boots_twins).await)?;
    let (mut bound, mut unattributed) = (0u64, 0u64);
    for row in releases.into_iter().filter(|row| row.in_use) {
        let n = super::count(row.template_releases);
        match super::binding(row.environment_ref.as_deref(), true, row.malformed) {
            super::Binding::Bound(env) if env == ctx.env => bound += n,
            super::Binding::Bound(_) => {}
            super::Binding::Unbound if ctx.env == initial => bound += n,
            super::Binding::Unbound | super::Binding::Unrecorded | super::Binding::Invalid => {
                unattributed += n;
            }
        }
    }
    if bound > 0 {
        return Ok(Some(RetirementBlock::TemplateReleasesInUse {
            bound,
            unattributed,
        }));
    }
    let groups = db_read(coverage_groups(ex.reborrow(), ctx.endpoint_policy).await)?;
    let uncovered = classify_coverage(ctx.env, policy.legacy_unbound_allowed, &catalog, &groups);
    if uncovered.blocks_retirement(ctx.strand) {
        return Ok(Some(RetirementBlock::Uncovered(uncovered)));
    }
    if !ctx.strand && unattributed > 0 {
        return Ok(Some(RetirementBlock::TemplateReleasesInUse {
            bound: 0,
            unattributed,
        }));
    }
    Ok(None)
}

async fn precheck_retirement_coverage(
    db: &Db,
    expected: Option<u64>,
    ctx: CoverageCtx,
) -> Option<RetirementBlock> {
    if !policy_store::memory_retirement_schema_migrated(db)
        .await
        .ok()?
    {
        return None;
    }
    let p = policy_store::get(db).await.ok()?;
    let dep = Some(&RuntimeEnvironmentState::Deprecated);
    if expected.is_some_and(|exp| p.generation != exp)
        || p.default_environment.is_none()
        || p.environments.get(&ctx.env) != dep
    {
        return None;
    }
    let block = check_coverage_with_policy(db, &p, ctx)
        .await
        .ok()
        .flatten()?;
    (policy_store::get(db).await.ok()?.generation == p.generation).then_some(block)
}

fn refuse_block(
    audit: &AuditContext<'_>,
    env: EnvironmentReference,
    b: RetirementBlock,
) -> Response {
    match b {
        RetirementBlock::NoEdgeToDefault(d) => audit.refuse(
            StatusCode::CONFLICT,
            format!("environment {env} has no certified upgrade edge to the cluster default {d} in runtime_environments"),
        ),
        RetirementBlock::TemplateReleasesInUse { bound, unattributed } => {
            let msg = if bound > 0 {
                format!("environment {env} still has {bound} template release(s) in use; move tags or disable pool configs first")
            } else {
                format!("environment {env} has {unattributed} unbound or unreadable template release(s) in use; pass strand: true to retire anyway")
            };
            audit.record(None, Some(&msg));
            let j = serde_json::json!({ "error": msg, "template_releases_in_use": { "bound": bound, "unattributed": unattributed } });
            (StatusCode::CONFLICT, Json(j)).into_response()
        }
        RetirementBlock::Uncovered(u) => {
            let msg = if u.attributed_total() == 0 {
                format!("environment {env} has {} unattributed runnable sandbox(es); pass strand: true to retire anyway", u.unattributed)
            } else {
                format!("environment {env} still has {} runnable sandbox(es) that restore-time memory drop can't convert", u.attributed_total())
            };
            audit.record(None, Some(&msg));
            (StatusCode::CONFLICT, Json(serde_json::json!({ "error": msg, "uncovered": u }))).into_response()
        }
    }
}

fn refuse_store_memory_error(
    audit: &AuditContext<'_>,
    error: SetEnvironmentMemoryError,
) -> Response {
    use SetEnvironmentMemoryError as E;
    let c409 = |m: String| audit.refuse(StatusCode::CONFLICT, m);
    match error {
        E::RetireRequiresDefault(e) => c409(format!("retiring {e} needs a cluster default")),
        E::CannotRetireDefault(e) => c409(format!("{e} is the default; rotate the default first")),
        E::BlockedCannotUnretire(e) => c409(format!("{e} is blocked; deprecate before unretiring")),
        E::RequiresDeprecated {
            environment: e,
            current,
            memory_retired,
        } => {
            let v = if memory_retired { "retire" } else { "unretire" };
            let cur = current.map_or("unset", |s| s.as_str());
            c409(format!("{e} is {cur}; only deprecated can {v} memory"))
        }
        E::UnknownState { environment: e, .. } => c409(format!("{e} has an unrecognized state")),
        e @ E::SchemaNotMigrated => audit.refuse(StatusCode::SERVICE_UNAVAILABLE, e.to_string()),
        e @ E::PolicyRowMissing => {
            tracing::error!(error = %e, "set runtime environment memory");
            audit.refuse(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
        }
        E::Database(err) => audit.fail("the write failed", db_error(err).into_response()),
    }
}

type ValidReq = (
    Option<u64>,
    EnvironmentReference,
    MemoryAction,
    bool,
    PolicyChange,
);

async fn validate_req(
    db: &Db,
    actor: &User,
    env_str: &str,
    headers: &HeaderMap,
    body: &Bytes,
) -> Result<ValidReq, ApiError> {
    require_managing_org_admin(db, actor).await?;
    let (expected, env) = (
        expected_generation(headers)?,
        parse_environment_ref(env_str)?,
    );
    let req: SetMemoryRequest = parse_json_body(body, "runtime environment memory")?;
    if req.strand && !req.action.is_retire() {
        let m = "strand applies only to action 'retire'";
        return Err(api_error(StatusCode::BAD_REQUEST, m));
    }
    Ok((
        expected,
        env,
        req.action,
        req.strand,
        policy_change(actor, req.reason)?,
    ))
}

/// Whether cold-boot restore from a `disk`-pinned `suspended` sandbox is
/// implemented in this build.
pub use crate::drain_probe::DISK_PINNED_RESTORE_SUPPORTED;

pub(in crate::routes::admin) async fn set_runtime_environment_memory(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    request_audit: Option<Extension<AdminRequestAuditContext>>,
    Path(environment_ref): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (expected, env, action, strand, change) =
        match validate_req(&state.pool, &actor, &environment_ref, &headers, &body).await {
            Ok(v) => v,
            Err(err) => return err.into_response(),
        };
    let retired = action.is_retire();
    let audit = AuditContext {
        actor: &actor,
        action: "runtime-environment-set-memory",
        environment: env,
        requested_state: action.requested_state(),
        change: &change,
        strand,
    };
    if retired {
        if let Err(err) = state
            .sandbox_controller
            .check_environment_memory_retirement()
        {
            let (status, msg) = match err {
                crate::controllers::substrate::SubstrateError::Unsupported { message } => {
                    (StatusCode::NOT_IMPLEMENTED, message)
                }
                other => (StatusCode::INTERNAL_SERVER_ERROR, other.to_string()),
            };
            return audit.refuse(status, msg);
        }
        if !state.memory_drop_enabled {
            let m = "the memory drop is disabled".into();
            return audit.refuse(StatusCode::SERVICE_UNAVAILABLE, m);
        }
        if !state.disk_pinned_restore_supported {
            let m = "cold-boot restore from a disk-pinned suspended sandbox isn't implemented yet";
            return audit.refuse(StatusCode::CONFLICT, m.into());
        }
    }
    let ctx = CoverageCtx {
        env,
        strand,
        boots_twins: state.sandbox_controller.boots_template_twins(),
        endpoint_policy: state.memory_drop_endpoint_policy,
    };
    if retired && let Some(b) = precheck_retirement_coverage(&state.pool, expected, ctx).await {
        return refuse_block(&audit, env, b);
    }
    let mut tx = match state.pool.begin().await {
        Ok(tx) => tx,
        Err(err) => return audit.fail("the write failed", db_error(err).into_response()),
    };
    let generation =
        match policy_store::set_environment_memory_retired(&mut tx, env, retired, &change).await {
            Ok(g) => g,
            Err(err) => return refuse_store_memory_error(&audit, err),
        };
    if let Some(exp) = expected.filter(|_| !precondition_holds(expected, generation)) {
        drop(tx);
        return audit.refuse_stale(exp, generation);
    }
    if retired {
        let cov = async {
            db_read(catalog_store::hold_certified_edges_shared(&mut tx).await)?;
            let p = policy_store::get(&mut tx)
                .await
                .map_err(|e| Box::new(policy_read_error(e)))?;
            check_coverage_with_policy(&mut tx, &p, ctx).await
        };
        match cov.await {
            Ok(None) => {}
            Ok(Some(b)) => {
                drop(tx);
                return refuse_block(&audit, env, b);
            }
            Err(r) => {
                drop(tx);
                return audit.fail("couldn't check restore-time memory-drop coverage", *r);
            }
        }
    }
    if let Err(err) = enqueue_policy_reconcile(&mut tx).await {
        return audit.fail(QUEUE_RECONCILE_FAILED, db_error(err).into_response());
    }
    let persisted_in_tx = if let Some(Extension(ref m)) = request_audit {
        let code = StatusCode::OK.as_u16();
        let ms = i64::try_from(m.started_at.elapsed().as_millis()).unwrap_or(i64::MAX);
        let entry = AdminAuditRequestEntry {
            id: Some(m.event_id),
            actor: &actor,
            method: &m.method,
            path: &m.path,
            status_code: code,
            duration_ms: ms,
            target: None,
        };
        if let Err(err) = record_request_with_executor(&mut tx, entry).await {
            log_audit_persist_failure(&err, &m.method, &m.path, code, "in_tx");
            drop(tx);
            let r = db_error(err).into_response();
            return audit.fail("failed to persist admin audit event", r);
        }
        true
    } else {
        false
    };
    match tx.commit().await {
        Ok(()) => {
            state.sandbox_controller.invalidate_runtime_policy_cache();
            audit.record(Some(generation), None);
            let body = SetMemoryResponse {
                generation,
                environment_ref: env,
                memory_retired: retired,
            };
            let mut resp = Json(body).into_response();
            if persisted_in_tx {
                resp.extensions_mut().insert(AdminAuditPersisted);
            }
            resp
        }
        Err(err) => {
            state.sandbox_controller.invalidate_runtime_policy_cache();
            let r = db_error(err).into_response();
            audit.fail("the commit failed; the write may have landed", r)
        }
    }
}
