//! Postgres-backed tests that drive `apply_drain_action` end to end.
//!
//! Every other test on this handler calls a pure helper. That is deliberate —
//! eight values were found mutation-silent inline and extracted into named,
//! tested functions — but it closed each instance and none of the class. What
//! it left uncovered, until this module, was the *wiring*: which helper feeds
//! which argument, what the call site does with the result, and in what order
//! the guards run. Those mutations survive the entire pure-function suite:
//!
//! - inverting the inversion **at the composition** rather than inside
//!   `persisted_decrement_capacity`,
//! - widening the `transition_starts_a_drain` gate at the call site,
//! - dropping the action gate on the written mode,
//! - passing `None` as `phase_after`'s current phase.
//!
//! Each is a silent data defect: a reverted blue-green shrink, a forced drain
//! presenting as gentle one step from ASG termination, a 503 promising a repair
//! nothing will perform. This module asserts them against a real row.
//!
//! Every test runs against a Kubernetes substrate whose API client refuses
//! every request ([`kubernetes_state`]). A Direct substrate would answer 501
//! before the row is read, so the handler's transition logic would never run.
//! The 409 paths return before the substrate call. The paths that reach
//! `converge_substrate_schedulability` fail there deterministically *after*
//! committing — a `managed_by = 'space'` row for want of a `node_k8s` join, a
//! Kubernetes row because the client refuses the patch — which is what lets the
//! committed columns be asserted without a working API server.

use axum::Extension;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use pplx_space_accounts::{NodeId, SandboxOwnerSource, UserId};
use pplx_space_accounts_store::clusters::cluster_managing_org_id;
use pplx_space_admin_protocol::DrainRequest;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_node_api_sim::{ScriptedWorker, ScriptedWorkerConfig, start_scripted_worker};
use pplx_space_node_model::{NodeDrainMode, NodeRole, SubstrateKind};
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_node_registration_store::direct::{AdminNodeRow, admin_node};
use pplx_space_node_registration_store::drain_v2::{StoredV2Pending, StoredV2Report, StoredV2Wait};
use pplx_space_node_registration_store::drain_write::{DrainColumnsUpdate, update_drain_columns};
use pplx_space_node_status_store::upsert_from_publish;
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_sandbox_store::delete::delete_with_dependents;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::Value;
use sqlx::PgPool;
use time::OffsetDateTime;

use super::tests::{
    V2Drain, advance_v2_to_drained, enter_direct_test_process, finish_v2_cancel, fresh_publication,
    register_k8s, sandbox_on_node, seed_v2_drain,
};
use super::{DrainAction, DrainPreviewError, V2DrainPreview, V2DrainProbe, apply_drain_action};
use crate::controllers::sandbox::SandboxController;
use crate::controllers::substrate::Substrate;
use crate::controllers::substrate::kubernetes::test_fixtures::{
    node_api_pod_on_node, substrate_with_store_and_client,
    substrate_with_store_client_proxy_port_and_pods,
};
use crate::middleware::auth::AuthUser;
use crate::models::User;
use crate::routes::AppState;
use crate::user_role::UserRole;

/// `AppState` on a Kubernetes substrate whose API client fails every request.
///
/// `AppState::from_pool` picks its substrate from the process environment, so
/// each test runs in a child process pinned to Direct (see
/// [`super::tests::enter_direct_test_process`]) and swaps this substrate in.
async fn kubernetes_state(pool: &PgPool) -> TestResult<AppState> {
    let mut state = crate::routes::test_app_state_from_pool(pool.clone()).await?;
    // `from_pool` reads `SPACE_DRAIN_V2_ENABLED` from the process: pin it
    // off, and let each test that needs drain v2 turn it on.
    state.drain_v2_enabled = false;
    state.sandbox_controller = SandboxController::new(Substrate::from_kubernetes(
        substrate_with_store_and_client(pool.clone(), unreachable_kube_client()),
    ));
    state.v2_drain_probe = std::sync::Arc::new(NoPreview);
    Ok(state)
}

/// A Kubernetes API client that fails every request.
fn unreachable_kube_client() -> kube::Client {
    use axum::http::{Request, Response};
    use kube::client::{Body, ClientBuilder};

    ClientBuilder::new(
        tower::service_fn(|_req: Request<Body>| async {
            Err::<Response<Body>, Box<dyn std::error::Error + Send + Sync>>(
                "drain_handler_tests: no Kubernetes API server is reachable".into(),
            )
        }),
        "space",
    )
    .build()
}

/// A [`V2DrainProbe`] that answers every preview unreachable: no admin
/// action asks the node anything.
struct NoPreview;

impl V2DrainProbe for NoPreview {
    fn preview<'a>(
        &'a self,
        _substrate: &'a crate::controllers::substrate::Substrate,
        _target: &'a crate::controllers::substrate::OwnedNodeApiTarget,
    ) -> V2DrainPreview<'a> {
        Box::pin(std::future::ready(Err(DrainPreviewError::Unreachable(
            "no preview is scripted".into(),
        ))))
    }
}

/// An actor the admin authz accepts.
///
/// `require_managing_org_admin` reads only `role` and `org_id` off the struct
/// and compares the latter to `clusters.managing_org_id`, so this needs no
/// `users` row — just the cluster's own org id.
async fn managing_org_admin(pool: &PgPool) -> TestResult<User> {
    let org_id = cluster_managing_org_id(pool).await?;
    Ok(User {
        id: UserId::new(),
        email: "drain-handler-tests@example.invalid".to_string(),
        password_hash: String::new(),
        display_name: "drain handler tests".to_string(),
        org_id,
        role: UserRole::OrganizationAdmin,
        owner_source: SandboxOwnerSource::Local,
        created_at: OffsetDateTime::UNIX_EPOCH,
        updated_at: OffsetDateTime::UNIX_EPOCH,
    })
}

/// A node with the drain columns set as a prior `:drain` would have left them:
/// registered, then drained in `drain_phase` with `drain_mode` by the drain
/// write the handler makes.
///
/// `managed_by = 'space'` so the substrate patch fails deterministically after
/// the commit — see the module docs. `drain_started_at` is the seed's
/// transaction time, so a re-stamp by the handler's later one is detectable.
async fn insert_node(
    pool: &PgPool,
    drain_phase: Option<&'static str>,
    drain_mode: Option<&str>,
    replace_after_terminate: bool,
) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    register_node(
        pool,
        node_id,
        &RegistryNodeWrite {
            address: Some("10.0.0.44"),
            role: NodeRole::Worker,
            managed_by: SubstrateKind::Space,
            state: Some("registered"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    let written = update_drain_columns(
        pool,
        node_id,
        DrainColumnsUpdate {
            phase: drain_phase,
            set_started_at: drain_phase.is_some(),
            clear_started_at: false,
            terminate_decrement_capacity: Some(!replace_after_terminate),
            drain_mode: drain_mode.map(NodeDrainMode::parse).transpose()?,
        },
    )
    .await?;
    if !written {
        return Err(format!("node {node_id}'s drain columns weren't written").into());
    }
    Ok(node_id)
}

#[derive(Debug, PartialEq, Eq)]
struct DrainColumns {
    phase: Option<String>,
    mode: Option<String>,
    started_at: Option<OffsetDateTime>,
    decrement_capacity: bool,
}

/// The node's admin row; a missing `nodes` row is an error.
async fn node_row(pool: &PgPool, node_id: NodeId) -> TestResult<AdminNodeRow<Value, Value>> {
    Ok(admin_node(pool, node_id).await?.ok_or("no nodes row")?)
}

async fn drain_columns(pool: &PgPool, node_id: NodeId) -> TestResult<DrainColumns> {
    let node = node_row(pool, node_id).await?;
    Ok(DrainColumns {
        phase: node.drain_phase,
        mode: node.drain_mode,
        started_at: node.drain_started_at,
        decrement_capacity: node.terminate_decrement_capacity,
    })
}

async fn post_drain_response(
    state: &AppState,
    actor: &User,
    node_id: NodeId,
    action: DrainAction,
    request: DrainRequest,
) -> TestResult<(StatusCode, serde_json::Value)> {
    let response = apply_drain_action(
        State(state.clone()),
        Extension(AuthUser(actor.clone())),
        node_id,
        action,
        request,
    )
    .await
    .into_response();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024).await?;
    Ok((status, serde_json::from_slice(&bytes)?))
}

async fn post_drain(
    state: &AppState,
    actor: &User,
    node_id: NodeId,
    action: DrainAction,
    request: DrainRequest,
) -> StatusCode {
    apply_drain_action(
        State(state.clone()),
        Extension(AuthUser(actor.clone())),
        node_id,
        action,
        request,
    )
    .await
    .into_response()
    .status()
}

/// Overwrite `node_id`'s `drain_mode` with `token`, a mode a newer release
/// writes and this build can't parse, as a rollback leaves it behind. No
/// writer of this build can: every one binds a parsed `NodeDrainMode`.
async fn newer_drain_mode(pool: &PgPool, node_id: NodeId, token: &str) -> TestResult {
    let written = sqlx::query(sql!("UPDATE nodes SET drain_mode = $2 WHERE id = $1"))
        .bind(node_id)
        .bind(token)
        .execute(pool)
        .await?
        .rows_affected();
    if written != 1 {
        return Err(format!("node {node_id}'s mode wasn't written").into());
    }
    Ok(())
}

/// Overwrite `node_id`'s drain engine and status with `engine` and `status`,
/// a drain a newer release wrote under an engine this build doesn't know or
/// in a status shape it doesn't read, as a rollback leaves it behind. No
/// writer of this build can: each binds a `NodeDrainEngine` and builds the
/// status from `StoredV2Status`'s keys.
async fn newer_drain_engine(
    pool: &PgPool,
    node_id: NodeId,
    engine: &str,
    status: &serde_json::Value,
) -> TestResult {
    let written = sqlx::query(sql!(
        "UPDATE nodes SET drain_engine = $2, drain_status = $3 WHERE id = $1"
    ))
    .bind(node_id)
    .bind(engine)
    .bind(status)
    .execute(pool)
    .await?
    .rows_affected();
    if written != 1 {
        return Err(format!("node {node_id}'s engine wasn't written").into());
    }
    Ok(())
}

/// A same-mode repeat must forward the transition's `None`, not the request's
/// mode, so an unparseable `drain_mode` survives untouched.
///
/// The composition under test is one argument: the handler's in-flight arm
/// passes `DrainTransition::UpdateInFlightDrain(mode)` straight through, and
/// `mode` is `None` on a re-assert. Passing `requested_mode` there instead
/// type-checks, and every existing test stays green — the validator test asserts
/// the transition is `UpdateInFlightDrain(None)`, the store test asserts the
/// store honors `None`, and nothing joined the two.
///
/// The live effect of that mutation is a silent downgrade of the most dangerous
/// column on the row. A node whose `drain_mode` holds a token this build cannot
/// parse — a newer pod's during a rollout, the column has no `CHECK` — meets a
/// bodiless repeat. `from_column_str` resolves the stored token to `Gentle`, the
/// request is also gentle, so this is the same-mode arm; writing the request's
/// `Gentle` would normalize the column to `'gentle'` and disarm a drain the
/// writing pod treats as destructive. Answering 200 while doing it.
///
/// `'forced_fast'` stands in for that token: reachable, not hypothetical, since
/// nothing constrains the column's domain in SQL.
#[tokio::test(flavor = "current_thread")]
async fn a_same_mode_repeat_leaves_an_unparseable_mode_alone() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let node_id = insert_node(&db.pool, Some("draining"), Some("gentle"), false).await?;
    newer_drain_mode(&db.pool, node_id, "forced_fast").await?;

    let before = drain_columns(&db.pool, node_id).await?;
    assert_eq!(
        before.mode.as_deref(),
        Some("forced_fast"),
        "the fixture must actually hold an unparseable token, or the assertion \
         below passes on a column that was never at risk"
    );

    // Bodiless: `mode` defaults to gentle, which is what the unparseable column
    // also resolves to — so this reaches the same-mode arm rather than the
    // escalation arm. (An explicit `--forced` here would be a *legitimate*
    // escalation and would normalize the column on purpose.)
    let status = post_drain(
        &state,
        &actor,
        node_id,
        DrainAction::Drain,
        DrainRequest::default(),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "the row is `managed_by = 'space'`, so the substrate patch fails after \
         the commit — which is what lets the committed columns be read below"
    );

    let after = drain_columns(&db.pool, node_id).await?;
    assert_eq!(
        after.mode.as_deref(),
        Some("forced_fast"),
        "a same-mode repeat must not rewrite the mode column; normalizing it to \
         'gentle' would silently disarm a drain another build considers forced"
    );
    assert_eq!(
        after.phase.as_deref(),
        Some("draining"),
        "and the drain itself is untouched"
    );
    assert_eq!(after.started_at, before.started_at, "including its age");
    Ok(())
}

/// A fresh `:drain --no-replace-after-terminate` must persist
/// `terminate_decrement_capacity = true`.
///
/// This is the composition, not the helper: `persisted_decrement_capacity` has
/// its own test, and inverting the `!` *at the call site* survived it. The
/// column is what the drained-node terminator passes to ASG
/// `TerminateInstanceInAutoScalingGroup` as `ShouldDecrementDesiredCapacity`, so
/// getting it backwards means every instance a monotonic shrink terminates is
/// auto-replaced and the source MNG never shrinks — first visible hours later as
/// `source_desired` rising.
///
/// Both request shapes are driven, so the assertion cannot be satisfied by a
/// constant.
#[tokio::test(flavor = "current_thread")]
async fn a_fresh_drain_persists_the_requested_replacement_intent() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;

    for replace_after_terminate in [true, false] {
        // Seed the *opposite* stored value, so a write that never happened is
        // distinguishable from one that wrote the right thing.
        let node_id = insert_node(&db.pool, None, None, !replace_after_terminate).await?;
        let status = post_drain(
            &state,
            &actor,
            node_id,
            DrainAction::Drain,
            DrainRequest {
                replace_after_terminate: Some(replace_after_terminate),
                mode: NodeDrainMode::Forced,
                ..DrainRequest::default()
            },
        )
        .await;
        // 503: the DB transaction committed, then the substrate patch failed for
        // want of a `node_k8s` row. The commit is what this test is about.
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "expected a post-commit 503"
        );

        let after = drain_columns(&db.pool, node_id).await?;
        assert_eq!(
            after.decrement_capacity, !replace_after_terminate,
            "replace_after_terminate={replace_after_terminate}: the column is the \
             inverse of the request field"
        );
        assert_eq!(after.phase.as_deref(), Some("draining"));
        assert_eq!(after.mode.as_deref(), Some("forced"));
        assert!(after.started_at.is_some(), "a fresh drain stamps its start");
    }
    Ok(())
}

/// `:terminate` must not write the drain columns.
///
/// Two mutations that survive the pure-function suite land here: widening
/// `transition_starts_a_drain`'s gate at the call site makes `:terminate` write
/// `terminate_decrement_capacity`, and dropping the action gate on
/// `requested_mode` makes it write `drain_mode = 'gentle'` through
/// `COALESCE($6, drain_mode)`.
///
/// The second is the worse one: the user-API drain gates and the reconciler both
/// re-read `drain_mode`, so a node one step from ASG termination would present
/// as gentle and reopen user calls against whatever is still attached to it.
#[tokio::test(flavor = "current_thread")]
async fn terminate_does_not_rewrite_the_drains_own_columns() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;

    // A forced drain that reached `drained`, started with
    // `--no-replace-after-terminate` — the blue-green shrink shape.
    let node_id = insert_node(&db.pool, Some("drained"), Some("forced"), false).await?;
    let before = drain_columns(&db.pool, node_id).await?;
    assert!(before.decrement_capacity, "fixture is a monotonic shrink");

    let status = post_drain(
        &state,
        &actor,
        node_id,
        DrainAction::Terminate,
        // The defaulted body every non-`:drain` action arrives with. Its `mode`
        // is `gentle` and its `replace_after_terminate` is `None` — neither
        // chosen by anyone, and neither may reach the row.
        DrainRequest::default(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "`:terminate` patches no substrate");

    let after = drain_columns(&db.pool, node_id).await?;
    assert_eq!(
        after.mode.as_deref(),
        Some("forced"),
        "the mode must survive: a `gentle` here reopens the user-API gates on a \
         node about to be terminated"
    );
    assert!(
        after.decrement_capacity,
        "the replacement intent must survive, or the ASG auto-replaces the \
         instance this terminate is shrinking away"
    );
    assert_eq!(after.started_at, before.started_at);
    assert_eq!(after.phase.as_deref(), Some("terminating"));
    // The guard must count target-only ownership through the handler, not
    // only through the store's occupancy helper. No Kubernetes action is
    // reachable on this refusal, so a real cluster adds no evidence.
    let held = insert_node(&db.pool, Some("drained"), Some("forced"), false).await?;
    super::super::node_store::terminate_gate_agreement_tests::insert_target_pinned(
        &db.pool,
        held.as_uuid(),
        "suspending",
        None,
    )
    .await?;
    let held_before = drain_columns(&db.pool, held).await?;
    let (status, body) = post_drain_response(
        &state,
        &actor,
        held,
        DrainAction::Terminate,
        DrainRequest::default(),
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["sandboxes_active"], 0);
    assert_eq!(body["sandboxes_drain_blockers"], 1);
    assert_eq!(body["sandboxes_local_snapshots"], 1);
    assert_eq!(drain_columns(&db.pool, held).await?, held_before);
    Ok(())
}

/// The escalation commits `forced` and keeps everything that describes the
/// drain it is escalating.
///
/// The whole edge, through the handler: the mode matrix, the replacement-intent
/// check, the write, and the phase the row is left in.
#[tokio::test(flavor = "current_thread")]
async fn escalating_commits_the_mode_and_keeps_the_drain() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;

    let node_id = insert_node(&db.pool, Some("draining"), Some("gentle"), false).await?;
    let before = drain_columns(&db.pool, node_id).await?;

    let status = post_drain(
        &state,
        &actor,
        node_id,
        DrainAction::Drain,
        DrainRequest {
            // Omitted, which is what `space-admin-cli drain-node --forced` sends.
            replace_after_terminate: None,
            mode: NodeDrainMode::Forced,
            ..DrainRequest::default()
        },
    )
    .await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "expected a post-commit 503"
    );

    let after = drain_columns(&db.pool, node_id).await?;
    assert_eq!(after.mode.as_deref(), Some("forced"));
    assert_eq!(
        after.started_at, before.started_at,
        "an escalation must not restart the drain's clock"
    );
    assert_eq!(
        after.decrement_capacity, before.decrement_capacity,
        "and must not touch the replacement intent"
    );
    assert_eq!(after.phase.as_deref(), Some("draining"));
    Ok(())
}

/// `require_undrained` refuses the request an orchestrator would otherwise
/// turn into an escalation, and still starts a drain on an undrained node.
///
/// The refused node is the destructive case: a human's gentle drain started
/// with `--no-replace-after-terminate`, met by a forced `:drain` whose
/// replacement intent agrees. Without the precondition that request passes the
/// mode matrix and the intent check and escalates the drain.
#[tokio::test(flavor = "current_thread")]
async fn require_undrained_refuses_an_existing_drain_and_starts_a_new_one() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let start_only = || DrainRequest {
        replace_after_terminate: Some(false),
        mode: NodeDrainMode::Forced,
        require_undrained: true,
        engine: None,
        hold_seconds: None,
    };

    // A gentle drain whose stored intent agrees with the posted `false`.
    let draining = insert_node(&db.pool, Some("draining"), Some("gentle"), false).await?;
    let before = drain_columns(&db.pool, draining).await?;
    let (status, body) =
        post_drain_response(&state, &actor, draining, DrainAction::Drain, start_only()).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["current_drain_phase"], "draining");
    assert_eq!(
        drain_columns(&db.pool, draining).await?,
        before,
        "a refused start-only request must write nothing"
    );

    // Without the precondition the same request escalates, so the refusal
    // above is the precondition's and not some other guard's.
    let control = insert_node(&db.pool, Some("draining"), Some("gentle"), false).await?;
    let status = post_drain(
        &state,
        &actor,
        control,
        DrainAction::Drain,
        DrainRequest {
            require_undrained: false,
            ..start_only()
        },
    )
    .await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "expected a post-commit 503"
    );
    assert_eq!(
        drain_columns(&db.pool, control).await?.mode.as_deref(),
        Some("forced")
    );

    // An undrained node still drains.
    let fresh = insert_node(&db.pool, None, None, false).await?;
    let status = post_drain(&state, &actor, fresh, DrainAction::Drain, start_only()).await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "expected a post-commit 503"
    );
    let after = drain_columns(&db.pool, fresh).await?;
    assert_eq!(after.phase.as_deref(), Some("draining"));
    assert_eq!(after.mode.as_deref(), Some("forced"));
    Ok(())
}

/// A `:drain` carrying a `replace_after_terminate` that disagrees with the drain
/// in flight is refused, and nothing is written.
///
/// The guard is gated on the transition, and running it on the drain-*starting*
/// edge would 409 fresh drains — so both halves are driven here: the refusal on
/// the in-flight edge, and a fresh drain of a node carrying a previous drain's
/// intent, which must still be accepted.
#[tokio::test(flavor = "current_thread")]
async fn a_disagreeing_replacement_intent_is_refused_only_in_flight() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;

    // In flight, started with `--no-replace-after-terminate`. A request asking
    // to auto-replace disagrees.
    let in_flight = insert_node(&db.pool, Some("draining"), Some("gentle"), false).await?;
    let before = drain_columns(&db.pool, in_flight).await?;
    let status = post_drain(
        &state,
        &actor,
        in_flight,
        DrainAction::Drain,
        DrainRequest {
            replace_after_terminate: Some(true),
            mode: NodeDrainMode::Forced,
            ..DrainRequest::default()
        },
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        drain_columns(&db.pool, in_flight).await?,
        before,
        "a refused request must write nothing at all, mode included"
    );

    // Undrained, but still carrying the previous drain's intent — the column is
    // NOT NULL and `:undrain` does not clear it. A fresh drain must not be
    // refused for disagreeing with a drain that no longer exists.
    let undrained = insert_node(&db.pool, None, None, false).await?;
    let status = post_drain(
        &state,
        &actor,
        undrained,
        DrainAction::Drain,
        DrainRequest {
            replace_after_terminate: Some(true),
            mode: NodeDrainMode::Forced,
            ..DrainRequest::default()
        },
    )
    .await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "a fresh drain must be accepted despite the stale intent column"
    );
    assert!(
        !drain_columns(&db.pool, undrained).await?.decrement_capacity,
        "and must persist its own intent"
    );
    Ok(())
}

/// Downgrading a forced drain in place is refused, and the phase table's own
/// edges still answer 409 where they did.
#[tokio::test(flavor = "current_thread")]
async fn the_refusals_reach_the_response_and_write_nothing() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;

    // forced -> gentle in place.
    let forced = insert_node(&db.pool, Some("draining"), Some("forced"), true).await?;
    let before = drain_columns(&db.pool, forced).await?;
    assert_eq!(
        post_drain(
            &state,
            &actor,
            forced,
            DrainAction::Drain,
            DrainRequest::default(),
        )
        .await,
        StatusCode::CONFLICT
    );
    assert_eq!(drain_columns(&db.pool, forced).await?, before);

    // `:drain` on a node past `draining` is still a phase conflict.
    for phase in ["drained", "terminating"] {
        let node_id = insert_node(&db.pool, Some(phase), Some("forced"), true).await?;
        let before = drain_columns(&db.pool, node_id).await?;
        assert_eq!(
            post_drain(
                &state,
                &actor,
                node_id,
                DrainAction::Drain,
                DrainRequest {
                    replace_after_terminate: None,
                    mode: NodeDrainMode::Forced,
                    ..DrainRequest::default()
                },
            )
            .await,
            StatusCode::CONFLICT,
            "{phase}: re-draining a node past draining is a conflict"
        );
        assert_eq!(drain_columns(&db.pool, node_id).await?, before);
    }
    Ok(())
}

/// A 503 on a `draining` node must promise the retry the reconciler will
/// actually perform — and that promise is computed from the phase the row is
/// left in, which for a cordon-only request is the phase it already had.
///
/// The composition this pins: `phase_after`'s second argument. The helper has
/// its own test, but passing `None` there — a plausible simplification, since
/// three of its four arms ignore it — survived every other test in the crate.
/// Under that mutation `:cordon` on a draining node whose kube patch fails
/// answers `reconciler_will_retry: false`, telling the operator to intervene by
/// hand on the one edge where the reconciler re-cordons every tick.
///
/// Driven against a `managed_by = 'k8s'` row on purpose: a direct-managed one
/// answers `false` whatever the phase, so it could not tell a correct hint from
/// one computed off the wrong phase.
#[tokio::test(flavor = "current_thread")]
async fn a_cordon_on_a_draining_node_promises_the_retry_the_reconciler_performs() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let node_id = insert_k8s_node(
        &db.pool,
        Drain::V1 {
            phase: "draining",
            mode: NodeDrainMode::Gentle,
        },
    )
    .await?;

    let (status, body) = post_drain_response(
        &state,
        &actor,
        node_id,
        DrainAction::Cordon,
        DrainRequest::default(),
    )
    .await?;

    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "no apiserver in a unit test, so the cordon patch fails; the 503 body is \
         the subject"
    );
    assert_eq!(
        body["reconciler_will_retry"],
        serde_json::Value::Bool(true),
        "the node is left `draining`, which the node-drain reconciler re-cordons \
         every tick — got {body}"
    );
    assert_eq!(
        body["db_state"]["drain_phase"], "draining",
        "and the echoed state must be the phase the row actually holds"
    );
    Ok(())
}

/// Every answer after the transition commits says so with `HandlerCommitted`,
/// and a lock timeout before it doesn't, so a failed audit write advertises a
/// retry only for a request that wrote nothing.
///
/// The `:undrain` is the case that needs it: its phase write committed and its
/// uncordon failed, and repeated after another operator's new `:drain` it would
/// accept the draining node and cancel that drain. The `:drain` fails its
/// cordon after the commit the same way, and the `:terminate`, which patches
/// nothing, answers its 200 after the commit. The contended `:undrain` waits
/// on the row lock another transaction holds and answers its 503 before it
/// writes.
#[tokio::test(flavor = "current_thread")]
async fn only_the_answers_after_the_commit_say_the_action_committed() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let respond = |state: AppState, node_id, action| {
        let actor = actor.clone();
        async move {
            apply_drain_action(
                State(state),
                Extension(AuthUser(actor)),
                node_id,
                action,
                DrainRequest::default(),
            )
            .await
            .into_response()
        }
    };
    let committed = |response: &axum::response::Response| {
        response
            .extensions()
            .get::<super::audit::HandlerCommitted>()
            .is_some()
    };
    let draining = Drain::V1 {
        phase: "draining",
        mode: NodeDrainMode::Gentle,
    };

    for (drain, action, expected) in [
        (
            draining,
            DrainAction::Undrain,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            Drain::None,
            DrainAction::Drain,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            Drain::V1 {
                phase: "drained",
                mode: NodeDrainMode::Gentle,
            },
            DrainAction::Terminate,
            StatusCode::OK,
        ),
    ] {
        let node_id = insert_k8s_node(&db.pool, drain).await?;
        let response = respond(state.clone(), node_id, action).await;
        assert_eq!(response.status(), expected, "{action:?}");
        assert!(
            committed(&response),
            "{action:?}: answered after its commit, so a repeat can act on state \
             another operator has changed since"
        );
    }

    let node_id = insert_k8s_node(&db.pool, draining).await?;
    let contended_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with(
            db.pool
                .connect_options()
                .as_ref()
                .clone()
                .options([("lock_timeout", "20ms")]),
        )
        .await?;
    let contended_state = kubernetes_state(&contended_pool).await?;
    let mut lock = db.pool.begin().await?;
    sqlx::query(sql!("SELECT id FROM nodes WHERE id = $1 FOR UPDATE"))
        .bind(node_id)
        .execute(&mut *lock)
        .await?;
    let response = respond(contended_state, node_id, DrainAction::Undrain).await;
    lock.rollback().await?;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        !committed(&response),
        "a lock timeout before the commit wrote nothing, and keeps its retry"
    );
    assert_eq!(
        drain_columns(&db.pool, node_id).await?.phase.as_deref(),
        Some("draining"),
        "and the contended :undrain must indeed have written nothing"
    );
    Ok(())
}

/// A drain a Kubernetes node is seeded in.
#[derive(Clone, Copy, Debug)]
enum Drain<'a> {
    None,
    /// A v1 drain in `phase` with `mode`.
    V1 {
        phase: &'static str,
        mode: NodeDrainMode,
    },
    V2(V2Drain<'a>),
}

/// A v2 drain in `phase` (`None`: undrained, its cancel pending) with no
/// report beyond the one that moved it there and a deadline already past.
fn v2(phase: Option<&'static str>) -> Drain<'static> {
    Drain::V2(V2Drain {
        phase,
        hold_seconds: 0,
        report: None,
        fence: None,
    })
}

/// A Kubernetes node with its `node_k8s` row and its EC2 instance recorded,
/// in `drain`.
async fn insert_k8s_node(pool: &PgPool, drain: Drain<'_>) -> TestResult<NodeId> {
    insert_k8s_node_with(pool, drain, Some("i-0a1b2c3d")).await
}

/// [`insert_k8s_node`] with EC2 instance `instance` recorded, or none.
async fn insert_k8s_node_with(
    pool: &PgPool,
    drain: Drain<'_>,
    instance: Option<&str>,
) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    let name = format!("ip-10-0-0-46-{node_id}");
    register_k8s(
        pool,
        node_id,
        NodeRole::Worker,
        &name,
        "10.0.0.46",
        instance,
    )
    .await?;
    // A fresh heartbeat: a v2 drain starts only on a node that answers.
    upsert_from_publish(pool, &fresh_publication(node_id)).await?;
    match drain {
        Drain::None => {}
        Drain::V1 { phase, mode } => {
            let written = update_drain_columns(
                pool,
                node_id,
                DrainColumnsUpdate {
                    phase: Some(phase),
                    set_started_at: true,
                    clear_started_at: false,
                    terminate_decrement_capacity: Some(false),
                    drain_mode: Some(mode),
                },
            )
            .await?;
            if !written {
                return Err(format!("node {node_id}'s drain wasn't written").into());
            }
        }
        Drain::V2(drain) => seed_v2_drain(pool, node_id, drain).await?,
    }
    Ok(node_id)
}

/// The node's heartbeat, gone stale a minute ago.
async fn stale_heartbeat(pool: &PgPool, node_id: NodeId) -> TestResult {
    pplx_space_node_status_store::test_support::upsert_snapshot(
        pool,
        node_id,
        pplx_space_node_status_store::test_support::SnapshotSeed {
            stale_in_secs: -60.0,
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}

/// The phase, engine, status and the drain's start in microseconds.
async fn v2_columns(
    pool: &PgPool,
    node_id: NodeId,
) -> TestResult<(
    Option<String>,
    Option<String>,
    Option<serde_json::Value>,
    Option<i64>,
)> {
    let node = node_row(pool, node_id).await?;
    let started_micros = node
        .drain_started_at
        .map(|started| i64::try_from(started.unix_timestamp_nanos() / 1000))
        .transpose()?;
    Ok((
        node.drain_phase,
        node.drain_engine,
        node.drain_status,
        started_micros,
    ))
}

/// A v2 `:drain` with `hold_seconds`.
fn v2_request(hold_seconds: Option<u64>) -> DrainRequest {
    DrainRequest {
        replace_after_terminate: None,
        mode: NodeDrainMode::Gentle,
        require_undrained: false,
        engine: Some(pplx_space_node_drain::NodeDrainEngine::V2),
        hold_seconds,
    }
}

/// The drain's `drain_status.deadline_at` and its start in whole Unix
/// seconds.
async fn deadline_and_start(pool: &PgPool, node_id: NodeId) -> TestResult<(i64, i64)> {
    let node = node_row(pool, node_id).await?;
    let deadline = node
        .drain_status
        .as_ref()
        .and_then(|status| status["deadline_at"].as_i64())
        .ok_or("no drain_status.deadline_at")?;
    let started = node.drain_started_at.ok_or("no drain_started_at")?;
    Ok((deadline, started.unix_timestamp()))
}

/// A v2 `:drain` records the engine, the generation, the drain's start in
/// microseconds, and the deadline, `hold_seconds` after that start, in the
/// transaction that moves the phase, and no mode. A repeat without a hold
/// keeps all of it; one with a shorter hold moves the deadline earlier, and
/// one with a longer hold is a 409 that writes nothing.
#[tokio::test(flavor = "current_thread")]
async fn a_v2_drain_records_its_generation_and_deadline_with_the_phase() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut state = kubernetes_state(&db.pool).await?;
    state.drain_v2_enabled = true;
    let actor = managing_org_admin(&db.pool).await?;
    let node_id = insert_k8s_node(&db.pool, Drain::None).await?;

    post_drain(
        &state,
        &actor,
        node_id,
        DrainAction::Drain,
        v2_request(Some(3600)),
    )
    .await;
    let (phase, engine, status, started_us) = v2_columns(&db.pool, node_id).await?;
    assert_eq!(phase.as_deref(), Some("draining"));
    assert_eq!(engine.as_deref(), Some("v2"));
    let (deadline, started) = deadline_and_start(&db.pool, node_id).await?;
    assert_eq!(
        status,
        started_us.map(|generation| {
            serde_json::json!({"generation": generation, "deadline_at": started + 3600})
        }),
    );
    assert_eq!(deadline, started + 3600);
    assert_eq!(
        drain_columns(&db.pool, node_id).await?.mode,
        None,
        "no mode"
    );

    for repeat in [
        v2_request(None),
        DrainRequest {
            engine: None,
            ..v2_request(None)
        },
        v2_request(Some(3600)),
    ] {
        // Accepted, not refused: this harness's substrate answers no API
        // server, so the cordon the accepted repeat converges after its
        // commit answers 503.
        assert_eq!(
            post_drain(&state, &actor, node_id, DrainAction::Drain, repeat).await,
            StatusCode::SERVICE_UNAVAILABLE,
            "a repeat is accepted; this harness's cordon after the commit answers 503"
        );
        assert_eq!(
            v2_columns(&db.pool, node_id).await?.2,
            status,
            "a repeat keeps it"
        );
        assert_eq!(
            drain_columns(&db.pool, node_id).await?.mode,
            None,
            "a repeat writes no mode"
        );
    }
    let before = v2_columns(&db.pool, node_id).await?;
    let (answer, body) = post_drain_response(
        &state,
        &actor,
        node_id,
        DrainAction::Drain,
        v2_request(Some(7200)),
    )
    .await?;
    assert_eq!(answer, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        v2_columns(&db.pool, node_id).await?,
        before,
        "a longer hold writes nothing"
    );
    for shorter in [600_u64, 0] {
        assert_eq!(
            post_drain(
                &state,
                &actor,
                node_id,
                DrainAction::Drain,
                DrainRequest {
                    engine: None,
                    ..v2_request(Some(shorter))
                },
            )
            .await,
            StatusCode::SERVICE_UNAVAILABLE,
            "a shorter hold is accepted; this harness's cordon after the commit answers 503"
        );
        assert_eq!(
            deadline_and_start(&db.pool, node_id).await?,
            (started + i64::try_from(shorter)?, started),
            "a shorter hold moves the deadline earlier"
        );
    }
    Ok(())
}

/// A v2 `:drain` is refused, writing nothing: without the flag, on a Direct
/// node, without a hold, with a hold over a year, with `mode: forced`
/// (`hold_seconds: 0` stands for it), against a v1 drain in flight, on a
/// node with no recorded instance, and on one whose heartbeat is stale
/// (409, `code` `drain_v2_node_heartbeat_stale`). A hold on a v1 drain is
/// refused too (with the flag on a v1 drain is refused outright; see
/// `a_v1_drain_is_refused_only_while_v2_is_on`). The control, a v1 drain,
/// still starts with the flag off.
#[tokio::test(flavor = "current_thread")]
async fn a_v2_drain_it_cant_run_is_refused_and_writes_nothing() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let enabled = {
        let mut state = kubernetes_state(&db.pool).await?;
        state.drain_v2_enabled = true;
        state
    };
    let disabled = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let stale = {
        let node_id = insert_k8s_node(&db.pool, Drain::None).await?;
        stale_heartbeat(&db.pool, node_id).await?;
        node_id
    };

    let cases = [
        (
            "flag off",
            &disabled,
            insert_k8s_node(&db.pool, Drain::None).await?,
            v2_request(Some(0)),
            StatusCode::BAD_REQUEST,
            Some("drain_v2_disabled"),
        ),
        (
            "direct node",
            &enabled,
            insert_node(&db.pool, None, None, true).await?,
            v2_request(Some(0)),
            StatusCode::CONFLICT,
            Some("drain_v2_node_ineligible"),
        ),
        (
            "no hold",
            &enabled,
            insert_k8s_node(&db.pool, Drain::None).await?,
            v2_request(None),
            StatusCode::BAD_REQUEST,
            None,
        ),
        (
            "a hold over a year",
            &enabled,
            insert_k8s_node(&db.pool, Drain::None).await?,
            v2_request(Some(366 * 24 * 60 * 60)),
            StatusCode::BAD_REQUEST,
            None,
        ),
        (
            "mode forced",
            &enabled,
            insert_k8s_node(&db.pool, Drain::None).await?,
            DrainRequest {
                mode: NodeDrainMode::Forced,
                ..v2_request(Some(0))
            },
            StatusCode::BAD_REQUEST,
            None,
        ),
        (
            "v1 in flight",
            &enabled,
            insert_k8s_node(
                &db.pool,
                Drain::V1 {
                    phase: "draining",
                    mode: NodeDrainMode::Forced,
                },
            )
            .await?,
            v2_request(Some(0)),
            StatusCode::CONFLICT,
            None,
        ),
        (
            "no recorded instance",
            &enabled,
            insert_k8s_node_with(&db.pool, Drain::None, None).await?,
            v2_request(Some(0)),
            StatusCode::CONFLICT,
            Some("drain_v2_node_ineligible"),
        ),
        (
            "a stale heartbeat",
            &enabled,
            stale,
            v2_request(Some(0)),
            StatusCode::CONFLICT,
            Some("drain_v2_node_heartbeat_stale"),
        ),
        (
            "a hold on a v1 drain",
            &disabled,
            insert_k8s_node(&db.pool, Drain::None).await?,
            DrainRequest {
                engine: None,
                ..v2_request(Some(0))
            },
            StatusCode::BAD_REQUEST,
            None,
        ),
    ];
    for (case, state, node_id, request, expected, code) in cases {
        let before = (
            v2_columns(&db.pool, node_id).await?,
            drain_columns(&db.pool, node_id).await?,
        );
        let (status, body) =
            post_drain_response(state, &actor, node_id, DrainAction::Drain, request).await?;
        assert_eq!(status, expected, "{case}: {body}");
        match code {
            Some(code) => assert_eq!(body["code"], code, "{case}: {body}"),
            None => assert!(body.get("code").is_none(), "{case}: {body}"),
        }
        assert_eq!(
            (
                v2_columns(&db.pool, node_id).await?,
                drain_columns(&db.pool, node_id).await?,
            ),
            before,
            "{case}: wrote"
        );
    }

    let control = insert_k8s_node(&db.pool, Drain::None).await?;
    post_drain(
        &disabled,
        &actor,
        control,
        DrainAction::Drain,
        DrainRequest {
            engine: None,
            hold_seconds: None,
            ..v2_request(None)
        },
    )
    .await;
    let (phase, engine, status, _) = v2_columns(&db.pool, control).await?;
    assert_eq!(
        (phase.as_deref(), engine, status),
        (Some("draining"), None, None)
    );
    Ok(())
}

/// A v2 drain's start takes one of the cluster's evacuation slots: with the
/// cap held by other nodes' drains, `draining` or undrained with their
/// cancel unfinished (no phase), holds included, it is a 409 with the stable
/// `code` `drain_v2_evacuation_cap` and a numeric `Retry-After`, and writes
/// nothing. A drained node's and a terminating node's free theirs, and a
/// repeat that shortens a drain in flight takes none.
#[tokio::test(flavor = "current_thread")]
async fn a_v2_drain_at_the_evacuation_cap_is_refused_with_a_retry() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut state = kubernetes_state(&db.pool).await?;
    state.drain_v2_enabled = true;
    // As many slots as the draining node's repeat sees held by others (the
    // cancel pending's), so a repeat that took a slot of its own would be
    // refused.
    state.drain_v2_max_evacuating = 1;
    let actor = managing_org_admin(&db.pool).await?;
    // Holding a running sandbox, its deadline most of a year away.
    let report = StoredV2Report {
        reported_at: 1,
        evacuated_grew_at: 1,
        pending: vec![StoredV2Pending {
            sandbox_id: "a".into(),
            wait: StoredV2Wait::Hold,
            running: true,
            reason: String::new(),
            since: None,
            pool_member: false,
        }],
        ..StoredV2Report::default()
    };
    let holding = |phase| {
        Drain::V2(V2Drain {
            phase,
            hold_seconds: 364 * 24 * 60 * 60,
            report: Some(&report),
            fence: None,
        })
    };
    let draining = insert_k8s_node(&db.pool, holding(Some("draining"))).await?;
    let cancelling = insert_k8s_node(&db.pool, holding(None)).await?;
    for phase in [Some("drained"), Some("terminating")] {
        insert_k8s_node(&db.pool, holding(phase)).await?;
    }
    let next = insert_k8s_node(&db.pool, Drain::None).await?;

    let before = v2_columns(&db.pool, next).await?;
    let response = apply_drain_action(
        State(state.clone()),
        Extension(AuthUser(actor.clone())),
        next,
        DrainAction::Drain,
        v2_request(Some(600)),
    )
    .await
    .into_response();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let retry_after = response
        .headers()
        .get(axum::http::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    assert!(
        retry_after.is_some_and(|seconds| seconds > 0),
        "{retry_after:?}"
    );
    let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024).await?;
    let body: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert_eq!(body["code"], "drain_v2_evacuation_cap", "{body}");
    assert_eq!(body["evacuating"], 2, "{body}");
    assert_eq!(body["max_evacuating"], 1, "{body}");
    assert_eq!(
        v2_columns(&db.pool, next).await?,
        before,
        "a refusal writes nothing"
    );

    // A repeat that only shortens a drain in flight takes no other slot: it
    // isn't refused at the cap (this harness's substrate answers no API
    // server, so the accepted repeat's cordon answers 503 after its commit),
    // and its deadline moves.
    assert_ne!(
        post_drain(
            &state,
            &actor,
            draining,
            DrainAction::Drain,
            v2_request(Some(0)),
        )
        .await,
        StatusCode::CONFLICT,
        "a shortening repeat isn't refused at the cap"
    );
    assert_eq!(
        v2_columns(&db.pool, draining).await?.0.as_deref(),
        Some("draining")
    );
    let (deadline, started) = deadline_and_start(&db.pool, draining).await?;
    assert_eq!(
        deadline, started,
        "hold_seconds 0 moves the deadline to the start"
    );

    // The cancel finishes on the node, and the shortened drain reaches
    // drained: their slots free.
    finish_v2_cancel(&db.pool, cancelling).await?;
    advance_v2_to_drained(&db.pool, draining).await?;
    post_drain(
        &state,
        &actor,
        next,
        DrainAction::Drain,
        v2_request(Some(600)),
    )
    .await;
    assert_eq!(
        v2_columns(&db.pool, next).await?.1.as_deref(),
        Some("v2"),
        "a free slot admits the drain"
    );
    Ok(())
}

/// `:undrain` of a v2 node clears the phase and keeps the engine and the
/// status: a v2 engine with no phase is the cancel the controller finishes
/// on the node. A v1 node's undrain writes no v2 column.
#[tokio::test(flavor = "current_thread")]
async fn undrain_of_a_v2_node_leaves_its_cancel_pending() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let v2 = insert_k8s_node(&db.pool, v2(Some("draining"))).await?;
    let v1 = insert_k8s_node(
        &db.pool,
        Drain::V1 {
            phase: "draining",
            mode: NodeDrainMode::Forced,
        },
    )
    .await?;
    let seeded = v2_columns(&db.pool, v2).await?.2;

    for node_id in [v2, v1] {
        post_drain(
            &state,
            &actor,
            node_id,
            DrainAction::Undrain,
            DrainRequest::default(),
        )
        .await;
    }
    let (phase, engine, status, _) = v2_columns(&db.pool, v2).await?;
    assert_eq!(phase, None);
    assert_eq!(engine.as_deref(), Some("v2"));
    assert_eq!(status, seeded, "no cancel key");
    let (phase, engine, status, _) = v2_columns(&db.pool, v1).await?;
    assert_eq!((phase, engine, status), (None, None, None));
    Ok(())
}

/// `:undrain` of a v2 node leaves the node's cordon for the controller to
/// lift once the node answers unsealed, so it asks the substrate nothing:
/// with no reachable API server it answers 200 where a v1 node's undrain,
/// whose uncordon fails, answers 503.
#[tokio::test(flavor = "current_thread")]
async fn undrain_of_a_v2_node_leaves_its_cordon_to_the_controller() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let v2 = insert_k8s_node(&db.pool, v2(Some("draining"))).await?;
    let v1 = insert_k8s_node(
        &db.pool,
        Drain::V1 {
            phase: "draining",
            mode: NodeDrainMode::Forced,
        },
    )
    .await?;
    for (node_id, expected) in [(v2, StatusCode::OK), (v1, StatusCode::SERVICE_UNAVAILABLE)] {
        let (status, body) = post_drain_response(
            &state,
            &actor,
            node_id,
            DrainAction::Undrain,
            DrainRequest::default(),
        )
        .await?;
        assert_eq!(status, expected, "{body}");
        assert_eq!(v2_columns(&db.pool, node_id).await?.0, None);
    }
    Ok(())
}

/// A started sandbox row active on `node_id`.
async fn insert_resident_sandbox(pool: &PgPool, node_id: NodeId) -> TestResult {
    sandbox_on_node(pool, node_id, SandboxLifecycle::Started).await?;
    Ok(())
}

/// `:terminate` of a v2 node moves `drained` to `terminating` without asking
/// the node and whatever its stored report or what still names the node
/// says: the cluster controller's terminating tick makes the fresh check
/// and holds the fence. Any other phase is refused on the phase.
#[tokio::test(flavor = "current_thread")]
async fn terminate_of_a_v2_node_refuses_only_on_its_phase() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let actor = managing_org_admin(&db.pool).await?;
    let state = kubernetes_state(&db.pool).await?;
    let pending = StoredV2Report {
        reported_at: 1,
        evacuated_grew_at: 1,
        pending: vec![StoredV2Pending {
            sandbox_id: "a".into(),
            wait: StoredV2Wait::Moving,
            running: false,
            reason: String::new(),
            since: None,
            pool_member: false,
        }],
        ..StoredV2Report::default()
    };
    for (case, phase, report, held, moves) in [
        (
            "drained, its report finished",
            Some("drained"),
            None,
            false,
            true,
        ),
        (
            "drained, a stale pending report",
            Some("drained"),
            Some(&pending),
            false,
            true,
        ),
        (
            "drained, a row still naming it",
            Some("drained"),
            None,
            true,
            true,
        ),
        ("draining", Some("draining"), Some(&pending), false, false),
        ("a cancel pending", None, None, false, false),
    ] {
        let node_id = insert_k8s_node(
            &db.pool,
            Drain::V2(V2Drain {
                phase,
                hold_seconds: 0,
                report,
                fence: None,
            }),
        )
        .await?;
        if held {
            insert_resident_sandbox(&db.pool, node_id).await?;
        }
        let answer = post_drain(
            &state,
            &actor,
            node_id,
            DrainAction::Terminate,
            DrainRequest::default(),
        )
        .await;
        let after = v2_columns(&db.pool, node_id).await?.0;
        if moves {
            assert_eq!(answer, StatusCode::OK, "{case}");
            assert_eq!(after.as_deref(), Some("terminating"), "{case}");
        } else {
            assert_eq!(answer, StatusCode::CONFLICT, "{case}");
            assert_eq!(after.as_deref(), phase, "{case}");
        }
    }
    Ok(())
}

/// A `:drain` of an undrained v2 node whose cancel hasn't finished on the
/// node is a 409, "undrain still finishing", under any engine, and writes
/// nothing: the node may still be sealed under the old generation. With the
/// flag on, a v1 one is refused as every v1 drain is. Once the controller
/// finished the cancel, the drain starts.
#[tokio::test(flavor = "current_thread")]
async fn a_drain_over_a_pending_v2_cancel_is_refused() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut state = kubernetes_state(&db.pool).await?;
    state.drain_v2_enabled = true;
    let disabled = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let node_id = insert_k8s_node(&db.pool, v2(None)).await?;
    let before = v2_columns(&db.pool, node_id).await?;
    let v1_requests = || {
        [
            DrainRequest {
                engine: None,
                hold_seconds: None,
                ..v2_request(None)
            },
            DrainRequest {
                engine: Some(pplx_space_node_drain::NodeDrainEngine::V1),
                hold_seconds: None,
                ..v2_request(None)
            },
        ]
    };
    let cases = v1_requests()
        .into_iter()
        .map(|request| (&disabled, request, false))
        .chain([(&state, v2_request(Some(60)), false)])
        .chain(
            v1_requests()
                .into_iter()
                .map(|request| (&state, request, true)),
        );
    for (state, request, v1_refused) in cases {
        let (answer, body) =
            post_drain_response(state, &actor, node_id, DrainAction::Drain, request).await?;
        assert_eq!(answer, StatusCode::CONFLICT, "{body}");
        if v1_refused {
            assert_eq!(body["code"], "drain_v1_refused_while_v2_enabled", "{body}");
        } else {
            assert!(
                body["error"]
                    .as_str()
                    .is_some_and(|error| error.starts_with("undrain still finishing")),
                "{body}"
            );
            assert_eq!(body["code"], "drain_v2_undrain_finishing", "{body}");
        }
        assert_eq!(v2_columns(&db.pool, node_id).await?, before, "wrote");
    }
    finish_v2_cancel(&db.pool, node_id).await?;
    post_drain(
        &state,
        &actor,
        node_id,
        DrainAction::Drain,
        v2_request(Some(60)),
    )
    .await;
    assert_eq!(
        v2_columns(&db.pool, node_id).await?.0.as_deref(),
        Some("draining")
    );
    Ok(())
}

/// With the drain v2 flag on, v1 and v2 drains never run together: every v1
/// `:drain` is a 409 with the stable `code`
/// `drain_v1_refused_while_v2_enabled` that names the flag, and writes
/// nothing, whether it names no engine or v1, gently or forced, on an
/// undrained node or repeating a v1 drain in flight. `:undrain` of a v1 drain
/// in flight still runs. With the flag off, the same v1 `:drain` starts, as
/// on main.
#[tokio::test(flavor = "current_thread")]
async fn a_v1_drain_is_refused_only_while_v2_is_on() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut enabled = kubernetes_state(&db.pool).await?;
    enabled.drain_v2_enabled = true;
    let disabled = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let v1 = |mode: NodeDrainMode, engine: Option<pplx_space_node_drain::NodeDrainEngine>| {
        DrainRequest {
            mode,
            engine,
            hold_seconds: None,
            ..v2_request(None)
        }
    };
    let requests = [
        v1(NodeDrainMode::Gentle, None),
        v1(NodeDrainMode::Forced, None),
        v1(
            NodeDrainMode::Gentle,
            Some(pplx_space_node_drain::NodeDrainEngine::V1),
        ),
    ];
    let in_flight = insert_k8s_node(
        &db.pool,
        Drain::V1 {
            phase: "draining",
            mode: NodeDrainMode::Forced,
        },
    )
    .await?;
    for (case, node_id) in [
        ("undrained", insert_k8s_node(&db.pool, Drain::None).await?),
        ("a v1 drain in flight", in_flight),
    ] {
        for request in requests.clone() {
            let before = (
                v2_columns(&db.pool, node_id).await?,
                drain_columns(&db.pool, node_id).await?,
            );
            let (status, body) =
                post_drain_response(&enabled, &actor, node_id, DrainAction::Drain, request).await?;
            assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
            assert_eq!(
                body["code"], "drain_v1_refused_while_v2_enabled",
                "{case}: {body}"
            );
            assert!(
                body["error"]
                    .as_str()
                    .is_some_and(|error| error.contains("SPACE_DRAIN_V2_ENABLED")),
                "{case}: the refusal names the flag: {body}"
            );
            assert_eq!(
                (
                    v2_columns(&db.pool, node_id).await?,
                    drain_columns(&db.pool, node_id).await?,
                ),
                before,
                "{case}: wrote"
            );
        }
    }
    // The undrain commits its phase write; its uncordon, against the test's
    // Kubernetes client, then answers 503, as for any v1 undrain here.
    let (status, body) = post_drain_response(
        &enabled,
        &actor,
        in_flight,
        DrainAction::Undrain,
        DrainRequest::default(),
    )
    .await?;
    assert_ne!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        drain_columns(&db.pool, in_flight).await?.phase,
        None,
        "an undrain of a v1 drain in flight still runs: {body}"
    );

    for request in requests {
        let node_id = insert_k8s_node(&db.pool, Drain::None).await?;
        post_drain(&disabled, &actor, node_id, DrainAction::Drain, request).await;
        let (phase, engine, status, _) = v2_columns(&db.pool, node_id).await?;
        assert_eq!(
            (phase.as_deref(), engine, status),
            (Some("draining"), None, None),
            "flag off: a v1 drain starts"
        );
    }
    Ok(())
}

/// The admin node response's `drain`, read from each shape of stored
/// `drain_status` through the store's typed `StoredV2Status`: absent for a v1
/// drain or none, and for a stored status that doesn't read; for a v2 drain
/// with no report yet, one holding, one mid-suspend with a pool member, and
/// a cancel pending (a v2 engine with no phase), each with what the report
/// and the controller's stamps say, `evacuated_total` and the observed set
/// included.
#[test]
fn the_drain_field_reads_each_stored_v2_status() {
    use pplx_space_admin_protocol::{
        AdminNodeDrain, AdminNodeDrainBlocked, AdminNodeDrainEvacuated, AdminNodeDrainPending,
    };
    let node_id = NodeId::new();
    let at = |seconds: i64| {
        OffsetDateTime::from_unix_timestamp(seconds)
            .expect("in range")
            .format(&time::format_description::well_known::Rfc3339)
            .expect("an RFC 3339 timestamp")
    };
    let deadline = 1_800_003_600_i64;
    let report = |pending: serde_json::Value| {
        serde_json::json!({
            "reported_at": 1_800_000_100_i64,
            "evacuated_grew_at": 1_800_000_000_i64,
            "evacuated": [
                {"sandbox_id": "s-running", "artifact_kind": "full", "artifact_id": "a1"},
                {"sandbox_id": "s-stopped", "artifact_kind": "disk", "artifact_id": "a2"},
            ],
            "pending": pending,
            "blocked": [{"reason": "untracked runtime process 42"}],
            "unrecorded": [{"sandbox_id": "s-stopped", "reason": "not yet", "since": 1}],
        })
    };
    let stored = |pending: serde_json::Value| {
        serde_json::json!({
            "generation": 7, "deadline_at": deadline,
            "observed_running": ["s-held", "s-running"],
            "evacuated_total": ["s-gone", "s-running"],
            "report": report(pending),
        })
    };
    let holds = serde_json::json!([{"sandbox_id": "s-held", "wait": "hold", "running": true}]);
    let suspending = serde_json::json!([
        {"sandbox_id": "s-held", "wait": "moving", "running": true,
         "reason": "the window is full", "since": 1_799_999_000_i64},
        {"sandbox_id": "s-pool", "wait": "external", "running": true, "pool_member": true},
    ]);
    let view = |pending: Vec<AdminNodeDrainPending>, cancelling: bool| AdminNodeDrain {
        generation: 7,
        deadline: Some(at(deadline)),
        cancelling,
        fenced: false,
        reported_at: Some(at(1_800_000_100)),
        evacuated_grew_at: Some(at(1_800_000_000)),
        evacuated_total: vec!["s-gone".into(), "s-running".into()],
        evacuated: vec![
            AdminNodeDrainEvacuated {
                sandbox_id: "s-running".into(),
                artifact_kind: "full".into(),
                was_running: true,
                recorded: true,
            },
            AdminNodeDrainEvacuated {
                sandbox_id: "s-stopped".into(),
                artifact_kind: "disk".into(),
                was_running: false,
                recorded: false,
            },
        ],
        pending,
        blocked: vec![AdminNodeDrainBlocked {
            reason: "untracked runtime process 42".into(),
        }],
    };
    let held = || AdminNodeDrainPending {
        sandbox_id: "s-held".into(),
        wait: "hold".into(),
        running: true,
        pool_member: false,
        reason: None,
        since: None,
    };
    for (case, engine, phase, status, expected) in [
        ("no drain", None, None, None, None),
        (
            "a v1 drain",
            None,
            Some("draining"),
            Some(serde_json::json!({"generation": 7, "deadline_at": 0})),
            None,
        ),
        (
            "no report yet",
            Some("v2"),
            Some("draining"),
            Some(serde_json::json!({"generation": 7, "deadline_at": deadline})),
            Some(AdminNodeDrain {
                reported_at: None,
                evacuated_grew_at: None,
                evacuated_total: Vec::new(),
                evacuated: Vec::new(),
                blocked: Vec::new(),
                ..view(Vec::new(), false)
            }),
        ),
        (
            "holding",
            Some("v2"),
            Some("draining"),
            Some(stored(holds.clone())),
            Some(view(vec![held()], false)),
        ),
        (
            "mid-suspend, with a pool member",
            Some("v2"),
            Some("draining"),
            Some(stored(suspending)),
            Some(view(
                vec![
                    AdminNodeDrainPending {
                        wait: "moving".into(),
                        reason: Some("the window is full".into()),
                        since: Some(at(1_799_999_000)),
                        ..held()
                    },
                    AdminNodeDrainPending {
                        sandbox_id: "s-pool".into(),
                        wait: "external".into(),
                        pool_member: true,
                        ..held()
                    },
                ],
                false,
            )),
        ),
        (
            "a cancel pending",
            Some("v2"),
            None,
            Some(stored(holds.clone())),
            Some(view(vec![held()], true)),
        ),
        (
            "malformed",
            Some("v2"),
            Some("draining"),
            Some(serde_json::json!({"generation": "seven", "report": []})),
            None,
        ),
    ] {
        assert_eq!(
            super::drain_v2::v2_drain_view(node_id, engine, phase, status.as_ref()),
            expected,
            "{case}"
        );
    }
}

/// A v2 drain refused on a node whose heartbeat is stale is told to retry
/// after 60 seconds.
#[tokio::test(flavor = "current_thread")]
async fn a_stale_heartbeat_refusal_says_retry_after_a_minute() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut state = kubernetes_state(&db.pool).await?;
    state.drain_v2_enabled = true;
    let actor = managing_org_admin(&db.pool).await?;
    let node_id = insert_k8s_node(&db.pool, Drain::None).await?;
    stale_heartbeat(&db.pool, node_id).await?;
    let response = apply_drain_action(
        State(state),
        Extension(AuthUser(actor)),
        node_id,
        DrainAction::Drain,
        v2_request(Some(0)),
    )
    .await
    .into_response();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(
        response
            .headers()
            .get(axum::http::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok()),
        Some("60")
    );
    Ok(())
}

/// A node's listing carries its drain engine and, for a v2 drain, its
/// `drain`; a stored status that doesn't read leaves the field out and the
/// node's read goes on.
#[tokio::test(flavor = "current_thread")]
async fn a_node_reads_back_its_drain_even_when_the_status_is_malformed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // A status this build reads, and one a newer release wrote that it
    // doesn't.
    for (newer, readable) in [
        (None, true),
        (Some(serde_json::json!({"generation": "forty-two"})), false),
    ] {
        let node_id = insert_k8s_node(&db.pool, v2(Some("drained"))).await?;
        let generation = v2_columns(&db.pool, node_id)
            .await?
            .2
            .and_then(|status| status["generation"].as_u64())
            .ok_or("the seeded drain has a generation")?;
        if let Some(status) = &newer {
            newer_drain_engine(&db.pool, node_id, "v2", status).await?;
        }
        let row = super::AdminNodeStore::new(db.pool.clone())
            .fetch(node_id)
            .await?
            .ok_or("the node reads back")?;
        let response = super::admin_node_response(row, None, None);
        assert_eq!(response.drain_engine.as_deref(), Some("v2"));
        assert_eq!(response.drain.is_some(), readable, "{newer:?}");
        if let Some(drain) = response.drain {
            assert_eq!(drain.generation, generation);
            assert!(drain.pending.is_empty() && drain.blocked.is_empty());
        }
    }
    Ok(())
}

/// `:terminate` of a node that doesn't exist answers 404, as every other
/// action does.
#[tokio::test(flavor = "current_thread")]
async fn terminate_of_an_unknown_node_is_not_found() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let answer = post_drain(
        &state,
        &actor,
        NodeId::new(),
        DrainAction::Terminate,
        DrainRequest::default(),
    )
    .await;
    assert_eq!(answer, StatusCode::NOT_FOUND);
    Ok(())
}

/// `:undrain` of a v2 node in `terminating` moves it to no phase, leaving its
/// cancel pending, as any v2 undrain does, until the controller fences its
/// instance; a fenced one is refused and left as it was. A v1 node in
/// `terminating` is refused as before.
#[tokio::test(flavor = "current_thread")]
async fn undrain_of_a_terminating_v2_node_runs_only_before_the_fence() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let terminating = |fence| {
        Drain::V2(V2Drain {
            phase: Some("terminating"),
            hold_seconds: 0,
            report: None,
            fence,
        })
    };
    for (case, drain, undrains) in [
        ("unfenced v2", terminating(None), true),
        ("fenced v2", terminating(Some("i-0a1b2c3d")), false),
        (
            "v1",
            Drain::V1 {
                phase: "terminating",
                mode: NodeDrainMode::Forced,
            },
            false,
        ),
    ] {
        let node_id = insert_k8s_node(&db.pool, drain).await?;
        let status = v2_columns(&db.pool, node_id).await?.2;
        let answer = post_drain(
            &state,
            &actor,
            node_id,
            DrainAction::Undrain,
            DrainRequest::default(),
        )
        .await;
        let (phase, stored_engine, stored, _) = v2_columns(&db.pool, node_id).await?;
        if undrains {
            assert_eq!(phase, None, "{case}: {answer}");
            assert_eq!(stored_engine.as_deref(), Some("v2"), "{case}");
            assert_eq!(stored, status, "{case}: the status stays, no cancel key");
        } else {
            assert_eq!(answer, StatusCode::CONFLICT, "{case}");
            assert_eq!(phase.as_deref(), Some("terminating"), "{case}");
            assert_eq!(stored, status, "{case}");
        }
    }
    Ok(())
}

/// A [`V2DrainProbe`] whose previews list `pending` pending, or fail when
/// `fails`, counting the calls.
struct CountedPreview {
    pending: Vec<String>,
    fails: bool,
    calls: std::sync::atomic::AtomicUsize,
}

impl CountedPreview {
    fn listing(pending: &[pplx_space_sandbox_model::SandboxId]) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            pending: pending.iter().map(ToString::to_string).collect(),
            fails: false,
            calls: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl V2DrainProbe for CountedPreview {
    fn preview<'a>(
        &'a self,
        _substrate: &'a crate::controllers::substrate::Substrate,
        _target: &'a crate::controllers::substrate::OwnedNodeApiTarget,
    ) -> V2DrainPreview<'a> {
        use pplx_space_sbx_mgr_client::proto::{
            DrainPending, DrainReport, DrainWait, PreviewDrainNodeResponse,
        };
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let answer = if self.fails {
            Err(DrainPreviewError::Busy(
                "another preview is in progress".into(),
            ))
        } else {
            Ok(PreviewDrainNodeResponse {
                full_evidence: None,
                report: Some(DrainReport {
                    pending: self
                        .pending
                        .iter()
                        .map(|sandbox_id| DrainPending {
                            sandbox_id: sandbox_id.clone(),
                            wait: DrainWait::External as i32,
                            reason: "display text, never read".into(),
                            ..DrainPending::default()
                        })
                        .collect(),
                    ..DrainReport::default()
                }),
            })
        };
        Box::pin(std::future::ready(answer))
    }
}

/// A [`V2DrainProbe`] whose preview lists `pending` pending after hiding the
/// `sandboxes` table, so the handler's read of which are stopped fails.
struct PreviewThenHideSandboxes {
    pool: pplx_space_postgres_pool::Db,
    pending: String,
}

impl V2DrainProbe for PreviewThenHideSandboxes {
    fn preview<'a>(
        &'a self,
        _substrate: &'a crate::controllers::substrate::Substrate,
        _target: &'a crate::controllers::substrate::OwnedNodeApiTarget,
    ) -> V2DrainPreview<'a> {
        use pplx_space_sbx_mgr_client::proto::{
            DrainPending, DrainReport, DrainWait, PreviewDrainNodeResponse,
        };
        Box::pin(async move {
            sqlx::query(sql!("ALTER TABLE sandboxes RENAME TO sandboxes_hidden"))
                .execute(pplx_space_postgres_pool::Executor::into_sqlx(&self.pool))
                .await
                .expect("hide sandboxes");
            Ok(PreviewDrainNodeResponse {
                full_evidence: None,
                report: Some(DrainReport {
                    pending: vec![DrainPending {
                        sandbox_id: self.pending.clone(),
                        wait: DrainWait::External as i32,
                        ..DrainPending::default()
                    }],
                    ..DrainReport::default()
                }),
            })
        })
    }
}

/// A v2 drain starts on worker nodes only: a builder's node-api serves no
/// `DrainNode`. Its `:drain {engine: v2}` is a 409 saying so, under the
/// lock, writing nothing, asking the node nothing and touching no cordon
/// (the substrate, which no API server answers, would make it a 503). A v1
/// drain of the builder with the switch off starts as before.
#[tokio::test(flavor = "current_thread")]
async fn a_v2_drain_of_a_builder_is_refused() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut state = kubernetes_state(&db.pool).await?;
    state.drain_v2_enabled = true;
    let probe = CountedPreview::listing(&[]);
    state.v2_drain_probe = probe.clone();
    let actor = managing_org_admin(&db.pool).await?;
    let builder = NodeId::new();
    // A builder Node, registered as the node controller registers one,
    // with a fresh heartbeat.
    register_k8s(
        &db.pool,
        builder,
        NodeRole::Builder,
        &format!("ip-10-0-0-46-{builder}"),
        "10.0.0.46",
        Some("i-0a1b2c3d"),
    )
    .await?;
    upsert_from_publish(&db.pool, &fresh_publication(builder)).await?;

    let before = v2_columns(&db.pool, builder).await?;
    let (status, body) = post_drain_response(
        &state,
        &actor,
        builder,
        DrainAction::Drain,
        v2_request(Some(0)),
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body["error"],
        "drain engine v2 drains worker nodes only: a builder's node-api serves no DrainNode"
    );
    assert_eq!(body["code"], "drain_v2_node_ineligible", "{body}");
    assert_eq!(v2_columns(&db.pool, builder).await?, before);
    assert_eq!(probe.calls(), 0, "a builder is never previewed");

    state.drain_v2_enabled = false;
    post_drain(
        &state,
        &actor,
        builder,
        DrainAction::Drain,
        DrainRequest::default(),
    )
    .await;
    let (phase, engine, _, _) = v2_columns(&db.pool, builder).await?;
    assert_eq!(
        (phase.as_deref(), engine),
        (Some("draining"), None),
        "a v1 drain of the builder starts"
    );
    Ok(())
}

/// While a v2 drain's cancel is pending (a v2 engine with no phase) the node
/// may still be sealed, and only the cluster controller lifts its cordon,
/// once the cancel lands: `:uncordon` is a 409 (`code`
/// `drain_v2_cancel_pending`) that asks the substrate nothing, where a node
/// with no drain is uncordoned through the substrate (a 503 here, with no
/// API server to answer). `:cordon` is unchanged. A v2 drain in a phase
/// isn't a cancel pending: its `:uncordon` gets the transition's conflict,
/// which names `:undrain`, without the cancel's code.
#[tokio::test(flavor = "current_thread")]
async fn uncordon_is_refused_while_a_v2_cancel_is_pending() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let cancelling = insert_k8s_node(&db.pool, v2(None)).await?;
    let undrained = insert_k8s_node(&db.pool, Drain::None).await?;

    let (status, body) = post_drain_response(
        &state,
        &actor,
        cancelling,
        DrainAction::Uncordon,
        DrainRequest::default(),
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "drain_v2_cancel_pending", "{body}");
    let (status, body) = post_drain_response(
        &state,
        &actor,
        undrained,
        DrainAction::Uncordon,
        DrainRequest::default(),
    )
    .await?;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "an undrained node's uncordon reaches the substrate: {body}"
    );
    let (status, body) = post_drain_response(
        &state,
        &actor,
        cancelling,
        DrainAction::Cordon,
        DrainRequest::default(),
    )
    .await?;
    assert_ne!(status, StatusCode::CONFLICT, "{body}");
    // A v2 drain in a phase isn't a cancel pending: its uncordon gets the
    // transition's own conflict, which names `:undrain`, and reaches no
    // substrate.
    let draining = insert_k8s_node(&db.pool, v2(Some("draining"))).await?;
    let (status, body) = post_drain_response(
        &state,
        &actor,
        draining,
        DrainAction::Uncordon,
        DrainRequest::default(),
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_ne!(body["code"], "drain_v2_cancel_pending", "{body}");
    assert!(body.to_string().contains(":undrain"), "{body}");
    Ok(())
}

/// A node whose drain engine this build doesn't know, a newer release's,
/// with or without a phase, and whether or not its status reads: every
/// action that decides from the engine
/// (`:drain`, a v2 one included, `:undrain`, `:uncordon` and `:terminate`)
/// is refused with a 409 naming the engine, and writes nothing, rather than
/// reading the drain as a v1 one. A `:cordon` decides nothing from the
/// engine and goes on to the substrate.
#[tokio::test(flavor = "current_thread")]
async fn every_engine_decision_refuses_a_drain_engine_this_build_doesnt_know() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let actor = managing_org_admin(&db.pool).await?;
    for drain_v2_enabled in [false, true] {
        let mut state = kubernetes_state(&db.pool).await?;
        state.drain_v2_enabled = drain_v2_enabled;
        // A status this build reads, and one it doesn't.
        for (phase, status) in [None, Some("draining"), Some("drained")]
            .into_iter()
            .flat_map(|phase| {
                [
                    serde_json::json!({"generation": 9, "deadline_at": 0}),
                    serde_json::json!({"generation": 9}),
                ]
                .map(|status| (phase, status))
            })
        {
            let node_id = insert_k8s_node(&db.pool, v2(phase)).await?;
            newer_drain_engine(&db.pool, node_id, "v9", &status).await?;
            let before = v2_columns(&db.pool, node_id).await?;
            for (action, request) in [
                (DrainAction::Drain, DrainRequest::default()),
                (DrainAction::Drain, v2_request(Some(600))),
                (DrainAction::Undrain, DrainRequest::default()),
                (DrainAction::Uncordon, DrainRequest::default()),
                (DrainAction::Terminate, DrainRequest::default()),
            ] {
                let case = format!(
                    "v2 {drain_v2_enabled}, {phase:?}, {}, {}",
                    before
                        .2
                        .as_ref()
                        .map_or_else(String::new, ToString::to_string),
                    action.label()
                );
                let (status, body) =
                    post_drain_response(&state, &actor, node_id, action, request).await?;
                assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
                assert!(
                    body["error"]
                        .as_str()
                        .is_some_and(|error| error.contains("\"v9\"")),
                    "{case}: {body}"
                );
                assert_eq!(
                    v2_columns(&db.pool, node_id).await?,
                    before,
                    "{case}: writes nothing"
                );
            }
            let (status, body) = post_drain_response(
                &state,
                &actor,
                node_id,
                DrainAction::Cordon,
                DrainRequest::default(),
            )
            .await?;
            assert!(
                !body["error"]
                    .as_str()
                    .is_some_and(|error| error.contains("\"v9\"")),
                "a cordon goes on: {status} {body}"
            );
        }
    }
    Ok(())
}

/// A start the up-front stopped-sandbox check didn't run on is retried under
/// the lock; anything else goes on.
#[test]
fn only_a_start_the_check_missed_is_retried() {
    use super::drain_v2::{DrainV2Write, start_needs_recheck};
    let start = DrainV2Write::Start { hold_seconds: 0 };
    assert!(start_needs_recheck(false, &start));
    assert!(!start_needs_recheck(true, &start));
    for write in [
        DrainV2Write::None,
        DrainV2Write::Shorten { hold_seconds: 0 },
        DrainV2Write::Cancel,
    ] {
        assert!(!start_needs_recheck(false, &write), "{write:?}");
        assert!(!start_needs_recheck(true, &write), "{write:?}");
    }
}

/// When Postgres can't say which of the preview's sandboxes are stopped, the
/// start is answered as the failed read it is, not as a node holding
/// stopped sandboxes, and writes nothing.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_stopped_read_is_not_a_stopped_refusal() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut state = kubernetes_state(&db.pool).await?;
    state.drain_v2_enabled = true;
    state.v2_drain_probe = std::sync::Arc::new(PreviewThenHideSandboxes {
        pool: state.pool.clone(),
        pending: pplx_space_sandbox_model::SandboxId::new().to_string(),
    });
    let actor = managing_org_admin(&db.pool).await?;
    let node_id = insert_k8s_node(&db.pool, Drain::None).await?;

    let before = v2_columns(&db.pool, node_id).await?;
    let (status, body) = post_drain_response(
        &state,
        &actor,
        node_id,
        DrainAction::Drain,
        v2_request(Some(0)),
    )
    .await?;
    sqlx::query(sql!("ALTER TABLE sandboxes_hidden RENAME TO sandboxes"))
        .execute(&db.pool)
        .await?;
    assert_ne!(status, StatusCode::CONFLICT, "{body}");
    assert!(status.is_server_error(), "{status}: {body}");
    assert_ne!(body["code"], "drain_v2_stopped_sandboxes", "{body}");
    assert_eq!(v2_columns(&db.pool, node_id).await?, before);
    Ok(())
}

/// The start of a v2 drain asks the node's preview what it holds, and is a
/// 409 that writes nothing when the preview lists a sandbox Postgres holds
/// stopped, naming the count and how to clear it. Once that sandbox is
/// deleted the drain starts, and a repeat asks the node nothing.
#[tokio::test(flavor = "current_thread")]
async fn a_v2_drain_of_a_node_holding_a_stopped_sandbox_is_refused() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut state = kubernetes_state(&db.pool).await?;
    state.drain_v2_enabled = true;
    let actor = managing_org_admin(&db.pool).await?;
    let node_id = insert_k8s_node(&db.pool, Drain::None).await?;
    let stopped = sandbox_on_node(&db.pool, node_id, SandboxLifecycle::Stopped).await?;
    let running = sandbox_on_node(&db.pool, node_id, SandboxLifecycle::Started).await?;
    let probe = CountedPreview::listing(&[running, stopped]);
    state.v2_drain_probe = probe.clone();

    let (answer, body) = post_drain_response(
        &state,
        &actor,
        node_id,
        DrainAction::Drain,
        v2_request(Some(3600)),
    )
    .await?;
    assert_eq!(answer, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "drain_v2_stopped_sandboxes", "{body}");
    assert_eq!(body["stopped"], 1, "{body}");
    assert_eq!(
        body["stopped_sandbox_ids"],
        serde_json::json!([stopped.to_string()])
    );
    let error = body["error"].as_str().unwrap_or_default();
    assert!(
        error.contains("1 stopped sandbox") && error.contains("delete them, or start them"),
        "{body}"
    );
    assert_eq!(probe.calls(), 1);
    assert_eq!(
        v2_columns(&db.pool, node_id).await?.0,
        None,
        "the refusal writes nothing"
    );

    let mut tx = db.pool.begin().await?;
    delete_with_dependents(&mut *tx, stopped).await?;
    tx.commit().await?;
    post_drain(
        &state,
        &actor,
        node_id,
        DrainAction::Drain,
        v2_request(Some(3600)),
    )
    .await;
    assert_eq!(
        v2_columns(&db.pool, node_id).await?.1.as_deref(),
        Some("v2")
    );
    assert_eq!(probe.calls(), 2);
    for repeat in [v2_request(None), v2_request(Some(600))] {
        post_drain(&state, &actor, node_id, DrainAction::Drain, repeat).await;
    }
    assert_eq!(probe.calls(), 2, "a repeat asks the node nothing");
    Ok(())
}

/// The node's own preview decides which stopped sandboxes it holds: a stale
/// stopped row homed on the node that the preview doesn't list (a
/// replacement node that reused the node's id) refuses nothing, and a
/// preview that can't be read skips the check, so the drain starts.
#[tokio::test(flavor = "current_thread")]
async fn a_v2_drain_follows_the_nodes_preview_not_a_stale_stopped_row() -> TestResult {
    if !enter_direct_test_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let actor = managing_org_admin(&db.pool).await?;
    for (case, fails) in [("a stale stopped row", false), ("a failed preview", true)] {
        let mut state = kubernetes_state(&db.pool).await?;
        state.drain_v2_enabled = true;
        let node_id = insert_k8s_node(&db.pool, Drain::None).await?;
        let stale = sandbox_on_node(&db.pool, node_id, SandboxLifecycle::Stopped).await?;
        let probe = std::sync::Arc::new(CountedPreview {
            pending: if fails {
                vec![stale.to_string()]
            } else {
                Vec::new()
            },
            fails,
            calls: std::sync::atomic::AtomicUsize::new(0),
        });
        state.v2_drain_probe = probe.clone();
        let (answer, body) = post_drain_response(
            &state,
            &actor,
            node_id,
            DrainAction::Drain,
            v2_request(Some(3600)),
        )
        .await?;
        assert_ne!(answer, StatusCode::CONFLICT, "{case}: {body}");
        let (phase, engine, _, _) = v2_columns(&db.pool, node_id).await?;
        assert_eq!(
            (phase.as_deref(), engine.as_deref()),
            (Some("draining"), Some("v2")),
            "{case}: the drain starts"
        );
        assert_eq!(probe.calls(), 1, "{case}");
    }
    Ok(())
}

/// `:force-upload-local-snapshots` against `node_id`, as the handler answers.
async fn post_force_upload(
    state: &AppState,
    actor: &User,
    node_id: NodeId,
) -> TestResult<(StatusCode, serde_json::Value)> {
    let response = super::apply_force_upload_local_snapshots(
        State(state.clone()),
        Extension(AuthUser(actor.clone())),
        node_id,
    )
    .await
    .into_response();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024).await?;
    Ok((status, serde_json::from_slice(&bytes)?))
}

/// A suspended sandbox pinned to `node_id` with no snapshot in the catalog:
/// one `:force-upload-local-snapshots` lists and asks the node to upload.
async fn insert_pinned_local_only(
    pool: &PgPool,
    node_id: NodeId,
) -> TestResult<pplx_space_sandbox_model::SandboxId> {
    sandbox_on_node(pool, node_id, SandboxLifecycle::Suspended).await
}

/// Swaps `state`'s substrate for one whose pod cache holds a ready node-api
/// pod on `node_id`'s Kubernetes node, at `worker` on loopback, so an upload
/// the handler asks of that node reaches `worker`.
async fn reach_worker(
    state: &mut AppState,
    pool: &PgPool,
    node_id: NodeId,
    worker: &ScriptedWorker,
) -> TestResult {
    let k8s_node_name = node_row(pool, node_id)
        .await?
        .substrate_node_id
        .ok_or("no node_k8s row")?;
    let mut pod = node_api_pod_on_node(&format!("space-worker-{node_id}"), &k8s_node_name);
    pod.metadata.annotations = Some(std::collections::BTreeMap::from([(
        "space.pplx.net/node-api-port".to_string(),
        worker.port.to_string(),
    )]));
    if let Some(status) = pod.status.as_mut() {
        status.pod_ip = Some("127.0.0.1".to_string());
    }
    state.sandbox_controller = SandboxController::new(Substrate::from_kubernetes(
        substrate_with_store_client_proxy_port_and_pods(
            pool.clone(),
            unreachable_kube_client(),
            pplx_space_sandbox_pod::DEFAULT_SANDBOX_PROXY_PORT,
            vec![pod],
        ),
    ));
    Ok(())
}

/// The sandboxes `worker` was asked to upload a snapshot of, in arrival order.
fn uploads_requested(worker: &ScriptedWorker) -> TestResult<Vec<String>> {
    use prost::Message as _;

    worker
        .received("WorkerApi/EnqueueSandboxArtifactBackup")
        .into_iter()
        .map(|message| {
            Ok(
                pplx_space_sbx_mgr_client::proto::EnqueueArtifactBackupRequest::decode(message)?
                    .sandbox_id,
            )
        })
        .collect()
}

/// `:force-upload-local-snapshots` on a node whose drain is v2, in every
/// phase and while its cancel is pending, is a 409 with its own code. A v1
/// `drained` node and a v1 forced `draining` node still admit the call and
/// ask the node to upload the pinned sandbox's snapshot, which the answer
/// lists in `reuploaded` or `failed`; a gentle v1 drain and a node with no
/// drain are still refused, without the code. No refused call asks the node
/// for an upload.
///
/// Every node has a ready node-api pod at a scripted worker, which records the
/// upload requests it gets. An upload the fan-out's re-check aborts is listed
/// in `failed` as well, so the answer alone can't tell it from an attempted
/// one; the worker's requests can.
#[tokio::test(flavor = "current_thread")]
async fn force_upload_is_refused_under_a_v2_drain_and_runs_under_v1() -> TestResult {
    // Pinned to Direct as [`enter_direct_test_process`] pins it, with the
    // plaintext transport and node-api credentials the scripted worker takes.
    if !crate::test_support::enter_sim_worker_process_with_owned_token_files_and(&[(
        "SPACE_K8S_CONTROL_PLANE",
        Some(std::ffi::OsStr::new("false")),
    )]) {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut state = kubernetes_state(&db.pool).await?;
    let actor = managing_org_admin(&db.pool).await?;
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;

    for (case, phase) in [
        ("v2 draining", Some("draining")),
        ("v2 drained", Some("drained")),
        ("v2 terminating", Some("terminating")),
        ("v2 cancel pending", None),
    ] {
        let node_id = insert_k8s_node(&db.pool, v2(phase)).await?;
        let sandbox_id = insert_pinned_local_only(&db.pool, node_id).await?;
        reach_worker(&mut state, &db.pool, node_id, &worker).await?;
        let (status, body) = post_force_upload(&state, &actor, node_id).await?;
        assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
        assert_eq!(
            body["code"], "drain_v2_uploads_local_snapshots",
            "{case}: {body}"
        );
        assert!(
            !uploads_requested(&worker)?.contains(&sandbox_id.to_string()),
            "{case}: the node was asked to upload"
        );
    }

    let v1 = |phase, mode| Drain::V1 { phase, mode };
    for (case, drain, runs) in [
        ("v1 drained", v1("drained", NodeDrainMode::Gentle), true),
        (
            "v1 forced draining",
            v1("draining", NodeDrainMode::Forced),
            true,
        ),
        (
            "v1 gentle draining",
            v1("draining", NodeDrainMode::Gentle),
            false,
        ),
        ("no drain", Drain::None, false),
    ] {
        let node_id = insert_k8s_node(&db.pool, drain).await?;
        let sandbox_id = insert_pinned_local_only(&db.pool, node_id).await?;
        reach_worker(&mut state, &db.pool, node_id, &worker).await?;
        let (status, body) = post_force_upload(&state, &actor, node_id).await?;
        assert_eq!(
            uploads_requested(&worker)?.contains(&sandbox_id.to_string()),
            runs,
            "{case}: whether the node was asked to upload: {body}"
        );
        if runs {
            assert_eq!(status, StatusCode::OK, "{case}: {body}");
            let answer: pplx_space_admin_protocol::ForceUploadLocalSnapshotsResponse =
                serde_json::from_value(body.clone())?;
            let attempted: Vec<_> = answer
                .reuploaded
                .iter()
                .copied()
                .chain(answer.failed.iter().map(|failure| failure.sandbox_id))
                .collect();
            assert_eq!(attempted, [sandbox_id], "{case}: {body}");
        } else {
            assert_eq!(status, StatusCode::CONFLICT, "{case}: {body}");
            assert!(body.get("code").is_none(), "{case}: {body}");
        }
    }
    Ok(())
}
