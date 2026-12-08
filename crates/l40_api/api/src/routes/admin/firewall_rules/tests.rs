//! Route tests against Postgres, through the admin router's real auth and
//! audit middleware, and unit tests of start refusals' responses, including
//! the slot race and an unqualified target, which no route test reaches. The
//! decoder's rejection tables (protocol crate) and the store's start tests
//! cover the rest: unsupported schemas, rules, and writing nothing on a
//! refusal.

use axum::http::Method;
use pplx_space_accounts::NodeId;
use pplx_space_cluster_trigger_queue::queued_triggers;
use pplx_space_firewall_rules_model::{FirewallRuleRevision, diff};
use pplx_space_firewall_rules_store::RolloutId;
use pplx_space_firewall_rules_store::test_support::promotable_canary;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::Db;
use pplx_space_sql_locator::sql;
use serde_json::{Value, json};
use uuid::Uuid;

use super::*;
use crate::routes::admin::test_fixtures::{
    AdminRouterHarness, TestResult, admin_router_harness, assert_error_contains,
};

const EMPTY: &str = r#"{"schema_version":1,"rules":[]}"#;

/// A push body with these fields spliced in as written.
fn push(expected: &str, revision: &str) -> String {
    format!(r#"{{"expected_adopted_revision_id":{expected},"reason":"r","revision":{revision}}}"#)
}

async fn post(h: &AdminRouterHarness, body: String) -> (StatusCode, Value) {
    h.as_operator_raw(Method::POST, "/firewall-rollouts", &body)
        .await
}

/// The stale-precondition body for `adopted`, with its id or an explicit null.
fn stale(adopted: AdoptedRevision) -> Value {
    let id = match adopted {
        AdoptedRevision::NoRevision => None,
        AdoptedRevision::Revision(RevisionId(id)) => Some(id),
    };
    json!({
        "error": format!(
            "{}; read GET /firewall-rules and review the candidate again",
            StartError::Stale { adopted }
        ),
        "adopted_revision_id": id,
    })
}

/// Store an empty revision and adopt it.
async fn adopt_empty(h: &AdminRouterHarness) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    sqlx::query(sql!(
        "WITH revision AS (
             INSERT INTO firewall_rules_revisions (id, ruleset_format_version, ruleset)
             VALUES ($1, 1, '[]') RETURNING id)
         UPDATE firewall_rules_control
         SET enrollment_default_revision_id = (SELECT id FROM revision)"
    ))
    .bind(id)
    .execute(&h.db.pool)
    .await?;
    Ok(id)
}

/// Catches a route mounted outside the managing-organization admin gate.
#[tokio::test(flavor = "current_thread")]
async fn only_managing_organization_admins_reach_the_firewall_routes() -> TestResult {
    let Some(h) = admin_router_harness().await? else {
        return Ok(());
    };
    h.assert_refused_to_non_operators(Method::GET, "/firewall-rules", None)
        .await;
    let body = serde_json::from_str(&push("null", EMPTY))?;
    h.assert_refused_to_non_operators(Method::POST, "/firewall-rollouts", Some(body))
        .await;
    h.assert_refused_to_non_operators(
        Method::POST,
        "/firewall-rollouts:rollback",
        Some(json!({"expected_adopted_revision_id": null, "reason": "r"})),
    )
    .await;
    h.assert_refused_to_non_operators(
        Method::POST,
        &format!("/firewall-rollouts/{}:pause", Uuid::now_v7()),
        Some(json!({"reason": "r"})),
    )
    .await;
    Ok(())
}

/// Catches an absent revision answered without explicit nulls, a document
/// embedded as anything but the revision object, and a store fault answered
/// as a first push or with its detail.
#[tokio::test(flavor = "current_thread")]
async fn the_preview_base_is_the_adopted_document_or_explicit_nulls() -> TestResult {
    let Some(h) = admin_router_harness().await? else {
        return Ok(());
    };
    let (status, body) = h
        .as_operator(Method::GET, "/firewall-rules", &[], None)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"adopted_revision_id": null, "revision": null}));

    let adopted = adopt_empty(&h).await?;
    let (status, body) = h
        .as_operator(Method::GET, "/firewall-rules", &[], None)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({"adopted_revision_id": adopted, "revision": {"schema_version": 1, "rules": []}})
    );

    sqlx::query(sql!("DELETE FROM firewall_rules_control"))
        .execute(&h.db.pool)
        .await?;
    let (status, body) = h
        .as_operator(Method::GET, "/firewall-rules", &[], None)
        .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(body, json!({"error": "Internal server error"}));
    Ok(())
}

/// Catches a precondition that may be omitted or repeated, a candidate
/// reparsed before the strict decoder (dropping its duplicate key), a body
/// that may name more than the request, and a bad reason reported as
/// disabled.
#[tokio::test(flavor = "current_thread")]
async fn an_ambiguous_push_is_a_bad_request() -> TestResult {
    let Some(h) = admin_router_harness().await? else {
        return Ok(());
    };
    let a = Uuid::now_v7();
    for (body, needle) in [
        (
            format!(r#"{{"reason":"r","revision":{EMPTY}}}"#),
            "missing field `expected_adopted_revision_id`",
        ),
        (
            push(r#""not-a-uuid""#, EMPTY),
            "invalid firewall rollout body",
        ),
        (
            format!(
                r#"{{"expected_adopted_revision_id":null,"expected_adopted_revision_id":"{a}","reason":"r","revision":{EMPTY}}}"#
            ),
            "duplicate field `expected_adopted_revision_id`",
        ),
        (
            push("null", r#"{"schema_version":1,"rules":[],"rules":[]}"#),
            "duplicate field `rules`",
        ),
        (
            format!(
                r#"{{"expected_adopted_revision_id":null,"reason":"r","revision":{EMPTY},"actor":"{a}"}}"#
            ),
            "unknown field `actor`",
        ),
        (
            format!(r#"{{"expected_adopted_revision_id":null,"reason":"","revision":{EMPTY}}}"#),
            "the reason must be 1 to 1024 characters",
        ),
    ] {
        let (status, response) = post(&h, body.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {response}");
        assert_error_contains(&response, needle);
    }
    Ok(())
}

/// Catches a valid push that doesn't reach the store's production gate, a
/// precondition checked after it, and a conflict that loses the adopted
/// revision (or its absence) or the rollout in progress.
#[tokio::test(flavor = "current_thread")]
async fn a_valid_push_reaches_the_store_and_keeps_its_refusals() -> TestResult {
    let Some(h) = admin_router_harness().await? else {
        return Ok(());
    };
    let (status, body) = post(&h, push("null", EMPTY)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body, json!({"error": StartError::NotEnabled.to_string()}));

    let unknown = Uuid::now_v7();
    let (status, body) = post(&h, push(&format!(r#""{unknown}""#), EMPTY)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body, stale(AdoptedRevision::NoRevision));

    let adopted = adopt_empty(&h).await?;
    let (status, body) = post(&h, push("null", EMPTY)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body, stale(AdoptedRevision::Revision(RevisionId(adopted))));

    // An unfinished canary of the adopted revision itself, as a planned
    // release's rollout leaves one: the start refuses beside it whatever its
    // target.
    let adopted_rollout = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_rollouts (id, to_revision_id, phase, unfinished_slot, reason)
         VALUES ($1, $2, 'canary', 1, 'seeded')"
    ))
    .bind(adopted_rollout)
    .bind(adopted)
    .execute(&h.db.pool)
    .await?;
    let (status, body) = post(&h, push(&format!(r#""{adopted}""#), EMPTY)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body,
        json!({
            "error": StartError::RolloutInProgress(RolloutId(adopted_rollout)).to_string(),
            "rollout_id": adopted_rollout,
        })
    );

    // Once it finishes, a canary of another revision, as the firewall store
    // seeds one, refuses the start the same way.
    pplx_space_firewall_rules_store::test_support::set_phase(
        &h.db.pool,
        RolloutId(adopted_rollout),
        "completed",
    )
    .await?;
    let rollout =
        pplx_space_firewall_rules_store::test_support::rollout(&h.db.pool, "canary").await?;
    let (status, body) = post(&h, push(&format!(r#""{adopted}""#), EMPTY)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        body,
        json!({
            "error": StartError::RolloutInProgress(rollout).to_string(),
            "rollout_id": rollout.0,
        })
    );
    Ok(())
}

/// Catches the startup read of the enrollment switch dropped, a push or a
/// rollback that doesn't hand it to the store, and a push or a rollback with
/// no live worker not refused as a 409.
#[tokio::test(flavor = "current_thread")]
async fn enabled_starts_target_live_workers() -> TestResult {
    // The child process builds the router from its environment.
    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_K8S_CONTROL_PLANE",
            Some(std::ffi::OsStr::new("false")),
        ),
        (
            pplx_space_firewall_rules_model::Enrollment::ENV,
            Some(std::ffi::OsStr::new("true")),
        ),
    ]) {
        return Ok(());
    }
    let Some(h) = admin_router_harness().await? else {
        return Ok(());
    };
    let no_live_workers = (
        StatusCode::CONFLICT,
        json!({"error": StartError::NoLiveWorkers.to_string()}),
    );
    assert_eq!(post(&h, push("null", EMPTY)).await, no_live_workers);
    let completed =
        pplx_space_firewall_rules_store::test_support::rollout(&h.db.pool, "completed").await?;
    let adopted: Uuid = sqlx::query_scalar(sql!(
        "UPDATE firewall_rules_control
         SET enrollment_default_revision_id =
             (SELECT to_revision_id FROM firewall_rules_rollouts WHERE id = $1)
         RETURNING enrollment_default_revision_id"
    ))
    .bind(completed)
    .fetch_one(&h.db.pool)
    .await?;
    let rollback = json!({
        "expected_adopted_revision_id": adopted,
        "reason": "r",
        "revision_id": adopted,
    });
    assert_eq!(roll_back(&h, rollback.to_string()).await, no_live_workers);
    let mut conn = h.db.pool.acquire().await?;
    let registration = pplx_space_node_registration_store::K8sNodeRegistration {
        node_id: NodeId::new(),
        name: "worker-a",
        uid: "uid-a",
        role: pplx_space_node_model::NodeRole::Worker,
        address: None,
        state: "ready",
        manage_state: true,
        instance_id: None,
    };
    assert!(
        pplx_space_node_registration_store::register_k8s_node(&mut *conn, registration, |_| {})
            .await?
    );
    let (status, body) = post(&h, push(&format!(r#""{adopted}""#), EMPTY)).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    Ok(())
}

/// A revision of rules each dropping one TCP destination port.
fn revision(rules: &[(&str, u16)]) -> FirewallRuleRevision {
    let rules: Vec<_> = rules
        .iter()
        .map(|(id, port)| {
            json!({
                "id": id,
                "all_of": [{"left": {"payload": {"protocol": "tcp", "field": "dport"}}, "op": "==", "right": port}]
            })
        })
        .collect();
    decode_revision(&json!({"schema_version": 1, "rules": rules}).to_string())
        .expect("a valid revision")
}

/// Catches a first push given a base, a change reported under the wrong
/// kind or rule, and a reorder-only review reported as no change.
#[test]
fn a_started_rollout_keeps_its_review() -> TestResult {
    let started = |review| {
        serde_json::to_value(started_response(StartedRollout {
            revision_id: RevisionId(Uuid::from_u128(1)),
            rollout_id: RolloutId(Uuid::from_u128(2)),
            generation: 0,
            review,
        }))
    };
    let base_id = RevisionId(Uuid::from_u128(3));
    assert_eq!(
        started(Review::FirstPush)?,
        json!({
            "revision_id": Uuid::from_u128(1),
            "rollout_id": Uuid::from_u128(2),
            "generation": 0,
            "review": {"kind": "first_push"},
        })
    );
    let base = revision(&[("dns", 53), ("web", 80), ("ssh", 22)]);
    let candidate = revision(&[("dns", 53), ("web", 8080), ("new", 443)]);
    let review = started(Review::Against {
        base: base_id,
        diff: diff(&base, &candidate),
    })?;
    assert_eq!(
        review["review"],
        json!({
            "kind": "against",
            "base_revision_id": base_id.0,
            "changes": [
                {"change": "replaced", "rule_id": "web"},
                {"change": "removed", "rule_id": "ssh"},
                {"change": "added", "rule_id": "new"},
            ],
            "reordered": false,
        })
    );
    let review = started(Review::Against {
        base: base_id,
        diff: diff(
            &revision(&[("dns", 53), ("web", 80)]),
            &revision(&[("web", 80), ("dns", 53)]),
        ),
    })?;
    assert_eq!(review["review"]["changes"], json!([]));
    assert_eq!(review["review"]["reordered"], true);
    Ok(())
}

/// Catches start refusals sharing a message or status, including the slot
/// race and an unqualified target, which no route test reaches.
#[tokio::test(flavor = "current_thread")]
async fn unreachable_refusals_stay_distinct() -> TestResult {
    async fn answer(error: StartError) -> TestResult<(StatusCode, Value)> {
        let response = start_error(error);
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
        Ok((status, serde_json::from_slice(&bytes)?))
    }
    let node = NodeId::new();
    for error in [StartError::SlotTaken, StartError::Unqualified(node)] {
        let message = error.to_string();
        assert_eq!(
            answer(error).await?,
            (StatusCode::CONFLICT, json!({"error": message}))
        );
    }
    let adopted = Uuid::now_v7();
    assert_eq!(
        answer(StartError::Stale {
            adopted: AdoptedRevision::Revision(RevisionId(adopted)),
        })
        .await?,
        (
            StatusCode::CONFLICT,
            stale(AdoptedRevision::Revision(RevisionId(adopted)))
        ),
    );
    let rollout = Uuid::now_v7();
    let error = StartError::RolloutInProgress(RolloutId(rollout));
    let message = error.to_string();
    assert_eq!(
        answer(error).await?,
        (
            StatusCode::CONFLICT,
            json!({"error": message, "rollout_id": rollout})
        ),
    );
    Ok(())
}

/// `rollout`'s whole header row, to show a refused change wrote nothing.
async fn header(h: &AdminRouterHarness, rollout: RolloutId) -> TestResult<String> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT to_jsonb(r)::text FROM firewall_rules_rollouts r WHERE id = $1"
    ))
    .bind(rollout)
    .fetch_one(&h.db.pool)
    .await?)
}

/// `verb` on `rollout` as the operator, with `If-Match: generation`.
async fn act(
    h: &AdminRouterHarness,
    rollout: RolloutId,
    verb: &str,
    generation: u64,
) -> (StatusCode, Value) {
    let generation = generation.to_string();
    h.as_operator(
        Method::POST,
        &format!("/firewall-rollouts/{rollout}:{verb}"),
        &[("if-match", &generation)],
        Some(json!({"reason": "operator's reason"})),
    )
    .await
}

/// Catches an optional or unparsed If-Match, a phase only the controller
/// writes taken for an operator's verb, a path that isn't an action on a
/// rollout answered as something else, and a body or reason that isn't
/// strictly the one field; each would write at the generation the request
/// names.
#[tokio::test(flavor = "current_thread")]
async fn a_malformed_action_writes_nothing() -> TestResult {
    let Some(h) = admin_router_harness().await? else {
        return Ok(());
    };
    let (rollout, _) = promotable_canary(&Db::from(h.db.pool.clone())).await?;
    let before = header(&h, rollout).await?;
    let (pause, promote) = (format!("{rollout}:pause"), format!("{rollout}:promote"));
    let missing = format!("{}:pause", Uuid::now_v7());
    let current = [("if-match", "0")];
    let reason = || json!({"reason": "r"});
    type Case<'a> = (&'a str, &'a [(&'a str, &'a str)], Value, StatusCode);
    let cases: [Case<'_>; 9] = [
        (&pause, &[], reason(), StatusCode::PRECONDITION_REQUIRED),
        (
            &pause,
            &[("if-match", "\"g0\"")],
            reason(),
            StatusCode::BAD_REQUEST,
        ),
        (
            &format!("{rollout}:complete"),
            &current,
            reason(),
            StatusCode::NOT_FOUND,
        ),
        (&missing, &current, reason(), StatusCode::NOT_FOUND),
        (
            &rollout.to_string(),
            &current,
            reason(),
            StatusCode::BAD_REQUEST,
        ),
        (
            "not-a-uuid:pause",
            &current,
            reason(),
            StatusCode::BAD_REQUEST,
        ),
        (&promote, &current, json!({}), StatusCode::BAD_REQUEST),
        (
            &promote,
            &current,
            json!({"reason": "r", "retry_failed": true}),
            StatusCode::BAD_REQUEST,
        ),
        (
            &promote,
            &current,
            json!({"reason": ""}),
            StatusCode::BAD_REQUEST,
        ),
    ];
    for (action, headers, body, expected) in cases {
        let path = format!("/firewall-rollouts/{action}");
        let (status, answer) = h
            .as_operator(Method::POST, &path, headers, Some(body.clone()))
            .await;
        assert_eq!(status, expected, "{action} {headers:?} {body}: {answer}");
    }
    assert_eq!(header(&h, rollout).await?, before);
    Ok(())
}

/// Catches a change that answers anything but the phase and generation it
/// left, or an abort that reaches another verb; a stale generation that
/// answers 409, or 412 before the phase's own refusal; a lost promotion's or
/// abort's retry that changes the rollout again or can't tell it landed; and
/// an abort whose wakeup doesn't queue `FirewallRulesChanged` for the worker
/// it moved to the adopted default, even behind a held trigger.
#[tokio::test(flavor = "current_thread")]
async fn each_change_answers_the_phase_and_generation_it_left() -> TestResult {
    let Some(h) = admin_router_harness().await? else {
        return Ok(());
    };
    // Something to move the canary's node back to.
    adopt_empty(&h).await?;
    let (rollout, node) = promotable_canary(&Db::from(h.db.pool.clone())).await?;
    insert_ready_worker_node(&h.db.pool, node).await?;
    let left = |phase: &str, generation: u64| json!({"id": rollout.0, "phase": phase, "generation": generation});
    assert_eq!(
        act(&h, rollout, "pause", 0).await,
        (StatusCode::OK, left("paused", 1))
    );
    let (status, body) = act(&h, rollout, "resume", 0).await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
    assert_eq!(
        (&body["refusal"], &body["phase"], &body["generation"]),
        (&json!("stale"), &json!("paused"), &json!(1))
    );
    assert_eq!(
        act(&h, rollout, "resume", 1).await,
        (StatusCode::OK, left("canary", 2))
    );
    assert_eq!(
        act(&h, rollout, "promote", 2).await,
        (StatusCode::OK, left("rolling", 3))
    );

    // The promotion's response was lost; it's sent again as it was.
    let (status, body) = act(&h, rollout, "promote", 2).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        (&body["refusal"], &body["phase"], &body["generation"]),
        (&json!("not_canary"), &json!("rolling"), &json!(3))
    );
    assert_error_contains(&body, "not_canary");

    // Held: backing off after a failed attempt.
    pplx_space_cluster_trigger_queue::enqueue_triggers(
        &h.db.pool,
        [node],
        ReconcileReason::NodeUpdated,
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE node_reconcile_triggers SET attempts = 1 WHERE node_id = $1"
    ))
    .bind(node)
    .execute(&h.db.pool)
    .await?;
    assert_eq!(
        act(&h, rollout, "abort", 3).await,
        (StatusCode::OK, left("aborted", 4))
    );
    let [trigger] = &queued_triggers(&h.db.pool, &[node]).await?[..] else {
        panic!("the abort didn't wake {node}");
    };
    assert_eq!(trigger.reasons, ["firewall_rules_changed", "node_updated"]);
    let (status, body) = act(&h, rollout, "abort", 3).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(
        (&body["refusal"], &body["phase"], &body["generation"]),
        (&json!("finished"), &json!("aborted"), &json!(4))
    );
    Ok(())
}

/// Catches a refusal answered with another status, or a wire name a caller
/// branches on changing.
#[test]
fn each_refusal_keeps_its_status_and_name() {
    let refusals = [
        (PhaseRefusal::Finished, StatusCode::CONFLICT, "finished"),
        (
            PhaseRefusal::AlreadyPaused,
            StatusCode::CONFLICT,
            "already_paused",
        ),
        (
            PhaseRefusal::NotResumable,
            StatusCode::CONFLICT,
            "not_resumable",
        ),
        (PhaseRefusal::NotCanary, StatusCode::CONFLICT, "not_canary"),
        (
            PhaseRefusal::Stale { expected: 1 },
            StatusCode::PRECONDITION_FAILED,
            "stale",
        ),
        (
            PhaseRefusal::CanaryNotDone,
            StatusCode::CONFLICT,
            "canary_not_done",
        ),
        (PhaseRefusal::Superseded, StatusCode::CONFLICT, "superseded"),
    ];
    for (refusal, status, name) in refusals {
        assert_eq!(
            (refusal_status(refusal), refusal_name(refusal)),
            (status, name)
        );
    }
}

/// `POST /firewall-rollouts:rollback` with `body` as written.
async fn roll_back(h: &AdminRouterHarness, body: String) -> (StatusCode, Value) {
    h.as_operator_raw(Method::POST, "/firewall-rollouts:rollback", &body)
        .await
}

/// Catches a push body read as a rollback, a precondition that may be
/// omitted, and a bad reason reaching the store's later refusals.
#[tokio::test(flavor = "current_thread")]
async fn an_ambiguous_rollback_is_a_bad_request() -> TestResult {
    let Some(h) = admin_router_harness().await? else {
        return Ok(());
    };
    for (body, needle) in [
        (push("null", EMPTY), "unknown field `revision`"),
        (
            r#"{"reason":"r"}"#.to_owned(),
            "missing field `expected_adopted_revision_id`",
        ),
        (
            r#"{"expected_adopted_revision_id":null,"reason":""}"#.to_owned(),
            "the reason must be 1 to 1024 characters",
        ),
    ] {
        let (status, response) = roll_back(&h, body.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {response}");
        assert_error_contains(&response, needle);
    }
    Ok(())
}

/// Catches a rollback refusal answered with the wrong status or without the
/// store's message, a precondition not passed to the store, and a valid
/// rollback that the enrollment switch, off, doesn't refuse as disabled.
#[tokio::test(flavor = "current_thread")]
async fn a_rollback_answers_as_a_push_does() -> TestResult {
    use pplx_space_firewall_rules_store::test_support::rollout;
    let Some(h) = admin_router_harness().await? else {
        return Ok(());
    };
    let body = |expected: Option<Uuid>, target: Option<Uuid>| {
        json!({"expected_adopted_revision_id": expected, "reason": "r", "revision_id": target})
            .to_string()
    };
    let error = |error: StartError| json!({"error": error.to_string()});
    let unknown = Uuid::now_v7();
    assert_eq!(
        roll_back(&h, body(None, None)).await,
        (StatusCode::CONFLICT, error(StartError::NoFormerDefault))
    );
    assert_eq!(
        roll_back(&h, body(None, Some(unknown))).await,
        (
            StatusCode::NOT_FOUND,
            error(StartError::UnknownRevision(RevisionId(unknown)))
        )
    );

    // A completed push, then an aborted one.
    let adopted = rollout(&h.db.pool, "completed").await?;
    let a: Uuid = sqlx::query_scalar(sql!(
        "UPDATE firewall_rules_control
         SET enrollment_default_revision_id =
             (SELECT to_revision_id FROM firewall_rules_rollouts WHERE id = $1)
         RETURNING enrollment_default_revision_id"
    ))
    .bind(adopted)
    .fetch_one(&h.db.pool)
    .await?;
    let aborted = rollout(&h.db.pool, "aborted").await?;
    let b: Uuid = sqlx::query_scalar(sql!(
        "SELECT to_revision_id FROM firewall_rules_rollouts WHERE id = $1"
    ))
    .bind(aborted)
    .fetch_one(&h.db.pool)
    .await?;
    assert_eq!(
        roll_back(&h, body(Some(a), Some(b))).await,
        (
            StatusCode::CONFLICT,
            error(StartError::NeverAdopted(RevisionId(b)))
        )
    );
    assert_eq!(
        roll_back(&h, body(Some(a), None)).await,
        (StatusCode::CONFLICT, error(StartError::NotEnabled))
    );
    Ok(())
}
