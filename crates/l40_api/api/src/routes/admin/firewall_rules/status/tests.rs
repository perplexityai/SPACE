//! Route tests through the admin router. The store's status tests cover
//! counting, paging, evidence, snapshots and side effects; these cover the
//! gate, the refusals and the JSON each view answers.

use axum::http::{Method, StatusCode};
use pplx_space_firewall_rules_store::test_support::{rollout, save_targets, set_phase};
use pplx_space_sql_locator::sql;
use serde_json::json;
use uuid::Uuid;

use super::*;
use crate::routes::admin::test_fixtures::{
    AdminRouterHarness, TestResult, admin_router_harness, assert_error_contains,
};

/// Catches a view mounted outside the admin gate, a malformed id, phase or
/// query key read as unknown or ignored, and an unknown rollout or revision answered
/// as empty.
#[tokio::test(flavor = "current_thread")]
async fn bad_callers_and_requests_are_refused() -> TestResult {
    let Some(h) = admin_router_harness().await? else {
        return Ok(());
    };
    let unknown = Uuid::now_v7();
    for path in [
        "/firewall-rollouts".to_owned(),
        format!("/firewall-rollouts/{unknown}"),
        format!("/firewall-rollouts/{unknown}/items"),
        format!("/firewall-rules/revisions/{unknown}"),
    ] {
        h.assert_refused_to_non_operators(Method::GET, &path, None)
            .await;
    }
    for (path, status, needle) in [
        (
            "/firewall-rollouts/nope".to_owned(),
            StatusCode::BAD_REQUEST,
            "invalid rollout id",
        ),
        (
            "/firewall-rollouts/nope/items".to_owned(),
            StatusCode::BAD_REQUEST,
            "invalid rollout id",
        ),
        (
            format!("/firewall-rollouts/{unknown}/items?phase=skipped"),
            StatusCode::BAD_REQUEST,
            "unknown item phase",
        ),
        (
            "/firewall-rules/revisions/nope".to_owned(),
            StatusCode::BAD_REQUEST,
            "invalid revision id",
        ),
        (
            format!("/firewall-rollouts/{unknown}"),
            StatusCode::NOT_FOUND,
            "no firewall rules rollout",
        ),
        (
            format!("/firewall-rollouts/{unknown}/items"),
            StatusCode::NOT_FOUND,
            "no firewall rules rollout",
        ),
        (
            format!("/firewall-rules/revisions/{unknown}"),
            StatusCode::NOT_FOUND,
            "no firewall rules revision",
        ),
    ] {
        let (answered, body) = h.as_operator(Method::GET, &path, &[], None).await;
        assert_eq!(answered, status, "{path}: {body}");
        assert_error_contains(&body, needle);
    }
    // A misspelled filter isn't an unfiltered list; axum answers in plain text.
    for path in [
        "/firewall-rollouts?unfinshed=true".to_owned(),
        format!("/firewall-rollouts/{unknown}/items?phse=done"),
    ] {
        let (answered, body) = h.as_operator(Method::GET, &path, &[], None).await;
        assert_eq!(answered, StatusCode::BAD_REQUEST, "{path}: {body}");
        assert!(
            body.as_str()
                .is_some_and(|text| text.contains("unknown field")),
            "{body}"
        );
    }
    Ok(())
}

/// `path`'s body, answered 200 to the operator.
async fn get(h: &AdminRouterHarness, path: String) -> serde_json::Value {
    let (status, body) = h.as_operator(Method::GET, &path, &[], None).await;
    assert_eq!(status, StatusCode::OK, "{path}: {body}");
    body
}

/// Catches a field dropped or renamed in a view, awaiting promotion outside
/// a canary with a done target, adoption not read from the control row or
/// read as "anything adopted", the unfinished filter or an item filter or
/// cursor not passed through, two count fields swapped, a completed
/// rollout's skipped targets not reported or another phase's counted, its
/// skips not split by reason, and an item's skip, node or blocker not served
/// by its name.
#[tokio::test(flavor = "current_thread")]
async fn each_view_answers_the_stored_progress() -> TestResult {
    let Some(h) = admin_router_harness().await? else {
        return Ok(());
    };
    let pool = &h.db.pool;
    let completed = rollout(pool, "completed").await?;
    let aborted = rollout(pool, "aborted").await?;
    let canary = rollout(pool, "canary").await?;
    let node = NodeId::new();
    save_targets(pool, canary, &[node]).await?;
    // Beside it, a different count in each state, so no two count fields
    // can be swapped unseen.
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_rollout_items (
             rollout_id, node_id, phase, lease_token, lease_expires_at,
             issued_assignment_generation, issued_at
         )
         SELECT $1, gen_random_uuid(), phase,
                CASE WHEN phase = 'in_flight' THEN gen_random_uuid() END,
                CASE WHEN phase = 'in_flight' THEN now() + interval '1 hour' END,
                CASE WHEN issued THEN 1 END,
                CASE WHEN issued THEN now() END
         FROM (VALUES ('pending', false, 2), ('pending', true, 4), ('in_flight', false, 5),
                      ('failed', true, 6)) AS state (phase, issued, count),
              generate_series(1, count)"
    ))
    .bind(canary)
    .execute(pool)
    .await?;
    let path = format!("/firewall-rollouts/{canary}");

    let status = store::read_rollout(pool, canary)
        .await?
        .ok_or("no rollout")?;
    let expected = json!({
        "id": canary.0,
        "to_revision_id": status.to_revision_id.0,
        "phase": "canary",
        "generation": status.generation,
        "reason": "test rollout",
        "created_at": status.created_at.to_string(),
        "created_by_user_id": null,
        "updated_at": status.updated_at.to_string(),
        "updated_by_user_id": null,
        "finished_at": null,
        "targets": 18,
        "items": {"unissued": 3, "awaiting_proof": 4, "in_flight": 5, "done": 0, "failed": 6},
        "skipped": 0,
        "skips": {"node_offline": 0, "node_unregistered": 0, "node_fenced": 0, "unrecorded": 0},
        "adopted": false,
        "awaiting_promotion": false,
    });
    assert_eq!(get(&h, path.clone()).await, expected);

    sqlx::query(sql!(
        "UPDATE firewall_rules_rollout_items
         SET phase = 'done', issued_assignment_generation = 1, issued_at = now()
         WHERE node_id = $1"
    ))
    .bind(node)
    .execute(pool)
    .await?;
    for (phase, awaiting) in [("canary", true), ("paused", false), ("rolling", false)] {
        set_phase(pool, canary, phase).await?;
        let body = get(&h, path.clone()).await;
        assert_eq!(
            (&body["phase"], &body["awaiting_promotion"]),
            (&json!(phase), &json!(awaiting))
        );
    }
    sqlx::query(sql!(
        "UPDATE firewall_rules_control SET enrollment_default_revision_id = $1"
    ))
    .bind(status.to_revision_id)
    .execute(pool)
    .await?;
    assert_eq!(get(&h, path.clone()).await["adopted"], true);
    // Another revision is adopted while a rollout runs.
    assert_eq!(
        get(&h, format!("/firewall-rollouts/{completed}")).await["adopted"],
        false
    );

    let listed = |body: serde_json::Value| -> Vec<serde_json::Value> {
        body["rollouts"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|rollout| json!([rollout["id"], rollout["reason"], rollout["adopted"]]))
            .collect()
    };
    let reason = "test rollout";
    // A completed rollout's unissued targets are the ones its completion
    // skipped.
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_rollout_items (rollout_id, node_id, phase)
         SELECT $1, gen_random_uuid(), 'pending' FROM generate_series(1, 2)"
    ))
    .bind(completed)
    .execute(pool)
    .await?;
    assert_eq!(
        get(&h, format!("/firewall-rollouts/{completed}")).await["skipped"],
        2
    );
    // One skipped as offline, with its reason recorded; the other completed
    // before reasons were.
    let offline = sqlx::query_scalar::<_, Uuid>(sql!(
        "UPDATE firewall_rules_rollout_items
         SET skip_reason = 'node_offline', skipped_at = now(),
             offline_since = now() - interval '1 hour'
         WHERE node_id = (SELECT node_id FROM firewall_rules_rollout_items
                          WHERE rollout_id = $1 ORDER BY node_id LIMIT 1)
         RETURNING node_id"
    ))
    .bind(completed)
    .fetch_one(pool)
    .await?;
    assert_eq!(
        get(&h, format!("/firewall-rollouts/{completed}")).await["skips"],
        json!({"node_offline": 1, "node_unregistered": 0, "node_fenced": 0, "unrecorded": 1})
    );
    let skipped_item = store::list_rollout_items(pool, completed, None, None, PAGE_SIZE)
        .await?
        .ok_or("no rollout")?
        .items
        .into_iter()
        .find_map(|item| item.skip.filter(|_| item.node_id.as_uuid() == offline))
        .ok_or("no skip")?;
    let served = get(&h, format!("/firewall-rollouts/{completed}/items")).await;
    assert_eq!(
        (&served["items"][0]["skip"], &served["items"][0]["blocker"]),
        (
            &json!({
                "reason": "node_offline",
                "skipped_at": skipped_item.skipped_at.to_string(),
                "offline_since": skipped_item.offline_since.map(|at| at.to_string()),
            }),
            // Finished: nothing to unblock.
            &json!(null)
        )
    );
    let page = get(&h, "/firewall-rollouts".to_owned()).await;
    let skipped: Vec<_> = page["rollouts"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|rollout| json!([rollout["id"], rollout["skipped"]]))
        .collect();
    assert_eq!(
        skipped,
        [
            json!([canary.0, 0]),
            json!([aborted.0, 0]),
            json!([completed.0, 2])
        ]
    );
    sqlx::query(sql!(
        "DELETE FROM firewall_rules_rollout_items WHERE rollout_id = $1"
    ))
    .bind(completed)
    .execute(pool)
    .await?;
    assert_eq!(
        listed(get(&h, "/firewall-rollouts?unfinished=true".to_owned()).await),
        [json!([canary.0, reason, true])]
    );
    assert_eq!(
        listed(get(&h, "/firewall-rollouts".to_owned()).await),
        [
            json!([canary.0, reason, true]),
            json!([aborted.0, reason, false]),
            json!([completed.0, reason, false]),
        ]
    );

    sqlx::query(sql!(
        "WITH assignment AS (
             INSERT INTO firewall_rules_node_assignments (node_id, assignment_generation, revision_id)
             VALUES ($1, 1, $2))
         INSERT INTO firewall_rules_node_observations (
             node_id, manager_epoch, accepted_round, accepted_round_issued_at, accepted_report
         )
         VALUES ($1, 1, 7, now(), '{}')"
    ))
    .bind(node)
    .bind(status.to_revision_id)
    .execute(pool)
    .await?;
    let done_item = async || -> TestResult<RolloutItem> {
        let page = store::list_rollout_items(pool, canary, Some(ItemPhase::Done), None, PAGE_SIZE)
            .await?
            .ok_or("no rollout")?;
        Ok(page.items.into_iter().next().ok_or("no done item")?)
    };
    let item = done_item().await?;
    let mut served = get(&h, format!("{path}/items?phase=done")).await;
    let later = done_item().await?;
    // Each read floors the age at its own statement time, so the served age
    // is bounded by the reads around it, not necessarily equal to either.
    let ages = [&item, &later].map(|item| item.evidence.map(|evidence| evidence.age_seconds));
    let age = served["items"][0]["evidence"]
        .as_object_mut()
        .and_then(|evidence| evidence.remove("age_seconds"))
        .and_then(|age| age.as_i64());
    assert!(ages[0] <= age && age <= ages[1], "{age:?} outside {ages:?}");
    let issued_at = item.issued.ok_or("not issued")?.issued_at.to_string();
    let evidence = item.evidence.ok_or("no evidence")?;
    assert_eq!(
        served,
        json!({
            "items": [{
                "node_id": node,
                "phase": "done",
                "attempts": 0,
                "last_error": null,
                "issued": {"assignment_generation": 1, "issued_at": issued_at},
                "next_check_at": null,
                "lease_expires_at": null,
                "updated_at": item.updated_at.to_string(),
                "current_assignment": {
                    "assignment_generation": 1,
                    "revision_id": status.to_revision_id.0,
                },
                "assignment_changed_since_issue": false,
                "evidence": {
                    "accepted_round": 7,
                    "round_issued_at": evidence.round_issued_at.to_string(),
                    "within_report_window": true,
                },
                "skip": null,
                "node": {
                    "registered": false,
                    "fenced": false,
                    "online": false,
                    "offline_since": null,
                },
                "blocker": null,
            }],
            "next_after": null,
        })
    );
    // No node of the canary's other targets is registered, so each is
    // removed, until one registers with no status yet, so it's offline.
    let pending = get(&h, format!("{path}/items?phase=pending")).await;
    assert_eq!(pending["items"][0]["blocker"], "node_removed");
    let registered: Uuid = serde_json::from_value(pending["items"][1]["node_id"].clone())?;
    pplx_space_node_test_fixtures::insert_ready_worker_node(pool, NodeId::from_uuid(registered))
        .await?;
    let pending = get(&h, format!("{path}/items?phase=pending")).await;
    let blockers = [0, 1].map(|i| &pending["items"][i]["blocker"]);
    assert_eq!(blockers, [&json!("node_removed"), &json!("node_offline")]);

    // A page past PAGE_SIZE, and the cursor taken back.
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_rollout_items (rollout_id, node_id, phase)
         SELECT $1, gen_random_uuid(), 'done' FROM generate_series(1, 101)"
    ))
    .bind(completed)
    .execute(pool)
    .await?;
    let first = get(&h, format!("/firewall-rollouts/{completed}/items")).await;
    let cursor = &first["items"][99]["node_id"];
    assert_eq!(
        (
            first["items"].as_array().map(Vec::len),
            &first["next_after"]
        ),
        (Some(100), cursor)
    );
    let cursor = cursor.as_str().ok_or("no cursor")?;
    let last = get(
        &h,
        format!("/firewall-rollouts/{completed}/items?after={cursor}"),
    )
    .await;
    assert_eq!(
        (last["items"].as_array().map(Vec::len), &last["next_after"]),
        (Some(1), &json!(null))
    );

    let revision = get(
        &h,
        format!("/firewall-rules/revisions/{}", status.to_revision_id),
    )
    .await;
    let (_, created_at) = store::read_revision_by_id(pool, status.to_revision_id)
        .await?
        .ok_or("no revision")?;
    assert_eq!(
        revision,
        json!({
            "revision_id": status.to_revision_id.0,
            "created_at": created_at.to_string(),
            "revision": {"schema_version": 1, "rules": []},
        })
    );
    Ok(())
}
