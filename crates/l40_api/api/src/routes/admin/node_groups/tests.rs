use super::*;
use crate::routes::admin::test_fixtures::{AdminRouterHarness, TestResult, admin_router_harness};
use axum::http::Method;
use pplx_space_accounts::OrgId;
use pplx_space_node_model::NodeGroupId;
use serde_json::{Value, json};

async fn post_group(
    harness: &AdminRouterHarness,
    name: &str,
    org_id: Option<OrgId>,
) -> (StatusCode, Value) {
    let body = match org_id {
        Some(org_id) => json!({ "name": name, "org_id": org_id }),
        None => json!({ "name": name, "is_default": false }),
    };
    harness
        .as_operator(Method::POST, "/node-groups", &[], Some(body))
        .await
}

async fn assign_group_org(
    harness: &AdminRouterHarness,
    group_id: &str,
    org_id: Option<OrgId>,
) -> (StatusCode, Value) {
    harness
        .as_operator(
            Method::POST,
            &format!("/node-groups/{group_id}:assign-org"),
            &[],
            Some(json!({ "org_id": org_id })),
        )
        .await
}

async fn delete_group(harness: &AdminRouterHarness, group_id: &str) -> (StatusCode, Value) {
    harness
        .as_operator(
            Method::DELETE,
            &format!("/node-groups/{group_id}"),
            &[],
            None,
        )
        .await
}

#[test]
fn parse_group_spec_accepts_bare_uuid_and_uuid_colon_action() {
    let id = NodeGroupId::new();

    let (parsed_id, action) = parse_group_spec(&id.to_string()).unwrap();
    assert_eq!(parsed_id, id);
    assert!(action.is_none());

    let (parsed_id, action) = parse_group_spec(&format!("{id}:assign-org")).unwrap();
    assert_eq!(parsed_id, id);
    assert!(matches!(action, Some(NodeGroupAction::AssignOrg)));

    let (_, action) = parse_group_spec(&format!("{id}:set-default")).unwrap();
    assert_eq!(action, Some(NodeGroupAction::SetDefault));
}

#[test]
fn parse_group_spec_rejects_unknown_action_with_not_found() {
    let id = Uuid::now_v7();
    let err = parse_group_spec(&format!("{id}:bogus")).unwrap_err();
    assert_eq!(err.0, StatusCode::NOT_FOUND);
}

#[test]
fn parse_group_spec_rejects_bad_uuid_with_bad_request() {
    let err = parse_group_spec("not-a-uuid:assign-org").unwrap_err();
    assert_eq!(err.0, StatusCode::BAD_REQUEST);
}

#[test]
fn parse_bare_group_id_rejects_action_suffix() {
    let id = NodeGroupId::new();
    let err = parse_bare_group_id(&format!("{id}:assign-org")).unwrap_err();
    assert_eq!(err.0, StatusCode::BAD_REQUEST);
    assert_eq!(parse_bare_group_id(&id.to_string()).unwrap(), id);
}

#[test]
fn json_body_is_required_for_admin_writes() {
    // An accidental empty `:assign-org` POST must not be interpreted as
    // an org release.
    let err = parse_json_body::<pplx_space_admin_protocol::AssignOrgRequest>(b"", "assign-org")
        .unwrap_err();
    assert_eq!(err.0, StatusCode::BAD_REQUEST);
}

#[test]
fn assign_org_body_rejects_unknown_fields() {
    // A typoed key (`org-id`) must surface as 400, not silently release
    // the group to generic.
    let err = parse_json_body::<pplx_space_admin_protocol::AssignOrgRequest>(
        br#"{"org-id": "00000000-0000-0000-0000-000000000001"}"#,
        "assign-org",
    )
    .unwrap_err();
    assert_eq!(err.0, StatusCode::BAD_REQUEST);
}

/// Write-side cluster invariant across `POST /node-groups`,
/// `POST /node-groups/{id}:assign-org`, and `DELETE /node-groups/{id}`:
/// dedicated groups may never be left behind with zero generic groups, while
/// full teardown to zero total groups remains permitted once no dedicated
/// groups exist.
#[tokio::test(flavor = "current_thread")]
async fn generic_group_invariant_guards_create_assign_org_and_delete() -> TestResult {
    use crate::routes::admin::test_fixtures::assert_error_contains;

    let Some(harness) = admin_router_harness().await? else {
        return Ok(());
    };
    let tenant_org = harness.tenant_org;
    let managing_org = harness.operator.org_id;

    // 1. Empty cluster `(0, 0)`: creating a dedicated group first is refused.
    let (status, body) = post_group(&harness, "tenant-first", Some(tenant_org)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_error_contains(&body, "generic");

    // 2. Seed a non-default generic group `(1, 0)`.
    let (status, g1) = post_group(&harness, "workers-g1", None).await;
    assert_eq!(status, StatusCode::CREATED, "{g1}");
    let g1_id = g1["id"].as_str().expect("group id").to_owned();
    let g1_group_id: NodeGroupId = g1_id.parse().expect("group uuid");

    // 2b. With a dedicated group also present `(1, 1)` so both
    // `allows_dedicating_generic` and `allows_deleting_generic` are `false`,
    // residue/occupancy checks still run ahead of the last-generic-group
    // invariant on occupied `g1` and return their structured conflict payloads.
    let (status, d0) = post_group(&harness, "workers-d0", Some(tenant_org)).await;
    assert_eq!(status, StatusCode::CREATED, "{d0}");
    let d0_id = d0["id"].as_str().expect("group id").to_owned();

    let worker_node =
        node_group_store::tests::insert_node_in_group(&harness.db.pool, g1_group_id).await?;
    node_group_store::tests::start_on(&harness.db.pool, worker_node).await?;
    let (status, body) = assign_group_org(&harness, &g1_id, Some(tenant_org)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["sandboxes_active"], json!(1), "{body}");
    assert_eq!(body["sandboxes_local_snapshots"], json!(0), "{body}");
    let (status, body) = delete_group(&harness, &g1_id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["nodes_count"], json!(1), "{body}");
    pplx_space_node_registration_store::node_group::mirror_worker_node_groups(
        &harness.db.pool,
        &[format!("node-{worker_node}")],
        &[None],
    )
    .await?;
    assert_eq!(delete_group(&harness, &d0_id).await.0, StatusCode::OK);

    // 3. Dedicating the sole generic group `(1, 0) -> (0, 1)` is refused.
    let (status, body) = assign_group_org(&harness, &g1_id, Some(tenant_org)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_error_contains(&body, "cannot dedicate the last generic node group");

    // 4. Deleting the sole non-default generic group when zero dedicated groups
    // exist `(1, 0) -> (0, 0)` remains allowed for full teardown.
    let (status, deleted) = delete_group(&harness, &g1_id).await;
    assert_eq!(status, StatusCode::OK, "{deleted}");

    // 5. Re-seed generic `g1` and add dedicated `d1` -> `(1, 1)`.
    let (status, g1) = post_group(&harness, "workers-g1", None).await;
    assert_eq!(status, StatusCode::CREATED, "{g1}");
    let g1_id = g1["id"].as_str().expect("group id").to_owned();

    let (status, d1) = post_group(&harness, "workers-tenant", Some(tenant_org)).await;
    assert_eq!(status, StatusCode::CREATED, "{d1}");
    let d1_id = d1["id"].as_str().expect("group id").to_owned();

    // 6. Deleting or dedicating `g1` while `d1` exists is refused.
    let (status, body) = delete_group(&harness, &g1_id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_error_contains(&body, "cannot delete the last generic node group");

    let (status, body) = assign_group_org(&harness, &g1_id, Some(managing_org)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_error_contains(&body, "cannot dedicate the last generic node group");

    // 7. With a second generic group `g2` `(2, 1)`, dedicating `g2`, moving it
    // between orgs, releasing it back to generic, and deleting it all succeed.
    let (status, g2) = post_group(&harness, "workers-g2", None).await;
    assert_eq!(status, StatusCode::CREATED, "{g2}");
    let g2_id = g2["id"].as_str().expect("group id").to_owned();

    let (status, dedicated_g2) = assign_group_org(&harness, &g2_id, Some(managing_org)).await;
    assert_eq!(status, StatusCode::OK, "{dedicated_g2}");
    assert_eq!(dedicated_g2["org_id"], json!(managing_org));

    let (status, reassigned_g2) = assign_group_org(&harness, &g2_id, Some(tenant_org)).await;
    assert_eq!(status, StatusCode::OK, "{reassigned_g2}");
    assert_eq!(reassigned_g2["org_id"], json!(tenant_org));

    let (status, released_g2) = assign_group_org(&harness, &g2_id, None).await;
    assert_eq!(status, StatusCode::OK, "{released_g2}");
    assert!(released_g2["org_id"].is_null());

    assert_eq!(delete_group(&harness, &g2_id).await.0, StatusCode::OK);

    // 8. Deleting dedicated `d1` first `(1, 1) -> (1, 0)` unlocks deleting `g1` `(0, 0)`.
    assert_eq!(delete_group(&harness, &d1_id).await.0, StatusCode::OK);
    assert_eq!(delete_group(&harness, &g1_id).await.0, StatusCode::OK);
    harness.db.pool.close().await;
    Ok(())
}

/// Concurrent scope-changing admin writes serialize through
/// `lock_generic_group_invariant` so two individually legal mutations can never
/// both commit and strand a dedicated group with zero generic groups.
#[tokio::test(flavor = "current_thread")]
async fn concurrent_scope_mutations_serialize_generic_group_invariant() -> TestResult {
    let Some(harness) = admin_router_harness().await? else {
        return Ok(());
    };
    let tenant_org = harness.tenant_org;

    let assert_committed_invariant = || async {
        let mut tx = harness.state.pool.begin().await.expect("begin check tx");
        let counts = node_group_store::scope_counts_in_tx(&mut tx)
            .await
            .expect("read scope counts");
        tx.commit().await.expect("commit check tx");
        assert!(
            counts.preserves_generic_group_invariant(),
            "committed cluster state violated generic-group invariant: {counts:?}"
        );
        counts
    };

    // Race A: from `(1, 0)`, creating a dedicated group vs deleting the generic group.
    for round in 0..4 {
        let (status, g) = post_group(&harness, &format!("race-a-g-{round}"), None).await;
        assert_eq!(status, StatusCode::CREATED, "{g}");
        let g_id = g["id"].as_str().expect("g id").to_owned();
        let d_name = format!("race-a-d-{round}");

        let ((create_status, create_body), (del_status, del_body)) = tokio::join!(
            post_group(&harness, &d_name, Some(tenant_org)),
            delete_group(&harness, &g_id),
        );
        match (create_status, del_status) {
            (StatusCode::CREATED, StatusCode::CONFLICT) => {
                let d_id = create_body["id"].as_str().expect("d id");
                assert_eq!(
                    assert_committed_invariant().await,
                    node_group_store::NodeGroupScopeCounts {
                        generic: 1,
                        dedicated: 1,
                    }
                );
                assert_eq!(delete_group(&harness, d_id).await.0, StatusCode::OK);
                assert_eq!(delete_group(&harness, &g_id).await.0, StatusCode::OK);
            }
            (StatusCode::CONFLICT, StatusCode::OK) => {
                assert_eq!(
                    assert_committed_invariant().await,
                    node_group_store::NodeGroupScopeCounts {
                        generic: 0,
                        dedicated: 0,
                    }
                );
            }
            other => panic!("unexpected race A outcome {other:?}: {create_body} / {del_body}"),
        }
    }

    // Race B: from `(2, 0)`, deleting `g_a` vs dedicating `g_b`.
    for round in 0..4 {
        let (_, g_a) = post_group(&harness, &format!("race-b-ga-{round}"), None).await;
        let (_, g_b) = post_group(&harness, &format!("race-b-gb-{round}"), None).await;
        let g_a_id = g_a["id"].as_str().expect("g_a id").to_owned();
        let g_b_id = g_b["id"].as_str().expect("g_b id").to_owned();

        let ((del_status, del_body), (ded_status, ded_body)) = tokio::join!(
            delete_group(&harness, &g_a_id),
            assign_group_org(&harness, &g_b_id, Some(tenant_org)),
        );
        match (del_status, ded_status) {
            (StatusCode::OK, StatusCode::CONFLICT) => {
                assert_eq!(
                    assert_committed_invariant().await,
                    node_group_store::NodeGroupScopeCounts {
                        generic: 1,
                        dedicated: 0,
                    }
                );
                assert_eq!(delete_group(&harness, &g_b_id).await.0, StatusCode::OK);
            }
            (StatusCode::CONFLICT, StatusCode::OK) => {
                assert_eq!(
                    assert_committed_invariant().await,
                    node_group_store::NodeGroupScopeCounts {
                        generic: 1,
                        dedicated: 1,
                    }
                );
                assert_eq!(delete_group(&harness, &g_b_id).await.0, StatusCode::OK);
                assert_eq!(delete_group(&harness, &g_a_id).await.0, StatusCode::OK);
            }
            other => panic!("unexpected race B outcome {other:?}: {del_body} / {ded_body}"),
        }
    }

    // Race C: disjoint-row `:assign-org` vs `:assign-org` from `(2, 0)`.
    // Each call locks a distinct `node_groups` row `FOR UPDATE`, so without
    // `lock_generic_group_invariant` both see `(2, 0)` and commit `(0, 2)`.
    for round in 0..4 {
        let (_, g_c1) = post_group(&harness, &format!("race-c-g1-{round}"), None).await;
        let (_, g_c2) = post_group(&harness, &format!("race-c-g2-{round}"), None).await;
        let g_c1_id = g_c1["id"].as_str().expect("g_c1 id").to_owned();
        let g_c2_id = g_c2["id"].as_str().expect("g_c2 id").to_owned();

        let ((ded1_status, ded1_body), (ded2_status, ded2_body)) = tokio::join!(
            assign_group_org(&harness, &g_c1_id, Some(tenant_org)),
            assign_group_org(&harness, &g_c2_id, Some(tenant_org)),
        );
        match (ded1_status, ded2_status) {
            (StatusCode::OK, StatusCode::CONFLICT) | (StatusCode::CONFLICT, StatusCode::OK) => {
                assert_eq!(
                    assert_committed_invariant().await,
                    node_group_store::NodeGroupScopeCounts {
                        generic: 1,
                        dedicated: 1,
                    }
                );
                let (dedicated_id, generic_id) = if ded1_status == StatusCode::OK {
                    (&g_c1_id, &g_c2_id)
                } else {
                    (&g_c2_id, &g_c1_id)
                };
                assert_eq!(delete_group(&harness, dedicated_id).await.0, StatusCode::OK);
                assert_eq!(delete_group(&harness, generic_id).await.0, StatusCode::OK);
            }
            other => panic!("unexpected race C outcome {other:?}: {ded1_body} / {ded2_body}"),
        }
    }

    // Race D: disjoint-row `DELETE` vs `DELETE` from `(2, 1)`.
    // Each delete locks a distinct generic row `FOR UPDATE`, so without
    // `lock_generic_group_invariant` both see `(2, 1)` and commit `(0, 1)`.
    for round in 0..4 {
        let (_, g_d1) = post_group(&harness, &format!("race-d-g1-{round}"), None).await;
        let (_, g_d2) = post_group(&harness, &format!("race-d-g2-{round}"), None).await;
        let (_, d_row) =
            post_group(&harness, &format!("race-d-ded-{round}"), Some(tenant_org)).await;
        let g_d1_id = g_d1["id"].as_str().expect("g_d1 id").to_owned();
        let g_d2_id = g_d2["id"].as_str().expect("g_d2 id").to_owned();
        let d_id = d_row["id"].as_str().expect("d_row id").to_owned();

        let ((del1_status, del1_body), (del2_status, del2_body)) = tokio::join!(
            delete_group(&harness, &g_d1_id),
            delete_group(&harness, &g_d2_id),
        );
        match (del1_status, del2_status) {
            (StatusCode::OK, StatusCode::CONFLICT) | (StatusCode::CONFLICT, StatusCode::OK) => {
                assert_eq!(
                    assert_committed_invariant().await,
                    node_group_store::NodeGroupScopeCounts {
                        generic: 1,
                        dedicated: 1,
                    }
                );
                let surviving_generic = if del1_status == StatusCode::OK {
                    &g_d2_id
                } else {
                    &g_d1_id
                };
                assert_eq!(delete_group(&harness, &d_id).await.0, StatusCode::OK);
                assert_eq!(
                    delete_group(&harness, surviving_generic).await.0,
                    StatusCode::OK
                );
            }
            other => panic!("unexpected race D outcome {other:?}: {del1_body} / {del2_body}"),
        }
    }

    harness.db.pool.close().await;
    Ok(())
}

/// When the invariant advisory lock times out (`55P03` or a shorter caller
/// `statement_timeout` `57014`), all three scope-narrowing routes classify the
/// contention as a retryable `503 Service Unavailable` rather than a 500, while
/// generic creates and dedicated-to-generic releases proceed without waiting.
#[tokio::test(flavor = "current_thread")]
async fn scope_mutations_answer_503_when_invariant_lock_times_out() -> TestResult {
    let Some(harness) = admin_router_harness().await? else {
        return Ok(());
    };
    let make_bounded_app = |key: &'static str| {
        let url = harness.db.database_url.clone();
        let base_state = harness.state.clone();
        async move {
            let pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(4)
                .connect_with(
                    url.parse::<sqlx::postgres::PgConnectOptions>()?
                        .options([(key, "50ms")]),
                )
                .await?;
            let mut state = base_state;
            state.pool = pool.clone().into();
            let app = crate::routes::admin::shared_host_router(state.clone()).with_state(state);
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>((pool, app))
        }
    };
    let (lock_pool, lock_app) = make_bounded_app("lock_timeout").await?;
    let (stmt_pool, stmt_app) = make_bounded_app("statement_timeout").await?;

    let (status, g1) = post_group(&harness, "workers-contended", None).await;
    assert_eq!(status, StatusCode::CREATED, "{g1}");
    let g1_id = g1["id"].as_str().expect("g1 id");
    let (status, d1) = post_group(&harness, "dedicated-releasable", Some(harness.tenant_org)).await;
    assert_eq!(status, StatusCode::CREATED, "{d1}");
    let d1_id = d1["id"].as_str().expect("d1 id");

    let mut blocker_tx = harness.state.pool.begin().await?;
    pplx_space_node_group_store::locks::lock_generic_group_invariant(&mut blocker_tx).await?;

    let send_on = |app: axum::Router, method: Method, path: String, body: Option<Value>| {
        let token = harness.operator_token.clone();
        async move {
            use tower::ServiceExt as _;
            let req = axum::http::Request::builder()
                .method(method)
                .uri(format!("/admin/api/v1{path}"))
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {token}"))
                .body(body.map_or_else(axum::body::Body::empty, |value| {
                    axum::body::Body::from(value.to_string())
                }))
                .expect("request");
            app.oneshot(req).await.expect("response").status()
        }
    };

    let contended_calls = [
        (
            Method::POST,
            "/node-groups".to_owned(),
            Some(json!({ "name": "contended-dedicated", "org_id": harness.tenant_org })),
        ),
        (
            Method::POST,
            format!("/node-groups/{g1_id}:assign-org"),
            Some(json!({ "org_id": harness.tenant_org })),
        ),
        (Method::DELETE, format!("/node-groups/{g1_id}"), None),
    ];
    for app in [&lock_app, &stmt_app] {
        for (method, path, body) in &contended_calls {
            assert_eq!(
                send_on(app.clone(), method.clone(), path.clone(), body.clone()).await,
                StatusCode::SERVICE_UNAVAILABLE,
                "{method} {path}"
            );
        }
    }
    for (path, body, expected) in [
        (
            "/node-groups".to_owned(),
            json!({ "name": "unblocked-generic", "org_id": null }),
            StatusCode::CREATED,
        ),
        (
            format!("/node-groups/{d1_id}:assign-org"),
            json!({ "org_id": null }),
            StatusCode::OK,
        ),
    ] {
        assert_eq!(
            send_on(lock_app.clone(), Method::POST, path, Some(body)).await,
            expected
        );
    }

    blocker_tx.rollback().await?;
    lock_pool.close().await;
    stmt_pool.close().await;
    harness.db.pool.close().await;
    Ok(())
}
