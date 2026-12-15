//! Direct substrate coverage for execution-less sandboxes still reported in
//! `sandbox_observed_states`: candidate listing, live-execution re-adoption on
//! absence verification, worker `PrepareTeardownSuspend` probing, and route
//! identity retirement on settlement.

use super::*;

async fn insert_route_identity(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    execution_generation: i64,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_direct_route_identities
         (sandbox_id, route_generation, current_node_id, substrate_kind,
          execution_generation, activation_attempt_id)
         VALUES ($1, $3, $2, $4, $3, $5)"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .bind(execution_generation)
    .bind(SubstrateKind::Space)
    .bind(SandboxActivationAttemptId::new())
    .execute(pool)
    .await?;
    Ok(())
}

async fn seed_observed(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    status_str: &str,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (
             sandbox_id, node_id, status, observed_at, updated_at
         ) VALUES ($1, $2, $3, NOW(), NOW())
         ON CONFLICT (sandbox_id) DO UPDATE
             SET node_id = EXCLUDED.node_id,
                 status = EXCLUDED.status,
                 observed_at = NOW(),
                 updated_at = NOW()"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .bind(status_str)
    .execute(pool)
    .await?;
    Ok(())
}

async fn set_lifecycle_changed_age(
    pool: &PgPool,
    sandbox_id: SandboxId,
    age_secs: i64,
) -> TestResult {
    // `sandboxes_touch_lifecycle_changed_at` restamps `NOW()` whenever `lifecycle`
    // changes, so backdate `lifecycle_changed_at` in a separate `UPDATE`.
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle_changed_at = NOW() - make_interval(secs => $2)
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(age_secs)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn listing_selects_only_executionless_direct_rows_observed_by_holding_node() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let live_node = NodeId::new();
    let deleted_node = NodeId::new();
    let other_node = NodeId::new();
    insert_ready_worker(&fixture.pool, live_node, "127.0.0.1:1", "9.0.0").await?;
    insert_ready_worker(&fixture.pool, deleted_node, "127.0.0.1:2", "9.0.0").await?;
    insert_ready_worker(&fixture.pool, other_node, "127.0.0.1:3", "9.0.0").await?;
    sqlx::query(sql!(
        "UPDATE node_direct SET deleted_at = NOW() WHERE node_id = $1"
    ))
    .bind(deleted_node)
    .execute(&fixture.pool)
    .await?;

    // 1. Unplaced `started` Direct row observed by `live_node` -> included.
    let held_unplaced = SandboxId::new();
    insert_sandbox(&fixture.pool, held_unplaced, Some(live_node)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'started' WHERE id = $1"
    ))
    .bind(held_unplaced)
    .execute(&fixture.pool)
    .await?;
    set_lifecycle_changed_age(&fixture.pool, held_unplaced, 240).await?;
    insert_route_identity(&fixture.pool, held_unplaced, live_node, 3).await?;
    insert_direct_route_provenance(&fixture.pool, held_unplaced, 7).await?;
    seed_observed(&fixture.pool, held_unplaced, live_node, "running").await?;

    // 2. Placed `paused` Direct row whose worker `node_direct` row is soft-deleted -> included.
    let held_deleted_worker = SandboxId::new();
    insert_sandbox(&fixture.pool, held_deleted_worker, Some(deleted_node)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'paused',
                placement = 'on_node',
                active_node_id = $2
          WHERE id = $1"
    ))
    .bind(held_deleted_worker)
    .bind(deleted_node)
    .execute(&fixture.pool)
    .await?;
    set_lifecycle_changed_age(&fixture.pool, held_deleted_worker, 360).await?;
    insert_direct_route_provenance(&fixture.pool, held_deleted_worker, 5).await?;
    seed_observed(&fixture.pool, held_deleted_worker, deleted_node, "paused").await?;

    // 3. Unplaced `restoring` row with an expired restore lease aged past
    // `transient_min_age` -> included (proving transient rows are reachable).
    let held_expired_restore = SandboxId::new();
    insert_sandbox(&fixture.pool, held_expired_restore, Some(live_node)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'restoring',
                restore_lease_token = $2,
                restore_lease_expires_at = NOW() - INTERVAL '1 minute'
          WHERE id = $1"
    ))
    .bind(held_expired_restore)
    .bind(Uuid::now_v7())
    .execute(&fixture.pool)
    .await?;
    set_lifecycle_changed_age(&fixture.pool, held_expired_restore, 600).await?;
    seed_observed(&fixture.pool, held_expired_restore, live_node, "restoring").await?;

    // 4. Healthy placed `started` row on `live_node` -> excluded by `node_direct` existence check.
    let healthy_placed = SandboxId::new();
    insert_sandbox(&fixture.pool, healthy_placed, Some(live_node)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'started',
                placement = 'on_node',
                active_node_id = $2
          WHERE id = $1"
    ))
    .bind(healthy_placed)
    .bind(live_node)
    .execute(&fixture.pool)
    .await?;
    seed_observed(&fixture.pool, healthy_placed, live_node, "running").await?;

    // 5. Unplaced `restoring` row aged past `transient_min_age` under a live restore
    // lease -> excluded specifically by the live-lease guard.
    let live_lease = SandboxId::new();
    insert_sandbox(&fixture.pool, live_lease, Some(live_node)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'restoring',
                restore_lease_token = $2,
                restore_lease_expires_at = NOW() + INTERVAL '2 minutes'
          WHERE id = $1"
    ))
    .bind(live_lease)
    .bind(Uuid::now_v7())
    .execute(&fixture.pool)
    .await?;
    set_lifecycle_changed_age(&fixture.pool, live_lease, 600).await?;
    seed_observed(&fixture.pool, live_lease, live_node, "restoring").await?;

    // 6. Unplaced `restoring` row with an expired lease younger than
    // `transient_min_age` -> excluded specifically by `transient_min_age`.
    let young_restore = SandboxId::new();
    insert_sandbox(&fixture.pool, young_restore, Some(live_node)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'restoring',
                restore_lease_token = $2,
                restore_lease_expires_at = NOW() - INTERVAL '1 minute'
          WHERE id = $1"
    ))
    .bind(young_restore)
    .bind(Uuid::now_v7())
    .execute(&fixture.pool)
    .await?;
    set_lifecycle_changed_age(&fixture.pool, young_restore, 60).await?;
    seed_observed(&fixture.pool, young_restore, live_node, "restoring").await?;

    // 7. Placed `started` row on `deleted_node` observed only by `other_node` -> excluded by node match.
    let observed_by_wrong_node = SandboxId::new();
    insert_sandbox(&fixture.pool, observed_by_wrong_node, Some(deleted_node)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'started',
                placement = 'on_node',
                active_node_id = $2
          WHERE id = $1"
    ))
    .bind(observed_by_wrong_node)
    .bind(deleted_node)
    .execute(&fixture.pool)
    .await?;
    seed_observed(&fixture.pool, observed_by_wrong_node, other_node, "running").await?;

    // 8. Kubernetes-managed row -> excluded by `managed_by` filter.
    let k8s_row = SandboxId::new();
    insert_sandbox(&fixture.pool, k8s_row, None).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET managed_by = $2,
                lifecycle = 'started'
          WHERE id = $1"
    ))
    .bind(k8s_row)
    .bind(SubstrateKind::Kubernetes)
    .execute(&fixture.pool)
    .await?;
    seed_observed(&fixture.pool, k8s_row, live_node, "running").await?;

    let listed = fixture
        .substrate
        .list_node_held_executionless_sandboxes(
            &["started", "paused"],
            &["creating", "restoring"],
            Duration::from_mins(5),
        )
        .await?
        .expect("Direct substrate is always ready");

    let mut by_id: std::collections::BTreeMap<SandboxId, NodeHeldExecutionlessSandbox> = listed
        .into_iter()
        .map(|row| (row.sandbox_id, row))
        .collect();
    assert_eq!(by_id.len(), 3, "unexpected candidates: {by_id:#?}");

    let first = by_id.remove(&held_unplaced).expect("held_unplaced");
    assert_eq!(first.lifecycle, SandboxLifecycle::Started);
    assert_eq!(first.holding_node_id, live_node);
    assert_eq!(first.active_node_id, None);
    assert_eq!(
        first.execution_generation.map(ExecutionGeneration::get),
        Some(7),
        "GREATEST(route, prov) must prefer newer provenance generation over stale route row"
    );
    assert!(first.lifecycle_age >= Duration::from_mins(3));

    let second = by_id
        .remove(&held_deleted_worker)
        .expect("held_deleted_worker");
    assert_eq!(second.lifecycle, SandboxLifecycle::Paused);
    assert_eq!(second.holding_node_id, deleted_node);
    assert_eq!(second.active_node_id, Some(deleted_node));
    assert_eq!(
        second.execution_generation.map(ExecutionGeneration::get),
        Some(5)
    );

    let third = by_id
        .remove(&held_expired_restore)
        .expect("held_expired_restore");
    assert_eq!(third.lifecycle, SandboxLifecycle::Restoring);
    assert_eq!(third.holding_node_id, live_node);
    assert_eq!(third.active_node_id, None);
    assert!(third.lifecycle_age >= Duration::from_mins(9));

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn verify_re_adopts_live_worker_runtime_and_teardown_settles_non_live_copy() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };

    let node_id = NodeId::new();
    let (server, state) = start_sim_worker(node_id).await?;
    insert_ready_worker(&fixture.pool, node_id, server.endpoint(), "9.0.0").await?;

    // Case A: unplaced `paused` Direct row whose worker still holds a live `paused` VM
    // at matching route/provenance generation -> `verify_node_held_execution_absent`
    // re-adopts it onto `active_node_id` and answers `Present`.
    let readopted_id = SandboxId::new();
    insert_sandbox(&fixture.pool, readopted_id, Some(node_id)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'paused' WHERE id = $1"
    ))
    .bind(readopted_id)
    .execute(&fixture.pool)
    .await?;
    insert_route_identity(&fixture.pool, readopted_id, node_id, 4).await?;
    insert_direct_route_provenance(&fixture.pool, readopted_id, 4).await?;
    seed_observed(&fixture.pool, readopted_id, node_id, "paused").await?;

    let mut paused_record = creating_record(readopted_id).with_route_identity_provenance(
        4,
        4,
        Some(NodeManagedBy::Space),
    );
    paused_record.status = "paused".to_owned();
    state.insert_new(paused_record).await?;

    let candidate_a = NodeHeldExecutionlessSandbox {
        sandbox_id: readopted_id,
        lifecycle: SandboxLifecycle::Paused,
        lifecycle_age: Duration::from_mins(20),
        holding_node_id: node_id,
        active_node_id: None,
        execution_generation: ExecutionGeneration::new(4).ok(),
        active_k8s_execution: None,
        direct_route: Some(NodeHeldDirectRoute {
            route_generation: 4,
            execution_generation: 4,
        }),
    };
    let verdict_a = fixture
        .substrate
        .verify_node_held_execution_absent(&candidate_a)
        .await?;
    assert_eq!(verdict_a, NodeHeldAbsenceVerdict::Present);

    let (adopted_placement, adopted_active_node): (String, Option<NodeId>) = sqlx::query_as(sql!(
        "SELECT placement, active_node_id FROM sandboxes WHERE id = $1"
    ))
    .bind(readopted_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(adopted_placement, "on_node");
    assert_eq!(adopted_active_node, Some(node_id));

    // Case A2: a `restoring` row whose lease expired with its token still on
    // it (a trigger clears the lease off any other lifecycle) started a
    // `running` VM at generation 5 but its receipt never landed (route
    // identity at 4). The adoption fence declines it, and the live
    // runtime defers as `Present` instead of reaching `BeginOrJoin`.
    let fenced_id = SandboxId::new();
    insert_sandbox(&fixture.pool, fenced_id, Some(node_id)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'restoring',
                restore_lease_token = $2,
                restore_lease_expires_at = NOW() - INTERVAL '1 minute'
          WHERE id = $1"
    ))
    .bind(fenced_id)
    .bind(Uuid::now_v7())
    .execute(&fixture.pool)
    .await?;
    insert_route_identity(&fixture.pool, fenced_id, node_id, 4).await?;
    insert_direct_route_provenance(&fixture.pool, fenced_id, 5).await?;
    seed_observed(&fixture.pool, fenced_id, node_id, "running").await?;
    let mut fenced_record =
        creating_record(fenced_id).with_route_identity_provenance(5, 5, Some(NodeManagedBy::Space));
    fenced_record.status = "running".to_owned();
    state.insert_new(fenced_record).await?;

    let candidate_fenced = NodeHeldExecutionlessSandbox {
        sandbox_id: fenced_id,
        lifecycle: SandboxLifecycle::Restoring,
        lifecycle_age: Duration::from_mins(20),
        holding_node_id: node_id,
        active_node_id: None,
        execution_generation: ExecutionGeneration::new(5).ok(),
        active_k8s_execution: None,
        direct_route: Some(NodeHeldDirectRoute {
            route_generation: 4,
            execution_generation: 4,
        }),
    };
    assert_eq!(
        fixture
            .substrate
            .verify_node_held_execution_absent(&candidate_fenced)
            .await?,
        NodeHeldAbsenceVerdict::Present
    );
    let fenced_active_node: Option<NodeId> =
        sqlx::query_scalar(sql!("SELECT active_node_id FROM sandboxes WHERE id = $1"))
            .bind(fenced_id)
            .fetch_one(&fixture.pool)
            .await?;
    assert_eq!(fenced_active_node, None, "the fenced record isn't adopted");

    // Case B: unplaced `started` Direct row whose worker copy already suspended locally
    // (not a live runtime, so adoption declines) -> `verify_node_held_execution_absent`
    // answers `Absent`, `prepare_node_held_teardown_suspend` returns `Durable`, and
    // `finish_node_held_settlement` archives `sandbox_direct_route_identities` into
    // `sandbox_direct_route_provenance` once the sandbox row is unplaced, while leaving
    // route identities untouched when a quarantined row remains `on_node`.
    let settled_id = SandboxId::new();
    insert_sandbox(&fixture.pool, settled_id, Some(node_id)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'started' WHERE id = $1"
    ))
    .bind(settled_id)
    .execute(&fixture.pool)
    .await?;
    insert_route_identity(&fixture.pool, settled_id, node_id, 6).await?;
    seed_observed(&fixture.pool, settled_id, node_id, "suspended").await?;

    let mut suspended_record = creating_record(settled_id).with_route_identity_provenance(
        6,
        6,
        Some(NodeManagedBy::Space),
    );
    suspended_record.status = "running".to_owned();
    state.insert_new(suspended_record).await?;
    state.suspend_to_shared_dir(&settled_id.to_string()).await?;

    let candidate_b = NodeHeldExecutionlessSandbox {
        sandbox_id: settled_id,
        lifecycle: SandboxLifecycle::Started,
        lifecycle_age: Duration::from_mins(20),
        holding_node_id: node_id,
        active_node_id: None,
        execution_generation: ExecutionGeneration::new(6).ok(),
        active_k8s_execution: None,
        direct_route: Some(NodeHeldDirectRoute {
            route_generation: 6,
            execution_generation: 6,
        }),
    };
    let verdict_b = fixture
        .substrate
        .verify_node_held_execution_absent(&candidate_b)
        .await?;
    assert_eq!(
        verdict_b,
        NodeHeldAbsenceVerdict::Absent {
            terminated_pod_to_clean: None
        }
    );

    let outcome_b = fixture
        .substrate
        .prepare_node_held_teardown_suspend(&candidate_b, Duration::from_secs(5))
        .await?;
    let artifact = match outcome_b {
        NodeHeldTeardownSuspend::Durable(artifact) => artifact,
        other => panic!("expected Durable teardown suspend from SimWorkerHarness, got {other:?}"),
    };
    assert_eq!(artifact.kind, ArtifactKind::Full);

    // While `active_node_id` is pinned (as after `quarantine_node_held_orphan`),
    // `finish_node_held_settlement` preserves `sandbox_direct_route_identities`.
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'quarantined',
                placement = 'on_node',
                active_node_id = $2
          WHERE id = $1"
    ))
    .bind(settled_id)
    .bind(node_id)
    .execute(&fixture.pool)
    .await?;
    fixture
        .substrate
        .finish_node_held_settlement(&candidate_b, None)
        .await?;
    let identities_while_pinned: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*)::BIGINT FROM sandbox_direct_route_identities WHERE sandbox_id = $1"
    ))
    .bind(settled_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(identities_while_pinned, 1);

    // Once unplaced (as after `suspend_node_held_orphan`), `finish_node_held_settlement`
    // archives the generation into `sandbox_direct_route_provenance` and clears the
    // live route identity row.
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'suspended',
                placement = 'unplaced',
                active_node_id = NULL,
                target_node_id = $2
          WHERE id = $1"
    ))
    .bind(settled_id)
    .bind(node_id)
    .execute(&fixture.pool)
    .await?;

    // A newer same-node receipt (route generation 7 for the same execution, as
    // a wake persists before adopting the running VM) written after listing
    // survives a delayed cleanup bound to the listed route generation.
    sqlx::query(sql!(
        "UPDATE sandbox_direct_route_identities
            SET route_generation = 7
          WHERE sandbox_id = $1"
    ))
    .bind(settled_id)
    .execute(&fixture.pool)
    .await?;
    fixture
        .substrate
        .finish_node_held_settlement(&candidate_b, None)
        .await?;
    let identities_after_newer_receipt: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*)::BIGINT FROM sandbox_direct_route_identities WHERE sandbox_id = $1"
    ))
    .bind(settled_id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(identities_after_newer_receipt, 1);

    let candidate_b = NodeHeldExecutionlessSandbox {
        direct_route: Some(NodeHeldDirectRoute {
            route_generation: 7,
            execution_generation: 6,
        }),
        ..candidate_b
    };
    fixture
        .substrate
        .finish_node_held_settlement(&candidate_b, None)
        .await?;

    let identities_after_unplace: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*)::BIGINT FROM sandbox_direct_route_identities WHERE sandbox_id = $1"
    ))
    .bind(settled_id)
    .fetch_one(&fixture.pool)
    .await?;
    let provenance_gen: Option<i64> = sqlx::query_scalar(sql!(
        "SELECT last_execution_generation FROM sandbox_direct_route_provenance WHERE sandbox_id = $1"
    ))
    .bind(settled_id)
    .fetch_optional(&fixture.pool)
    .await?;
    assert_eq!(identities_after_unplace, 0);
    assert_eq!(provenance_gen, Some(6));

    // Case C: an unplaced `creating` Direct row whose worker record is still in-flight
    // `creating` (not adoptable as a live running/paused runtime) answers `Present` so a
    // slow cold boot is never interrupted or falsely quarantined, and a candidate whose
    // Postgres `lifecycle` concurrently advanced (`creating` -> `suspending`) also steps
    // aside with `Present`.
    let creating_id = SandboxId::new();
    insert_sandbox(&fixture.pool, creating_id, Some(node_id)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'creating' WHERE id = $1"
    ))
    .bind(creating_id)
    .execute(&fixture.pool)
    .await?;
    seed_observed(&fixture.pool, creating_id, node_id, "creating").await?;
    state
        .insert_new(creating_record(creating_id).with_route_identity_provenance(
            8,
            8,
            Some(NodeManagedBy::Space),
        ))
        .await?;

    let candidate_c = NodeHeldExecutionlessSandbox {
        sandbox_id: creating_id,
        lifecycle: SandboxLifecycle::Creating,
        lifecycle_age: Duration::from_mins(20),
        holding_node_id: node_id,
        active_node_id: None,
        execution_generation: ExecutionGeneration::new(8).ok(),
        active_k8s_execution: None,
        direct_route: Some(NodeHeldDirectRoute {
            route_generation: 8,
            execution_generation: 8,
        }),
    };
    assert_eq!(
        fixture
            .substrate
            .verify_node_held_execution_absent(&candidate_c)
            .await?,
        NodeHeldAbsenceVerdict::Present,
        "in-flight worker Creating state must report Present"
    );

    // Move the worker record to non-live `stopped`, then verify that a concurrent
    // Postgres lifecycle move (`creating` -> `suspending`) still reports `Present`.
    state
        .set_status(&creating_id.to_string(), "stopped")
        .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'suspending' WHERE id = $1"
    ))
    .bind(creating_id)
    .execute(&fixture.pool)
    .await?;
    assert_eq!(
        fixture
            .substrate
            .verify_node_held_execution_absent(&candidate_c)
            .await?,
        NodeHeldAbsenceVerdict::Present,
        "concurrent Postgres lifecycle transition must report Present"
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn verify_keeps_an_undialable_live_worker_inconclusive() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    // The worker's `node_direct` row is live, but nothing answers there.
    let node_id = NodeId::new();
    insert_ready_worker(&fixture.pool, node_id, "http://127.0.0.1:1", "9.0.0").await?;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(node_id)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'started' WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&fixture.pool)
    .await?;
    seed_observed(&fixture.pool, sandbox_id, node_id, "running").await?;

    let candidate = NodeHeldExecutionlessSandbox {
        sandbox_id,
        lifecycle: SandboxLifecycle::Started,
        lifecycle_age: Duration::from_mins(20),
        holding_node_id: node_id,
        active_node_id: None,
        execution_generation: ExecutionGeneration::new(3).ok(),
        active_k8s_execution: None,
        direct_route: None,
    };
    // No worker state was read, so it isn't `Absent`: a later dial could
    // otherwise send `BeginOrJoin` to a VM this read would have re-adopted.
    let verdict = fixture
        .substrate
        .verify_node_held_execution_absent(&candidate)
        .await;
    assert!(
        verdict.is_err(),
        "expected a retryable error, got {verdict:?}"
    );
    Ok(())
}
