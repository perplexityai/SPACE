//! Characterization of the statements that end or roll back a create:
//! [`create::delete_failed_create`] and its fenced counterparts
//! ([`create::delete_failed_create_if_unclaimed`],
//! [`create::claim_failed_create_for_delete`],
//! [`create::restore_failed_create_from_deleting`], and
//! [`create::delete_failed_create_if_owned_or_claimed`]),
//! [`create::record_created_placement`] and
//! [`create::record_created_placement_if_unplaced_creating`], and
//! [`create::finalize_created`].

use super::*;
use crate::create;

/// `active_node_id`, `placement_changed_at IS NOT NULL`, `lifecycle`,
/// `placement` and `command_ready_pending`, as stored.
type Placement = (Option<NodeId>, bool, String, String, bool);

async fn read_placement(pool: &PgPool, id: Uuid) -> TestResult<Placement> {
    Ok(sqlx::query_as::<_, Placement>(sql!(
        "SELECT active_node_id, placement_changed_at IS NOT NULL, lifecycle, placement,
                command_ready_pending
           FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

async fn row_exists(pool: &PgPool, id: Uuid) -> TestResult<bool> {
    let (exists,) = sqlx::query_as::<_, (bool,)>(sql!(
        "SELECT EXISTS (SELECT 1 FROM sandboxes WHERE id = $1)"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?;
    Ok(exists)
}

async fn dependent_exists(pool: &PgPool, id: Uuid) -> TestResult<bool> {
    let (exists,) = sqlx::query_as::<_, (bool,)>(sql!(
        "SELECT EXISTS (SELECT 1 FROM sandbox_ecw_credential_epochs WHERE sandbox_id = $1)"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?;
    Ok(exists)
}

#[tokio::test(flavor = "current_thread")]
async fn delete_failed_create_removes_the_row_whatever_its_lifecycle() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let unrelated = insert_sandbox(&db.pool, None, "creating").await?;

    for lifecycle in ["creating", "restoring", "started", "failed", "deleting"] {
        let id = insert_sandbox(&db.pool, None, lifecycle).await?;
        // A dependent whose foreign key to `sandboxes` cascades on delete.
        sqlx::query(sql!(
            "INSERT INTO sandbox_ecw_credential_epochs (sandbox_id) VALUES ($1)"
        ))
        .bind(id)
        .execute(&db.pool)
        .await?;

        create::delete_failed_create(&db.pool, SandboxId::from_uuid(id)).await?;

        assert!(!row_exists(&db.pool, id).await?, "{lifecycle} row deleted");
        assert!(
            !dependent_exists(&db.pool, id).await?,
            "{lifecycle} row's cascading dependent deleted"
        );
    }

    assert!(
        row_exists(&db.pool, unrelated).await?,
        "only the named row is deleted"
    );
    // An id with no row is not an error.
    create::delete_failed_create(&db.pool, SandboxId::new()).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn record_created_placement_records_the_node_on_any_lifecycle() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    // No lifecycle predicate, so a `failed` row is written too.
    for lifecycle in ["creating", "failed"] {
        let id = insert_sandbox(&db.pool, None, lifecycle).await?;
        let (_, changed_at_set, ..) = read_placement(&db.pool, id).await?;
        assert!(
            !changed_at_set,
            "{lifecycle} row starts with no placement change"
        );
        let node = NodeId::new();

        create::record_created_placement(&db.pool, SandboxId::from_uuid(id), node).await?;

        let (active_node_id, changed_at_set, stored_lifecycle, placement, _) =
            read_placement(&db.pool, id).await?;
        assert_eq!(active_node_id, Some(node), "{lifecycle} row's node");
        assert!(
            changed_at_set,
            "{lifecycle} row's placement_changed_at stamped"
        );
        assert_eq!(stored_lifecycle, lifecycle, "lifecycle unchanged");
        assert_eq!(
            placement, "unplaced",
            "{lifecycle} row's placement unchanged"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn finalize_created_records_command_readiness_on_a_creating_row() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    for command_ready in [false, true] {
        let id = insert_sandbox(&db.pool, None, "creating").await?;
        let node = NodeId::new();

        let matched = create::finalize_created(
            &db.pool,
            SandboxId::from_uuid(id),
            "started",
            "on_node",
            Some(node),
            command_ready,
            None,
        )
        .await?;

        assert!(
            matched,
            "command_ready = {command_ready}: a creating row matches"
        );
        let (active_node_id, _, lifecycle, placement, command_ready_pending) =
            read_placement(&db.pool, id).await?;
        assert_eq!(
            (active_node_id, lifecycle.as_str(), placement.as_str()),
            (Some(node), "started", "on_node"),
            "command_ready = {command_ready}: the reported state"
        );
        assert_eq!(
            command_ready_pending, !command_ready,
            "command_ready = {command_ready}: pending is its inverse"
        );
    }
    Ok(())
}

async fn seed_sbx(pool: &sqlx::PgPool, lifecycle: &str) -> TestResult<(Uuid, SandboxId)> {
    let uuid = insert_sandbox(pool, None, lifecycle).await?;
    Ok((uuid, SandboxId::from_uuid(uuid)))
}

async fn set_restore_lease(
    pool: &sqlx::PgPool,
    id: Uuid,
    token: Uuid,
    node: Option<NodeId>,
) -> Result<(), sqlx::Error> {
    let placement = if node.is_some() {
        "on_node"
    } else {
        "unplaced"
    };
    sqlx::query(sql!(
        "UPDATE sandboxes SET restore_lease_token = $1, active_node_id = $2, placement = $3,
         restore_lease_expires_at = NOW() + INTERVAL '5 minutes' WHERE id = $4"
    ))
    .bind(token)
    .bind(node)
    .bind(placement)
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn fenced_create_placement_finalize_and_unclaimed_delete_guard_concurrent_claims()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    let delete_unclaimed = |id: SandboxId, token: Option<Uuid>| async move {
        let mut tx = pool.begin().await?;
        let deleted = create::delete_failed_create_if_unclaimed(&mut *tx, id, token).await?;
        tx.commit().await?;
        TestResult::Ok(deleted)
    };

    // Active Kubernetes execution blocks unclaimed delete until retired.
    let (claimed_k8s, claimed_k8s_id) = seed_sbx(pool, "creating").await?;
    crate::k8s_executions::claim::insert_creating_claim(
        pool,
        claimed_k8s_id,
        1,
        "space-sbx-claimed-g1",
        "space",
    )
    .await?;
    assert!(!delete_unclaimed(claimed_k8s_id, None).await?);
    assert!(row_exists(pool, claimed_k8s).await?);
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE WHERE sandbox_id = $1"
    ))
    .bind(claimed_k8s)
    .execute(pool)
    .await?;
    assert!(delete_unclaimed(claimed_k8s_id, None).await?);
    assert!(!row_exists(pool, claimed_k8s).await?);

    // Placed `creating` row (`active_node_id IS NOT NULL`) blocks unclaimed delete.
    let (placed_creating, placed_creating_id) = seed_sbx(pool, "creating").await?;
    create::record_created_placement(pool, placed_creating_id, NodeId::new()).await?;
    assert!(!delete_unclaimed(placed_creating_id, None).await?);
    assert!(row_exists(pool, placed_creating).await?);

    // Restoring row requires unplaced state and matching `restore_lease_token`.
    let (restoring, restoring_id) = seed_sbx(pool, "restoring").await?;
    let lease_token = Uuid::now_v7();
    set_restore_lease(pool, restoring, lease_token, Some(NodeId::new())).await?;
    assert!(!delete_unclaimed(restoring_id, Some(lease_token)).await?);
    set_restore_lease(pool, restoring, lease_token, None).await?;
    assert!(!delete_unclaimed(restoring_id, None).await?);
    assert!(!delete_unclaimed(restoring_id, Some(Uuid::now_v7())).await?);
    assert!(delete_unclaimed(restoring_id, Some(lease_token)).await?);
    assert!(!row_exists(pool, restoring).await?);
    assert!(delete_unclaimed(SandboxId::new(), None).await?);

    // Converged lifecycles refuse unclaimed delete even after execution retirement.
    for (lifecycle, pod_name) in [("started", "sbx-started"), ("suspended", "sbx-suspended")] {
        let (converged, converged_id) = seed_sbx(pool, lifecycle).await?;
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, state, active)
             VALUES ($1, 1, $2, 'space', 'terminated', FALSE)"
        ))
        .bind(converged)
        .bind(pod_name)
        .execute(pool)
        .await?;
        assert!(!delete_unclaimed(converged_id, None).await?);
        assert!(row_exists(pool, converged).await?);
    }

    // Placement and finalizer CAS against concurrent node/lifecycle transitions.
    let (creating, creating_id) = seed_sbx(pool, "creating").await?;
    let (node_a, node_b) = (NodeId::new(), NodeId::new());
    create::record_created_placement_if_unplaced_creating(pool, creating_id, node_a).await?;
    let (recorded_node, changed_set, lc, pl, _) = read_placement(pool, creating).await?;
    assert_eq!(
        (recorded_node, changed_set, lc.as_str(), pl.as_str()),
        (Some(node_a), true, "creating", "unplaced")
    );

    let finalize_on_node = |id: SandboxId, node: NodeId, token: Option<Uuid>| {
        create::finalize_created(pool, id, "started", "on_node", Some(node), true, token)
    };
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $1, placement = 'on_node', \
         placement_changed_at = NOW(), command_ready_pending = TRUE WHERE id = $2"
    ))
    .bind(node_b)
    .bind(creating)
    .execute(pool)
    .await?;
    create::record_created_placement_if_unplaced_creating(pool, creating_id, node_a).await?;
    assert_eq!(read_placement(pool, creating).await?.0, Some(node_b));
    assert!(!finalize_on_node(creating_id, node_a, None).await?);
    assert!(
        !create::finalize_created(pool, creating_id, "started", "unplaced", None, true, None)
            .await?
    );
    assert!(finalize_on_node(creating_id, node_b, None).await?);
    assert_eq!(
        read_placement(pool, creating).await?,
        (
            Some(node_b),
            true,
            "started".into(),
            "on_node".into(),
            false
        )
    );
    assert!(!finalize_on_node(creating_id, node_a, None).await?);
    assert!(finalize_on_node(creating_id, node_b, None).await?);

    let (restoring_fin, restoring_fin_id) = seed_sbx(pool, "restoring").await?;
    let fin_token = Uuid::now_v7();
    set_restore_lease(pool, restoring_fin, fin_token, Some(node_b)).await?;
    assert!(!finalize_on_node(restoring_fin_id, node_a, Some(Uuid::now_v7())).await?);
    assert!(finalize_on_node(restoring_fin_id, node_a, Some(fin_token)).await?);
    assert_eq!(read_placement(pool, restoring_fin).await?.0, Some(node_a));
    assert!(!finalize_on_node(restoring_fin_id, node_b, Some(Uuid::now_v7())).await?);

    for lifecycle in ["failed", "quarantined"] {
        let (id, sbx) = seed_sbx(pool, lifecycle).await?;
        create::record_created_placement_if_unplaced_creating(pool, sbx, node_a).await?;
        let (node, changed, lc, ..) = read_placement(pool, id).await?;
        assert_eq!((node, changed, lc.as_str()), (None, false, lifecycle));
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn create_rollback_claim_and_owned_delete_guard_witnesses_and_aborted_xacts() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node_a, node_b) = (NodeId::new(), NodeId::new());

    let (owned, owned_id) = seed_sbx(pool, "creating").await?;
    create::record_created_placement(pool, owned_id, node_a).await?;
    let owned_rec = crate::get(pool, owned_id).await?.expect("creating row");
    let base_fence = |created_at| create::CreateRollbackFence {
        created_at,
        active_node_id: None,
        restore_lease_token: None,
        execution_generation: None,
        activation_attempt_id: None,
        only_failed: false,
    };
    let matching_fence = create::CreateRollbackFence {
        active_node_id: Some(node_a),
        ..base_fence(owned_rec.created_at)
    };

    let delete_owned = |id: SandboxId, fence: create::CreateRollbackFence| async move {
        let mut tx = pool.begin().await?;
        let deleted =
            create::delete_failed_create_if_owned_or_claimed(&mut *tx, id, fence, None).await?;
        tx.commit().await?;
        TestResult::Ok(deleted)
    };
    let restore_in_tx = |id: SandboxId,
                         fence: create::CreateRollbackFence,
                         claim: create::CreateRollbackDeleteClaim| async move {
        let mut tx = pool.begin().await?;
        let outcome =
            create::restore_failed_create_from_deleting(&mut *tx, id, fence, claim, false, true)
                .await?;
        tx.commit().await?;
        TestResult::Ok(outcome)
    };

    for mismatched in [
        create::CreateRollbackFence {
            created_at: owned_rec.created_at + time::Duration::MICROSECOND,
            ..matching_fence
        },
        create::CreateRollbackFence {
            active_node_id: Some(node_b),
            ..matching_fence
        },
        create::CreateRollbackFence {
            only_failed: true,
            ..matching_fence
        },
    ] {
        assert!(!create::create_rollback_row_matches(&owned_rec, mismatched));
        assert!(!delete_owned(owned_id, mismatched).await?);
    }

    assert!(create::create_rollback_row_matches(
        &owned_rec,
        matching_fence
    ));
    crate::k8s_executions::claim::insert_creating_claim(pool, owned_id, 1, "sbx-act", "space")
        .await?;
    assert!(!delete_owned(owned_id, matching_fence).await?);
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'forgotten', generation = 2 WHERE sandbox_id = $1"
    ))
    .bind(owned)
    .execute(pool)
    .await?;
    let gen1_fence = create::CreateRollbackFence {
        execution_generation: Some(1),
        ..matching_fence
    };
    assert!(!delete_owned(owned_id, gen1_fence).await?);
    assert!(delete_owned(owned_id, matching_fence).await?);
    assert!(!row_exists(pool, owned).await?);

    // Restore-lease witness: `only_failed = true` accepts a `failed` row whose
    // sweep cleared `restore_lease_token`, while `only_failed = false` requires
    // the exact lease token.
    let (token, bad_token) = (Uuid::now_v7(), Uuid::now_v7());
    for only_failed in [true, false] {
        let (restore_uuid, restore_id) = seed_sbx(pool, "restoring").await?;
        set_restore_lease(pool, restore_uuid, token, None).await?;
        let restore_rec = crate::get(pool, restore_id).await?.expect("restoring row");
        let restore_fence = create::CreateRollbackFence {
            restore_lease_token: Some(token),
            only_failed,
            ..base_fence(restore_rec.created_at)
        };
        for bad_lease in [None, Some(bad_token)] {
            let bad = create::CreateRollbackFence {
                restore_lease_token: bad_lease,
                only_failed: false,
                ..restore_fence
            };
            assert!(!create::create_rollback_row_matches(&restore_rec, bad));
        }

        if only_failed {
            sqlx::query(sql!(
                "UPDATE sandboxes SET lifecycle = 'failed', restore_lease_token = NULL WHERE id = $1"
            ))
            .bind(restore_uuid)
            .execute(pool)
            .await?;
            let failed_rec = crate::get(pool, restore_id).await?.expect("failed row");
            assert!(create::create_rollback_row_matches(
                &failed_rec,
                restore_fence
            ));
            assert!(delete_owned(restore_id, restore_fence).await?);
        } else {
            assert!(create::create_rollback_row_matches(
                &restore_rec,
                restore_fence
            ));
            let mut tx = pool.begin().await?;
            let claim =
                create::claim_failed_create_for_delete(&mut *tx, restore_id, restore_fence, None)
                    .await?
                    .expect("claimed restoring row");
            assert!(
                create::delete_failed_create_if_owned_or_claimed(
                    &mut *tx,
                    restore_id,
                    restore_fence,
                    Some(claim),
                )
                .await?
            );
            tx.commit().await?;
        }
        assert!(!row_exists(pool, restore_uuid).await?);
    }

    // `pg_xact_status(xid8)` commit attribution: an aborted claim transaction
    // must never match or revert a concurrent `deleting` transition, even at
    // identical `lifecycle_changed_at`, whereas a committed claim preserves its
    // XID across an aborted retry and restores `failed`.
    let (race_uuid, race_id) = seed_sbx(pool, "creating").await?;
    let race_rec = crate::get(pool, race_id).await?.expect("race row");
    let race_fence = base_fence(race_rec.created_at);

    let mut aborted_tx = pool.begin().await?;
    let aborted_claim =
        create::claim_failed_create_for_delete(&mut *aborted_tx, race_id, race_fence, None)
            .await?
            .expect("tentative claim inside transaction");
    aborted_tx.rollback().await?;

    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'deleting', lifecycle_changed_at = $2 WHERE id = $1"
    ))
    .bind(race_uuid)
    .bind(aborted_claim.lifecycle_changed_at)
    .execute(pool)
    .await?;

    let assert_claim_rejected =
        |id: SandboxId,
         fence: create::CreateRollbackFence,
         stale_claim: create::CreateRollbackDeleteClaim,
         expected: create::RestoreRollbackClaimOutcome| async move {
            let mut tx = pool.begin().await?;
            assert!(
                create::claim_failed_create_for_delete(&mut *tx, id, fence, Some(stale_claim))
                    .await?
                    .is_none()
            );
            assert!(
                !create::delete_failed_create_if_owned_or_claimed(
                    &mut *tx,
                    id,
                    fence,
                    Some(stale_claim),
                )
                .await?
            );
            assert_eq!(
                create::restore_failed_create_from_deleting(
                    &mut *tx,
                    id,
                    fence,
                    stale_claim,
                    false,
                    true,
                )
                .await?,
                expected
            );
            tx.commit().await?;
            assert_eq!(
                crate::get(pool, id).await?.expect("row").lifecycle,
                "deleting"
            );
            TestResult::Ok(())
        };

    use create::RestoreRollbackClaimOutcome::{
        DeferredByRunningDelete, Restored, StillClaimed, Superseded,
    };
    let slot = create::CreateRollbackClaimSlot::new();
    slot.confirm(aborted_claim);
    assert!(slot.cancel_if_undispatched());
    slot.clear();
    assert!(slot.is_empty() && slot.is_cancelled());
    assert_claim_rejected(race_id, race_fence, aborted_claim, Superseded).await?;

    let (committed_uuid, committed_id) = seed_sbx(pool, "creating").await?;
    create::record_created_placement(pool, committed_id, node_a).await?;
    let committed_rec = crate::get(pool, committed_id).await?.expect("row");
    let committed_fence = create::CreateRollbackFence {
        active_node_id: Some(node_a),
        ..base_fence(committed_rec.created_at)
    };
    let reclaim_committed = || async {
        let mut tx = pool.begin().await?;
        let c =
            create::claim_failed_create_for_delete(&mut *tx, committed_id, committed_fence, None)
                .await?
                .expect("claim");
        tx.commit().await?;
        TestResult::Ok(c)
    };
    let committed_claim = reclaim_committed().await?;

    // Ordinary node publications (activity clocks and idle deadlines) and a
    // queued `delete_sandbox` operation advance `xmin` without revoking
    // rollback ownership.
    let delete_op_id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO public_operations (operation_id, org_id, kind, target_type, target_id, state)
         VALUES ($1, $2, 'delete_sandbox', 'sandbox', $3, 'queued')"
    ))
    .bind(delete_op_id)
    .bind(committed_rec.org_id)
    .bind(format!("sbx_{committed_id}"))
    .execute(pool)
    .await?;
    crate::ingest::advance_published_activity(
        pool,
        node_a,
        serde_json::json!([{"sandbox_id": committed_uuid, "last_used_at": "2030-01-01T00:10:00Z", "last_access_at": "2030-01-01T00:10:00Z", "last_command_at": null}]),
    )
    .await?;
    crate::ingest::record_published_idle_deadlines(
        pool,
        node_a,
        serde_json::json!([{"sandbox_id": committed_uuid, "next_auto_event_at": "2030-01-01T00:20:00Z"}]),
    )
    .await?;

    let mut retry_tx = pool.begin().await?;
    let retry_claim = create::claim_failed_create_for_delete(
        &mut *retry_tx,
        committed_id,
        committed_fence,
        Some(committed_claim),
    )
    .await?
    .expect("re-claim survives published activity and idle deadline updates");
    assert_eq!(
        retry_claim.lifecycle_changed_at,
        committed_claim.lifecycle_changed_at
    );
    retry_tx.rollback().await?;

    assert_eq!(
        restore_in_tx(committed_id, committed_fence, retry_claim).await?,
        Superseded
    );
    assert_eq!(
        restore_in_tx(
            committed_id,
            create::CreateRollbackFence {
                active_node_id: Some(node_b),
                ..committed_fence
            },
            committed_claim,
        )
        .await?,
        Superseded
    );
    assert_eq!(
        restore_in_tx(committed_id, committed_fence, committed_claim).await?,
        Restored
    );
    assert_eq!(
        crate::get(pool, committed_id)
            .await?
            .expect("row")
            .lifecycle,
        "failed"
    );

    // Rolling-upgrade & preflight compatibility: while a `delete_sandbox`
    // operation is `running` after `xmin` moved without advancing
    // `lifecycle_changed_at`, compensation reports `DeferredByRunningDelete` so
    // callers retain the claim and retry once the operation exits.
    let set_op_state = |state: &'static str| async move {
        sqlx::query(sql!(
            "UPDATE public_operations SET state = $2 WHERE operation_id = $1"
        ))
        .bind(delete_op_id)
        .bind(state)
        .execute(pool)
        .await
    };
    let legacy_claim = reclaim_committed().await?;
    set_op_state("running").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'deleting' WHERE id = $1"
    ))
    .bind(committed_id)
    .execute(pool)
    .await?;
    assert_eq!(
        crate::get(pool, committed_id)
            .await?
            .expect("row")
            .lifecycle_changed_at,
        legacy_claim.lifecycle_changed_at
    );
    assert_claim_rejected(
        committed_id,
        committed_fence,
        legacy_claim,
        DeferredByRunningDelete,
    )
    .await?;

    set_op_state("failed").await?;
    let mut inspect_tx = pool.begin().await?;
    assert_eq!(
        create::restore_failed_create_from_deleting(
            &mut *inspect_tx,
            committed_id,
            committed_fence,
            legacy_claim,
            false,
            false,
        )
        .await?,
        StillClaimed
    );
    inspect_tx.commit().await?;
    assert_eq!(
        restore_in_tx(committed_id, committed_fence, legacy_claim).await?,
        Restored
    );

    let taken_over = reclaim_committed().await?;
    let mut explicit_delete_tx = pool.begin().await?;
    crate::delete::mark_deleting(&mut *explicit_delete_tx, committed_id).await?;
    explicit_delete_tx.commit().await?;
    assert_claim_rejected(committed_id, committed_fence, taken_over, Superseded).await?;
    Ok(())
}
