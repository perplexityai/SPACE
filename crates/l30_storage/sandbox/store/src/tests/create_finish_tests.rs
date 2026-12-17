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
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes SET restore_lease_token = $1, active_node_id = $2, placement = CASE WHEN $2 IS NULL THEN 'unplaced' ELSE 'on_node' END, restore_lease_expires_at = NOW() + INTERVAL '5 minutes' WHERE id = $3"
    ))
    .bind(token)
    .bind(node)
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
    let del_uncl = |id: SandboxId, tok: Option<Uuid>| async move {
        let mut tx = pool.begin().await?;
        let d = create::delete_failed_create_if_unclaimed(&mut *tx, id, tok).await?;
        tx.commit().await?;
        TestResult::Ok(d)
    };

    let (claimed_k8s, k8s_id) = seed_sbx(pool, "creating").await?;
    crate::k8s_executions::claim::insert_creating_claim(pool, k8s_id, 1, "sbx-g1", "space").await?;
    assert!(!del_uncl(k8s_id, None).await? && row_exists(pool, claimed_k8s).await?);
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE WHERE sandbox_id = $1"
    ))
    .bind(claimed_k8s)
    .execute(pool)
    .await?;
    assert!(del_uncl(k8s_id, None).await? && !row_exists(pool, claimed_k8s).await?);

    let (placed, placed_id) = seed_sbx(pool, "creating").await?;
    create::record_created_placement(pool, placed_id, NodeId::new()).await?;
    assert!(!del_uncl(placed_id, None).await? && row_exists(pool, placed).await?);

    let (rest, rest_id) = seed_sbx(pool, "restoring").await?;
    let tok = Uuid::now_v7();
    set_restore_lease(pool, rest, tok, Some(NodeId::new())).await?;
    assert!(!del_uncl(rest_id, Some(tok)).await?);
    set_restore_lease(pool, rest, tok, None).await?;
    for bad in [None, Some(Uuid::now_v7())] {
        assert!(!del_uncl(rest_id, bad).await?);
    }
    assert!(del_uncl(rest_id, Some(tok)).await? && !row_exists(pool, rest).await?);
    assert!(del_uncl(SandboxId::new(), None).await?);

    for (lc, pod) in [("started", "sbx-started"), ("suspended", "sbx-suspended")] {
        let (conv, conv_id) = seed_sbx(pool, lc).await?;
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, state, active) VALUES ($1, 1, $2, 'space', 'terminated', FALSE)"
        ))
        .bind(conv)
        .bind(pod)
        .execute(pool)
        .await?;
        assert!(!del_uncl(conv_id, None).await? && row_exists(pool, conv).await?);
    }

    let (creating, creating_id) = seed_sbx(pool, "creating").await?;
    let (node_a, node_b) = (NodeId::new(), NodeId::new());
    create::record_created_placement_if_unplaced_creating(pool, creating_id, node_a).await?;
    let (rn, cs, lc, pl, _) = read_placement(pool, creating).await?;
    assert_eq!(
        (rn, cs, lc.as_str(), pl.as_str()),
        (Some(node_a), true, "creating", "unplaced")
    );

    let finalize_on_node = |id: SandboxId, node: NodeId, token: Option<Uuid>| {
        create::finalize_created(pool, id, "started", "on_node", Some(node), true, token)
    };
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $1, placement = 'on_node', placement_changed_at = NOW(), command_ready_pending = TRUE WHERE id = $2"
    ))
    .bind(node_b)
    .bind(creating)
    .execute(pool)
    .await?;
    create::record_created_placement_if_unplaced_creating(pool, creating_id, node_a).await?;
    assert_eq!(read_placement(pool, creating).await?.0, Some(node_b));
    let unpl = create::finalize_created(pool, creating_id, "started", "unplaced", None, true, None)
        .await?;
    assert!(!finalize_on_node(creating_id, node_a, None).await? && !unpl);
    assert!(finalize_on_node(creating_id, node_b, None).await?);
    let (n, ch, lc, pl, pend) = read_placement(pool, creating).await?;
    assert_eq!(
        (n, ch, lc.as_str(), pl.as_str(), pend),
        (Some(node_b), true, "started", "on_node", false)
    );
    assert!(!finalize_on_node(creating_id, node_a, None).await?);
    assert!(finalize_on_node(creating_id, node_b, None).await?);

    let (r_fin, r_fin_id) = seed_sbx(pool, "restoring").await?;
    let fin_tok = Uuid::now_v7();
    set_restore_lease(pool, r_fin, fin_tok, Some(node_b)).await?;
    assert!(!finalize_on_node(r_fin_id, node_a, Some(Uuid::now_v7())).await?);
    assert!(finalize_on_node(r_fin_id, node_a, Some(fin_tok)).await?);
    assert_eq!(read_placement(pool, r_fin).await?.0, Some(node_a));
    assert!(!finalize_on_node(r_fin_id, node_b, Some(Uuid::now_v7())).await?);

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

    use create::{
        CreateRollbackDeleteClaim as Claim, CreateRollbackFence as Fence,
        RestoreRollbackClaimOutcome::{
            DeferredByRunningDelete as Deferred, Restored, StillClaimed, Superseded,
        },
        claim_failed_create_for_delete as claim_del, create_rollback_row_matches as row_matches,
        delete_failed_create_if_owned_or_claimed as del_owned,
        restore_failed_create_from_deleting as restore_del,
    };
    let get_rec =
        |id: SandboxId| async move { TestResult::Ok(crate::get(pool, id).await?.expect("row")) };
    let mk_f =
        |created_at, active_node_id, restore_lease_token, execution_generation, only_failed| {
            Fence {
                created_at,
                active_node_id,
                restore_lease_token,
                execution_generation,
                activation_attempt_id: None,
                only_failed,
            }
        };
    let (owned, owned_id) = seed_sbx(pool, "creating").await?;
    create::record_created_placement(pool, owned_id, node_a).await?;
    let owned_rec = get_rec(owned_id).await?;
    let t0 = owned_rec.created_at;
    let matching_fence = mk_f(t0, Some(node_a), None, None, false);
    let delete_owned = |id: SandboxId, f: Fence| async move {
        let mut tx = pool.begin().await?;
        let d = del_owned(&mut *tx, id, f, None).await?;
        tx.commit().await?;
        TestResult::Ok(d)
    };
    let restore_in_tx = |id: SandboxId, f: Fence, c: Claim| async move {
        let mut tx = pool.begin().await?;
        let out = restore_del(&mut *tx, id, f, c, false, true).await?;
        tx.commit().await?;
        TestResult::Ok(out)
    };
    let t_off = t0 + time::Duration::MICROSECOND;
    for m in [
        mk_f(t_off, Some(node_a), None, None, false),
        mk_f(t0, Some(node_b), None, None, false),
        mk_f(t0, Some(node_a), None, None, true),
    ] {
        assert!(!row_matches(&owned_rec, m) && !delete_owned(owned_id, m).await?);
    }
    assert!(row_matches(&owned_rec, matching_fence));
    crate::k8s_executions::claim::insert_creating_claim(pool, owned_id, 1, "sbx-act", "space")
        .await?;
    assert!(!delete_owned(owned_id, matching_fence).await?);
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'forgotten', generation = 2 WHERE sandbox_id = $1"
    ))
    .bind(owned)
    .execute(pool)
    .await?;
    assert!(!delete_owned(owned_id, mk_f(t0, Some(node_a), None, Some(1), false)).await?);
    assert!(delete_owned(owned_id, matching_fence).await? && !row_exists(pool, owned).await?);

    let (token, bad_token) = (Uuid::now_v7(), Uuid::now_v7());
    for only_failed in [true, false] {
        let (ruuid, rid) = seed_sbx(pool, "restoring").await?;
        set_restore_lease(pool, ruuid, token, None).await?;
        let rrec = get_rec(rid).await?;
        let rf = mk_f(rrec.created_at, None, Some(token), None, only_failed);
        for bl in [None, Some(bad_token)] {
            assert!(!row_matches(
                &rrec,
                mk_f(rrec.created_at, None, bl, None, false)
            ));
        }
        if only_failed {
            sqlx::query(sql!("UPDATE sandboxes SET lifecycle = 'failed', restore_lease_token = NULL WHERE id = $1"))
                .bind(ruuid)
                .execute(pool)
                .await?;
            let frec = get_rec(rid).await?;
            assert!(row_matches(&frec, rf) && delete_owned(rid, rf).await?);
        } else {
            assert!(row_matches(&rrec, rf));
            let mut tx = pool.begin().await?;
            let c = claim_del(&mut *tx, rid, rf, None).await?.expect("claimed");
            assert!(del_owned(&mut *tx, rid, rf, Some(c)).await?);
            tx.commit().await?;
        }
        assert!(!row_exists(pool, ruuid).await?);
    }

    let (race_uuid, race_id) = seed_sbx(pool, "creating").await?;
    let race_fence = mk_f(get_rec(race_id).await?.created_at, None, None, None, false);
    let mut aborted_tx = pool.begin().await?;
    let aborted_claim = claim_del(&mut *aborted_tx, race_id, race_fence, None)
        .await?
        .expect("claim");
    aborted_tx.rollback().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'deleting', lifecycle_changed_at = $2 WHERE id = $1"
    ))
    .bind(race_uuid)
    .bind(aborted_claim.lifecycle_changed_at)
    .execute(pool)
    .await?;

    let assert_claim_rejected = |id: SandboxId, f: Fence, stale: Claim, exp| async move {
        let mut tx = pool.begin().await?;
        assert!(claim_del(&mut *tx, id, f, Some(stale)).await?.is_none());
        assert!(!del_owned(&mut *tx, id, f, Some(stale)).await?);
        assert_eq!(restore_del(&mut *tx, id, f, stale, false, true).await?, exp);
        tx.commit().await?;
        assert_eq!(get_rec(id).await?.lifecycle, "deleting");
        TestResult::Ok(())
    };
    let slot = create::CreateRollbackClaimSlot::new();
    slot.confirm(aborted_claim);
    assert!(slot.cancel_if_undispatched());
    slot.clear();
    assert!(slot.is_empty() && slot.is_cancelled());
    assert_claim_rejected(race_id, race_fence, aborted_claim, Superseded).await?;

    let (cid_uuid, cid) = seed_sbx(pool, "creating").await?;
    create::record_created_placement(pool, cid, node_a).await?;
    let crec = get_rec(cid).await?;
    let cf = mk_f(crec.created_at, Some(node_a), None, None, false);
    let reclaim = || async {
        let mut tx = pool.begin().await?;
        let c = claim_del(&mut *tx, cid, cf, None).await?.expect("claim");
        tx.commit().await?;
        TestResult::Ok(c)
    };
    let cc = reclaim().await?;

    let op_id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO public_operations (operation_id, org_id, kind, target_type, target_id, state) VALUES ($1, $2, 'delete_sandbox', 'sandbox', $3, 'queued')"
    ))
    .bind(op_id)
    .bind(crec.org_id)
    .bind(format!("sbx_{cid}"))
    .execute(pool)
    .await?;
    let act = serde_json::json!([{"sandbox_id": cid_uuid, "last_used_at": "2030-01-01T00:10:00Z", "last_access_at": "2030-01-01T00:10:00Z", "last_command_at": null}]);
    let idle =
        serde_json::json!([{"sandbox_id": cid_uuid, "next_auto_event_at": "2030-01-01T00:20:00Z"}]);
    crate::ingest::advance_published_activity(pool, node_a, act).await?;
    crate::ingest::record_published_idle_deadlines(pool, node_a, idle).await?;

    let mut retry_tx = pool.begin().await?;
    let rc = claim_del(&mut *retry_tx, cid, cf, Some(cc))
        .await?
        .expect("re-claim");
    assert_eq!(rc.lifecycle_changed_at, cc.lifecycle_changed_at);
    retry_tx.rollback().await?;

    let cf_b = mk_f(crec.created_at, Some(node_b), None, None, false);
    let outs = (
        restore_in_tx(cid, cf, rc).await?,
        restore_in_tx(cid, cf_b, cc).await?,
        restore_in_tx(cid, cf, cc).await?,
    );
    assert_eq!(outs, (Superseded, Superseded, Restored));
    assert_eq!(get_rec(cid).await?.lifecycle, "failed");

    let set_op = |st: &'static str| async move {
        sqlx::query(sql!(
            "UPDATE public_operations SET state = $2 WHERE operation_id = $1"
        ))
        .bind(op_id)
        .bind(st)
        .execute(pool)
        .await
    };
    let lc = reclaim().await?;
    set_op("running").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'deleting' WHERE id = $1"
    ))
    .bind(cid)
    .execute(pool)
    .await?;
    assert_eq!(
        get_rec(cid).await?.lifecycle_changed_at,
        lc.lifecycle_changed_at
    );
    assert_claim_rejected(cid, cf, lc, Deferred).await?;

    set_op("failed").await?;
    let mut inspect_tx = pool.begin().await?;
    let still = restore_del(&mut *inspect_tx, cid, cf, lc, false, false).await?;
    assert_eq!(still, StillClaimed);
    inspect_tx.commit().await?;
    assert_eq!(restore_in_tx(cid, cf, lc).await?, Restored);

    let taken = reclaim().await?;
    let mut del_tx = pool.begin().await?;
    crate::delete::mark_deleting(&mut *del_tx, cid).await?;
    del_tx.commit().await?;
    assert_claim_rejected(cid, cf, taken, Superseded).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cleanup_deleting_fallback_fences_successor_and_blocks_late_receipt() -> TestResult {
    use create::CleanupDeletingMarkOutcome::{
        AttemptNoLongerEligible, MarkedDeleting, SandboxMissing,
    };

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (_, sid) = seed_sbx(pool, "creating").await?;
    let node_id = NodeId::new();
    create::record_created_placement(pool, sid, node_id).await?;
    let (att_a, att_b) = (
        pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
        pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
    );
    crate::k8s_executions::claim::insert_creating_claim(pool, sid, 1, "sbx-a", "space").await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET active = FALSE, state = 'forgotten'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sid.as_uuid())
    .execute(pool)
    .await?;
    crate::k8s_executions::claim::insert_creating_claim(pool, sid, 2, "sbx-b", "space").await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = $2,
                activation_attempt_target_state = 'started',
                activation_attempt_expires_at = NOW() + INTERVAL '60 seconds',
                route_activation_id = gen_random_uuid()
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sid.as_uuid())
    .bind(att_b.as_uuid())
    .execute(pool)
    .await?;

    let mut tx = pool.begin().await?;
    assert_eq!(
        create::mark_failed_create_sandbox_deleting_for_cleanup(
            &mut *tx,
            SandboxId::new(),
            1,
            att_a,
            None,
        )
        .await?,
        SandboxMissing
    );
    for (g, att, tok) in [
        (1, att_a, None),
        (2, att_a, None),
        (2, att_b, Some(Uuid::now_v7())),
    ] {
        assert_eq!(
            create::mark_failed_create_sandbox_deleting_for_cleanup(&mut *tx, sid, g, att, tok)
                .await?,
            AttemptNoLongerEligible
        );
    }
    tx.commit().await?;
    assert_eq!(
        crate::get(pool, sid).await?.expect("row").lifecycle,
        "creating"
    );

    let mut tx = pool.begin().await?;
    assert_eq!(
        create::mark_failed_create_sandbox_deleting_for_cleanup(&mut *tx, sid, 2, att_b, None)
            .await?,
        MarkedDeleting
    );
    tx.commit().await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET state = 'running', pod_ip = '10.0.0.42'::INET
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sid.as_uuid())
    .execute(pool)
    .await?;
    let rows = serde_json::json!([{
        "sandbox_id": sid.as_uuid(),
        "published_lifecycle": "started",
        "transition_receipt_kind": "activation_completed",
        "transition_receipt_execution_generation": 2i64,
        "transition_receipt_activation_attempt_id": att_b.as_uuid(),
        "transition_receipt_target_state": "started"
    }]);
    let released = crate::ingest::release_completed_activations(pool, node_id, rows).await?;
    assert!(released.is_empty());
    let remaining_att: Option<Uuid> = sqlx::query_scalar(sql!(
        "SELECT activation_attempt_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(sid.as_uuid())
    .fetch_one(pool)
    .await?;
    assert!(remaining_att.is_none());
    assert_eq!(
        crate::get(pool, sid).await?.expect("row").lifecycle,
        "deleting"
    );

    // Failed disk fork in `restoring` requires the matching restore_lease_token and blocks late receipts.
    let (fork_uuid, fork_sid) = seed_sbx(pool, "restoring").await?;
    let (fork_tok, wrong_tok) = (Uuid::now_v7(), Uuid::now_v7());
    set_restore_lease(pool, fork_uuid, fork_tok, None).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
    ))
    .bind(fork_uuid)
    .bind(node_id.as_uuid())
    .execute(pool)
    .await?;
    let att_fork = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
    crate::k8s_executions::claim::insert_creating_claim(pool, fork_sid, 1, "sbx-fork", "space")
        .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = $2,
                activation_attempt_target_state = 'started',
                activation_attempt_expires_at = NOW() + INTERVAL '60 seconds',
                route_activation_id = gen_random_uuid(),
                state = 'running',
                pod_ip = '10.0.0.43'::INET
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(fork_uuid)
    .bind(att_fork.as_uuid())
    .execute(pool)
    .await?;
    let mut tx = pool.begin().await?;
    for tok in [None, Some(wrong_tok)] {
        assert_eq!(
            create::mark_failed_create_sandbox_deleting_for_cleanup(
                &mut *tx, fork_sid, 1, att_fork, tok,
            )
            .await?,
            AttemptNoLongerEligible
        );
    }
    assert_eq!(
        create::mark_failed_create_sandbox_deleting_for_cleanup(
            &mut *tx,
            fork_sid,
            1,
            att_fork,
            Some(fork_tok),
        )
        .await?,
        MarkedDeleting
    );
    tx.commit().await?;
    let fork_rows = serde_json::json!([{
        "sandbox_id": fork_uuid,
        "published_lifecycle": "started",
        "transition_receipt_kind": "activation_completed",
        "transition_receipt_execution_generation": 1i64,
        "transition_receipt_activation_attempt_id": att_fork.as_uuid(),
        "transition_receipt_target_state": "started"
    }]);
    assert!(
        crate::ingest::release_completed_activations(pool, node_id, fork_rows)
            .await?
            .is_empty()
    );
    let fork_row = crate::get(pool, fork_sid).await?.expect("fork row");
    assert_eq!(fork_row.lifecycle, "deleting");
    assert!(fork_row.restore_lease_token.is_none());
    use crate::ingest::release_completed_activations as rel;
    use crate::k8s_executions::activation_fence::{
        claim_attempt_initializing_route as ci, claim_attempt_with_published_route as cp,
        complete_attempt as ca,
    };
    use create::fence_late_started_failed_create_for_cleanup as fc;
    use pplx_space_sandbox_model::SandboxActivationAttemptId as Att;
    let mk_r = |lid: SandboxId, a: Att| serde_json::json!([{"sandbox_id": lid.as_uuid(), "published_lifecycle": "started", "transition_receipt_kind": "activation_completed", "transition_receipt_execution_generation": 1i64, "transition_receipt_activation_attempt_id": a.as_uuid(), "transition_receipt_target_state": "started"}]);
    let uq = sql!(
        "WITH u AS (UPDATE sandboxes SET active_node_id=$2 WHERE id=$1) UPDATE sandbox_k8s_executions SET state='running', pod_uid='pod-b', pod_ip='10.0.0.44'::INET, activation_attempt_expires_at=NOW()-INTERVAL '1 minute' WHERE sandbox_id=$1 AND active"
    );
    let sq = sql!(
        "UPDATE sandboxes SET restore_lease_token=$2, restore_lease_expires_at=NOW()+INTERVAL '60s' WHERE id=$1"
    );
    let eq = sql!(
        "SELECT state, pod_ip IS NULL FROM sandbox_k8s_executions WHERE sandbox_id=$1 AND active"
    );
    for mode in 0..5u8 {
        let l0 = ["creating", "restoring"][usize::from(mode == 4)];
        let lid = SandboxId::from_uuid(insert_sandbox(pool, None, l0).await?);
        let ftok = (mode == 4).then(Uuid::now_v7);
        if let Some(t) = ftok {
            let q = sqlx::query(sq).bind(lid.as_uuid()).bind(t);
            q.execute(pool).await?;
        }
        let pn = format!("sbx-l{mode}");
        crate::k8s_executions::claim::insert_creating_claim(pool, lid, 1, &pn, "space").await?;
        let (a0, a1, a2, mut tx) = (Att::new(), Att::new(), Att::new(), pool.begin().await?);
        let init = if mode == 3 { a0 } else { a1 };
        ci(&mut *tx, lid, 1, init, "started", 0).await?;
        if mode == 3 {
            assert!(cp(&mut *tx, lid, 1, a1, "started", 60).await?.is_some());
        }
        let q = sqlx::query(uq).bind(lid.as_uuid()).bind(node_id.as_uuid());
        q.execute(&mut *tx).await?;
        tx.commit().await?;
        assert_eq!(rel(pool, node_id, mk_r(lid, a1)).await?.len(), 1);
        let mut tx = pool.begin().await?;
        if mode < 2 {
            assert!(cp(&mut *tx, lid, 1, a2, "started", 60).await?.is_some());
            let r2 = if mode == 0 {
                ca(&mut *tx, lid, 1, a2).await? as usize
            } else {
                rel(&mut *tx, node_id, mk_r(lid, a2)).await?.len()
            };
            assert!(r2 == 1 && !fc(&mut *tx, (lid, 1, a1), Some("pod-b"), None).await?);
        } else if mode == 4 {
            for (t, exp) in [(None, false), (Some(Uuid::now_v7()), false), (ftok, true)] {
                assert_eq!(fc(&mut *tx, (lid, 1, a1), Some("pod-b"), t).await?, exp);
            }
        } else {
            for (a, u, e) in [(a2, "pod-b", false), (a1, "pod-a", false)] {
                assert_eq!(fc(&mut *tx, (lid, 1, a), Some(u), None).await?, e);
            }
            for (u, e) in [(" ", false), ("pod-b", true)] {
                assert_eq!(fc(&mut *tx, (lid, 1, a1), Some(u), None).await?, e);
            }
        }
        tx.commit().await?;
        let srow = crate::get(pool, lid).await?.unwrap();
        let want = ["started", "started", "creating", "creating", "restoring"][mode as usize];
        assert!(srow.lifecycle == want && srow.restore_lease_token == ftok);
        if mode >= 2 {
            let q = sqlx::query_as::<_, (String, bool)>(eq).bind(lid.as_uuid());
            assert_eq!(q.fetch_one(pool).await?, ("created".into(), true));
        }
    }
    Ok(())
}
