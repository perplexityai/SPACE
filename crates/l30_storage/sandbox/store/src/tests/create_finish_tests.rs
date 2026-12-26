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

/// A fork's node publishes the staged disk as `stopped` before it boots it, so
/// the report must leave the row to the create that holds the lease. An expired
/// fork lease, and a restore that is not a fork, still converge.
#[tokio::test(flavor = "current_thread")]
async fn a_stopped_report_leaves_a_live_fork_restore_to_its_create() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;

    for (fork, lease_secs, kept) in [
        (true, 300.0_f64, true),
        (true, -1.0, false),
        (false, 300.0, false),
    ] {
        let case = format!("fork={fork} lease_secs={lease_secs}");
        let (id, sandbox_id) = seed_sbx(pool, "restoring").await?;
        let (token, node) = (Uuid::now_v7(), NodeId::new());
        set_restore_lease(pool, id, token, Some(node)).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET preserve_local_artifact_on_restore_failure = $2,
                    restore_lease_expires_at = NOW() + make_interval(secs => $3)
              WHERE id = $1"
        ))
        .bind(id)
        .bind(fork)
        .bind(lease_secs)
        .execute(pool)
        .await?;

        let published = serde_json::json!([{ "sandbox_id": id, "published_lifecycle": "stopped" }]);
        let converged = crate::ingest::converge_published_stopped(pool, node, published).await?;
        assert_eq!(converged.contains(&sandbox_id), !kept, "{case}");

        let finalized = create::finalize_created(
            pool,
            sandbox_id,
            "started",
            "on_node",
            Some(node),
            true,
            Some(token),
        )
        .await?;
        assert_eq!(finalized, kept, "{case}");
    }
    Ok(())
}

/// One census names every VM on the node, so keeping the restoring fork must
/// not keep its running neighbour; and once the create's worker is gone and the
/// lease runs out, the next census takes the fork too.
#[tokio::test(flavor = "current_thread")]
async fn a_stopped_census_takes_the_neighbour_now_and_the_fork_after_its_lease() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    let (fork, fork_id) = seed_sbx(pool, "restoring").await?;
    set_restore_lease(pool, fork, Uuid::now_v7(), Some(node)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET preserve_local_artifact_on_restore_failure = TRUE,
                restore_lease_expires_at = NOW() + INTERVAL '5 minutes'
          WHERE id = $1"
    ))
    .bind(fork)
    .execute(pool)
    .await?;
    let (running, running_id) = seed_sbx(pool, "started").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
    ))
    .bind(running)
    .bind(node)
    .execute(pool)
    .await?;
    let census = serde_json::json!([
        { "sandbox_id": fork, "published_lifecycle": "stopped" },
        { "sandbox_id": running, "published_lifecycle": "stopped" },
    ]);

    let first = crate::ingest::converge_published_stopped(pool, node, census.clone()).await?;
    assert_eq!(first, vec![running_id]);

    sqlx::query(sql!(
        "UPDATE sandboxes SET restore_lease_expires_at = NOW() - INTERVAL '1 second' WHERE id = $1"
    ))
    .bind(fork)
    .execute(pool)
    .await?;
    let second = crate::ingest::converge_published_stopped(pool, node, census).await?;
    assert_eq!(second, vec![fork_id]);
    Ok(())
}
