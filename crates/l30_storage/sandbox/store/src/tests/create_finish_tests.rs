//! Characterization of the statements that end a create:
//! [`create::delete_failed_create`] removes the row and its cascading
//! dependents whatever the lifecycle, [`create::record_created_placement`]
//! writes the node and `placement_changed_at` whatever the lifecycle, and
//! [`create::finalize_created`] records `command_ready_pending` as the inverse
//! of the reported command readiness on a `creating` row.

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
    macro_rules! step { [$($t:tt)*] => {{ let r: TestResult = async { $($t)* }.await; r }}; }
    step![macro_rules! ok { [$($e:expr);+ $(;)?] => { $(assert!($e);)+ }; } let Some(db) = try_pg_test_db().await? else { return Ok(()); }; let (p, sbx, iq, aq) = ( &db.pool, SandboxId::from_uuid, sql!( "INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, state, active) VALUES ($1, 1, $2, 'space', $3, $4)" ), sql!( "SELECT EXISTS(SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 1 AND active)" ), ); let (del, ins_ex, c) = ( |id, tok| async move { let mut tx = p.begin().await?; let d = create::delete_failed_create_if_unclaimed(&mut *tx, id, tok).await?; tx.commit().await.map(|()| d) }, |id, pod, st, act| { sqlx::query(iq) .bind(id) .bind(pod) .bind(st) .bind(act) .execute(p) }, insert_sandbox(p, None, "creating").await?, ); ins_ex(c, "space-sbx-claimed-g1", "creating", true).await?; ok![!del(sbx(c), None).await?; row_exists(p, c).await?; sqlx::query_scalar::<_, bool>(aq).bind(c).fetch_one(p).await?]; sqlx::query(sql!( "UPDATE sandbox_k8s_executions SET active = FALSE WHERE sandbox_id = $1" )) .bind(c) .execute(p) .await?; let (rst, tok) = (insert_sandbox(p, None, "restoring").await?, Uuid::now_v7()); sqlx::query(sql!("UPDATE sandboxes SET restore_lease_token = $1, restore_lease_expires_at = NOW() + INTERVAL '5m' WHERE id = $2")).bind(tok).bind(rst).execute(p).await?; ok![!del(sbx(rst), None).await?; row_exists(p, rst).await?; !del(sbx(rst), Some(Uuid::now_v7())).await?; del(sbx(c), None).await?; !row_exists(p, c).await?; del(sbx(rst), Some(tok)).await?; !row_exists(p, rst).await?; del(SandboxId::new(), None).await?]; for (lc, pod) in [("started", "sbx-s"), ("suspended", "sbx-u")] { let cv = insert_sandbox(p, None, lc).await?; ins_ex(cv, pod, "terminated", false).await?; ok![!del(sbx(cv), None).await?; row_exists(p, cv).await?]; } let (fin, rec_pl, cr, na, nb) = ( |id, n, l| create::finalize_created(p, sbx(id), "started", "on_node", Some(n), true, l), create::record_created_placement_if_unplaced_creating, insert_sandbox(p, None, "creating").await?, NodeId::new(), NodeId::new(), ); rec_pl(p, sbx(cr), na).await?; let (n, set, lc, pl, _) = read_placement(p, cr).await?; sqlx::query(sql!("UPDATE sandboxes SET active_node_id = $1, placement = 'on_node', placement_changed_at = NOW(), command_ready_pending = TRUE WHERE id = $2")).bind(nb).bind(cr).execute(p).await?; rec_pl(p, sbx(cr), na).await?; ok![n == Some(na); set; lc == "creating"; pl == "unplaced"; read_placement(p, cr).await? == (Some(nb), true, "creating".into(), "on_node".into(), true); !fin(cr, na, None).await?; !create::finalize_created(p, sbx(cr), "started", "unplaced", None, true, None).await?; read_placement(p, cr).await? == (Some(nb), true, "creating".into(), "on_node".into(), true); fin(cr, nb, None).await?; read_placement(p, cr).await? == (Some(nb), true, "started".into(), "on_node".into(), false); !fin(cr, na, None).await?; fin(cr, nb, None).await?]; let (rst2, tok2) = (insert_sandbox(p, None, "restoring").await?, Uuid::now_v7()); sqlx::query(sql!("UPDATE sandboxes SET restore_lease_token = $1, restore_lease_expires_at = NOW() + INTERVAL '5m', active_node_id = $2, placement = 'on_node' WHERE id = $3")).bind(tok2).bind(nb).bind(rst2).execute(p).await?; ok![!fin(rst2, na, Some(Uuid::now_v7())).await?; fin(rst2, na, Some(tok2)).await?; read_placement(p, rst2).await?.0 == Some(na); !fin(rst2, nb, Some(Uuid::now_v7())).await?]; for lc in ["failed", "quarantined"] { let id = insert_sandbox(p, None, lc).await?; rec_pl(p, sbx(id), na).await?; let (n, set, slc, ..) = read_placement(p, id).await?; assert_eq!((n, set, slc.as_str()), (None, false, lc)); } Ok(())]?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn delete_failed_create_if_owned_guards_owner_and_lifecycle() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (p, node_a, node_b) = (&db.pool, NodeId::new(), NodeId::new());
    let ow = insert_sandbox(p, None, "creating").await?;
    let ow_id = SandboxId::from_uuid(ow);
    create::record_created_placement(p, ow_id, node_a).await?;
    let ow_rec = crate::get(p, ow_id).await?.expect("creating row exists");
    let (ca, na, nb) = (
        ow_rec.created_at,
        (Some(node_a), None, None),
        (Some(node_b), None, None),
    );
    let wrong_ts = (ca + time::Duration::MICROSECOND, na, None, false);
    let (wrong_node, only_failed, matching) = (
        (ca, nb, None, false),
        (ca, na, None, true),
        (ca, na, None, false),
    );
    let del_owned = |id: SandboxId, f: create::CreateRollbackFence| async move {
        let mut tx = p.begin().await?;
        let d = create::delete_failed_create_if_owned(&mut *tx, id, f).await?;
        tx.commit().await.map(|()| d)
    };
    for bad in [wrong_ts, wrong_node, only_failed] {
        assert!(
            !create::create_rollback_row_matches(&ow_rec, bad) && !del_owned(ow_id, bad).await?
        );
    }
    assert!(create::create_rollback_row_matches(&ow_rec, matching) && row_exists(p, ow).await?);
    crate::k8s_executions::claim::insert_creating_claim(p, ow_id, 1, "sbx-act", "space").await?;
    assert!(!del_owned(ow_id, matching).await?);
    let q = "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'forgotten' WHERE sandbox_id = $1";
    sqlx::query(q).bind(ow).execute(p).await?;
    assert!(del_owned(ow_id, matching).await? && !row_exists(p, ow).await?);
    let failed = insert_sandbox(p, None, "failed").await?;
    let fid = SandboxId::from_uuid(failed);
    let failed_rec = crate::get(p, fid).await?.expect("failed row exists");
    let failed_fence = (failed_rec.created_at, (None, None, None), None, true);
    assert!(create::create_rollback_row_matches(
        &failed_rec,
        failed_fence
    ));
    assert!(del_owned(fid, failed_fence).await? && !row_exists(p, failed).await?);
    Ok(())
}
