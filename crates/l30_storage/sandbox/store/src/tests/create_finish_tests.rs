//! Characterization of the statements that end a create:
//! [`create::delete_failed_create`] removes the row and its cascading
//! dependents whatever the lifecycle, [`create::record_created_placement`]
//! populates `active_node_id` and `placement_changed_at` only on an unplaced
//! `creating` row without overwriting an already-recorded fenced placement, and
//! [`create::finalize_created`] records `command_ready_pending` as the inverse
//! of the reported command readiness on a `creating` row while preserving any
//! newer fenced placement.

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
async fn delete_failed_create_if_unclaimed_preserves_active_execution_owner() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    // Active execution claim (`active = TRUE`): row and execution claim stay intact.
    let claimed = insert_sandbox(&db.pool, None, "creating").await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
             (sandbox_id, generation, pod_name, pod_namespace, state, active)
         VALUES ($1, 1, 'space-sbx-claimed-g1', 'space', 'creating', TRUE)"
    ))
    .bind(claimed)
    .execute(&db.pool)
    .await?;
    let mut tx = db.pool.begin().await?;
    assert!(
        !create::delete_failed_create_if_unclaimed(&mut *tx, SandboxId::from_uuid(claimed)).await?,
        "active execution claim must block delete_failed_create_if_unclaimed"
    );
    tx.commit().await?;
    assert!(row_exists(&db.pool, claimed).await?);
    let claim_still_active: bool = sqlx::query_scalar(sql!(
        "SELECT EXISTS(
             SELECT 1
               FROM sandbox_k8s_executions
              WHERE sandbox_id = $1
                AND generation = 1
                AND active
         )"
    ))
    .bind(claimed)
    .fetch_one(&db.pool)
    .await?;
    assert!(
        claim_still_active,
        "active execution claim row must stay active when delete_failed_create_if_unclaimed refuses"
    );

    // Retired execution (`active = FALSE`) or no execution row: row is deleted.
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE WHERE sandbox_id = $1"
    ))
    .bind(claimed)
    .execute(&db.pool)
    .await?;
    let mut tx = db.pool.begin().await?;
    assert!(
        create::delete_failed_create_if_unclaimed(&mut *tx, SandboxId::from_uuid(claimed)).await?,
        "retired execution must allow delete_failed_create_if_unclaimed"
    );
    tx.commit().await?;
    assert!(!row_exists(&db.pool, claimed).await?);

    // Already-deleted row returns `Ok(true)` (`row_removal_confirmed = true`).
    let mut tx = db.pool.begin().await?;
    assert!(create::delete_failed_create_if_unclaimed(&mut *tx, SandboxId::new()).await?);
    tx.commit().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn record_created_placement_populates_creating_row_without_overwriting_fenced_placement()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };

    // Unplaced `creating` row (`active_node_id IS NULL`): `record_created_placement`
    // writes `node_a` and stamps `placement_changed_at`.
    let creating = insert_sandbox(&db.pool, None, "creating").await?;
    let node_a = NodeId::new();
    create::record_created_placement(&db.pool, SandboxId::from_uuid(creating), node_a).await?;
    let (active_node_id, changed_at_set, stored_lifecycle, placement, _) =
        read_placement(&db.pool, creating).await?;
    assert_eq!(active_node_id, Some(node_a));
    assert!(changed_at_set);
    assert_eq!(stored_lifecycle, "creating");
    assert_eq!(placement, "unplaced");

    // A concurrent fenced placement write that already recorded `node_b` must
    // survive both `record_created_placement` and `finalize_created`.
    let node_b = NodeId::new();
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET active_node_id = $1,
                placement = 'on_node',
                placement_changed_at = NOW()
          WHERE id = $2"
    ))
    .bind(node_b)
    .bind(creating)
    .execute(&db.pool)
    .await?;
    create::record_created_placement(&db.pool, SandboxId::from_uuid(creating), node_a).await?;
    assert_eq!(read_placement(&db.pool, creating).await?.0, Some(node_b));
    assert!(
        create::finalize_created(
            &db.pool,
            SandboxId::from_uuid(creating),
            "started",
            "on_node",
            Some(node_a),
            true,
            None,
        )
        .await?
    );
    assert_eq!(read_placement(&db.pool, creating).await?.0, Some(node_b));

    // Rows that already left `creating` (`failed`, `quarantined`) are untouched.
    for lifecycle in ["failed", "quarantined"] {
        let id = insert_sandbox(&db.pool, None, lifecycle).await?;
        create::record_created_placement(&db.pool, SandboxId::from_uuid(id), node_a).await?;
        let (active_node_id, changed_at_set, stored_lifecycle, ..) =
            read_placement(&db.pool, id).await?;
        assert_eq!(active_node_id, None, "{lifecycle} row must stay unplaced");
        assert!(
            !changed_at_set,
            "{lifecycle} row must not stamp placement_changed_at"
        );
        assert_eq!(stored_lifecycle, lifecycle);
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
