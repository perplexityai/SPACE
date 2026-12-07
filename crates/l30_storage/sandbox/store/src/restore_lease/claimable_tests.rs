//! [`user_restore_claimable_from_suspended`] agrees with the `suspended` arm
//! of [`claim_user_restore`]: the read is true exactly when the claim would
//! take the row from `suspended`.

use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::{claim_user_restore, user_restore_claimable_from_suspended};

const OWNERSHIP_TTL_SECS: i64 = 60;

/// A suspended Kubernetes sandbox pinned to a full suspend artifact, with no
/// lease and no execution: the claim takes it.
async fn insert_suspended(pool: &PgPool) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, placement,
             network_policy_generation, current_local_artifact_id,
             current_local_artifact_kind, current_local_artifact_origin)
         VALUES ($1, $2::UUID, $3::UUID, $4, 'suspended', 'unplaced', 1, $5,
                 'full', 'suspend')"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;
    Ok(id)
}

async fn apply(pool: &PgPool, id: SandboxId, stmt: &'static str) -> TestResult {
    sqlx::query(stmt).bind(id).execute(pool).await?;
    Ok(())
}

/// Reads claimability, then runs the real claim, and returns both answers:
/// whether the read said claimable, and whether the claim took the row from
/// `suspended`.
async fn read_then_claim(pool: &PgPool, id: SandboxId) -> TestResult<(bool, bool)> {
    let claimable = user_restore_claimable_from_suspended(pool, id, OWNERSHIP_TTL_SECS).await?;
    let claimed = claim_user_restore(pool, id, 300, Uuid::now_v7(), OWNERSHIP_TTL_SECS, None)
        .await?
        .is_some_and(|row| row.lifecycle.eq_ignore_ascii_case("suspended"));
    Ok((claimable, claimed))
}

#[tokio::test]
async fn claimability_read_agrees_with_the_suspended_claim() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let cases: [(&str, Option<&'static str>, bool); 5] = [
        ("suspended", None, true),
        (
            "suspended with a live lease",
            Some(sql!(
                "UPDATE sandboxes
                    SET restore_lease_token = gen_random_uuid(),
                        restore_lease_expires_at = NOW() + INTERVAL '5 minutes'
                  WHERE id = $1"
            )),
            false,
        ),
        (
            "suspended with an expired lease",
            Some(sql!(
                "UPDATE sandboxes
                    SET restore_lease_token = gen_random_uuid(),
                        restore_lease_expires_at = NOW() - INTERVAL '5 minutes'
                  WHERE id = $1"
            )),
            true,
        ),
        (
            "pinned to a disk",
            Some(sql!(
                "UPDATE sandboxes SET current_local_artifact_kind = 'disk',
                        current_local_artifact_origin = 'stop'
                  WHERE id = $1"
            )),
            false,
        ),
        (
            "fresh active execution",
            Some(sql!(
                "INSERT INTO sandbox_k8s_executions
                    (sandbox_id, generation, pod_name, pod_namespace, state, active)
                 VALUES ($1, 1, 'sbx-claimable', 'space-sandboxes', 'running', TRUE)"
            )),
            false,
        ),
    ];
    for (name, setup, expected) in cases {
        let id = insert_suspended(&db.pool).await?;
        if let Some(stmt) = setup {
            apply(&db.pool, id, stmt).await?;
        }
        let (claimable, claimed) = read_then_claim(&db.pool, id).await?;
        assert_eq!(claimable, expected, "{name}: read");
        assert_eq!(claimed, expected, "{name}: claim");
    }
    Ok(())
}

#[tokio::test]
async fn a_restoring_row_is_not_claimable_from_suspended() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let id = insert_suspended(&db.pool).await?;
    let token = Uuid::now_v7();
    claim_user_restore(&db.pool, id, 300, token, OWNERSHIP_TTL_SECS, None)
        .await?
        .expect("fresh claim");

    assert!(!user_restore_claimable_from_suspended(&db.pool, id, OWNERSHIP_TTL_SECS).await?);
    Ok(())
}

#[tokio::test]
async fn a_missing_row_is_not_claimable() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let id = SandboxId::new();

    assert!(!user_restore_claimable_from_suspended(&db.pool, id, OWNERSHIP_TTL_SECS).await?);
    Ok(())
}
