use pplx_space_auto_lifecycle::{
    AutoLifecycleConditionSetId, AutoLifecyclePolicy, AutoLifecycleStageChain,
};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use uuid::Uuid;

use super::{IdleDeleteCursor, candidates_page};

/// The SQL delete-stage filter matches the JSON the policy serializer writes.
#[tokio::test(flavor = "current_thread")]
async fn candidates_page_skips_policies_without_a_delete_stage() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut ids = Vec::new();
    for chain in ["suspend@1m", "suspend@1m,delete@20m"] {
        let id = SandboxId::from_uuid(Uuid::now_v7());
        sqlx::query(sql!(
            "INSERT INTO sandboxes
                (id, user_id, org_id, managed_by, lifecycle, template_id,
                 network_policy_generation)
             VALUES ($1, $2, $3, $4, 'suspended', 'tmpl-store-test', 1)"
        ))
        .bind(id)
        .bind(SEED_USER_ID)
        .bind(SEED_ORG_ID)
        .bind(SubstrateKind::Kubernetes)
        .execute(&db.pool)
        .await?;
        let policy = AutoLifecyclePolicy {
            stages: chain
                .parse::<AutoLifecycleStageChain>()?
                .into_condition_stages(AutoLifecycleConditionSetId::AccessIdle),
            ..AutoLifecyclePolicy::default()
        };
        crate::set_auto_lifecycle_policy(&db.pool, id, &policy).await?;
        ids.push(id);
    }

    let page = candidates_page(
        &db.pool,
        SubstrateKind::Kubernetes,
        IdleDeleteCursor::MIN,
        10,
    )
    .await?;
    let returned: Vec<_> = page.iter().map(|row| row.sandbox_id).collect();
    assert_eq!(returned, ids[1..]);
    Ok(())
}
