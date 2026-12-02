//! A sandbox's current failure episode is read from its own substrate's
//! execution record: the active Kubernetes execution for a `'k8s'` row, the
//! Direct route identity for a `'space'` row.
//!
//! Each sandbox here carries an observed failure whose payload matches its
//! record, reached as production reaches it: a Kubernetes sandbox fails when
//! its node reports it failed, a Direct one when the reaper finds its create
//! wedged. Only the sandbox's own substrate writes its record, so no row
//! carries the other substrate's.

use super::*;

#[derive(Clone, Copy)]
enum ExecutionRecord {
    KubernetesExecution,
    DirectRoute,
}

async fn insert_failed_sandbox(
    pool: &PgPool,
    node_id: NodeId,
    record: ExecutionRecord,
) -> TestDbResult<SandboxId> {
    let activation_id = Uuid::now_v7();
    let (sandbox_id, generation, pod_uid) = match record {
        ExecutionRecord::KubernetesExecution => {
            let sandbox_id = SandboxSeed::new("k8s")
                .insert_started(pool, node_id, true)
                .await?;
            let generation = claim_execution(
                pool,
                sandbox_id,
                &format!("space-sbx-{}", sandbox_id.as_uuid().simple()),
                CURRENT_POD_UID,
                Some(activation_id),
            )
            .await?;
            fail_published(pool, node_id, sandbox_id).await?;
            (sandbox_id, generation, Some(CURRENT_POD_UID))
        }
        ExecutionRecord::DirectRoute => {
            let sandbox_id = SandboxSeed::new("space")
                .insert_started(pool, node_id, false)
                .await?;
            let route = pplx_space_sandbox_model::SandboxRouteIdentity::try_new(
                sandbox_id,
                pplx_space_sandbox_model::RouteGeneration::new(1)?,
                node_id,
                pplx_space_node_model::NodeManagedBy::Space,
                pplx_space_sandbox_model::ExecutionGeneration::new(CURRENT_EXECUTION_GENERATION)?,
                pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(activation_id),
                None,
            )?;
            pplx_space_direct_store::route_identities::accept_receipt(
                &mut *pool.acquire().await?,
                &route,
            )
            .await?
            .then_some(())
            .ok_or("the sandbox's first direct route is accepted")?;
            reap_wedged_create(pool, sandbox_id).await?;
            (sandbox_id, CURRENT_EXECUTION_GENERATION, None)
        }
    };
    publish_observed_status(
        pool,
        node_id,
        sandbox_id,
        "failed",
        Some(INTERNAL_FAILURE_REASON),
    )
    .await?;
    publish_failure_episode(
        pool,
        node_id,
        sandbox_id,
        generation,
        pod_uid,
        Some(activation_id),
    )
    .await?;
    Ok(sandbox_id)
}

#[tokio::test]
async fn current_failure_reads_the_execution_record_of_the_sandbox_substrate() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    // Each substrate's sandbox runs on a node of its own substrate.
    let kubernetes_node_id = register_kubernetes_node(&db.pool).await?;
    let direct_node_id = register_direct_node(&db.pool).await?;
    let mut expected = Vec::new();
    for (record, node_id, has_current_failure) in [
        (
            ExecutionRecord::KubernetesExecution,
            kubernetes_node_id,
            true,
        ),
        (ExecutionRecord::DirectRoute, direct_node_id, true),
    ] {
        let sandbox_id = insert_failed_sandbox(&db.pool, node_id, record).await?;
        expected.push((sandbox_id, has_current_failure));
    }
    expected.sort();

    let mut by_id = Vec::new();
    for (sandbox_id, _) in &expected {
        let row = fetch_public_sandbox(
            &Db::from(db.pool.clone()),
            OrgId::from_uuid(SEED_ORG_ID),
            PublicSandboxId::from(*sandbox_id),
        )
        .await?
        .expect("sandbox");
        by_id.push((row.id, row.has_current_failure));
    }
    assert_eq!(by_id, expected, "sandbox read");

    let mut listed = fetch_sandboxes_page(
        &Db::from(db.pool.clone()),
        OrgId::from_uuid(SEED_ORG_ID),
        None,
        None,
        100,
        MAX_SANDBOX_LIST_PAGE_BYTES,
        None,
    )
    .await?
    .into_iter()
    .map(|row| (row.id, row.has_current_failure))
    .filter(|(id, _)| expected.iter().any(|(expected_id, _)| expected_id == id))
    .collect::<Vec<_>>();
    listed.sort();
    assert_eq!(listed, expected, "sandbox list");
    Ok(())
}
