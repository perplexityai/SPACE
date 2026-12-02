//! `GetExecutionCurrency`: whether an execution generation is still the
//! sandbox's active execution, answered only to the node its pod was placed
//! on.

use super::*;

use crate::proto::{ExecutionCurrency, GetExecutionCurrencyRequest};
use pplx_space_sandbox_store::k8s_executions;

/// A sandbox started on a Kubernetes worker named `worker-a`, beside another
/// worker named `worker-b`. Returns the sandbox and each node's address.
pub(super) async fn seed_sandbox_on_named_nodes(
    pool: &sqlx::PgPool,
) -> TestResult<(SandboxId, std::net::IpAddr, std::net::IpAddr)> {
    let (sandbox_id, source_ip, other_ip) = seed_sandbox_on_source_node(pool).await?;
    for (address, name) in [(source_ip, "worker-a"), (other_ip, "worker-b")] {
        super::substrate_scope::name_k8s_node(
            pool,
            super::backup_generation_fence::node_at(pool, address).await?,
            SpaceNodeRole::Worker,
            name,
            &format!("{name}-uid"),
            None,
        )
        .await?;
    }
    Ok((sandbox_id, source_ip, other_ip))
}

/// Claim `sandbox_id`'s execution at `generation` and record its pod on
/// Kubernetes node `k8s_node_name`: running with a pod IP when `active`,
/// otherwise retired as `replaced`.
pub(super) async fn insert_execution_on(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    active: bool,
    k8s_node_name: &str,
) -> TestResult {
    let pod_name = format!("space-sbx-{}-g{generation}", sandbox_id.as_uuid().simple());
    k8s_executions::claim::insert_creating_claim(pool, sandbox_id, generation, &pod_name, "space")
        .await?
        .ok_or("the execution claim conflicted")?;
    k8s_executions::materialize::record_node_name(pool, sandbox_id, k8s_node_name)
        .await?
        .then_some(())
        .ok_or("no active execution to record the node on")?;
    let recorded = if active {
        k8s_executions::materialize::record_pod_metadata(
            pool,
            sandbox_id,
            generation,
            Some(&format!("{pod_name}-uid")),
            Some("10.80.0.40"),
        )
        .await?
    } else {
        k8s_executions::retire::finish_generation(pool, sandbox_id, generation, "replaced").await?
    };
    recorded
        .then_some(())
        .ok_or("the execution was not written")?;
    Ok(())
}

/// A retired generation reads as retired and the active one as current, to
/// the node the pods were placed on. A generation with no row, and any other
/// caller, get no answer.
#[tokio::test(flavor = "current_thread")]
async fn execution_currency_is_answered_to_the_execution_node() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, other_ip) = seed_sandbox_on_named_nodes(pool).await?;
    insert_execution_on(pool, sandbox_id, 1, false, "worker-a").await?;
    insert_execution_on(pool, sandbox_id, 2, true, "worker-a").await?;
    let currency = |generation, node_ip| {
        fixture.service.get_execution_currency(request_from_node(
            GetExecutionCurrencyRequest {
                sandbox_id: sandbox_id.to_string(),
                execution_generation: generation,
            },
            node_ip,
        ))
    };

    assert_eq!(
        currency(1, source_ip).await?.into_inner().currency(),
        ExecutionCurrency::Retired
    );
    assert_eq!(
        currency(2, source_ip).await?.into_inner().currency(),
        ExecutionCurrency::Current
    );
    assert_eq!(
        currency(3, source_ip).await?.into_inner().currency(),
        ExecutionCurrency::Unspecified,
        "no execution of that generation"
    );
    assert_eq!(
        currency(1, other_ip).await?.into_inner().currency(),
        ExecutionCurrency::Unspecified,
        "another node learns nothing about the execution"
    );
    assert_eq!(
        currency(0, source_ip)
            .await
            .expect_err("a generation names a positive execution")
            .code(),
        tonic::Code::InvalidArgument
    );
    Ok(())
}
