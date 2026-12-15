//! `GetExecutionCurrency`: whether an execution generation is still the
//! sandbox's active execution, answered only to the node its pod was placed
//! on.

use super::*;

use crate::proto::{ExecutionCurrency, GetExecutionCurrencyRequest};
use pplx_space_sandbox_store::k8s_executions;

/// A sandbox started on a Kubernetes worker named `worker-a`, beside another
/// worker named `worker-b`. Returns the sandbox and each node's address.
async fn seed_sandbox_on_named_nodes(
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
async fn insert_execution_on(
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
                capture: None,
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

#[rstest::rstest]
#[case::replaced(true)]
#[case::other_retirement(false)]
#[tokio::test(flavor = "current_thread")]
async fn only_permanently_superseded_unregistered_captures_can_be_released(
    #[case] replaced: bool,
) -> TestResult {
    use k8s_executions::{activation_fence, claim, materialize, retire};
    use pplx_space_sandbox_model::SandboxActivationAttemptId;
    use pplx_space_sandbox_store::row_locks;
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (id, source, other) = seed_sandbox_on_named_nodes(pool).await?;
    let route = SandboxActivationAttemptId::new();
    let attempt = SandboxActivationAttemptId::new();
    let pod = format!("sandbox-{id}");
    let mut tx = pool.begin().await?;
    row_locks::lock_lifecycle(&mut *tx, id)
        .await?
        .ok_or("missing sandbox")?;
    let generation = claim::mint_generation(&mut *tx, id).await?;
    assert_eq!(generation, 1);
    let owner = claim::insert_creating_claim(&mut *tx, id, generation, &pod, "space")
        .await?
        .ok_or("claim")?;
    activation_fence::lock_attempt_owner(&mut *tx, id, generation)
        .await?
        .ok_or("owner")?;
    let (_, stamp) = activation_fence::claim_attempt_initializing_route(
        &mut *tx, id, generation, route, "started", 300,
    )
    .await?
    .ok_or("route")?;
    assert!(
        materialize::record_pod_metadata_on_node(
            &mut *tx,
            id,
            generation,
            None,
            Some(stamp),
            Some("pod-a"),
            Some("10.80.0.41"),
            Some("worker-a")
        )
        .await?
    );
    assert_eq!(
        activation_fence::give_up_attempt(&mut *tx, id, generation, route).await?,
        1
    );
    activation_fence::lock_attempt_owner(&mut *tx, id, generation)
        .await?
        .ok_or("owner")?;
    activation_fence::claim_attempt_with_published_route(
        &mut *tx, id, generation, attempt, "started", 300,
    )
    .await?
    .ok_or("retry")?;
    tx.commit().await?;

    let registered = LocalArtifactId::new();
    // The node never gets the acknowledgement. Even a creating snapshot counts.
    super::backup_generation_fence::begin_teardown_backup_of(
        &fixture.service,
        source,
        id,
        registered,
        SnapshotId::new(),
        generation,
    )
    .await?;
    let unregistered = LocalArtifactId::new();
    let capture = crate::proto::RetiredCapture {
        node_id: super::backup_generation_fence::node_at(pool, source)
            .await?
            .to_string(),
        pod_uid: "pod-a".into(),
        route_activation_id: route.to_string(),
        local_artifact_id: unregistered.to_string(),
    };
    let ask = |capture, ip| {
        fixture.service.get_execution_currency(request_from_node(
            GetExecutionCurrencyRequest {
                sandbox_id: id.to_string(),
                execution_generation: generation,
                capture: Some(capture),
            },
            ip,
        ))
    };
    assert!(
        !ask(capture.clone(), source)
            .await?
            .into_inner()
            .discard_unregistered_capture
    );
    let fence = retire::ExecutionFence {
        generation: Some(owner.generation),
        activation_attempt_id: Some(attempt),
        pod_uid: Some("pod-a"),
        route_activation_id: Some(route),
    };
    assert!(
        retire::finish_fenced(
            pool,
            id,
            fence,
            if replaced { "replaced" } else { "failed" }
        )
        .await?
    );
    // With no successor, a claim, and a materialized successor, every
    // grant must imply the actual first-registration fence on these rows.
    let check_retired = async || -> TestResult {
        let reply = ask(capture.clone(), source).await?.into_inner();
        assert_eq!(reply.currency(), ExecutionCurrency::Retired);
        assert_eq!(reply.discard_unregistered_capture, replaced);
        if reply.discard_unregistered_capture {
            let refusal = super::backup_generation_fence::begin_teardown_backup_of(
                &fixture.service,
                source,
                id,
                unregistered,
                SnapshotId::new(),
                generation,
            )
            .await
            .expect_err("a disposable capture must never register");
            super::backup_generation_fence::assert_superseded_refusal(&refusal, generation);
        }
        Ok(())
    };
    check_retired().await?;
    let mut tx = pool.begin().await?;
    row_locks::lock_lifecycle(&mut *tx, id)
        .await?
        .ok_or("missing sandbox")?;
    let next = claim::mint_generation(&mut *tx, id).await?;
    assert_eq!(next, 2);
    claim::insert_creating_claim(&mut *tx, id, next, &format!("{pod}-next"), "space")
        .await?
        .ok_or("successor")?;
    tx.commit().await?;
    check_retired().await?;
    assert!(
        materialize::record_pod_metadata(pool, id, next, Some("pod-b"), Some("10.80.0.42")).await?
    );
    check_retired().await?;
    ask(capture.clone(), other)
        .await
        .expect_err("another node cannot claim this execution");
    for mismatch in [
        crate::proto::RetiredCapture {
            local_artifact_id: registered.to_string(),
            ..capture.clone()
        },
        crate::proto::RetiredCapture {
            route_activation_id: attempt.to_string(),
            ..capture.clone()
        },
        crate::proto::RetiredCapture {
            pod_uid: "another".into(),
            ..capture
        },
    ] {
        assert!(
            !ask(mismatch, source)
                .await?
                .into_inner()
                .discard_unregistered_capture
        );
    }
    assert!(!claim::reset_to_creating(pool, id, generation, Some(attempt)).await?);
    assert!(!materialize::record_pod_metadata(pool, id, generation, Some("late"), None).await?);
    Ok(())
}
