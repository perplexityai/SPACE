//! Heartbeats cannot turn retained or absent execution facts into CH capacity.
use super::*;

#[tokio::test(flavor = "current_thread")]
async fn runtime_candidates_require_fresh_positive_evidence() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let node = NodeId::new();
    insert_ready_worker_for_runtime(
        &fixture.pool,
        node,
        "127.0.0.1:1",
        "ch",
        "54.0",
        "cloud-hypervisor-snapshot",
        "54.0.1",
    )
    .await?;
    insert_template_if_absent(&fixture.pool, "seed").await?;
    // The seed build, published as a Cloud Hypervisor build with a warm pool member.
    let accepted = pplx_space_node_template_inventory_store::upsert_published_templates(
        &fixture.pool,
        node,
        &serde_json::json!([{
            "template_name": "seed",
            "content_hash": "hash-seed",
            "runtime": "ch",
            "arch": "aarch64",
            "has_base_snapshot": true,
            "vcpu": 1,
            "memory_mib": 512,
            "guest_os": "linux",
            "state_format_name": "cloud-hypervisor-snapshot",
            "state_format_version": "54.0.1",
            "pool_current": 1,
        }]),
    )
    .await?;
    if accepted.is_empty() {
        return Err("the seed build was not accepted".into());
    }

    // A fresh heartbeat and an installed VMM are insufficient. Unavailable,
    // legacy, missing and stale reports all exclude the candidate, including
    // the last-known cache fallback.
    // The first row is the node as registered, before it reported any
    // execution inventory; each later one is a report it published, received
    // `age_seconds` ago.
    for (status, age_seconds, expected) in [
        (None, None, false),
        (Some("legacy"), Some(0), false),
        (Some("unavailable"), Some(0), false),
        (Some("complete"), Some(7200), false),
        (Some("complete"), Some(0), true),
    ] {
        if let Some(status) = status {
            publish_execution_inventory(&fixture.pool, node, status).await?;
        }
        if let Some(age_seconds) = age_seconds.filter(|age| *age > 0) {
            age_execution_inventory(&fixture.pool, node, age_seconds).await?;
        }
        let cached = fixture
            .substrate
            .cached_worker_create_candidates(
                "seed",
                Some("hash-seed"),
                "ch",
                CreateBootMode::BaseSnapshot,
            )
            .await;
        assert_eq!(
            cached.is_ok(),
            expected,
            "cached: {status:?}, {age_seconds:?}"
        );
        let pull = fixture
            .substrate
            .pull_on_create_worker_candidates("seed", Some("hash-seed"), "ch")
            .await?;
        assert_eq!(
            !pull.is_empty(),
            expected,
            "pull: {status:?}, {age_seconds:?}"
        );
        let pool = fixture
            .substrate
            .pooled_worker_candidates("seed", Some("hash-seed"), "ch")
            .await?;
        assert_eq!(
            !pool.is_empty(),
            expected,
            "pool: {status:?}, {age_seconds:?}"
        );
    }
    // The node's one state format, reported again as create-only.
    let mut tx = fixture.pool.begin().await?;
    execution_inventory::upsert_runtime_state_formats(
        &mut *tx,
        node,
        &[RuntimeInstallation {
            runtime: "ch".to_owned(),
            runtime_version: "54.0".to_owned(),
            guests: Vec::new(),
            state_formats: vec![RuntimeStateFormat {
                state_format_name: "cloud-hypervisor-snapshot".to_owned(),
                state_format_version: "54.0.1".to_owned(),
                can_create: true,
                can_load: false,
            }],
        }],
    )
    .await?;
    tx.commit().await?;
    assert!(matches!(
        fixture
            .substrate
            .cached_worker_create_candidates(
                "seed",
                Some("hash-seed"),
                "ch",
                CreateBootMode::BaseSnapshot
            )
            .await,
        Err(SubstrateError::Unavailable { .. })
    ));
    // Cold creation does not require a loadable memory-state format.
    fixture
        .substrate
        .cached_worker_create_candidates("seed", Some("hash-seed"), "ch", CreateBootMode::Cold)
        .await?;
    // A report naming no guests prunes every one the node has.
    let mut tx = fixture.pool.begin().await?;
    execution_inventory::prune_runtime_guests(&mut *tx, node, &[]).await?;
    tx.commit().await?;
    assert!(matches!(
        fixture
            .substrate
            .cached_worker_create_candidates("seed", Some("hash-seed"), "ch", CreateBootMode::Cold)
            .await,
        Err(SubstrateError::Unavailable { .. })
    ));
    assert!(
        fixture
            .substrate
            .pull_on_create_worker_candidates("seed", Some("hash-seed"), "ch")
            .await?
            .is_empty()
    );
    assert!(
        fixture
            .substrate
            .pooled_worker_candidates("seed", Some("hash-seed"), "ch")
            .await?
            .is_empty()
    );
    Ok(())
}

/// Publish `node`'s status with an execution inventory report of `status`,
/// keeping everything else it reported.
async fn publish_execution_inventory(pool: &PgPool, node: NodeId, status: &str) -> TestResult {
    pplx_space_node_status_store::upsert_from_publish(
        pool,
        &pplx_space_node_status_store::NodeStatusPublication {
            node_id: node,
            reported_window_secs: None,
            scheduling_status: None,
            scheduling_reason: None,
            network_slots_ready: None,
            network_pool_min_ready: None,
            network_slots_degraded: None,
            network_slots_quarantined: None,
            network_slots_total: None,
            network_slots_leased: None,
            network_pool_max_slots: None,
            node_ctl: None,
            stamps_sandbox_inventory_pruned_at: false,
            local_backup_inventory_reported_at:
                pplx_space_node_status_store::LocalBackupReportedAt::Preserve,
            execution_inventory_status: Some(status),
            execution_policy: None,
            default_window_secs: Duration::from_secs(60 * 60).as_secs_f64(),
            environment_refs: pplx_space_node_status_store::EnvironmentRefsWrite::Preserve,
        },
    )
    .await?;
    Ok(())
}

/// Age `node`'s execution inventory report to `age_seconds` old, as time
/// passing does; an error when the node has no status snapshot.
async fn age_execution_inventory(pool: &PgPool, node: NodeId, age_seconds: i32) -> TestResult {
    let aged = sqlx::query(sql!(
        "UPDATE node_status_snapshots
            SET execution_inventory_received_at = NOW() - make_interval(secs => $2)
          WHERE node_id = $1"
    ))
    .bind(node)
    .bind(age_seconds)
    .execute(pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err(format!("{node} has no status snapshot").into());
    }
    Ok(())
}
