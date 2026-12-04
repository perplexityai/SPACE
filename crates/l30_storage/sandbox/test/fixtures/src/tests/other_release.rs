//! Each [`crate::other_release`] scenario writes the older release's row it
//! names, read back through `pplx-space-sandbox-store`.

use pplx_space_accounts::NodeId;
use pplx_space_auto_lifecycle::{
    AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleIdleAction,
    AutoLifecyclePolicy, AutoLifecycleStage,
};
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::DbErrorKind;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::k8s_executions::materialize;
use pplx_space_sandbox_store::{
    StoredSandboxLifecycle, auto_lifecycle_policy, debug_reads, get, restore_pod_owners,
    set_auto_lifecycle_policy,
};
use pplx_space_test_env::TestResult;
use uuid::Uuid;

use super::assert_not_found;
use crate::other_release::{self, LegacyLifecycle, LegacyRow};
use crate::{ExecutionSeed, Placement, SandboxSeed, matrix, seed_execution, seed_sandbox};

#[tokio::test(flavor = "current_thread")]
async fn legacy_lifecycle_stores_the_older_release_value() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Started.into(),
            placement: Placement::OnNode,
            active_node_id: Some(NodeId::new()),
            ..SandboxSeed::default()
        },
    )
    .await?;
    let before = get(&db.pool, sandbox_id).await?.ok_or("missing")?;

    other_release::legacy_lifecycle(&db.pool, sandbox_id, LegacyLifecycle::Stopping).await?;
    assert_eq!(
        other_release::legacy_lifecycle(&db.pool, SandboxId::new(), LegacyLifecycle::Stopping)
            .await
            .err()
            .map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );

    let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
    assert_eq!(row.lifecycle, "stopping");
    assert_eq!(
        (row.placement, row.active_node_id),
        (before.placement, before.active_node_id)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn stopped_row_unplaced_by_pod_teardown_clears_placement_and_keeps_the_execution()
-> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Stopped.into(),
            ..SandboxSeed::default()
        },
    )
    .await?;
    // Placed and marked for the evacuation: the older unplace cleared the
    // placement whatever the marker said.
    matrix::placed_an_hour_ago(&db.pool, sandbox_id, NodeId::new(), NodeId::new(), true).await?;
    seed_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            k8s_node_name: Some("since-terminated-node".to_owned()),
            state: "replaced".to_owned(),
            active: false,
            ..ExecutionSeed::default()
        },
    )
    .await?;

    other_release::stopped_row_unplaced_by_pod_teardown(&db.pool, sandbox_id).await?;
    assert_eq!(
        other_release::stopped_row_unplaced_by_pod_teardown(&db.pool, SandboxId::new())
            .await
            .err()
            .map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );

    let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
    assert_eq!(row.lifecycle, "stopped");
    assert_eq!(row.placement, "unplaced");
    assert_eq!((row.active_node_id, row.target_node_id), (None, None));
    assert_eq!(row.evacuation_restore_target.as_deref(), Some("stopped"));
    // The `updated_at` trigger and the clock share the statement's `NOW()`.
    assert_eq!(row.placement_changed_at, Some(row.updated_at));
    let executions = debug_reads::executions(&db.pool, sandbox_id).await?;
    assert_eq!(
        executions
            .iter()
            .map(|row| row.k8s_node_name.as_deref())
            .collect::<Vec<_>>(),
        [Some("since-terminated-node")]
    );
    Ok(())
}

#[test]
fn legacy_lifecycles_round_trip_their_stored_text() {
    for lifecycle in LegacyLifecycle::ALL {
        assert_eq!(
            LegacyLifecycle::from_stored(lifecycle.as_str()),
            Some(lifecycle)
        );
    }
    assert_eq!(LegacyLifecycle::from_stored("started"), None);
}

#[tokio::test(flavor = "current_thread")]
async fn legacy_rows_store_each_older_release_lifecycle_placed_by_their_node() -> TestResult {
    let db = pg_test_db().await?;
    for lifecycle in LegacyLifecycle::ALL {
        for active_node_id in [None, Some(NodeId::new())] {
            let row = LegacyRow {
                id: SandboxId::new(),
                user_id: pplx_space_accounts::UserId::from_uuid(
                    pplx_space_db_test_fixtures::SEED_USER_ID,
                ),
                org_id: pplx_space_accounts::OrgId::from_uuid(
                    pplx_space_db_test_fixtures::SEED_ORG_ID,
                ),
                lifecycle,
                active_node_id,
            };
            let templated = LegacyRow {
                id: SandboxId::new(),
                ..row
            };

            other_release::legacy_row(&db.pool, row).await?;
            other_release::legacy_row_with_seed_template(&db.pool, templated, SubstrateKind::Space)
                .await?;

            let placement = if active_node_id.is_some() {
                "on_node"
            } else {
                "unplaced"
            };
            let stored = get(&db.pool, row.id).await?.ok_or("missing")?;
            assert_eq!(stored.managed_by, SubstrateKind::Kubernetes);
            assert_eq!(
                (stored.lifecycle.as_str(), stored.placement.as_str()),
                (lifecycle.as_str(), placement)
            );
            assert_eq!(stored.active_node_id, active_node_id);
            assert_eq!(stored.template_id, None);
            let stored = get(&db.pool, templated.id).await?.ok_or("missing")?;
            assert_eq!(stored.managed_by, SubstrateKind::Space);
            assert_eq!(
                (stored.lifecycle.as_str(), stored.placement.as_str()),
                (lifecycle.as_str(), placement)
            );
            assert_eq!(stored.active_node_id, active_node_id);
            assert_eq!(stored.template_id.as_deref(), Some("seed"));
            let debug = debug_reads::record(&db.pool, templated.id)
                .await?
                .ok_or("missing")?;
            assert_eq!(debug.content_hash.as_deref(), Some("hash-seed"));
        }
    }
    Ok(())
}

async fn row_in(pool: &sqlx::PgPool, lifecycle: SandboxLifecycle) -> TestResult<SandboxId> {
    Ok(seed_sandbox(
        pool,
        SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: lifecycle.into(),
            ..SandboxSeed::default()
        },
    )
    .await?)
}

#[tokio::test(flavor = "current_thread")]
async fn evacuation_restore_kept_seal_lease_leases_only_a_marked_restoring_row() -> TestResult {
    let db = pg_test_db().await?;
    let node = NodeId::new();
    let marked = row_in(&db.pool, SandboxLifecycle::Restoring).await?;
    let unmarked = row_in(&db.pool, SandboxLifecycle::Restoring).await?;
    let marked_started = row_in(&db.pool, SandboxLifecycle::Started).await?;
    for id in [marked, marked_started] {
        matrix::placed_an_hour_ago(&db.pool, id, node, node, true).await?;
    }
    let token = Uuid::now_v7();

    other_release::evacuation_restore_kept_seal_lease(&db.pool, marked, token).await?;
    for id in [unmarked, marked_started, SandboxId::new()] {
        assert_not_found(
            other_release::evacuation_restore_kept_seal_lease(&db.pool, id, Uuid::now_v7()).await,
        );
    }

    let row = get(&db.pool, marked).await?.ok_or("missing")?;
    assert_eq!(row.lifecycle, "restoring");
    assert_eq!(row.evacuation_restore_target.as_deref(), Some("stopped"));
    assert_eq!(row.restore_lease_token, Some(token));
    // The `updated_at` trigger stamps the statement's `NOW()`.
    assert_eq!(
        row.restore_lease_expires_at,
        Some(row.updated_at + time::Duration::minutes(5))
    );
    for id in [unmarked, marked_started] {
        let row = get(&db.pool, id).await?.ok_or("missing")?;
        assert_eq!(row.restore_lease_token, None);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn pod_recorded_before_materialization_record_clears_only_the_record() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = row_in(&db.pool, SandboxLifecycle::Started).await?;
    seed_execution(&db.pool, sandbox_id, ExecutionSeed::default()).await?;
    let pod = (Some("fixture-uid-1"), Some("10.0.0.7"));
    let record_again =
        async || materialize::record_pod_metadata(&db.pool, sandbox_id, 1, pod.0, pod.1).await;
    assert!(record_again().await?, "the first record stamps the pod");
    assert!(!record_again().await?, "a stamped pod records nothing new");
    let unrecorded = row_in(&db.pool, SandboxLifecycle::Started).await?;
    seed_execution(&db.pool, unrecorded, ExecutionSeed::default()).await?;

    other_release::pod_recorded_before_materialization_record(&db.pool, sandbox_id, 1).await?;
    for (id, generation) in [(sandbox_id, 2), (unrecorded, 1)] {
        assert_not_found(
            other_release::pod_recorded_before_materialization_record(&db.pool, id, generation)
                .await,
        );
    }

    let rows = debug_reads::executions(&db.pool, sandbox_id).await?;
    assert_eq!(
        rows[0].pod_uid.as_ref().map(ToString::to_string).as_deref(),
        pod.0
    );
    // The record is gone: the same pod now stamps it again.
    assert!(record_again().await?, "the cleared record is stamped again");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn generation_6_pod_uid_recorded_unstamped_records_the_uid() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = row_in(&db.pool, SandboxLifecycle::Started).await?;
    seed_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 6,
            state: "replaced".to_owned(),
            active: false,
            ..ExecutionSeed::default()
        },
    )
    .await?;
    let materialized = async || -> TestResult<Vec<Option<bool>>> {
        Ok(
            restore_pod_owners::list(&db.pool, &[sandbox_id.as_uuid()], &[6])
                .await?
                .into_iter()
                .map(|row| row.materialized)
                .collect(),
        )
    };
    assert_eq!(materialized().await?, [Some(false)]);

    other_release::generation_6_pod_uid_recorded_unstamped(&db.pool, sandbox_id).await?;
    let no_sixth = row_in(&db.pool, SandboxLifecycle::Started).await?;
    assert_not_found(
        other_release::generation_6_pod_uid_recorded_unstamped(&db.pool, no_sixth).await,
    );

    let rows = debug_reads::executions(&db.pool, sandbox_id).await?;
    assert_eq!(
        rows[0].pod_uid.as_ref().map(ToString::to_string).as_deref(),
        Some("pod-uid-6")
    );
    assert_eq!(
        (rows[0].state.as_str(), rows[0].active),
        ("replaced", false)
    );
    assert_eq!(materialized().await?, [Some(true)]);
    // With the UID gone, only a stamp could still read as materialized.
    crate::executions::force_execution(
        &db.pool,
        sandbox_id,
        6,
        crate::executions::ExecutionForce {
            pod_uid: Some(None),
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(materialized().await?, [Some(false)]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn unrecognized_lifecycle_stores_the_text_as_given() -> TestResult {
    let db = pg_test_db().await?;
    // The padded spelling normalizes to a stored value; the newer value
    // parses as nothing this build knows.
    let cases = [
        (
            " Quarantined",
            Some(StoredSandboxLifecycle::Live(SandboxLifecycle::Quarantined)),
        ),
        ("future_lifecycle", None),
    ];
    for (text, parsed) in cases {
        let sandbox_id = row_in(&db.pool, SandboxLifecycle::Started).await?;

        other_release::unrecognized_lifecycle(&db.pool, sandbox_id, text).await?;

        let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
        assert_eq!(row.lifecycle, text);
        assert_eq!(row.lifecycle.parse::<StoredSandboxLifecycle>().ok(), parsed);
    }
    assert_not_found(
        other_release::unrecognized_lifecycle(&db.pool, SandboxId::new(), "future_lifecycle").await,
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn auto_lifecycle_action_from_a_newer_release_rewrites_the_first_stage() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = row_in(&db.pool, SandboxLifecycle::Started).await?;
    let policy = AutoLifecyclePolicy {
        condition_sets: [(
            AutoLifecycleConditionSetId::AccessIdle,
            AutoLifecycleConditionSet::access_idle(),
        )]
        .into(),
        stages: vec![AutoLifecycleStage {
            condition_set: AutoLifecycleConditionSetId::AccessIdle,
            at: 900,
            action: AutoLifecycleIdleAction::Delete,
        }],
        ..AutoLifecyclePolicy::default()
    };
    assert!(set_auto_lifecycle_policy(&db.pool, sandbox_id, &policy).await?);

    other_release::auto_lifecycle_action_from_a_newer_release(&db.pool, sandbox_id).await?;
    assert_not_found(
        other_release::auto_lifecycle_action_from_a_newer_release(&db.pool, SandboxId::new()).await,
    );

    let record = debug_reads::record(&db.pool, sandbox_id)
        .await?
        .ok_or("missing")?;
    assert_eq!(
        record.auto_lifecycle["stages"][0]["action"],
        "future_delete"
    );
    assert_eq!(record.auto_lifecycle["stages"][0]["at"], "15m");
    // This build can't read the stored policy back.
    let read = auto_lifecycle_policy(&db.pool, sandbox_id).await;
    assert!(read.as_ref().err().is_some(), "{read:?}");
    Ok(())
}

/// A Kubernetes `started` sandbox whose active execution at generation 1
/// recorded pod `recorded-pod` at `10.90.0.5`, stamping
/// `pod_materialized_at`.
async fn recorded_pod(pool: &sqlx::PgPool) -> TestResult<SandboxId> {
    let sandbox_id = seed_sandbox(
        pool,
        SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Started.into(),
            ..SandboxSeed::default()
        },
    )
    .await?;
    seed_execution(pool, sandbox_id, ExecutionSeed::default()).await?;
    if !materialize::record_pod_metadata(
        pool,
        sandbox_id,
        1,
        Some("recorded-pod"),
        Some("10.90.0.5"),
    )
    .await?
    {
        return Err("the pod record wrote no execution".into());
    }
    Ok(sandbox_id)
}

async fn only_execution(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> TestResult<debug_reads::ExecutionRow> {
    let mut rows = debug_reads::executions(pool, sandbox_id).await?;
    assert_eq!(rows.len(), 1, "{rows:#?}");
    Ok(rows.pop().ok_or("no execution")?)
}

#[tokio::test(flavor = "current_thread")]
async fn pre_record_writers_leave_a_pod_without_its_stamp() -> TestResult {
    let db = pg_test_db().await?;
    let unstamped = recorded_pod(&db.pool).await?;
    let cleared = recorded_pod(&db.pool).await?;
    let rematerialized = recorded_pod(&db.pool).await?;
    let stamped = only_execution(&db.pool, rematerialized).await?;
    assert!(stamped.pod_materialized_at.is_some());

    other_release::pod_uid_recorded_unstamped(&db.pool, unstamped, 1, "legacy-pod", "created")
        .await?;
    other_release::pod_materialized_at_cleared(&db.pool, cleared, 1).await?;
    other_release::rematerialization_clear_before_the_record(&db.pool, rematerialized, 1).await?;
    assert_not_found(
        other_release::pod_uid_recorded_unstamped(&db.pool, unstamped, 2, "legacy-pod", "created")
            .await,
    );
    assert_not_found(other_release::pod_materialized_at_cleared(&db.pool, cleared, 2).await);
    assert_not_found(
        other_release::rematerialization_clear_before_the_record(&db.pool, rematerialized, 2).await,
    );

    let row = only_execution(&db.pool, unstamped).await?;
    assert_eq!(
        (
            row.pod_uid.as_ref().map(|uid| uid.as_str()),
            row.state.as_str(),
            row.pod_materialized_at
        ),
        (Some("legacy-pod"), "created", None)
    );
    let row = only_execution(&db.pool, cleared).await?;
    assert_eq!(
        (
            row.pod_uid.as_ref().map(|uid| uid.as_str()),
            row.pod_ip.as_deref(),
            row.pod_materialized_at
        ),
        (Some("recorded-pod"), Some("10.90.0.5"), None)
    );
    let row = only_execution(&db.pool, rematerialized).await?;
    assert_eq!(
        (row.pod_uid, row.pod_ip, row.state.as_str()),
        (None, None, "creating")
    );
    assert_eq!(row.pod_materialized_at, stamped.pod_materialized_at);
    assert!(row.updated_at >= stamped.updated_at);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn rematerialization_clear_before_the_record_takes_only_an_active_execution() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = recorded_pod(&db.pool).await?;
    pplx_space_sandbox_store::k8s_executions::retire::finish_generation(
        &db.pool, sandbox_id, 1, "running",
    )
    .await?;

    assert_not_found(
        other_release::rematerialization_clear_before_the_record(&db.pool, sandbox_id, 1).await,
    );
    let row = only_execution(&db.pool, sandbox_id).await?;
    assert_eq!(
        (row.active, row.state.as_str(), row.pod_uid.is_some()),
        (false, "running", true)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn created_execution_with_pod_ip_inserts_the_older_start() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Started.into(),
            ..SandboxSeed::default()
        },
    )
    .await?;
    let route = Uuid::now_v7();

    other_release::created_execution_with_pod_ip(&db.pool, sandbox_id, "older-start-g7", route)
        .await?;

    let row = only_execution(&db.pool, sandbox_id).await?;
    assert_eq!(
        (
            row.generation,
            row.pod_name.as_str(),
            row.pod_namespace.as_str(),
            row.pod_uid.as_ref().map(|uid| uid.as_str()),
            row.pod_ip.as_deref(),
            row.state.as_str(),
            row.active,
        ),
        (
            7,
            "older-start-g7",
            "space",
            Some("started-pod-uid"),
            Some("10.90.0.7"),
            "created",
            true
        )
    );
    assert_eq!(
        (
            row.activation_attempt_id.map(|id| id.as_uuid()),
            row.route_activation_id.map(|id| id.as_uuid())
        ),
        (Some(route), Some(route))
    );
    // Generation 7 is taken, so a second insert fails.
    assert!(
        other_release::created_execution_with_pod_ip(
            &db.pool,
            sandbox_id,
            "older-start-g7b",
            route
        )
        .await
        .is_err()
    );
    Ok(())
}
