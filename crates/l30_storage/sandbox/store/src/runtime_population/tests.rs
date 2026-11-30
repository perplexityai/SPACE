//! Differential coverage for [`sandbox_population`]: the five-cohort
//! `UNION ALL` statement must produce the same grouped counts as the
//! unpartitioned single-lateral formulation across every stored lifecycle,
//! substrate and restore/repair boundary.

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{
    insert_ready_worker_node, try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{Db, DbErrorKind, Executor};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::json;
use uuid::Uuid;

mod fixtures;

use super::{
    POPULATION_STATEMENT_TIMEOUT, SandboxPopulationRow, sandbox_population,
    sandbox_population_snapshot,
};
use crate::StoredSandboxLifecycle;
use fixtures::*;

#[tokio::test(flavor = "current_thread")]
async fn tombstones_alone_produce_no_population_rows() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node = NodeId::new();
    insert_ready_worker_node(&db.pool, node).await?;

    // Seed tombstones on both substrates with observations and ready snapshots
    // attached so a missing `deleted` filter in any cohort arm surfaces rows.
    for substrate in [SubstrateKind::Space, SubstrateKind::Kubernetes] {
        let deleted = insert_sandbox(&db.pool, SandboxSeed::new(substrate, "deleted")).await?;
        observe(&db.pool, deleted, node, "running", Some(11), env_meta("e0")).await?;
        insert_env_snap(
            &db.pool,
            deleted,
            SnapshotSeed::ready_suspend(secs(20)),
            "e1",
        )
        .await?;
    }

    let store_db = Db::from(db.pool.clone());
    let actual = sandbox_population_snapshot(&store_db).await?;
    let expected = reference_sandbox_population(&db.pool).await?;
    assert!(actual.is_empty(), "{actual:?}");
    assert_eq!(actual, expected);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn sandbox_population_restores_session_settings_after_snapshot_tx() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(1).await? else {
        return Ok(());
    };
    let store_db = Db::from(db.pool.clone());

    // Below-floor session settings are raised inside `tx` and restored on commit.
    sqlx::query(sql!(
        "SELECT set_config('statement_timeout', '7s', FALSE),
                set_config('max_parallel_workers_per_gather', '1', FALSE),
                set_config('work_mem', '4MB', FALSE)"
    ))
    .execute(&db.pool)
    .await?;

    let mut tx = store_db.begin_snapshot().await?;
    assert!(
        sandbox_population(&mut tx, POPULATION_STATEMENT_TIMEOUT)
            .await?
            .is_empty()
    );
    let in_tx: (String, String, String) = sqlx::query_as(sql!(
        "SELECT current_setting('statement_timeout'),
                current_setting('max_parallel_workers_per_gather'),
                current_setting('work_mem')"
    ))
    .fetch_one((&mut tx).into_sqlx())
    .await?;
    assert_eq!(
        in_tx,
        ("25s".to_owned(), "4".to_owned(), "128MB".to_owned())
    );
    tx.commit().await?;

    // Sub-millisecond remaining budgets clamp to `1ms` rather than tripping
    // `Tx::set_local_statement_timeout`'s debug assertion or disabling the bound.
    // On an empty database `1ms` may either complete or trip `57014` (`QueryCanceled`);
    // either outcome leaves session settings intact once the transaction ends.
    let mut clamped_tx = store_db.begin_snapshot().await?;
    match sandbox_population(&mut clamped_tx, Duration::ZERO).await {
        Ok(rows) => {
            assert!(rows.is_empty());
            let clamped_timeout: String =
                sqlx::query_scalar(sql!("SELECT current_setting('statement_timeout')"))
                    .fetch_one((&mut clamped_tx).into_sqlx())
                    .await?;
            assert_eq!(clamped_timeout, "1ms");
            clamped_tx.commit().await?;
        }
        Err(err) => {
            assert_eq!(err.kind(), DbErrorKind::QueryCanceled, "{err:?}");
            clamped_tx.rollback().await?;
        }
    }

    assert!(sandbox_population_snapshot(&store_db).await?.is_empty());
    let after: (String, String, String) = sqlx::query_as(sql!(
        "SELECT current_setting('statement_timeout'),
                current_setting('max_parallel_workers_per_gather'),
                current_setting('work_mem')"
    ))
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(after, ("7s".to_owned(), "1".to_owned(), "4MB".to_owned()));

    // Higher session settings for workers and `work_mem` are preserved as floors.
    sqlx::query(sql!(
        "SELECT set_config('max_parallel_workers_per_gather', '6', FALSE),
                set_config('work_mem', '256MB', FALSE)"
    ))
    .execute(&db.pool)
    .await?;
    let mut high_tx = store_db.begin_snapshot().await?;
    assert!(
        sandbox_population(&mut high_tx, POPULATION_STATEMENT_TIMEOUT)
            .await?
            .is_empty()
    );
    let high_in_tx: (String, String) = sqlx::query_as(sql!(
        "SELECT current_setting('max_parallel_workers_per_gather'),
                current_setting('work_mem')"
    ))
    .fetch_one((&mut high_tx).into_sqlx())
    .await?;
    assert_eq!(high_in_tx, ("6".to_owned(), "256MB".to_owned()));
    high_tx.commit().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn sandbox_population_matches_reference_across_active_and_suspended_cohorts() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;
    let mut tx = pool.begin().await?;

    // 1. Exhaustive StoredSandboxLifecycle x SubstrateKind baseline plus an
    //    unrecognized forward-compatible stored lifecycle string (`sandboxes.lifecycle`
    //    is CHECK-less TEXT, so Cohort 1 must stay an open `NOT IN` exclusion
    //    rather than a closed `IN` list).
    for &lifecycle in StoredSandboxLifecycle::all() {
        let raw = lifecycle.as_str();
        for substrate in [SubstrateKind::Space, SubstrateKind::Kubernetes] {
            insert_sandbox(&mut *tx, SandboxSeed::new(substrate, raw)).await?;
            let populated = insert_sandbox(&mut *tx, SandboxSeed::new(substrate, raw)).await?;
            observe_env(&mut *tx, populated, node, "running", "env-obs").await?;
            let snap = SnapshotSeed::ready_suspend(secs(200));
            insert_env_snap(&mut *tx, populated, snap, "env-snap").await?;
        }
    }
    let future_lifecycle = insert_sandbox(&mut *tx, SandboxSeed::k8s("migrating_future")).await?;
    observe_env(
        &mut *tx,
        future_lifecycle,
        node,
        "running",
        "env-future-lifecycle",
    )
    .await?;

    // 2. Metadata shapes on observed lifecycles: string, explicit null,
    //    unbound object, SQL NULL, non-object JSON, and non-string/non-null
    //    `environment` field (which yields `Some("42")` with `malformed`).
    for (lifecycle, meta) in [
        ("started", env_meta("env-a")),
        ("paused", Some(json!({ "environment": null }))),
        ("stopped", Some(json!({}))),
        ("stopping", None),
        ("suspending", Some(json!(["not", "an", "object"]))),
        ("quarantined", Some(json!({ "environment": 42 }))),
        ("deleting", env_meta("env-a")),
    ] {
        let id = insert_sandbox(&mut *tx, SandboxSeed::k8s(lifecycle)).await?;
        observe(&mut *tx, id, node, "running", None, meta).await?;
    }

    // 3. Ordinary and evacuating `suspended` cohort boundaries:
    //    - stale `sandbox_observed_states` with only ineligible snapshots
    //      (including an unlocated `ready` `full` snapshot with malformed
    //      `execution_metadata`) stays unrecorded and non-malformed rather than
    //      falling back to `sos` or leaking `sn.execution_metadata` when
    //      `ssl.id IS NULL`;
    //    - older `ready` `full` snapshot with a live location beats newer
    //      `ready` `full` snapshots whose storage locations are orphaned or
    //      missing (`ORDER BY sb.id, (ssl.id IS NOT NULL) DESC, ...`);
    //    - equal-timestamp tie-breaking (`sn.timestamp DESC, sn.id DESC`);
    //    - Direct `suspended` with `evacuation_restore_target` set still uses
    //      Direct's any-upload-state rule rather than the K8s evacuation arm;
    //    - marked, orphaned-marker, placement-stale, equal-timestamp placement,
    //      placement-fresh, and evacuating K8s.
    let k8s_unrecorded_suspended = insert_sandbox(&mut *tx, SandboxSeed::k8s("suspended")).await?;
    observe_env(
        &mut *tx,
        k8s_unrecorded_suspended,
        node,
        "running",
        "stale-obs",
    )
    .await?;
    insert_env_snaps(
        &mut tx,
        k8s_unrecorded_suspended,
        &[
            (SnapshotSeed::ready_disk(secs(50)), "disk-ignored"),
            (
                SnapshotSeed::creating_suspend(secs(40), LocationState::Live),
                "creating-ignored",
            ),
            (SnapshotSeed::orphaned_suspend(secs(30)), "orphaned-ignored"),
        ],
    )
    .await?;
    insert_snapshot(
        &mut *tx,
        k8s_unrecorded_suspended,
        SnapshotSeed::unlocated_suspend(secs(20)),
        Some(json!({ "environment": 43 })),
    )
    .await?;

    let k8s_live_beats_orphaned = insert_sandbox(&mut *tx, SandboxSeed::k8s("suspended")).await?;
    insert_env_snaps(
        &mut tx,
        k8s_live_beats_orphaned,
        &[
            (SnapshotSeed::ready_suspend(secs(200)), "env-k8s-live-older"),
            (
                SnapshotSeed::orphaned_suspend(secs(40)),
                "env-k8s-orphaned-newer",
            ),
            (
                SnapshotSeed::unlocated_suspend(secs(20)),
                "env-k8s-unlocated-newer",
            ),
        ],
    )
    .await?;

    // Equal-timestamp tie-breaking across Direct (Cohort 2) and steady-state
    // Kubernetes (Cohort 3): higher UUIDv7 wins without double-counting.
    for (substrate, lo_env, hi_env) in [
        (
            SubstrateKind::Space,
            "env-direct-tie-lo",
            "env-direct-tie-hi",
        ),
        (SubstrateKind::Kubernetes, "env-tie-lo", "env-tie-hi"),
    ] {
        let tie_sb = insert_sandbox(&mut *tx, SandboxSeed::new(substrate, "suspended")).await?;
        let snap = SnapshotSeed::ready_suspend(secs(120));
        let ties = insert_env_snaps(&mut tx, tie_sb, &[(snap, lo_env), (snap, hi_env)]).await?;
        assert!(ties[1].id > ties[0].id);
        tie_snapshot_timestamps(&mut *tx, ties[0].id, ties[1].id).await?;
    }

    // Direct `suspended` whose only persisted snapshot is a `disk` snapshot
    // from an earlier stop, alongside a stale running observation.
    let direct_disk_only = insert_sandbox(&mut *tx, SandboxSeed::direct("suspended")).await?;
    observe_env(
        &mut *tx,
        direct_disk_only,
        node,
        "running",
        "direct-disk-stale-obs",
    )
    .await?;
    insert_env_snap(
        &mut *tx,
        direct_disk_only,
        SnapshotSeed::ready_disk(secs(30)),
        "env-direct-disk-ignored",
    )
    .await?;

    // Direct `suspended` with `evacuation_restore_target` set: stays in the
    // Direct rule (newest full snapshot regardless of upload state or location).
    let direct_evac =
        insert_sandbox(&mut *tx, SandboxSeed::direct("suspended").evac("started")).await?;
    insert_env_snaps(
        &mut tx,
        direct_evac,
        &[
            (SnapshotSeed::ready_suspend(secs(300)), "env-older-ready"),
            (
                SnapshotSeed::failed_suspend(secs(20), LocationState::None),
                "env-newer-unlocated",
            ),
        ],
    )
    .await?;

    let marked_suspended =
        insert_sandbox(&mut *tx, SandboxSeed::k8s("suspended").placed(secs(100))).await?;
    let marked_snaps = insert_env_snaps(
        &mut tx,
        marked_suspended,
        &[
            (SnapshotSeed::ready_suspend(secs(400)), "env-marked"),
            (SnapshotSeed::ready_suspend(secs(30)), "env-unmarked-newer"),
        ],
    )
    .await?;
    set_marker(
        &mut *tx,
        marked_suspended,
        marked_snaps[0].local_artifact_id.unwrap(),
    )
    .await?;

    let orphaned_marked = insert_sandbox(&mut *tx, SandboxSeed::k8s("suspended")).await?;
    let orphaned_snap = insert_env_snap(
        &mut *tx,
        orphaned_marked,
        SnapshotSeed::orphaned_suspend(secs(300)),
        "env-orphaned-marker",
    )
    .await?;
    set_marker(
        &mut *tx,
        orphaned_marked,
        orphaned_snap.local_artifact_id.unwrap(),
    )
    .await?;

    for (placed_age, snap_age, env) in [
        (secs(60), secs(300), "env-before-placement"),
        (secs(180), secs(180), "env-at-placement"),
        (secs(300), secs(60), "env-after-placement"),
    ] {
        let sb = insert_sandbox(&mut *tx, SandboxSeed::k8s("suspended").placed(placed_age)).await?;
        insert_env_snap(&mut *tx, sb, SnapshotSeed::ready_suspend(snap_age), env).await?;
    }

    let evac_k8s_seed = SandboxSeed::k8s("suspended")
        .evac("started")
        .placed(secs(60));
    let evac_newest_ready = insert_sandbox(&mut *tx, evac_k8s_seed).await?;
    let evac_ties = insert_env_snaps(
        &mut tx,
        evac_newest_ready,
        &[
            (
                SnapshotSeed::ready_suspend(secs(300)),
                "env-evac-newest-ready-lo",
            ),
            (
                SnapshotSeed::ready_suspend(secs(300)),
                "env-evac-newest-ready",
            ),
        ],
    )
    .await?;
    assert!(evac_ties[1].id > evac_ties[0].id);
    tie_snapshot_timestamps(&mut *tx, evac_ties[0].id, evac_ties[1].id).await?;

    for mark_it in [false, true] {
        let evac = insert_sandbox(&mut *tx, evac_k8s_seed).await?;
        let snaps = insert_env_snaps(
            &mut tx,
            evac,
            &[
                (SnapshotSeed::ready_suspend(secs(300)), "env-evac-ready"),
                (
                    SnapshotSeed::creating_suspend(secs(10), LocationState::None),
                    "env-evac-uploading",
                ),
            ],
        )
        .await?;
        if mark_it {
            set_marker(&mut *tx, evac, snaps[0].local_artifact_id.unwrap()).await?;
        }
    }

    let evac_marked = insert_sandbox(&mut *tx, evac_k8s_seed).await?;
    let evac_marked_snaps = insert_env_snaps(
        &mut tx,
        evac_marked,
        &[
            (
                SnapshotSeed::ready_suspend(secs(300)),
                "env-evac-marked-older",
            ),
            (
                SnapshotSeed::ready_suspend(secs(30)),
                "env-evac-unmarked-newer",
            ),
        ],
    )
    .await?;
    set_marker(
        &mut *tx,
        evac_marked,
        evac_marked_snaps[0].local_artifact_id.unwrap(),
    )
    .await?;

    tx.commit().await?;

    let store_db = Db::from(pool.clone());
    let actual = sorted(sandbox_population_snapshot(&store_db).await?);
    let expected = sorted(reference_sandbox_population(pool).await?);
    assert_eq!(actual, expected);

    assert_eq!(
        single_sandbox_population(pool, k8s_unrecorded_suspended).await?,
        SandboxPopulationRow {
            environment_ref: None,
            recorded: false,
            lifecycle: "suspended".to_owned(),
            runnable: true,
            malformed: false,
            sandboxes: 1,
        }
    );
    assert!(
        !single_sandbox_population(pool, direct_disk_only)
            .await?
            .recorded
    );
    assert_eq!(
        single_sandbox_population(pool, k8s_live_beats_orphaned)
            .await?
            .environment_ref
            .as_deref(),
        Some("env-k8s-live-older")
    );

    assert!(actual.iter().any(|row| row.recorded));
    assert!(actual.iter().any(|row| !row.recorded));
    assert!(actual.iter().any(|row| row.runnable));
    assert!(actual.iter().any(|row| !row.runnable));
    assert!(actual.iter().any(|row| row.malformed));
    for env in ["env-k8s-live-older", "env-evac-ready"] {
        let expected_group = SandboxPopulationRow {
            environment_ref: Some(env.to_owned()),
            recorded: true,
            lifecycle: "suspended".to_owned(),
            runnable: true,
            malformed: false,
            sandboxes: 1,
        };
        assert!(
            actual.contains(&expected_group),
            "expected exact population group {expected_group:?} in {actual:?}"
        );
    }
    let expected_envs = "\
        env-obs env-snap env-a env-future-lifecycle env-k8s-live-older \
        env-newer-unlocated env-marked env-at-placement env-after-placement \
        env-direct-tie-hi env-tie-hi env-evac-newest-ready env-evac-ready \
        env-evac-marked-older";
    for expected_env in expected_envs.split_whitespace() {
        assert!(
            actual
                .iter()
                .any(|row| row.environment_ref.as_deref() == Some(expected_env)),
            "missing witness {expected_env} in {actual:?}"
        );
    }
    let excluded_envs = "\
        stale-obs direct-disk-stale-obs disk-ignored creating-ignored \
        orphaned-ignored env-k8s-orphaned-newer env-k8s-unlocated-newer \
        env-direct-disk-ignored env-older-ready env-unmarked-newer \
        env-orphaned-marker env-before-placement env-direct-tie-lo env-tie-lo \
        env-evac-newest-ready-lo env-evac-uploading env-evac-unmarked-newer";
    for excluded_env in excluded_envs.split_whitespace() {
        assert!(
            !actual
                .iter()
                .any(|row| row.environment_ref.as_deref() == Some(excluded_env)),
            "unexpected witness {excluded_env} in {actual:?}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn sandbox_population_matches_reference_across_restoring_and_failed_cohorts() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;
    let mut tx = pool.begin().await?;

    let mut single_unrecorded_checks = Vec::new();
    let mut single_env_checks = Vec::new();

    // 1. `restoring` cohort boundaries across both substrates.
    for substrate in [SubstrateKind::Space, SubstrateKind::Kubernetes] {
        // Placement moving during the restore attempt (`placement_changed_at >=
        // lifecycle_changed_at`) must not reject the pre-claim source snapshot.
        let restoring_seed = SandboxSeed::new(substrate, "restoring")
            .lifecycle_age(secs(100))
            .placed(secs(50));
        let restoring = insert_sandbox(&mut *tx, restoring_seed).await?;
        observe_env(&mut *tx, restoring, node, "running", "obs-ignored").await?;

        let (pre_seed, pre_env, marked_pre_env, unmarked_pre_env, evac_older_env, evac_newer_env) =
            match substrate {
                SubstrateKind::Space => (
                    SnapshotSeed::failed_suspend(secs(250), LocationState::None),
                    "env-direct-pre-restore-local",
                    "env-direct-marked-pre-restore-local",
                    "env-direct-restoring-unmarked-pre-claim",
                    "env-direct-evac-restoring-older",
                    "env-direct-evac-restoring-newer",
                ),
                SubstrateKind::Kubernetes => (
                    SnapshotSeed::ready_suspend(secs(250)),
                    "env-k8s-pre-restore",
                    "env-k8s-marked-pre-restore",
                    "env-k8s-restoring-unmarked-pre-claim",
                    "env-k8s-evac-restoring-older",
                    "env-k8s-evac-restoring-newer",
                ),
            };
        insert_env_snap(&mut *tx, restoring, pre_seed, pre_env).await?;
        let at_claim = SnapshotSeed::ready_suspend(restoring_seed.lifecycle_age);
        insert_env_snap(&mut *tx, restoring, at_claim, "env-at-restore-claim").await?;
        let post_claim = SnapshotSeed::ready_suspend(secs(30));
        insert_env_snap(&mut *tx, restoring, post_claim, "env-post-restore").await?;
        single_env_checks.push((restoring, pre_env));

        // Marked `restoring` row (`current_local_artifact_id` set to T-250):
        // ordinary retry selection admits the tagged pre-claim source while
        // rejecting a newer pre-claim untagged full snapshot (T-120).
        let marked_restoring = insert_sandbox(&mut *tx, restoring_seed).await?;
        observe_env(&mut *tx, marked_restoring, node, "running", "obs-ignored").await?;
        let tagged_pre =
            insert_env_snap(&mut *tx, marked_restoring, pre_seed, marked_pre_env).await?;
        set_marker(
            &mut *tx,
            marked_restoring,
            tagged_pre.local_artifact_id.unwrap(),
        )
        .await?;
        let untagged = SnapshotSeed::ready_untagged(secs(120));
        insert_env_snap(&mut *tx, marked_restoring, untagged, unmarked_pre_env).await?;
        insert_env_snap(&mut *tx, marked_restoring, post_claim, "env-post-restore").await?;
        single_env_checks.push((marked_restoring, marked_pre_env));

        // `restoring` while `evacuation_restore_target` is set (`paused`):
        // Kubernetes uses the evacuation rule rather than `retry_source`, while
        // Direct continues using `retry_source` on its local artifact.
        let evac_restoring = insert_sandbox(&mut *tx, restoring_seed.evac("paused")).await?;
        insert_env_snap(&mut *tx, evac_restoring, pre_seed, evac_older_env).await?;
        insert_env_snap(&mut *tx, evac_restoring, post_claim, evac_newer_env).await?;

        // Pre-claim placement (`placement_changed_at < lifecycle_changed_at`):
        // a snapshot older than `placement_changed_at` (T-250 < T-150 < T-100)
        // is rejected on its own and superseded when T-120 exists.
        let (stale_only_env, before_pre_place_env, after_pre_place_env) = match substrate {
            SubstrateKind::Space => (
                "env-direct-restoring-pre-placement-stale",
                "env-direct-restoring-before-pre-placement",
                "env-direct-restoring-after-pre-placement",
            ),
            SubstrateKind::Kubernetes => (
                "env-k8s-restoring-pre-placement-stale",
                "env-k8s-restoring-before-pre-placement",
                "env-k8s-restoring-after-pre-placement",
            ),
        };
        let pre_claim_placed = SandboxSeed::new(substrate, "restoring")
            .lifecycle_age(secs(100))
            .placed(secs(150));
        let pre_claim_stale = insert_sandbox(&mut *tx, pre_claim_placed).await?;
        observe_env(&mut *tx, pre_claim_stale, node, "running", "obs-ignored").await?;
        let snap_250 = SnapshotSeed::ready_suspend(secs(250));
        insert_env_snap(&mut *tx, pre_claim_stale, snap_250, stale_only_env).await?;
        single_unrecorded_checks.push(pre_claim_stale);

        let pre_claim_fresh = insert_sandbox(&mut *tx, pre_claim_placed).await?;
        insert_env_snap(&mut *tx, pre_claim_fresh, snap_250, before_pre_place_env).await?;
        let snap_120 = SnapshotSeed::ready_suspend(secs(120));
        insert_env_snap(&mut *tx, pre_claim_fresh, snap_120, after_pre_place_env).await?;
        single_env_checks.push((pre_claim_fresh, after_pre_place_env));

        // On Kubernetes, a newer pre-claim `creating` full artifact (T-120 < T-100)
        // blocks fallback to an older ready full snapshot (T-250).
        if substrate == SubstrateKind::Kubernetes {
            let superseded_restoring = insert_sandbox(&mut *tx, restoring_seed).await?;
            observe_env(
                &mut *tx,
                superseded_restoring,
                node,
                "running",
                "obs-ignored",
            )
            .await?;
            insert_env_snap(
                &mut *tx,
                superseded_restoring,
                snap_250,
                "env-restoring-superseded-by-creating",
            )
            .await?;
            insert_env_snap(
                &mut *tx,
                superseded_restoring,
                SnapshotSeed::creating_suspend(secs(120), LocationState::None),
                "env-restoring-pre-claim-creating",
            )
            .await?;
            single_unrecorded_checks.push(superseded_restoring);
        }

        let ineligible_pre_claim_cases: &[(SnapshotSeed<'static>, &str)] = match substrate {
            SubstrateKind::Space => &[(
                SnapshotSeed::ready_disk(secs(250)),
                "env-direct-restoring-disk-ignored",
            )],
            SubstrateKind::Kubernetes => &[
                (
                    SnapshotSeed::ready_disk(secs(250)),
                    "env-restoring-disk-ignored",
                ),
                (
                    SnapshotSeed::failed_suspend(secs(250), LocationState::Live),
                    "env-restoring-failed-snap-ignored",
                ),
                (
                    SnapshotSeed::orphaned_suspend(secs(250)),
                    "env-restoring-orphaned-ignored",
                ),
                (
                    SnapshotSeed::unlocated_suspend(secs(250)),
                    "env-restoring-unlocated-ignored",
                ),
            ],
        };
        for &(seed, ignored_env) in ineligible_pre_claim_cases {
            let unrecorded_restoring = insert_sandbox(&mut *tx, restoring_seed).await?;
            observe_env(
                &mut *tx,
                unrecorded_restoring,
                node,
                "running",
                "obs-ignored",
            )
            .await?;
            insert_env_snap(&mut *tx, unrecorded_restoring, seed, ignored_env).await?;
            let too_new = SnapshotSeed::ready_suspend(secs(20));
            insert_env_snap(&mut *tx, unrecorded_restoring, too_new, "env-too-new").await?;
        }
    }

    // 2. `failed` cohort decision tiers across both substrates.
    let failed_placed = SandboxSeed::k8s("failed").on_node(node);
    let failed_active_node = insert_sandbox(&mut *tx, failed_placed).await?;
    observe_env(
        &mut *tx,
        failed_active_node,
        node,
        "failed",
        "env-placed-failed",
    )
    .await?;
    insert_k8s_execution(&mut *tx, failed_active_node, 1, true, None).await?;
    // `sb.active_node_id IS NOT NULL` only qualifies an existing observation row.
    let failed_placed_unobserved = insert_sandbox(&mut *tx, failed_placed).await?;

    let failed_pid = insert_sandbox(&mut *tx, SandboxSeed::k8s("failed")).await?;
    observe(
        &mut *tx,
        failed_pid,
        node,
        "failed",
        Some(9001),
        env_meta("env-pid-failed"),
    )
    .await?;

    // `sos.status IS DISTINCT FROM 'failed'` keeps SQL NULL status observations live.
    let failed_null_status = insert_sandbox(&mut *tx, SandboxSeed::k8s("failed")).await?;
    observe_env(
        &mut *tx,
        failed_null_status,
        node,
        None,
        "env-null-status-failed",
    )
    .await?;
    insert_env_snap(
        &mut *tx,
        failed_null_status,
        SnapshotSeed::ready_suspend(secs(200)),
        "env-null-status-repair-ignored",
    )
    .await?;
    single_env_checks.push((failed_null_status, "env-null-status-failed"));

    for (executions, snapshot_env) in [
        (&[(1, true, None)][..], Some("env-live-exec-blocks-repair")),
        (
            &[(1, false, Some("10.244.1.9")), (2, false, None)][..],
            Some("env-live-exec-blocks-repair"),
        ),
        (
            &[(1, false, Some("10.244.1.8")), (2, true, None)][..],
            Some("env-live-exec-blocks-repair"),
        ),
        (&[(1, false, None)][..], Some("env-repair-after-exec")),
        (&[(1, false, None)][..], None),
    ] {
        let id = insert_sandbox(&mut *tx, SandboxSeed::k8s("failed")).await?;
        observe_env(&mut *tx, id, node, "failed", "stale-failed-obs").await?;
        for &(generation, active, pod_ip) in executions {
            insert_k8s_execution(&mut *tx, id, generation, active, pod_ip).await?;
        }
        if let Some(env_name) = snapshot_env {
            insert_env_snap(
                &mut *tx,
                id,
                SnapshotSeed::ready_suspend(secs(200)),
                env_name,
            )
            .await?;
        }
    }

    // Exact marker on a repairable failed sandbox with timestamp-tied higher-ID
    // unmarked suspend and ready `stop` snapshots, plus malformed metadata on a
    // selected repair snapshot.
    let failed_exact_marker = insert_sandbox(&mut *tx, SandboxSeed::k8s("failed")).await?;
    let exact_snaps = insert_env_snaps(
        &mut tx,
        failed_exact_marker,
        &[
            (
                SnapshotSeed::ready_suspend(secs(300)),
                "env-failed-exact-marker",
            ),
            (
                SnapshotSeed::ready_suspend(secs(300)),
                "env-failed-unmarked-higher-id",
            ),
            (
                SnapshotSeed::ready_stop(secs(300)),
                "env-failed-stop-higher-id",
            ),
        ],
    )
    .await?;
    assert!(exact_snaps[1].id > exact_snaps[0].id && exact_snaps[2].id > exact_snaps[1].id);
    tie_snapshot_timestamps(&mut *tx, exact_snaps[0].id, exact_snaps[1].id).await?;
    tie_snapshot_timestamps(&mut *tx, exact_snaps[0].id, exact_snaps[2].id).await?;
    set_marker(
        &mut *tx,
        failed_exact_marker,
        exact_snaps[0].local_artifact_id.unwrap(),
    )
    .await?;

    let failed_malformed_repair = insert_sandbox(&mut *tx, SandboxSeed::k8s("failed")).await?;
    insert_snapshot(
        &mut *tx,
        failed_malformed_repair,
        SnapshotSeed::ready_suspend(secs(200)),
        Some(json!({ "environment": 99 })),
    )
    .await?;

    // Stale marker cleared when an activity-current ready suspend snapshot exists,
    // picking the higher-UUIDv7 snapshot (`None`) over a tied lower-UUIDv7 one.
    let failed_stale_marker =
        insert_sandbox(&mut *tx, SandboxSeed::k8s("failed").placed(secs(60))).await?;
    observe_env(
        &mut *tx,
        failed_stale_marker,
        node,
        "failed",
        "stale-obs-overridden",
    )
    .await?;
    let stale_tie_lo = insert_env_snap(
        &mut *tx,
        failed_stale_marker,
        SnapshotSeed::ready_suspend(secs(350)),
        "env-failed-stale-older",
    )
    .await?;
    let stale_tie_hi = insert_snapshot(
        &mut *tx,
        failed_stale_marker,
        SnapshotSeed::ready_suspend(secs(200)),
        None,
    )
    .await?;
    assert!(stale_tie_hi.id > stale_tie_lo.id);
    tie_snapshot_timestamps(&mut *tx, stale_tie_lo.id, stale_tie_hi.id).await?;
    set_marker(&mut *tx, failed_stale_marker, Uuid::now_v7()).await?;

    let failed_post_activity =
        insert_sandbox(&mut *tx, SandboxSeed::k8s("failed").last_cmd(secs(30))).await?;
    insert_env_snap(
        &mut *tx,
        failed_post_activity,
        SnapshotSeed::ready_suspend(secs(200)),
        "env-stale-activity",
    )
    .await?;

    let failed_with_inflight_upload =
        insert_sandbox(&mut *tx, SandboxSeed::k8s("failed").placed(secs(60))).await?;
    insert_env_snaps(
        &mut tx,
        failed_with_inflight_upload,
        &[
            (
                SnapshotSeed::ready_suspend(secs(200)),
                "env-ready-despite-inflight-upload",
            ),
            (
                SnapshotSeed::creating_suspend(secs(20), LocationState::None),
                "env-inflight-upload",
            ),
        ],
    )
    .await?;

    let failed_markerless_tied_stop = insert_sandbox(&mut *tx, SandboxSeed::k8s("failed")).await?;
    let markerless_ties = insert_env_snaps(
        &mut tx,
        failed_markerless_tied_stop,
        &[
            (
                SnapshotSeed::ready_stop(secs(300)),
                "env-failed-markerless-stop-tie",
            ),
            (
                SnapshotSeed::ready_suspend(secs(300)),
                "env-failed-markerless-suspend-tie",
            ),
        ],
    )
    .await?;
    assert!(markerless_ties[1].id > markerless_ties[0].id);
    tie_snapshot_timestamps(&mut *tx, markerless_ties[0].id, markerless_ties[1].id).await?;

    let failed_superseded_by_stop = insert_sandbox(&mut *tx, SandboxSeed::k8s("failed")).await?;
    let superseded_snaps = insert_env_snaps(
        &mut tx,
        failed_superseded_by_stop,
        &[
            (
                SnapshotSeed::ready_suspend(secs(200)),
                "env-blocked-by-stop",
            ),
            (SnapshotSeed::ready_stop(secs(20)), "env-stop-supersedes"),
        ],
    )
    .await?;
    set_marker(
        &mut *tx,
        failed_superseded_by_stop,
        superseded_snaps[0].local_artifact_id.unwrap(),
    )
    .await?;

    let failed_legacy_null_origin = insert_sandbox(&mut *tx, SandboxSeed::k8s("failed")).await?;
    insert_env_snaps(
        &mut tx,
        failed_legacy_null_origin,
        &[
            (
                SnapshotSeed::ready_untagged(secs(200)),
                "env-legacy-null-origin",
            ),
            (
                SnapshotSeed::orphaned_suspend(secs(30)),
                "env-failed-orphaned-newer",
            ),
            (SnapshotSeed::ready_disk(secs(25)), "env-failed-disk-newer"),
            (
                SnapshotSeed::failed_suspend(secs(20), LocationState::Live),
                "env-failed-state-newer",
            ),
            (
                SnapshotSeed::unlocated_suspend(secs(15)),
                "env-failed-unlocated-newer",
            ),
        ],
    )
    .await?;

    let failed_non_suspend_origin = insert_sandbox(&mut *tx, SandboxSeed::k8s("failed")).await?;
    insert_env_snap(
        &mut *tx,
        failed_non_suspend_origin,
        SnapshotSeed::new(
            "full",
            "ready",
            Some("fork"),
            secs(200),
            LocationState::Live,
        ),
        "env-non-suspend",
    )
    .await?;

    let direct_failed = insert_sandbox(&mut *tx, SandboxSeed::direct("failed")).await?;
    observe_env(&mut *tx, direct_failed, node, "failed", "direct-stale-obs").await?;
    insert_k8s_execution(&mut *tx, direct_failed, 1, true, None).await?;
    insert_env_snap(
        &mut *tx,
        direct_failed,
        SnapshotSeed::ready_suspend(secs(200)),
        "direct-snap-ignored",
    )
    .await?;

    tx.commit().await?;

    let store_db = Db::from(pool.clone());
    let actual = sorted(sandbox_population_snapshot(&store_db).await?);
    let expected = sorted(reference_sandbox_population(pool).await?);
    assert_eq!(actual, expected);

    for unrecorded_id in single_unrecorded_checks {
        assert!(
            !single_sandbox_population(pool, unrecorded_id)
                .await?
                .recorded,
            "expected {unrecorded_id} to remain unrecorded"
        );
    }
    for (sandbox_id, expected_env) in single_env_checks {
        assert_eq!(
            single_sandbox_population(pool, sandbox_id)
                .await?
                .environment_ref
                .as_deref(),
            Some(expected_env)
        );
    }

    assert!(actual.iter().any(|row| row.recorded));
    assert!(actual.iter().any(|row| !row.recorded));
    assert!(actual.iter().any(|row| row.runnable));
    assert!(actual.iter().any(|row| !row.runnable));
    assert!(actual.iter().any(|row| row.malformed));
    assert_eq!(
        single_sandbox_population(pool, failed_stale_marker).await?,
        SandboxPopulationRow {
            environment_ref: None,
            recorded: true,
            lifecycle: "failed".to_owned(),
            runnable: true,
            malformed: false,
            sandboxes: 1,
        }
    );
    for non_runnable_failed in [failed_placed_unobserved, failed_markerless_tied_stop] {
        assert_eq!(
            single_sandbox_population(pool, non_runnable_failed).await?,
            SandboxPopulationRow {
                environment_ref: None,
                recorded: false,
                lifecycle: "failed".to_owned(),
                runnable: false,
                malformed: false,
                sandboxes: 1,
            }
        );
    }
    for env in [
        "env-placed-failed",
        "env-repair-after-exec",
        "env-failed-exact-marker",
        "env-ready-despite-inflight-upload",
    ] {
        let expected_group = SandboxPopulationRow {
            environment_ref: Some(env.to_owned()),
            recorded: true,
            lifecycle: "failed".to_owned(),
            runnable: true,
            malformed: false,
            sandboxes: 1,
        };
        assert!(
            actual.contains(&expected_group),
            "expected exact population group {expected_group:?} in {actual:?}"
        );
    }
    let expected_envs = "\
        env-direct-pre-restore-local env-k8s-pre-restore \
        env-direct-marked-pre-restore-local env-k8s-marked-pre-restore \
        env-direct-restoring-after-pre-placement \
        env-k8s-restoring-after-pre-placement env-direct-evac-restoring-older \
        env-k8s-evac-restoring-newer env-placed-failed env-pid-failed \
        env-null-status-failed env-repair-after-exec env-failed-exact-marker \
        env-ready-despite-inflight-upload env-legacy-null-origin";
    for expected_env in expected_envs.split_whitespace() {
        assert!(
            actual
                .iter()
                .any(|row| row.environment_ref.as_deref() == Some(expected_env)),
            "missing witness {expected_env} in {actual:?}"
        );
    }
    let excluded_envs = "\
        obs-ignored stale-failed-obs stale-obs-overridden direct-stale-obs \
        direct-snap-ignored env-at-restore-claim env-post-restore \
        env-direct-restoring-unmarked-pre-claim \
        env-k8s-restoring-unmarked-pre-claim \
        env-direct-restoring-pre-placement-stale \
        env-k8s-restoring-pre-placement-stale \
        env-direct-restoring-before-pre-placement \
        env-k8s-restoring-before-pre-placement \
        env-restoring-superseded-by-creating env-restoring-pre-claim-creating \
        env-direct-evac-restoring-newer env-k8s-evac-restoring-older \
        env-direct-restoring-disk-ignored env-restoring-disk-ignored \
        env-restoring-failed-snap-ignored env-restoring-orphaned-ignored \
        env-restoring-unlocated-ignored env-too-new \
        env-null-status-repair-ignored env-live-exec-blocks-repair \
        env-failed-unmarked-higher-id env-failed-stop-higher-id \
        env-failed-stale-older env-stale-activity env-inflight-upload \
        env-failed-markerless-suspend-tie env-failed-markerless-stop-tie \
        env-blocked-by-stop env-stop-supersedes env-failed-orphaned-newer \
        env-failed-disk-newer env-failed-state-newer \
        env-failed-unlocated-newer env-non-suspend";
    for excluded_env in excluded_envs.split_whitespace() {
        assert!(
            !actual
                .iter()
                .any(|row| row.environment_ref.as_deref() == Some(excluded_env)),
            "unexpected witness {excluded_env} in {actual:?}"
        );
    }
    Ok(())
}
