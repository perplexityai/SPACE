//! Characterization of the orphaned-sandbox reconciler's writes to Postgres
//! `sandboxes.lifecycle` and what moves with them (placement, the node
//! columns, the `sandbox_k8s_executions` row and the Postgres quarantine
//! tables), through [`SubstrateActionSink::classify_orphan`] against the real
//! Postgres fixture, for every stored lifecycle and each classification guard.
//!
//! The sink runs without a pod cleaner, which reports every pod already gone,
//! and with no idle period, so every seeded row is idle enough to be given up
//! as lost when its guard admits it.
//! Deferral on an in-flight upload is pinned in `tests.rs`
//! (`creating_snapshot_defers_disposition`).

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_quarantine_store::{active_quarantine, quarantine_history};
use pplx_space_sandbox_store::StoredSandboxLifecycle;
use pplx_space_sandbox_store::debug_reads::{executions, record};
use pplx_space_sandbox_store::k8s_executions::materialize::record_node_name;
use pplx_space_sandbox_teardown::direct::observed_publication::{
    PublishedObservedState, write_published_observed_states,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::*;
use crate::lifecycle_writer_test_support::{
    ExecutionSeed, KUBERNETES_NAMESPACE, SandboxSeed, bounded, insert_execution, insert_node,
    insert_sandbox, insert_snapshot, pod_name, pod_uid, single_backend_pool, wait_until_blocked,
};

/// The Postgres rows a classification moves for one sandbox. The execution
/// columns read generation 1, the execution every case seeds.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Row {
    lifecycle: String,
    placement: String,
    active_node_id: Option<NodeId>,
    target_node_id: Option<NodeId>,
    execution_state: String,
    execution_active: bool,
    quarantined_from: Option<String>,
    quarantine_history: i64,
}

/// `None` when the sandbox row or its generation-1 execution is gone.
async fn row(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Option<Row>> {
    let Some(sandbox) = record(pool, sandbox_id).await? else {
        return Ok(None);
    };
    let Some(execution) = executions(pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.generation == 1)
    else {
        return Ok(None);
    };
    let quarantined_from = active_quarantine(pool, sandbox_id)
        .await?
        .and_then(|quarantine| quarantine.entered_from_lifecycle);
    let entered = quarantine_history(pool, sandbox_id, u32::MAX)
        .await?
        .into_iter()
        .filter(|entry| entry.action == "entered_quarantine")
        .count();
    Ok(Some(Row {
        lifecycle: sandbox.lifecycle,
        placement: sandbox.placement,
        active_node_id: sandbox.active_node_id,
        target_node_id: sandbox.target_node_id,
        execution_state: execution.state,
        execution_active: execution.active,
        quarantined_from,
        quarantine_history: i64::try_from(entered)?,
    }))
}

/// How the reconciler found the orphan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Guard {
    /// The active execution's pod is unready: evidence that doesn't admit
    /// the lost outcome.
    PodName,
    /// The active execution's pod is confirmed absent, which admits it.
    LostPodName,
    /// The latest execution was forgotten and there is no active one.
    Forgotten,
    /// A legacy `deleting` row.
    LegacyDeleting,
}

fn classify_guard(guard: Guard, sandbox_id: SandboxId) -> TestResult<ClassifyGuard> {
    Ok(match guard {
        Guard::PodName => ClassifyGuard::PodName {
            name: pod_name(sandbox_id, 1),
            uid: Some(PodUid::parse(pod_uid(sandbox_id, 1))?),
            gone: PodGone::Unconfirmed,
        },
        Guard::LostPodName => ClassifyGuard::PodName {
            name: pod_name(sandbox_id, 1),
            uid: Some(PodUid::parse(pod_uid(sandbox_id, 1))?),
            gone: PodGone::Absent,
        },
        Guard::Forgotten => ClassifyGuard::Forgotten,
        Guard::LegacyDeleting => ClassifyGuard::LegacyDeleting { pod_name: None },
    })
}

/// A `k8s` row resident on `node_id` for an hour, with one generation-1
/// execution an hour old: active and running for the pod-name guards,
/// inactive and forgotten otherwise.
async fn insert_orphan(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    lifecycle: &str,
    guard: Guard,
) -> TestResult {
    insert_sandbox(
        pool,
        sandbox_id,
        &SandboxSeed::new(lifecycle, "k8s").on_node(node_id),
    )
    .await?;
    let execution = match guard {
        Guard::PodName | Guard::LostPodName => ExecutionSeed::RUNNING,
        Guard::Forgotten | Guard::LegacyDeleting => ExecutionSeed {
            generation: 1,
            state: "forgotten",
            active: false,
        },
    };
    insert_execution(pool, sandbox_id, execution).await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expected {
    Skipped,
    Quarantined,
    Recovered,
    Deleted,
    Lost,
}

/// What classification does to an hour-old orphan stored in `lifecycle`.
fn expected(guard: Guard, lifecycle: &str, recoverable: bool) -> Expected {
    let resolve = |lifecycle: &str| match (lifecycle, recoverable) {
        (_, true) => Expected::Recovered,
        ("creating", false) => Expected::Deleted,
        (_, false) => Expected::Quarantined,
    };
    match guard {
        Guard::PodName => match lifecycle {
            "started" | "paused" | "resuming" | "pausing" | "stopping" | "creating"
            | "starting" => resolve(lifecycle),
            _ => Expected::Skipped,
        },
        // `starting` isn't a live-pod lifecycle, so it keeps the quarantine.
        Guard::LostPodName => match lifecycle {
            "started" | "paused" | "resuming" | "pausing" | "stopping" if !recoverable => {
                Expected::Lost
            }
            "started" | "paused" | "resuming" | "pausing" | "stopping" | "creating"
            | "starting" => resolve(lifecycle),
            _ => Expected::Skipped,
        },
        Guard::Forgotten => match lifecycle {
            "creating" | "starting" | "started" | "paused" | "resuming" | "pausing"
            | "stopping" => resolve(lifecycle),
            _ => Expected::Skipped,
        },
        Guard::LegacyDeleting => match lifecycle {
            "deleting" => Expected::Deleted,
            _ => Expected::Skipped,
        },
    }
}

/// Classification moves an orphan only out of the lifecycles its guard owns:
/// to `suspended` when a current snapshot exists, otherwise to `quarantined`
/// with a Postgres quarantine record, except that an abandoned `creating`
/// row and a legacy `deleting` row are deleted, and a live-pod row whose pod
/// is confirmed absent goes to `failed`, its execution retired `forgotten`. Both moves unplace the row,
/// clear both node columns and retire an active execution into the new
/// lifecycle. Every other stored lifecycle, including the stored
/// non-variants, is left as it was.
#[rstest::rstest]
#[tokio::test(flavor = "current_thread")]
async fn classification_moves_only_the_lifecycles_its_guard_owns(
    #[values(
        Guard::PodName,
        Guard::LostPodName,
        Guard::Forgotten,
        Guard::LegacyDeleting
    )]
    guard: Guard,
    #[values(false, true)] recoverable: bool,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let sink =
        SubstrateActionSink::new_without_substrate(pool.clone()).with_lost_idle(Duration::ZERO);
    let node_id = insert_node(pool, None, None).await?;

    let mut mismatches = Vec::new();
    for stored in StoredSandboxLifecycle::all_as_str() {
        let sandbox_id = SandboxId::new();
        insert_orphan(pool, sandbox_id, node_id, stored, guard).await?;
        if recoverable {
            insert_snapshot(pool, sandbox_id, "ready", 60).await?;
        }
        let before = row(pool, sandbox_id).await?;

        let mut outcome = sink
            .classify_orphan(sandbox_id, classify_guard(guard, sandbox_id)?)
            .await?;
        // Classification never gives a row up as lost: it defers, and the
        // reconciler's lost path writes it through `mark_lost`.
        if matches!(
            outcome,
            ClassifyOutcome::Deferred {
                reason: OrphanDeferReason::LostPlanChanged,
                ..
            }
        ) {
            outcome = sink
                .mark_lost(
                    sandbox_id,
                    classify_guard(guard, sandbox_id)?,
                    KUBERNETES_NAMESPACE,
                )
                .await?;
        }

        let expectation = expected(guard, stored, recoverable);
        let retired = |lifecycle: &str| {
            let execution_state = match guard {
                Guard::PodName => lifecycle.to_owned(),
                Guard::LostPodName if lifecycle != "failed" => lifecycle.to_owned(),
                _ => "forgotten".to_owned(),
            };
            Some(Row {
                lifecycle: lifecycle.to_owned(),
                placement: "unplaced".to_owned(),
                active_node_id: None,
                target_node_id: None,
                execution_state,
                execution_active: false,
                quarantined_from: (lifecycle == "quarantined").then(|| stored.to_owned()),
                quarantine_history: i64::from(lifecycle == "quarantined"),
            })
        };
        let (outcome_matches, expected_row) = match expectation {
            Expected::Skipped => (outcome == ClassifyOutcome::SkippedTerminal, before.clone()),
            Expected::Quarantined => (
                matches!(outcome, ClassifyOutcome::Quarantined { from_lifecycle }
                    if from_lifecycle.as_str() == stored),
                retired("quarantined"),
            ),
            Expected::Recovered => (
                matches!(outcome, ClassifyOutcome::RecoveredSuspended { from_lifecycle }
                    if from_lifecycle.as_str() == stored),
                retired("suspended"),
            ),
            Expected::Deleted => (
                matches!(outcome, ClassifyOutcome::Deleted { from_lifecycle, .. }
                    if from_lifecycle.as_str() == stored),
                None,
            ),
            Expected::Lost => (
                matches!(outcome, ClassifyOutcome::Lost { from_lifecycle }
                    if from_lifecycle.as_str() == stored),
                retired("failed"),
            ),
        };
        let actual = row(pool, sandbox_id).await?;
        if !outcome_matches || actual != expected_row {
            mismatches.push(format!(
                "{guard:?}, stored {stored}, recoverable {recoverable}: \
                 expected {expectation:?}, got {outcome:?} and {actual:?}"
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// Each guard acts only on the execution that defines it: the forgotten
/// guard on a row whose latest execution is the forgotten one, the pod guard
/// on the active execution with the observed pod's name, and for a pending
/// create only once that execution is past the create grace window. Every
/// refusal sits beside a resolving control of the same lifecycle.
#[tokio::test(flavor = "current_thread")]
async fn classification_acts_only_on_the_execution_its_guard_names() -> TestResult {
    #[derive(Debug, Clone, Copy)]
    enum Shape {
        /// The guard's own execution and nothing newer.
        Defining,
        /// A newer generation, active and running.
        NewerRunning,
        /// A newer generation, inactive but not forgotten.
        NewerRetired,
        /// The observed pod's name is not the active execution's.
        OtherPodName,
        /// The active execution was updated within the create grace window.
        Young,
    }
    let cases = [
        (Guard::Forgotten, "started", Shape::Defining, true),
        (Guard::Forgotten, "started", Shape::NewerRunning, false),
        (Guard::Forgotten, "started", Shape::NewerRetired, false),
        (Guard::PodName, "started", Shape::Defining, true),
        (Guard::PodName, "started", Shape::OtherPodName, false),
        (Guard::PodName, "starting", Shape::Defining, true),
        (Guard::PodName, "starting", Shape::Young, false),
    ];

    let db = pg_test_db().await?;
    let pool = &db.pool;
    let sink = SubstrateActionSink::new_without_substrate(pool.clone());
    let node_id = insert_node(pool, None, None).await?;
    for (guard, lifecycle, shape, resolves) in cases {
        let sandbox_id = SandboxId::new();
        insert_orphan(pool, sandbox_id, node_id, lifecycle, guard).await?;
        match shape {
            Shape::Defining => {}
            Shape::NewerRunning => {
                let newer = ExecutionSeed {
                    generation: 2,
                    ..ExecutionSeed::RUNNING
                };
                insert_execution(pool, sandbox_id, newer).await?;
            }
            Shape::NewerRetired => {
                let newer = ExecutionSeed {
                    generation: 2,
                    state: "replaced",
                    active: false,
                };
                insert_execution(pool, sandbox_id, newer).await?;
            }
            Shape::Young => {
                // Recording the pod's node is a write to the execution now.
                if !record_node_name(pool, sandbox_id, "worker-young").await? {
                    return Err(format!("{sandbox_id}: no active execution").into());
                }
            }
            Shape::OtherPodName => {}
        }
        let before = row(pool, sandbox_id).await?;

        let classify = match shape {
            // The observed pod's name is not the active execution's.
            Shape::OtherPodName => ClassifyGuard::PodName {
                name: format!("{}-other", pod_name(sandbox_id, 1)),
                uid: Some(PodUid::parse(pod_uid(sandbox_id, 1))?),
                gone: PodGone::Unconfirmed,
            },
            _ => classify_guard(guard, sandbox_id)?,
        };
        let outcome = sink.classify_orphan(sandbox_id, classify).await?;

        let case = format!("{guard:?}, {lifecycle}, {shape:?}");
        let after = row(pool, sandbox_id).await?;
        if resolves {
            assert!(
                matches!(outcome, ClassifyOutcome::Quarantined { .. }),
                "{case}: {outcome:?}"
            );
            assert_eq!(
                after.map(|row| row.lifecycle).as_deref(),
                Some("quarantined"),
                "{case}"
            );
        } else {
            assert_eq!(outcome, ClassifyOutcome::SkippedTerminal, "{case}");
            assert_eq!(after, before, "{case}");
        }
    }
    Ok(())
}

/// Full `publish_sandbox_states` vs `recover_orphan_to_suspended` interleavings
/// live in `published_state_lifecycle_race_tests`; here we pin `classify_orphan`'s
/// own delta: `plan_orphan_in_tx(..., lock = true)` waits on the shared
/// publication lock and returns `Deferred(NodeReportsLocalCopy)` once the
/// publication commits, while dry-run `plan_orphan` (`lock = false`) stays
/// lock-free.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn classify_orphan_waits_for_uncommitted_publish_and_defers() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = insert_node(pool, None, None).await?;
    let sandbox_id = SandboxId::new();
    insert_orphan(pool, sandbox_id, node_id, "paused", Guard::PodName).await?;
    insert_snapshot(pool, sandbox_id, "ready", 60).await?;
    let before = row(pool, sandbox_id).await?;

    let mut publish_holder = pool.begin().await?;
    let holder_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *publish_holder)
        .await?;
    orphan::lock_published_sandbox_observations(&mut *publish_holder, &[sandbox_id]).await?;
    let published = write_published_observed_states(
        &mut *publish_holder,
        node_id,
        &[PublishedObservedState {
            sandbox_id,
            status: Some("paused"),
            state_changed_at: None,
            template: Some("app-runtime"),
            runtime: Some("fc"),
            spaced_version: None,
            runtime_version: None,
            guest_os: None,
            guest_arch: None,
            state_format_name: None,
            state_format_version: None,
            execution_metadata: None,
            pid: None,
            namespace: None,
            uptime: None,
            sandbox_owner: Some("user:test"),
            sandbox_user: None,
            image_hash: Some("sha256:synthetic"),
            snapshots_enabled: false,
            pool_template: None,
            failure_reason: None,
            observed_created_at: None,
            network_tx_bytes: None,
            network_rx_bytes: None,
            disk_usage_bytes: None,
            auto_lifecycle_authority: None,
            execution_generation: None,
            pod_uid: None,
        }],
    )
    .await?;
    if !published
        .iter()
        .any(|row| row.sandbox_id == sandbox_id && row.inserted)
    {
        return Err(format!("the publication did not record {sandbox_id}").into());
    }

    // Dry-run (`lock = false`) stays read-only and never blocks on an in-flight publish.
    let dry_run_sink = SubstrateActionSink::new_without_substrate(pool.clone());
    let dry_plan = bounded(async {
        Ok(dry_run_sink
            .plan_orphan(sandbox_id, classify_guard(Guard::PodName, sandbox_id)?)
            .await?)
    })
    .await?;
    assert_eq!(
        dry_plan.map(|plan| plan.disposition),
        Some(OrphanDisposition::RecoverSuspended)
    );

    // Live classification (`lock = true`) blocks in `plan_orphan_in_tx` until
    // the publication commits, then defers with `NodeReportsLocalCopy`.
    let (writer_pool, waiter_pid) = single_backend_pool(&db).await?;
    let sink = SubstrateActionSink::new_without_substrate(writer_pool);
    let guard = classify_guard(Guard::PodName, sandbox_id)?;
    let classify = tokio::spawn(async move { sink.classify_orphan(sandbox_id, guard).await });

    bounded(wait_until_blocked(pool, waiter_pid, holder_pid)).await?;
    publish_holder.commit().await?;
    let outcome = bounded(async { Ok(classify.await??) }).await?;
    assert_eq!(
        outcome,
        ClassifyOutcome::Deferred {
            from_lifecycle: SandboxLifecycle::Paused,
            reason: OrphanDeferReason::NodeReportsLocalCopy,
        }
    );
    assert_eq!(row(pool, sandbox_id).await?, before);
    Ok(())
}
