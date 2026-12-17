//! The `failed` node-report projection, the delete of a stopped sandbox
//! reported `present: false`, and node-state publication against orphan
//! recovery, racing on the same control-plane Postgres `public.sandboxes` row.
//! Each case holds the other writer's lock, proves the peer waits on it
//! (`pg_blocking_pids`), commits the write, and asserts the persisted state.
//! The node-local sbx-mgr SQLite store isn't involved.

use std::collections::BTreeMap;
use std::time::Duration;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_cluster_pool::ClaimedSlotBindSource;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db_with_max_connections};
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::{Db, Executor as _};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::action_stamp::{
    ActionStamp, StartSubstrate, stamp_action_lifecycle, stamp_pooled_post_wake,
};
use pplx_space_sandbox_store::artifact_marker::set_current_local_artifact;
use pplx_space_sandbox_store::{
    SandboxCreate, SandboxDesiredStatePatch, debug_reads, insert_pooled, update_desired_state,
};
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
};
use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::{PgPool, Postgres, Transaction};

use super::{project_node_published_failed_sandboxes, publish_sandbox_states};
use crate::proto::PublishedSandboxState;

/// Bounds both the wait for the projection to block and its completion.
const RACE_BUDGET: Duration = Duration::from_secs(10);

/// The persisted Postgres `public.sandboxes.lifecycle` and `active_node_id`.
async fn row(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<(String, Option<NodeId>)> {
    let record = debug_reads::record(pool, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} has no row"))?;
    Ok((record.lifecycle, record.active_node_id))
}

/// A `k8s` row a warm pool adopted onto `node_id`, `paused`, or `started`
/// once its wake completed.
async fn insert_k8s_sandbox(
    pool: &PgPool,
    node_id: NodeId,
    lifecycle: &str,
) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    let network_policy = serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
    let mut tx = pool.begin().await?;
    insert_pooled(
        &mut *tx,
        &SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: "k8s",
            template: "base",
            content_hash: "sha256:base",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: DiskIoLimits::default(),
            env: &BTreeMap::new(),
            metadata: &BTreeMap::new(),
            auto_lifecycle: &AutoLifecyclePolicy::default(),
            network_policy_override_json: Some(&network_policy),
            egress_profiles: &[],
            activating_client_id: None,
            tenant_id: Default::default(),
        },
        Some(node_id),
    )
    .await?;
    match lifecycle {
        "paused" => {}
        "started" => {
            if !stamp_pooled_post_wake(&mut *tx, sandbox_id, Some(node_id)).await? {
                return Err(format!("sandbox {sandbox_id}: the wake stamp was refused").into());
            }
        }
        other => return Err(format!("no pooled path seeds a `{other}` row").into()),
    }
    tx.commit().await?;
    Ok(sandbox_id)
}

/// Opens the conflicting writer's transaction and returns it with its backend
/// pid; the caller's statements on it hold their row locks until it ends.
async fn begin_holder(pool: &PgPool) -> TestResult<(Transaction<'static, Postgres>, i32)> {
    let mut holder = pool.begin().await?;
    let pid = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *holder)
        .await?;
    Ok((holder, pid))
}

/// Whether backend `waiter` is waiting on a lock `holder` holds.
async fn is_blocked_by(pool: &PgPool, waiter: i32, holder: i32) -> TestResult<bool> {
    Ok(
        sqlx::query_scalar(sql!("SELECT $1 = ANY(pg_blocking_pids($2))"))
            .bind(holder)
            .bind(waiter)
            .fetch_one(pool)
            .await?,
    )
}

async fn wait_until_blocked(pool: &PgPool, waiter: i32, holder: i32) -> TestResult {
    tokio::time::timeout(RACE_BUDGET, async {
        while !is_blocked_by(pool, waiter, holder).await? {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        TestResult::Ok(())
    })
    .await
    .map_err(|_| format!("backend {waiter} never waited on backend {holder}"))?
}

/// The concurrent writer that commits while the `failed` projection waits.
#[derive(Clone, Copy, Debug)]
enum FailedRace {
    /// A user DELETE: lock the row, then persist `deleting` intent.
    Delete,
    /// A quarantine hold committed for the row.
    Quarantine,
    /// A suspend that finalized and unplaced the row.
    SuspendUnplaced,
    /// A pause: the row still qualifies for `failed`.
    Pause,
}

impl FailedRace {
    async fn write(
        self,
        holder: &mut Transaction<'_, Postgres>,
        sandbox_id: SandboxId,
        node_id: NodeId,
    ) -> TestResult {
        let holder = &mut **holder;
        match self {
            Self::Delete => {
                pplx_space_sandbox_store::row_locks::lock_lifecycle(&mut *holder, sandbox_id)
                    .await?;
                pplx_space_sandbox_store::delete::mark_deleting(holder, sandbox_id).await?;
            }
            Self::Quarantine => {
                let claimed = serde_json::json!([
                    { "sandbox_id": sandbox_id, "from_lifecycle": "started" }
                ]);
                let quarantined = pplx_space_sandbox_store::ingest::mark_published_quarantined(
                    &mut *holder,
                    node_id,
                    claimed,
                )
                .await?;
                if quarantined != [sandbox_id] {
                    return Err(format!("{self:?}: the quarantine hold was refused").into());
                }
            }
            Self::SuspendUnplaced => {
                if !stamp_action_lifecycle(&mut *holder, sandbox_id, ActionStamp::Suspend).await? {
                    return Err(format!("{self:?}: the suspend stamp was refused").into());
                }
                pplx_space_sandbox_store::sweeper::unplace_reverted_restore(holder, sandbox_id)
                    .await?;
            }
            Self::Pause => {
                if !stamp_action_lifecycle(&mut *holder, sandbox_id, ActionStamp::Pause).await? {
                    return Err(format!("{self:?}: the pause stamp was refused").into());
                }
            }
        }
        Ok(())
    }
}

/// A `failed` report for a `started` row reaches the row while another writer
/// holds it. The projection decides on what that writer commits: a `deleting`,
/// a `quarantined` or a row unplaced as `suspended` stands, and a `paused` row
/// still becomes `failed`, reported as leaving `paused`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_projection_decides_on_the_row_committed_while_it_waits() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;

    let cases = [
        (FailedRace::Delete, "deleting", Some(node_id), None),
        (FailedRace::Quarantine, "quarantined", Some(node_id), None),
        (FailedRace::SuspendUnplaced, "suspended", None, None),
        (FailedRace::Pause, "failed", Some(node_id), Some("paused")),
    ];
    let mut mismatches = Vec::new();
    for (race, expected_lifecycle, expected_node, expected_from) in cases {
        let sandbox_id = insert_k8s_sandbox(pool, node_id, "started").await?;
        let (mut holder, holder_pid) = begin_holder(pool).await?;
        race.write(&mut holder, sandbox_id, node_id).await?;

        let mut projection_tx = Db::from(pool.clone()).begin().await?;
        let waiter_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one((&mut projection_tx).into_sqlx())
            .await?;
        let rows_json = serde_json::json!([
            { "sandbox_id": sandbox_id.to_string(), "published_lifecycle": "failed" }
        ]);
        let projection = tokio::spawn(async move {
            let moved =
                project_node_published_failed_sandboxes(&mut projection_tx, node_id, rows_json)
                    .await?;
            projection_tx.commit().await?;
            TestResult::<Vec<_>>::Ok(moved)
        });
        wait_until_blocked(pool, waiter_pid, holder_pid).await?;
        holder.commit().await?;
        let moved = tokio::time::timeout(RACE_BUDGET, projection)
            .await
            .map_err(|_| format!("{race:?}: projection did not finish"))???;

        let expected_moved = expected_from
            .map(|from| vec![(sandbox_id, from.to_owned())])
            .unwrap_or_default();
        let (lifecycle, active_node_id) = row(pool, sandbox_id).await?;
        let actual = (lifecycle.as_str(), active_node_id, moved);
        let expected = (expected_lifecycle, expected_node, expected_moved);
        if actual != expected {
            mismatches.push(format!(
                "{race:?}: (lifecycle, active node, reported moves) {actual:?}, expected {expected:?}"
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// The concurrent writer that commits while the `present: false` delete waits.
#[derive(Clone, Copy, Debug)]
enum AbsentStoppedRace {
    /// A start stamped the row `started`: it is no longer `stopped`.
    Start,
    /// The row was released from its node: the stop pin naming its
    /// already-durable disk is committed.
    Release,
    /// The release commits a new catalog row and its pin together, in the
    /// transaction the delete waits on.
    ReleaseWithCatalog,
    /// An unrelated write: the row still qualifies for the delete.
    Touch,
}

impl AbsentStoppedRace {
    /// `artifact` is the stop artifact [`insert_stopped_space_sandbox_with_snapshot`]
    /// registered.
    async fn write(
        self,
        holder: &mut Transaction<'_, Postgres>,
        sandbox_id: SandboxId,
        artifact: LocalArtifactId,
    ) -> TestResult {
        let holder = &mut **holder;
        match self {
            Self::Start => {
                if !stamp_action_lifecycle(
                    &mut *holder,
                    sandbox_id,
                    ActionStamp::Start(StartSubstrate::LeavesSuspended),
                )
                .await?
                {
                    return Err(format!("{self:?}: the start stamp was refused").into());
                }
            }
            Self::Release => {
                set_current_local_artifact(
                    holder,
                    sandbox_id,
                    Some((artifact, ArtifactKind::Disk)),
                    ArtifactOrigin::Stop,
                )
                .await?;
            }
            Self::ReleaseWithCatalog => {
                let artifact = insert_ready_stop_disk(&mut *holder, sandbox_id).await?;
                set_current_local_artifact(
                    holder,
                    sandbox_id,
                    Some((artifact, ArtifactKind::Disk)),
                    ArtifactOrigin::Stop,
                )
                .await?;
            }
            Self::Touch => {
                if !update_desired_state(
                    &mut *holder,
                    sandbox_id,
                    SandboxDesiredStatePatch::default(),
                )
                .await?
                {
                    return Err(format!("{self:?}: the sandbox has no row").into());
                }
            }
        }
        Ok(())
    }
}

/// Register one `ready` stop-origin disk snapshot of `sandbox_id` on a live
/// storage location, and return its artifact id.
async fn insert_ready_stop_disk(
    conn: &mut sqlx::PgConnection,
    sandbox_id: SandboxId,
) -> TestResult<LocalArtifactId> {
    let snapshot_id = SnapshotId::new();
    let artifact = LocalArtifactId::new();
    pplx_space_snapshot_store::insert(
        conn,
        &NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            SnapshotKind::Disk,
            SnapshotState::Ready,
            OrgId::from_uuid(SEED_ORG_ID),
            ExactStorageUri::parse(&format!("s3://space-test/{snapshot_id}?region=us-east-1"))?,
        )
        .with_artifact(SnapshotArtifact::new(
            Some(artifact),
            ArtifactKind::Disk,
            ArtifactOrigin::Stop,
            None,
        )?),
    )
    .await?;
    Ok(artifact)
}

/// A stopped Direct row with no pin, and one `ready` stop-origin disk snapshot
/// on a live storage location: the catalog a release commits before its pin.
async fn insert_stopped_space_sandbox_with_snapshot(
    pool: &PgPool,
    node_id: NodeId,
) -> TestResult<(SandboxId, LocalArtifactId)> {
    let sandbox_id = SandboxId::new();
    let mut tx = pool.begin().await?;
    insert_pooled(
        &mut *tx,
        &SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: "space",
            template: "base",
            content_hash: "sha256:base",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: DiskIoLimits::default(),
            env: &BTreeMap::new(),
            metadata: &BTreeMap::new(),
            auto_lifecycle: &AutoLifecyclePolicy::default(),
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
            tenant_id: Default::default(),
        },
        Some(node_id),
    )
    .await?;
    if !stamp_action_lifecycle(&mut *tx, sandbox_id, ActionStamp::Stop).await? {
        return Err(format!("sandbox {sandbox_id}: the stop stamp was refused").into());
    }
    tx.commit().await?;
    let artifact = insert_ready_stop_disk(&mut *pool.acquire().await?, sandbox_id).await?;
    Ok((sandbox_id, artifact))
}

/// Whether the row exists, and how many of its snapshots keep a live location.
async fn absent_delete_outcome(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<(bool, i64)> {
    let exists = debug_reads::record(pool, sandbox_id).await?.is_some();
    let mut live_locations = 0;
    for snapshot in pplx_space_snapshot_store::listing::stored_for_sandbox(pool, sandbox_id).await?
    {
        let live = pplx_space_snapshot_store::get(pool, snapshot.id)
            .await?
            .is_some_and(|snapshot| {
                snapshot
                    .storage_location()
                    .is_some_and(|location| location.orphaned_at().is_none())
            });
        live_locations += i64::from(live);
    }
    Ok((exists, live_locations))
}

/// A `present: false` report for a stopped row reaches it while another writer
/// holds it. The delete decides on what that writer commits: a row a start
/// stamped survives with its storage location live, a row whose stop pin was
/// committed over an already-durable disk is spared the same way, and a row
/// that is still `stopped` and unpinned is deleted and its location detached.
/// A pin committed together with its catalog rows isn't spared, but the
/// delete fails rather than removing it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn absent_stopped_delete_decides_on_the_row_committed_while_it_waits() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;

    let cases = [
        (AbsentStoppedRace::Start, (true, true, 1)),
        (AbsentStoppedRace::Release, (true, true, 1)),
        // The delete can't see the new snapshot's location, so its cascade
        // into `snapshots` trips that location's `RESTRICT` foreign key and
        // the whole publication fails, keeping both catalog rows' locations.
        (AbsentStoppedRace::ReleaseWithCatalog, (false, true, 2)),
        (AbsentStoppedRace::Touch, (true, false, 0)),
    ];
    let mut mismatches = Vec::new();
    for (race, expected) in cases {
        let (sandbox_id, artifact) =
            insert_stopped_space_sandbox_with_snapshot(pool, node_id).await?;
        let (mut holder, holder_pid) = begin_holder(pool).await?;
        race.write(&mut holder, sandbox_id, artifact).await?;

        let mut publish_tx = Db::from(pool.clone()).begin().await?;
        let waiter_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one((&mut publish_tx).into_sqlx())
            .await?;
        let absent = PublishedSandboxState {
            sandbox_id: sandbox_id.to_string(),
            present: false,
            ..PublishedSandboxState::default()
        };
        // `Ok(None)` when the publication committed, `Ok(Some(message))` when
        // `publish_sandbox_states` refused it.
        let publish = tokio::spawn(async move {
            if let Err(status) = publish_sandbox_states(&mut publish_tx, node_id, &[absent]).await {
                return TestResult::Ok(Some(status.message().to_owned()));
            }
            publish_tx.commit().await?;
            TestResult::Ok(None)
        });
        wait_until_blocked(pool, waiter_pid, holder_pid).await?;
        holder.commit().await?;
        let refusal = tokio::time::timeout(RACE_BUDGET, publish)
            .await
            .map_err(|_| format!("{race:?}: publish did not finish"))???;
        // A refusal counts only if it is the foreign key the case names, so
        // an unrelated failure can't stand in for it.
        let published = match refusal {
            None => true,
            Some(message)
                if matches!(race, AbsentStoppedRace::ReleaseWithCatalog)
                    && message.contains("snapshot_storage_locations_snapshot_id_fkey") =>
            {
                false
            }
            Some(message) => {
                mismatches.push(format!("{race:?}: publication refused: {message}"));
                continue;
            }
        };

        let (exists, live_locations) = absent_delete_outcome(pool, sandbox_id).await?;
        let actual = (published, exists, live_locations);
        if actual != expected {
            mismatches.push(format!(
                "{race:?}: (published, row exists, live locations) {actual:?}, expected {expected:?}"
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// A `paused` Kubernetes row a warm pool adopted onto `node_id`, with the
/// claimed pod's running execution and a newer ready full snapshot: eligible for `recover_orphan_to_suspended`
/// until `node_id` publishes an observed copy.
async fn insert_recoverable_orphan_k8s_sandbox(
    pool: &PgPool,
    node_id: NodeId,
) -> TestResult<(SandboxId, String)> {
    let sandbox_id = insert_k8s_sandbox(pool, node_id, "paused").await?;
    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    // The claimed warm-pool pod becomes the sandbox's first generation; the
    // slot's read of it had no UID yet.
    pplx_space_sandbox_store::k8s_executions::pool_claim::insert_first_generation(
        &mut *pool.acquire().await?,
        sandbox_id,
        &ClaimedSlotBindSource {
            pod_name: pod_name.clone(),
            pod_namespace: "sandboxes".to_owned(),
            pod_uid: None,
            pod_ip: None,
            k8s_node_name: None,
        },
        uuid::Uuid::now_v7(),
    )
    .await?;
    let snapshot_id = SnapshotId::new();
    let mut tx = pool.begin().await?;
    pplx_space_snapshot_store::insert(
        &mut *tx,
        &NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            SnapshotKind::Full,
            SnapshotState::Ready,
            OrgId::from_uuid(SEED_ORG_ID),
            ExactStorageUri::parse(&format!(
                "s3://synthetic-bucket/{snapshot_id}?region=us-east-1"
            ))?,
        ),
    )
    .await?;
    tx.commit().await?;
    Ok((sandbox_id, pod_name))
}

fn published_present_paused(sandbox_id: SandboxId, state_degraded: bool) -> PublishedSandboxState {
    PublishedSandboxState {
        sandbox_id: sandbox_id.to_string(),
        present: true,
        status: Some("paused".to_owned()),
        state_degraded,
        ..PublishedSandboxState::default()
    }
}

async fn has_observed_state(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<bool> {
    Ok(
        pplx_space_sandbox_teardown::observed_states::get_with_node(pool, sandbox_id)
            .await?
            .is_some(),
    )
}

/// An uncommitted node publication (both full and `state_degraded` state-only)
/// blocks `recover_orphan_to_suspended` until the publication commits, and the
/// recovery then sees the committed `sandbox_observed_states` row and refuses
/// to revert. Conversely, an uncommitted recovery blocks a starting publication
/// so that once the revert clears `active_node_id`, the publication omits the
/// unplaced row instead of leaving a dangling observed-state record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uncommitted_node_publish_and_orphan_revert_serialize() -> TestResult {
    use pplx_space_sandbox_store::orphan::{OrphanGuard, recover_orphan_to_suspended};

    const STOP_LIFECYCLES: &[&str] = &["deleted", "quarantined"];
    const LIVE_POD_LIFECYCLES: &[&str] = &["started", "paused", "resuming", "pausing", "stopping"];
    const PENDING_POD_LIFECYCLES: &[&str] = &["creating", "starting"];

    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;

    // Baseline: without a node publication, the seeded row recovers to `suspended`.
    {
        let (sandbox_id, pod_name) = insert_recoverable_orphan_k8s_sandbox(pool, node_id).await?;
        let mut tx = pool.begin().await?;
        let guard = OrphanGuard::PodName {
            name: &pod_name,
            uid: None,
            live_pod_required_lifecycles: LIVE_POD_LIFECYCLES,
            pending_pod_lifecycles: PENDING_POD_LIFECYCLES,
            create_age_threshold_secs: 600,
            lost_idle_secs: 604_800,
        };
        let recovered =
            recover_orphan_to_suspended(&mut *tx, sandbox_id, STOP_LIFECYCLES, &guard).await?;
        tx.commit().await?;
        assert!(
            recovered.is_some(),
            "fixture must be eligible without a publish"
        );
        assert_eq!(row(pool, sandbox_id).await?, ("suspended".to_owned(), None));
    }

    for state_degraded in [false, true] {
        // Direction 1: publish writes `sandbox_observed_states` first and hasn't
        // committed yet; `recover_orphan_to_suspended` waits, then sees the
        // committed observation and refuses to revert.
        let (sandbox_id, pod_name) = insert_recoverable_orphan_k8s_sandbox(pool, node_id).await?;
        let mut publish_holder = Db::from(pool.clone()).begin().await?;
        let holder_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one((&mut publish_holder).into_sqlx())
            .await?;
        publish_sandbox_states(
            &mut publish_holder,
            node_id,
            &[published_present_paused(sandbox_id, state_degraded)],
        )
        .await
        .map_err(|status| format!("publish_sandbox_states: {status}"))?;

        let mut recover_tx = pool.begin().await?;
        let waiter_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one(&mut *recover_tx)
            .await?;
        let recover = tokio::spawn(async move {
            let guard = OrphanGuard::PodName {
                name: &pod_name,
                uid: None,
                live_pod_required_lifecycles: LIVE_POD_LIFECYCLES,
                pending_pod_lifecycles: PENDING_POD_LIFECYCLES,
                create_age_threshold_secs: 600,
                lost_idle_secs: 604_800,
            };
            let outcome =
                recover_orphan_to_suspended(&mut *recover_tx, sandbox_id, STOP_LIFECYCLES, &guard)
                    .await?;
            recover_tx.commit().await?;
            TestResult::Ok(outcome.is_some())
        });

        wait_until_blocked(pool, waiter_pid, holder_pid).await?;
        publish_holder.commit().await?;
        let reverted = tokio::time::timeout(RACE_BUDGET, recover)
            .await
            .map_err(|_| format!("state_degraded={state_degraded}: recover did not finish"))???;
        assert!(
            !reverted,
            "state_degraded={state_degraded}: committed publish must defeat orphan revert"
        );
        assert_eq!(
            row(pool, sandbox_id).await?,
            ("paused".to_owned(), Some(node_id))
        );
        assert!(has_observed_state(pool, sandbox_id).await?);

        // Direction 2: `recover_orphan_to_suspended` runs first and hasn't
        // committed yet; a concurrent publish waits, then sees `active_node_id`
        // cleared and omits the unplaced row.
        let (sandbox_id, pod_name) = insert_recoverable_orphan_k8s_sandbox(pool, node_id).await?;
        let (mut recover_holder, holder_pid) = begin_holder(pool).await?;
        let guard = OrphanGuard::PodName {
            name: &pod_name,
            uid: None,
            live_pod_required_lifecycles: LIVE_POD_LIFECYCLES,
            pending_pod_lifecycles: PENDING_POD_LIFECYCLES,
            create_age_threshold_secs: 600,
            lost_idle_secs: 604_800,
        };
        let outcome =
            recover_orphan_to_suspended(&mut *recover_holder, sandbox_id, STOP_LIFECYCLES, &guard)
                .await?;
        assert!(outcome.is_some());

        let mut publish_tx = Db::from(pool.clone()).begin().await?;
        let waiter_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one((&mut publish_tx).into_sqlx())
            .await?;
        let publish = tokio::spawn(async move {
            publish_sandbox_states(
                &mut publish_tx,
                node_id,
                &[published_present_paused(sandbox_id, state_degraded)],
            )
            .await
            .map_err(|status| format!("publish_sandbox_states: {status}"))?;
            publish_tx.commit().await?;
            TestResult::Ok(())
        });

        wait_until_blocked(pool, waiter_pid, holder_pid).await?;
        recover_holder.commit().await?;
        tokio::time::timeout(RACE_BUDGET, publish)
            .await
            .map_err(|_| format!("state_degraded={state_degraded}: publish did not finish"))???;
        assert_eq!(row(pool, sandbox_id).await?, ("suspended".to_owned(), None));
        assert!(
            !has_observed_state(pool, sandbox_id).await?,
            "state_degraded={state_degraded}: publish after revert must not write observed state"
        );
    }
    Ok(())
}
