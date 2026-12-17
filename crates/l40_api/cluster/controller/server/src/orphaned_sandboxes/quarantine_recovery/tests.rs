use super::*;
use std::collections::BTreeMap;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_cluster_pool::ClaimedSlotBindSource;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db_with_max_connections};
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_node_model::{NodeRole, SubstrateKind};
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_sandbox_model::{SandboxQuarantineHistoryAction, SandboxQuarantineNextAction};
use pplx_space_sandbox_quarantine_store::{
    active_quarantine, published_quarantine, quarantine_history,
};
use pplx_space_sandbox_store::action_stamp::stamp_pooled_post_wake;
use pplx_space_sandbox_store::create::{
    SandboxCreate, finalize_created, insert_pooled, insert_unplaced, record_created_placement,
};
use pplx_space_sandbox_store::debug_reads::{executions, record};
use pplx_space_sandbox_store::delete::mark_deleting;
use pplx_space_sandbox_store::ingest::{advance_published_activity, mark_published_quarantined};
use pplx_space_sandbox_store::k8s_executions::{
    claim::insert_creating_claim, materialize::record_pod_metadata,
    pool_claim::insert_first_generation, retire::finish_generation, started_recovery,
};
use pplx_space_sandbox_store::test_support::stored_lifecycle_matrix;
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
};
use pplx_space_snapshot_store::upload::finalize_attempt;
use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use crate::lifecycle_writer_test_support::relabel_keeping_lifecycle_age;

const NODE_NAME: &str = "worker-example";
const POD_IP: &str = "192.0.2.11";
const PUBLICATION_FAILED: &str = "suspend_snapshot_publication_failed";

/// Register a full suspend backup of `artifact` for `sandbox_id`, captured on
/// `node`, as a node's upload registration does: `creating` until
/// [`finalize_attempt`] closes it. Returns its id.
async fn register_backup(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node: NodeId,
    artifact: LocalArtifactId,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::new();
    let snapshot = NewSnapshot::new(
        snapshot_id,
        sandbox_id,
        SnapshotKind::Full,
        SnapshotState::Creating,
        OrgId::from_uuid(SEED_ORG_ID),
        ExactStorageUri::parse(&format!(
            "s3://example-bucket/{sandbox_id}/{snapshot_id}?region=us-east-1"
        ))?,
    )
    .with_source_node_id(Some(node))
    .with_size_bytes(Some(1024))
    .with_artifact(SnapshotArtifact::new(
        Some(artifact),
        ArtifactKind::Full,
        ArtifactOrigin::Suspend,
        None,
    )?);
    let mut tx = pool.begin().await?;
    pplx_space_snapshot_store::insert(&mut *tx, &snapshot).await?;
    tx.commit().await?;
    Ok(snapshot_id)
}

/// [`register_backup`], uploaded: the attempt closed `ready`.
async fn register_ready_backup(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node: NodeId,
    artifact: LocalArtifactId,
) -> TestResult<SnapshotId> {
    let snapshot_id = register_backup(pool, sandbox_id, node, artifact).await?;
    finalize_attempt(pool, snapshot_id, SnapshotState::Ready, Some(1024), None)
        .await?
        .ok_or("the backup upload is no longer creating")?;
    Ok(snapshot_id)
}

/// `node` publishes episode `quarantine_id` for `sandbox_id`, entered from
/// `started` for `reason_code`, as the published-state writer opens one.
async fn publish_quarantine_episode(
    pool: &PgPool,
    node: NodeId,
    sandbox_id: SandboxId,
    quarantine_id: Uuid,
    reason_code: &str,
) -> TestResult {
    let episode = serde_json::json!([{
        "sandbox_id": sandbox_id.as_uuid(),
        "from_lifecycle": "started",
        "failure_reason": "synthetic publication failure",
        "source": "sbx_manager",
        "reason_code": reason_code,
        "quarantine_id": quarantine_id,
        "history_id": Uuid::now_v7(),
    }]);
    published_quarantine::upsert_states(
        pool,
        node,
        SandboxQuarantineNextAction::RequiresOperatorAttention,
        episode.clone(),
    )
    .await?;
    published_quarantine::insert_history(
        pool,
        node,
        SandboxQuarantineHistoryAction::EnteredQuarantine,
        SandboxQuarantineNextAction::RequiresOperatorAttention,
        episode,
    )
    .await?;
    Ok(())
}

/// Time passing: the candidate scan takes an episode only once it is more
/// than ten minutes old.
async fn age_quarantine_entry(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let aged = sqlx::query(sql!(
        "UPDATE sandbox_quarantine_state SET entered_at = NOW() - INTERVAL '20 minutes'
          WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?
    .rows_affected();
    if aged != 1 {
        return Err("the quarantine episode is gone".into());
    }
    Ok(())
}

/// How a seeded sandbox's history departs from the plain fixture's.
#[derive(Debug, Clone, Copy, Default)]
struct History {
    /// The backup registered after the node published the episode.
    backup_after_episode: bool,
    /// A running successor replaced the first execution before the backup.
    replaced_execution: bool,
}

/// The plain [`seed`], listed: the scan's only candidate for it.
async fn fixture(pool: &PgPool) -> TestResult<store::Candidate> {
    let id = seed(pool, History::default()).await?;
    Ok(store::candidates(pool, None, Some(id), 2).await?.remove(0))
}

/// A Kubernetes sandbox a warm pool adopted onto a registered node and woke,
/// whose suspend uploaded a ready backup before its node published a
/// quarantine for the failed publication, aged past every window the
/// candidate scan waits out. `history` varies the order of the backup and
/// the episode, and the executions.
async fn seed(pool: &PgPool, history: History) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    let node = NodeId::new();
    let artifact = LocalArtifactId::new();
    let mut tx = pool.begin().await?;
    register_k8s_node(
        &mut *tx,
        K8sNodeRegistration {
            node_id: node,
            name: NODE_NAME,
            uid: "worker-example-uid",
            role: NodeRole::Worker,
            address: Some("192.0.2.10"),
            state: "registered",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    insert_pooled(
        &mut *tx,
        &SandboxCreate {
            id,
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
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
            tenant_id: Default::default(),
        },
        Some(node),
    )
    .await?;
    insert_first_generation(
        &mut *tx,
        id,
        &ClaimedSlotBindSource {
            pod_name: format!("sandbox-{id}"),
            pod_namespace: "sandboxes".to_owned(),
            pod_uid: Some("example-uid".to_owned()),
            pod_ip: Some(POD_IP.to_owned()),
            k8s_node_name: Some(NODE_NAME.to_owned()),
        },
        Uuid::now_v7(),
    )
    .await?;
    if !stamp_pooled_post_wake(&mut *tx, id, Some(node)).await? {
        return Err("the wake stamp was refused".into());
    }
    tx.commit().await?;
    let mut executions = 1;
    if history.replaced_execution {
        if !finish_generation(pool, id, 1, "replaced").await? {
            return Err("the first execution was not retired".into());
        }
        insert_creating_claim(pool, id, 2, &format!("sandbox-{id}-g2"), "sandboxes")
            .await?
            .ok_or("the successor claim conflicted")?;
        if !record_pod_metadata(pool, id, 2, Some("successor-uid"), Some(POD_IP)).await? {
            return Err("the successor's pod was not recorded".into());
        }
        executions = 2;
    }
    if !history.backup_after_episode {
        register_ready_backup(pool, id, node, artifact).await?;
    }
    let quarantined = mark_published_quarantined(
        pool,
        node,
        serde_json::json!([{"sandbox_id": id.as_uuid(), "from_lifecycle": "started"}]),
    )
    .await?;
    if quarantined != [id] {
        return Err(format!("the publication quarantined {quarantined:?}, not {id}").into());
    }
    publish_quarantine_episode(pool, node, id, Uuid::now_v7(), PUBLICATION_FAILED).await?;
    if history.backup_after_episode {
        register_ready_backup(pool, id, node, artifact).await?;
    }
    // Time passing: the executions, the backup and the episode each outlive
    // the windows the candidate scan waits out, in the order they were
    // written.
    pplx_space_sandbox_test_fixtures::aged::executions_created_an_hour_ago(pool, id).await?;
    let aged = pplx_space_sandbox_store::debug_reads::executions(pool, id).await?;
    if u64::try_from(aged.len())? != executions {
        return Err("an execution is gone".into());
    }
    let backup_age_minutes = if history.backup_after_episode { 15 } else { 21 };
    let aged = pplx_space_snapshot_test_fixtures::aged::date_sandbox_snapshots_in_minutes(
        pool,
        id,
        pplx_space_snapshot_test_fixtures::DbTime::Ago(std::time::Duration::from_secs(
            backup_age_minutes * 60,
        )),
    )
    .await?;
    if aged != 1 {
        return Err("the backup is gone".into());
    }
    age_quarantine_entry(pool, id).await?;
    Ok(id)
}

/// The scan lists only a backup that predates the episode, of a sandbox whose
/// listed execution is its only one: a backup the node registered after it
/// published the episode, or a sandbox whose first execution a successor
/// replaced, is not a candidate.
#[tokio::test]
async fn publication_quarantine_scan_skips_later_backups_and_execution_history() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    for (label, history) in [
        (
            "backup after the episode",
            History {
                backup_after_episode: true,
                ..History::default()
            },
        ),
        (
            "replaced execution",
            History {
                replaced_execution: true,
                ..History::default()
            },
        ),
    ] {
        let id = seed(&db.pool, history).await?;
        let candidates = store::candidates(&db.pool, None, Some(id), 2).await?;
        assert!(candidates.is_empty(), "{label}: {candidates:?}");
    }
    Ok(())
}

#[tokio::test]
async fn publication_quarantine_repair_preserves_identity_and_retires_stale_ownership() -> TestResult
{
    let db = pg_test_db_with_max_connections(3).await?;
    let c = fixture(&db.pool).await?;
    // The old orphan scan excludes this reachable shape entirely.
    assert!(
        super::super::list_candidates_after(&Db::from(db.pool.clone()), None, c.sandbox_id, 100)
            .await?
            .is_empty()
    );
    assert!(store::recover(&Db::from(db.pool.clone()), &c).await?);
    assert!(
        !store::recover(&Db::from(db.pool.clone()), &c).await?,
        "idempotent after episode retirement"
    );
    let sandbox = pplx_space_sandbox_store::get(&db.pool, c.sandbox_id)
        .await?
        .ok_or("the sandbox row is gone")?;
    assert_eq!(
        (
            sandbox.lifecycle,
            sandbox.placement,
            sandbox.active_node_id,
            sandbox.current_local_artifact_id,
            sandbox.command_ready_pending
        ),
        (
            "suspended".into(),
            "unplaced".into(),
            None,
            Some(c.artifact_id),
            false
        )
    );
    let execution = executions(&db.pool, c.sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.id == c.execution_id)
        .ok_or("the candidate's execution is gone")?;
    let active = execution.active || execution.pod_ip.is_some();
    assert!(!active);
    let archived = quarantine_history(&db.pool, c.sandbox_id, u32::MAX)
        .await?
        .into_iter()
        .filter(|entry| {
            entry.quarantine_id == c.quarantine_id && entry.action == "recovered_to_suspended"
        })
        .count();
    assert_eq!(archived, 1);
    Ok(())
}

/// The scan lists only Kubernetes rows. A Direct sandbox with the rest of the
/// evidence a Direct node can publish (a ready backup that predates a
/// quarantine for the failed publication, all aged past the scan's windows)
/// is not a candidate.
#[tokio::test]
async fn direct_rows_are_not_recovery_candidates() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let pool = &db.pool;
    let id = SandboxId::new();
    let node = NodeId::new();
    register_node(
        pool,
        node,
        &RegistryNodeWrite {
            address: Some("192.0.2.12"),
            role: NodeRole::Worker,
            managed_by: SubstrateKind::Space,
            state: None,
            stamp_heartbeat: false,
        },
    )
    .await?;
    insert_unplaced(
        pool,
        &SandboxCreate {
            id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: SubstrateKind::Space.as_str(),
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
        false,
        None,
        0,
    )
    .await?;
    record_created_placement(pool, id, node).await?;
    if !finalize_created(pool, id, "started", "on_node", Some(node), true, None).await? {
        return Err("the Direct create was not finalized".into());
    }
    register_ready_backup(pool, id, node, LocalArtifactId::new()).await?;
    let quarantined = mark_published_quarantined(
        pool,
        node,
        serde_json::json!([{"sandbox_id": id.as_uuid(), "from_lifecycle": "started"}]),
    )
    .await?;
    if quarantined != [id] {
        return Err(format!("the publication quarantined {quarantined:?}, not {id}").into());
    }
    publish_quarantine_episode(pool, node, id, Uuid::now_v7(), PUBLICATION_FAILED).await?;
    active_quarantine(pool, id)
        .await?
        .ok_or("the Direct node's episode was not recorded")?;
    // Time passing, as in `seed`: the backup predates the episode, and both
    // outlive the scan's windows.
    let aged = pplx_space_snapshot_test_fixtures::aged::date_sandbox_snapshots(
        pool,
        id,
        pplx_space_snapshot_test_fixtures::DbTime::Ago(std::time::Duration::from_secs(21 * 60)),
    )
    .await?;
    if aged != 1 {
        return Err("the backup is gone".into());
    }
    age_quarantine_entry(pool, id).await?;
    assert!(store::candidates(pool, None, Some(id), 2).await?.is_empty());
    Ok(())
}

/// What happens to a candidate between its listing and its recovery.
#[derive(Debug, Clone, Copy)]
enum Change {
    /// The node publishes a command run after the backup.
    Activity,
    /// The node publishes an access after the backup.
    Access,
    /// A delete takes the row.
    Lifecycle,
    /// The node publishes a new episode, as old as the listed one.
    Episode,
    /// The node republishes the episode for another failure.
    Failure,
    /// The pod is replaced under the same name.
    PodIdentity,
    /// A started recovery claims the execution.
    Activation,
    /// Another backup upload starts.
    Upload,
    /// Another backup uploads, newer than the listed one.
    LaterSnapshot,
    /// A successor execution replaces the listed one.
    Executions,
}

impl Change {
    async fn apply(self, pool: &PgPool, c: &store::Candidate) -> TestResult {
        let id = c.sandbox_id;
        match self {
            Self::Activity | Self::Access => {
                let now = jiff::Timestamp::now().to_string();
                let activity = if matches!(self, Self::Activity) {
                    serde_json::json!([{"sandbox_id": id.as_uuid(), "last_command_at": now}])
                } else {
                    serde_json::json!([{"sandbox_id": id.as_uuid(), "last_access_at": now}])
                };
                advance_published_activity(pool, c.node_id, activity).await?;
            }
            Self::Lifecycle => mark_deleting(&mut *pool.acquire().await?, id).await?,
            Self::Episode => {
                publish_quarantine_episode(pool, c.node_id, id, Uuid::now_v7(), PUBLICATION_FAILED)
                    .await?;
                age_quarantine_entry(pool, id).await?;
            }
            Self::Failure => {
                publish_quarantine_episode(pool, c.node_id, id, c.quarantine_id, "pause_failed")
                    .await?;
                age_quarantine_entry(pool, id).await?;
            }
            Self::PodIdentity => {
                if !record_pod_metadata(pool, id, c.generation, Some("replacement"), Some(POD_IP))
                    .await?
                {
                    return Err("the pod identity was not recorded".into());
                }
            }
            Self::Activation => {
                started_recovery::claim(pool, id, c.generation, false, 60)
                    .await?
                    .ok_or("the recovery claim was refused")?;
            }
            Self::Upload => {
                register_backup(pool, id, c.node_id, LocalArtifactId::new()).await?;
            }
            Self::LaterSnapshot => {
                register_ready_backup(pool, id, c.node_id, LocalArtifactId::new()).await?;
            }
            Self::Executions => {
                if !finish_generation(pool, id, c.generation, "replaced").await? {
                    return Err("the listed execution was not retired".into());
                }
                let successor = c.generation + 1;
                insert_creating_claim(
                    pool,
                    id,
                    successor,
                    &format!("sandbox-{id}-g{successor}"),
                    "sandboxes",
                )
                .await?
                .ok_or("the successor claim conflicted")?;
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn publication_quarantine_repair_rechecks_evidence_after_probes() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    for (label, change) in [
        ("new activity", Change::Activity),
        ("new access", Change::Access),
        ("new lifecycle", Change::Lifecycle),
        ("new episode", Change::Episode),
        ("wrong failure", Change::Failure),
        ("new pod identity", Change::PodIdentity),
        ("new activation", Change::Activation),
        ("unfinished upload", Change::Upload),
        ("later snapshot", Change::LaterSnapshot),
        ("multiple executions", Change::Executions),
    ] {
        let c = fixture(&db.pool).await?;
        change.apply(&db.pool, &c).await?;
        assert!(
            !store::recover(&Db::from(db.pool.clone()), &c).await?,
            "{label}"
        );
        let present = active_quarantine(&db.pool, c.sandbox_id).await?.is_some();
        assert!(present, "{label}: retain the quarantine");
    }
    Ok(())
}

/// The recovery moves a row to `suspended` only while it is still
/// `quarantined`: a candidate listed while `quarantined` whose row now stores
/// any other lifecycle, with every other piece of evidence and its age
/// unchanged, is refused and keeps that lifecycle. `A`: recovered; `.`:
/// refused.
#[tokio::test]
async fn publication_quarantine_repair_recovers_only_a_row_still_quarantined() -> TestResult {
    const EXPECTED: &[&str] = &[
        "created           .",
        "creating          .",
        "starting          .",
        "started           .",
        "restoring         .",
        "pausing           .",
        "paused            .",
        "resuming          .",
        "suspending        .",
        "suspended         .",
        "stopping          .",
        "stopped           .",
        "deleting          .",
        "checkpointing     .",
        "quarantined       A",
        "failed            .",
        "deleted           .",
        "bogus             .",
        "_Suspended_       .",
    ];
    let db = pg_test_db_with_max_connections(3).await?;
    let mut mismatches = Vec::new();
    for (stored, [(_, recovers)]) in stored_lifecycle_matrix(["recover"], EXPECTED) {
        let recovers = recovers.applies();
        let c = fixture(&db.pool).await?;
        relabel_keeping_lifecycle_age(&db.pool, c.sandbox_id, stored).await?;

        let recovered = store::recover(&Db::from(db.pool.clone()), &c).await?;

        let lifecycle = record(&db.pool, c.sandbox_id)
            .await?
            .ok_or("the sandbox row is gone")?
            .lifecycle;
        let expected_lifecycle = if recovers { "suspended" } else { stored };
        if recovered != recovers || lifecycle != expected_lifecycle {
            mismatches.push(format!(
                "from {stored}: recovered {recovered}, row now {lifecycle}"
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

#[tokio::test]
async fn publication_quarantine_repair_requires_positive_absence_from_both_owners() {
    use ObservedSandboxState::*;
    for (first_pod_absent, worker, second_pod_absent, expected) in [
        (true, Some(Missing), true, true),
        (false, Some(Missing), true, false),
        (true, Some(Missing), false, false),
        (true, None, true, false),
        (true, Some(VmAlive { node_status: None }), true, false),
        (
            true,
            Some(DormantWithArtifact { node_status: None }),
            true,
            false,
        ),
        (
            true,
            Some(DormantNoArtifact { node_status: None }),
            true,
            false,
        ),
    ] {
        let mut pods = [first_pod_absent, second_pod_absent].into_iter();
        let actual = confirm_absence(
            || std::future::ready(Ok(pods.next().expect("at most two probes"))),
            async { Ok(worker) },
        )
        .await
        .unwrap();
        assert_eq!(
            actual, expected,
            "pod absence={first_pod_absent}/{second_pod_absent}, worker={worker:?}"
        );
    }
    let unavailable = || {
        RecoveryError::Worker(
            pplx_space_control_plane::controllers::substrate::SubstrateError::Unavailable {
                message: "synthetic unavailable probe".into(),
            },
        )
    };
    confirm_absence(|| async { Err(unavailable()) }, async { Ok(Some(Missing)) })
        .await
        .expect_err("failed pod probe must defer recovery");
    confirm_absence(|| async { Ok(true) }, async { Err(unavailable()) })
        .await
        .expect_err("failed worker probe must defer recovery");
}
