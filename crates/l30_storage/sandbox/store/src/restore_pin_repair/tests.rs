//! [`repair_restore_pin`] and [`restore_pin_repair_candidates`] against
//! Postgres: the repair pins only the node's latest capture, and never a row
//! that ran elsewhere since, moved, or was pinned meanwhile.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID as SEED_ORG, SEED_USER_ID as SEED_USER, insert_ready_worker_node, try_pg_test_db,
};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::{RestorePinRepairCandidate, repair_restore_pin, restore_pin_repair_candidates};

async fn insert_node(pool: &PgPool) -> TestResult<NodeId> {
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;
    Ok(node)
}

/// An unpinned Kubernetes sandbox in `lifecycle`, targeted at `node`.
async fn insert_sandbox(pool: &PgPool, lifecycle: &str, node: NodeId) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, target_node_id, template_id,
             network_policy_generation)
         VALUES ($1, $2, $3, 'k8s', $4, $5, 'tmpl-restore-pin-repair-test', 1)"
    ))
    .bind(id)
    .bind(SEED_USER)
    .bind(SEED_ORG)
    .bind(lifecycle)
    .bind(node)
    .execute(pool)
    .await?;
    Ok(id)
}

/// A full suspend backup of `artifact` from `node`, registered `minutes_ago`.
async fn insert_backup(
    pool: &PgPool,
    sandbox: SandboxId,
    node: NodeId,
    artifact: Uuid,
    (state, generation, minutes_ago): (&str, Option<i64>, i32),
) -> TestResult {
    let snapshot = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO snapshots (
             id, sandbox_id, type, state, timestamp, source_node_id, local_artifact_id,
             artifact_kind, artifact_origin, generation, org_id
         )
         VALUES ($1, $2, 'full', $3, NOW() - make_interval(mins => $4::INT), $5, $6, 'full',
                 'suspend', $7, $8)"
    ))
    .bind(snapshot)
    .bind(sandbox)
    .bind(state)
    .bind(minutes_ago)
    .bind(node)
    .bind(artifact)
    .bind(generation)
    .bind(SEED_ORG)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, 's3://test/restore-pin-repair?region=us-east-1', $2)"
    ))
    .bind(snapshot)
    .bind(SEED_ORG)
    .execute(pool)
    .await?;
    Ok(())
}

/// Pin `sandbox` to `artifact`, as a writer before the repair did.
async fn pin_row(pool: &PgPool, sandbox: SandboxId, artifact: Uuid) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'full',
                current_local_artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(sandbox)
    .bind(artifact)
    .execute(pool)
    .await?;
    Ok(())
}

/// `sandbox` on `node` as a candidate listing reads it now.
async fn candidate(
    pool: &PgPool,
    sandbox: SandboxId,
    node: NodeId,
) -> TestResult<RestorePinRepairCandidate> {
    let lifecycle_changed_at = sqlx::query_scalar(sql!(
        "SELECT lifecycle_changed_at FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox)
    .fetch_one(pool)
    .await?;
    Ok(RestorePinRepairCandidate {
        sandbox_id: sandbox,
        node_id: node,
        lifecycle_changed_at,
    })
}

async fn pin(pool: &PgPool, sandbox: SandboxId) -> TestResult<Option<Uuid>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT current_local_artifact_id FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox)
    .fetch_one(pool)
    .await?)
}

/// The node's artifact is pinned when its ready backup from that node is the
/// latest capture. Each refusal leaves the row unpinned: the artifact has no
/// ready backup, its backup came from another node, a later execution's
/// capture outranks it, a capture of another artifact registered after it
/// (from another node, or from this one without a generation, while the node was
/// asked), a restore lease on the row is still live, the row was placed after
/// the capture first registered (a
/// re-upload's later backup doesn't count), or the row
/// moved, isn't suspended, or was pinned meanwhile. A named snapshot's backup
/// registered after it isn't a capture, and doesn't refuse, and nor does a
/// placement before the capture.
#[tokio::test(flavor = "current_thread")]
async fn the_repair_pins_only_the_nodes_latest_capture() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let other = insert_node(pool).await?;
    const READY: (&str, Option<i64>, i32) = ("ready", None, 10);

    #[derive(Debug, Clone, Copy)]
    enum Case {
        Latest,
        NotReady,
        FromOtherNode,
        Outranked,
        CapturedElsewhereLater,
        CapturedHereLater,
        NamedSnapshotLater,
        Moved,
        NotSuspended,
        AlreadyPinned,
        ResuspendedSince,
        PlacedAfterCapture,
        PlacedBeforeCapture,
        ReuploadedSincePlacement,
        LeaseLive,
        LeaseExpired,
    }
    let mut mismatches = Vec::new();
    for case in [
        Case::Latest,
        Case::NotReady,
        Case::FromOtherNode,
        Case::Outranked,
        Case::CapturedElsewhereLater,
        Case::CapturedHereLater,
        Case::NamedSnapshotLater,
        Case::Moved,
        Case::NotSuspended,
        Case::AlreadyPinned,
        Case::ResuspendedSince,
        Case::PlacedAfterCapture,
        Case::PlacedBeforeCapture,
        Case::ReuploadedSincePlacement,
        Case::LeaseLive,
        Case::LeaseExpired,
    ] {
        let lifecycle = if matches!(case, Case::NotSuspended) {
            "started"
        } else {
            "suspended"
        };
        let sandbox = insert_sandbox(pool, lifecycle, node).await?;
        let artifact = Uuid::now_v7();
        match case {
            Case::NotReady => {
                insert_backup(pool, sandbox, node, artifact, ("failed", None, 10)).await?;
            }
            Case::FromOtherNode => insert_backup(pool, sandbox, other, artifact, READY).await?,
            // Generation 1, so a generation 2 registered before it
            // outranks it without registering after it.
            Case::Outranked => {
                insert_backup(pool, sandbox, node, artifact, ("ready", Some(1), 10)).await?;
            }
            _ => insert_backup(pool, sandbox, node, artifact, READY).await?,
        }
        match case {
            Case::Outranked => {
                insert_backup(pool, sandbox, node, Uuid::now_v7(), ("failed", Some(2), 20)).await?;
            }
            Case::CapturedElsewhereLater => {
                insert_backup(pool, sandbox, other, Uuid::now_v7(), ("creating", None, 5)).await?;
            }
            Case::CapturedHereLater => {
                insert_backup(pool, sandbox, node, Uuid::now_v7(), ("creating", None, 5)).await?;
            }
            // A named snapshot's backup isn't a capture the sandbox resumes
            // from: it doesn't show the sandbox ran since.
            Case::NamedSnapshotLater => {
                sqlx::query(sql!(
                    "INSERT INTO snapshots (
                         id, sandbox_id, type, state, timestamp, source_node_id,
                         local_artifact_id, artifact_kind, artifact_origin,
                         artifact_snapshot_name, org_id
                     )
                     VALUES ($1, $2, 'full', 'ready', NOW() - INTERVAL '5 minutes', $3, $4,
                             'full', 'snapshot', 'named', $5)"
                ))
                .bind(Uuid::now_v7())
                .bind(sandbox)
                .bind(node)
                .bind(Uuid::now_v7())
                .bind(SEED_ORG)
                .execute(pool)
                .await?;
            }
            Case::Moved => {
                sqlx::query(sql!(
                    "UPDATE sandboxes SET target_node_id = $2 WHERE id = $1"
                ))
                .bind(sandbox)
                .bind(other)
                .execute(pool)
                .await?;
            }
            Case::AlreadyPinned => pin_row(pool, sandbox, Uuid::now_v7()).await?,
            // A restore lease on the suspended row, live or expired.
            Case::LeaseLive | Case::LeaseExpired => {
                let expires_in_minutes = if matches!(case, Case::LeaseLive) {
                    10
                } else {
                    -10
                };
                sqlx::query(sql!(
                    "UPDATE sandboxes
                        SET restore_lease_expires_at = NOW() + make_interval(mins => $2::INT),
                            restore_lease_token = $3
                      WHERE id = $1"
                ))
                .bind(sandbox)
                .bind(expires_in_minutes)
                .bind(Uuid::now_v7())
                .execute(pool)
                .await?;
            }
            // The capture registered 10 minutes ago. A re-upload's capture
            // first registered with its earlier backup, 20 minutes ago, though
            // its ready backup registered after the placement.
            Case::PlacedAfterCapture
            | Case::PlacedBeforeCapture
            | Case::ReuploadedSincePlacement => {
                if matches!(case, Case::ReuploadedSincePlacement) {
                    insert_backup(pool, sandbox, node, artifact, ("failed", None, 20)).await?;
                }
                // 15 minutes ago is before the 10-minute registration, and
                // between a re-upload's two.
                let minutes_ago = if matches!(case, Case::PlacedAfterCapture) {
                    5
                } else {
                    15
                };
                sqlx::query(sql!(
                    "UPDATE sandboxes
                        SET placement_changed_at = NOW() - make_interval(mins => $2::INT)
                      WHERE id = $1"
                ))
                .bind(sandbox)
                .bind(minutes_ago)
                .execute(pool)
                .await?;
            }
            _ => {}
        }
        // The candidate as the repair read it, before asking the node.
        let read = candidate(pool, sandbox, node).await?;
        if matches!(case, Case::ResuspendedSince) {
            // The sandbox restored and suspended again while the node was
            // asked: its answer describes the earlier suspend.
            sqlx::query(sql!(
                "UPDATE sandboxes SET lifecycle_changed_at = lifecycle_changed_at + INTERVAL '1 second'
                  WHERE id = $1"
            ))
            .bind(sandbox)
            .execute(pool)
            .await?;
        }
        let before = pin(pool, sandbox).await?;
        let repaired = repair_restore_pin(pool, read, LocalArtifactId::from_uuid(artifact)).await?;
        let after = pin(pool, sandbox).await?;
        let expected = matches!(
            case,
            Case::Latest
                | Case::NamedSnapshotLater
                | Case::PlacedBeforeCapture
                | Case::LeaseExpired
        );
        let expected_pin = if expected { Some(artifact) } else { before };
        if repaired != expected || after != expected_pin {
            mismatches.push(format!("{case:?}: repaired {repaired}, pin {after:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// The candidates are the unpinned suspended Kubernetes rows placed on a node
/// with a ready suspend backup, in id order after the cursor. A row already
/// pinned isn't one, though it has a ready backup, and nor is one a live
/// restore lease holds.
#[tokio::test(flavor = "current_thread")]
async fn candidates_are_unpinned_suspended_rows_with_a_ready_backup() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    const READY: (&str, Option<i64>, i32) = ("ready", None, 10);
    let mut listed = Vec::new();
    // (backup, lifecycle, already pinned, listed)
    for (backup, lifecycle, pinned, expected) in [
        (READY, "suspended", false, true),
        (("failed", None, 10), "suspended", false, false),
        (READY, "started", false, false),
        (READY, "suspended", true, false),
        (READY, "suspended", false, true),
    ] {
        let sandbox = insert_sandbox(pool, lifecycle, node).await?;
        let artifact = Uuid::now_v7();
        insert_backup(pool, sandbox, node, artifact, backup).await?;
        if pinned {
            pin_row(pool, sandbox, artifact).await?;
        }
        if expected {
            listed.push(candidate(pool, sandbox, node).await?);
        }
    }
    // A row a live restore lease holds isn't one, though it would be otherwise.
    let leased = insert_sandbox(pool, "suspended", node).await?;
    insert_backup(pool, leased, node, Uuid::now_v7(), READY).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_expires_at = NOW() + INTERVAL '10 minutes',
                restore_lease_token = $2
          WHERE id = $1"
    ))
    .bind(leased)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await?;
    // Other tests' rows share the database: keep this node's.
    let ours = |all: Vec<RestorePinRepairCandidate>| -> Vec<RestorePinRepairCandidate> {
        all.into_iter()
            .filter(|candidate| candidate.node_id == node)
            .collect()
    };
    assert_eq!(
        ours(
            restore_pin_repair_candidates(pool, SubstrateKind::Kubernetes.as_str(), None, 1000)
                .await?
        ),
        listed
    );
    assert_eq!(
        ours(
            restore_pin_repair_candidates(
                pool,
                SubstrateKind::Kubernetes.as_str(),
                Some(listed[0].sandbox_id),
                1000,
            )
            .await?
        ),
        listed[1..]
    );

    // Each substrate lists only its own rows.
    sqlx::query(sql!(
        "UPDATE sandboxes SET managed_by = 'space' WHERE id = $1"
    ))
    .bind(listed[0].sandbox_id)
    .execute(pool)
    .await?;
    assert_eq!(
        ours(restore_pin_repair_candidates(pool, SubstrateKind::Space.as_str(), None, 1000).await?),
        listed[..1]
    );
    assert_eq!(
        ours(
            restore_pin_repair_candidates(pool, SubstrateKind::Kubernetes.as_str(), None, 1000)
                .await?
        ),
        listed[1..]
    );
    Ok(())
}

/// A suspended Kubernetes row whose pod tracking was cleared is unplaced, and
/// its node is the live worker on the host the newest execution ran on, as
/// the admin route resolves it: the row is a candidate on that node, and the
/// repair pins it.
/// A row with neither a placement nor an execution naming a host isn't one.
#[tokio::test(flavor = "current_thread")]
async fn an_unplaced_kubernetes_row_repairs_from_its_executions_node() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let host = format!("restore-pin-repair-{}", Uuid::now_v7().simple());
    let node = insert_node(pool).await?;
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name) VALUES ($1, $2)"
    ))
    .bind(node)
    .bind(&host)
    .execute(pool)
    .await?;
    let unplace = |sandbox: SandboxId| {
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET placement = 'unplaced', target_node_id = NULL, active_node_id = NULL
              WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
    };

    let ran_here = insert_sandbox(pool, "suspended", node).await?;
    let artifact = Uuid::now_v7();
    insert_backup(pool, ran_here, node, artifact, ("ready", None, 10)).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace, state, active, k8s_node_name
         )
         VALUES ($1, 1, $2, 'sandboxes', 'suspended', FALSE, $3)"
    ))
    .bind(ran_here)
    .bind(format!("space-sbx-{}-g1", ran_here.as_uuid().simple()))
    .bind(&host)
    .execute(pool)
    .await?;
    unplace(ran_here).await?;

    let nowhere = insert_sandbox(pool, "suspended", node).await?;
    insert_backup(pool, nowhere, node, Uuid::now_v7(), ("ready", None, 10)).await?;
    unplace(nowhere).await?;

    let listed: Vec<_> =
        restore_pin_repair_candidates(pool, SubstrateKind::Kubernetes.as_str(), None, 1000)
            .await?
            .into_iter()
            .filter(|candidate| [ran_here, nowhere].contains(&candidate.sandbox_id))
            .collect();
    let expected = candidate(pool, ran_here, node).await?;
    assert_eq!(listed, [expected]);
    assert!(repair_restore_pin(pool, expected, LocalArtifactId::from_uuid(artifact)).await?);
    assert_eq!(pin(pool, ran_here).await?, Some(artifact));
    Ok(())
}

/// The fields a Direct restore loads a pinned capture with.
const DESCRIBED: &str = "runtime = 'fc', runtime_version = '1', guest_os = 'linux', \
     guest_arch = 'x86_64', state_format_name = 'fc-snapshot', state_format_version = '1.0'";

async fn set_snapshots(pool: &PgPool, sandbox: SandboxId, set: &str, state: &str) -> TestResult {
    let statement = format!("UPDATE snapshots SET {set} WHERE sandbox_id = $1 AND state = $2");
    sqlx::query(sqlx::AssertSqlSafe(sql!(statement)))
        .bind(sandbox)
        .bind(state)
        .execute(pool)
        .await?;
    Ok(())
}

/// A Direct row restores a pinned capture with the runtime, guest and state
/// format of one of its full snapshot rows, which each restore leg picks its
/// own way, so the repair pins a Direct row only when every full row of the
/// capture carries all five, and execution metadata unless the runtime is
/// `fc`. Otherwise the row stays unpinned and keeps restoring from the node's
/// published record. Rows of one `local_artifact_id` that disagree refuse,
/// whichever is the newer. A Kubernetes row doesn't need them.
#[tokio::test(flavor = "current_thread")]
async fn a_direct_pin_needs_a_capture_its_restore_can_load() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    // Each case: its name, `managed_by`, what's set on the ready backup, what's
    // set on a later failed re-upload of the same artifact (`None`: no
    // re-upload), and whether the repair pins.
    let cases = [
        ("undescribed", "space", "", None, false),
        ("described", "space", DESCRIBED, None, true),
        ("no runtime", "space", "runtime = NULL", None, false),
        ("no guest os", "space", "guest_os = NULL", None, false),
        ("no guest arch", "space", "guest_arch = NULL", None, false),
        (
            "no state format",
            "space",
            "state_format_name = NULL",
            None,
            false,
        ),
        (
            "no state format version",
            "space",
            "state_format_version = NULL",
            None,
            false,
        ),
        (
            "another runtime, no metadata",
            "space",
            "runtime = 'other'",
            None,
            false,
        ),
        (
            "another runtime with metadata",
            "space",
            "runtime = 'other', execution_metadata = '{}'::jsonb",
            None,
            true,
        ),
        (
            "undescribed re-upload of a described row",
            "space",
            DESCRIBED,
            Some(""),
            false,
        ),
        (
            "described re-upload of an undescribed row",
            "space",
            "",
            Some(DESCRIBED),
            false,
        ),
        (
            "described re-upload of a described row",
            "space",
            DESCRIBED,
            Some(DESCRIBED),
            true,
        ),
        ("kubernetes, undescribed", "k8s", "", None, true),
    ];
    let mut mismatches = Vec::new();
    for (case, managed_by, ready_set, reupload_set, expected) in cases {
        let sandbox = insert_sandbox(pool, "suspended", node).await?;
        sqlx::query(sql!("UPDATE sandboxes SET managed_by = $2 WHERE id = $1"))
            .bind(sandbox)
            .bind(managed_by)
            .execute(pool)
            .await?;
        let artifact = Uuid::now_v7();
        insert_backup(pool, sandbox, node, artifact, ("ready", None, 10)).await?;
        // A partial set starts from a described row.
        if !ready_set.is_empty() && ready_set != DESCRIBED {
            set_snapshots(pool, sandbox, DESCRIBED, "ready").await?;
        }
        if !ready_set.is_empty() {
            set_snapshots(pool, sandbox, ready_set, "ready").await?;
        }
        if let Some(set) = reupload_set {
            insert_backup(pool, sandbox, node, artifact, ("failed", None, 5)).await?;
            if !set.is_empty() {
                set_snapshots(pool, sandbox, set, "failed").await?;
            }
        }
        let read = candidate(pool, sandbox, node).await?;
        let repaired = repair_restore_pin(pool, read, LocalArtifactId::from_uuid(artifact)).await?;
        let after = pin(pool, sandbox).await?;
        if repaired != expected || after != expected.then_some(artifact) {
            mismatches.push(format!("{case}: repaired {repaired}, pin {after:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// A Direct capture with no full snapshot row isn't loadable: the guard
/// can't pass vacuously. One whose only rows carry the metadata is.
#[tokio::test(flavor = "current_thread")]
async fn the_direct_guard_needs_a_row_of_the_capture() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let sandbox = insert_sandbox(pool, "suspended", node).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET managed_by = 'space' WHERE id = $1"
    ))
    .bind(sandbox)
    .execute(pool)
    .await?;
    let described = Uuid::now_v7();
    insert_backup(pool, sandbox, node, described, ("ready", None, 10)).await?;
    set_snapshots(pool, sandbox, DESCRIBED, "ready").await?;
    let loadable = pplx_space_sandbox_portability::pin_keeps_restore_loadable("s", "$2", "$3");
    let statement = format!("SELECT {loadable} FROM sandboxes s WHERE s.id = $1");
    let mut answers = Vec::new();
    for artifact in [described, Uuid::now_v7()] {
        let answer: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(statement.clone())))
            .bind(sandbox)
            .bind(artifact)
            .bind(SubstrateKind::Kubernetes)
            .fetch_one(pool)
            .await?;
        answers.push(answer);
    }
    assert_eq!(
        answers,
        [true, false],
        "a described capture, then one with no rows"
    );
    Ok(())
}
