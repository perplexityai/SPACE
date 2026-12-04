//! The evacuation verdict over every stored lifecycle, home, execution and
//! catalog fact, each cell's answer beside the base verdict's, and the
//! reads against Postgres, each beside what a user wake would load.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::*;
use crate::restore_source::{SuspendRestoreSnapshot, suspend_restore_storage_uri};

/// Where the row is placed, relative to the draining node: its
/// `active_node_id` and its `target_node_id` ([`Home::nodes`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Home {
    Here,
    Elsewhere,
    Unplaced,
    ActiveHereTargetElsewhere,
    ActiveElsewhereTargetHere,
    ActiveOnly,
    TargetOnly,
}

impl Home {
    const ALL: [Home; 7] = [
        Home::Here,
        Home::Elsewhere,
        Home::Unplaced,
        Home::ActiveHereTargetElsewhere,
        Home::ActiveElsewhereTargetHere,
        Home::ActiveOnly,
        Home::TargetOnly,
    ];

    /// `(active_node_id, target_node_id)`, with `node` the draining node.
    fn nodes(self, node: NodeId, other: NodeId) -> (Option<NodeId>, Option<NodeId>) {
        match self {
            Home::Here => (Some(node), Some(node)),
            Home::Elsewhere => (Some(other), Some(other)),
            Home::Unplaced => (None, None),
            Home::ActiveHereTargetElsewhere => (Some(node), Some(other)),
            Home::ActiveElsewhereTargetHere => (Some(other), Some(node)),
            Home::ActiveOnly => (Some(node), None),
            Home::TargetOnly => (None, Some(node)),
        }
    }
}

/// The row's marked artifact, as a cell sets it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Marker {
    None,
    Reported,
    Other,
}

/// One cell of the table: the facts the base verdict read and the ones this
/// one reads. `pinned_durable` and `release_durable` are the base's reads of
/// a row marking another artifact and of one marking none (the terminate's
/// old source-release test); `wake_selects` is this one's.
#[derive(Clone, Copy, Debug)]
struct Cell {
    lifecycle: &'static str,
    home: Home,
    runs_elsewhere: bool,
    marker: Marker,
    reported_durable: bool,
    pinned_durable: bool,
    release_durable: bool,
    after_placement: bool,
    wake_selects: bool,
}

const UNKNOWN_LIFECYCLE: &str = "hibernating";

/// Every cell whose facts can hold together. A wake selects the reported
/// artifact only when it is ready and stored, at or after the placement
/// clock, and marked or unmarked (never under another marker); then the
/// base's source-release test held too, since that test is satisfied by
/// the newest full snapshot taken since the placement.
fn cells() -> Vec<Cell> {
    let mut cells = Vec::new();
    for lifecycle in StoredSandboxLifecycle::all_as_str().chain([UNKNOWN_LIFECYCLE]) {
        for home in Home::ALL {
            for runs_elsewhere in [false, true] {
                for marker in [Marker::None, Marker::Reported, Marker::Other] {
                    for reported_durable in [false, true] {
                        let pinned: &[bool] = match marker {
                            Marker::None => &[false],
                            Marker::Reported => &[reported_durable],
                            Marker::Other => &[false, true],
                        };
                        for &pinned_durable in pinned {
                            for release_durable in [false, true] {
                                for after_placement in [false, true] {
                                    for wake_selects in [false, true] {
                                        let possible = !wake_selects
                                            || (reported_durable
                                                && after_placement
                                                && marker != Marker::Other
                                                && (marker != Marker::None || release_durable));
                                        if !possible || (after_placement && !reported_durable) {
                                            continue;
                                        }
                                        cells.push(Cell {
                                            lifecycle,
                                            home,
                                            runs_elsewhere,
                                            marker,
                                            reported_durable,
                                            pinned_durable,
                                            release_durable,
                                            after_placement,
                                            wake_selects,
                                        });
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    cells
}

const REPORTED: Uuid = Uuid::from_u128(0xa1);
const SELECTED_URI: &str = "s3://test-bucket/verdict/selected?region=us-east-1";

/// A selector's pick of the reported full artifact at a valid location.
fn reported_pick() -> WakePick {
    WakePick {
        artifact_id: Some(REPORTED),
        artifact_kind: Some("full".to_owned()),
        storage_uri: SELECTED_URI.to_owned(),
        tied: false,
    }
}

fn facts(node: NodeId, other: NodeId, cell: &Cell) -> EvacuationFacts {
    let (active_node_id, target_node_id) = cell.home.nodes(node, other);
    EvacuationFacts {
        lifecycle: cell.lifecycle.parse(),
        active_node_id,
        target_node_id,
        runs_on_named_other_node: cell.runs_elsewhere,
        reported_restorable: cell.reported_durable,
        reported_after_placement: cell.after_placement,
        fresh_pick: cell.wake_selects.then(reported_pick),
        retry_pick: cell.wake_selects.then(reported_pick),
    }
}

/// Whether the base verdict (`evacuation_verdict::decide` before this
/// change) released the cell: the reference the table measures this one
/// against. It released a gone or terminal row; a running one not active
/// here with an execution on a named other node; a suspended one pinning
/// the reported artifact durable, pinning nothing or another artifact
/// while homed elsewhere, pinning nothing with the reported artifact
/// durable and the old source-release test holding, or pinning another
/// artifact that was durable; a stopped one homed elsewhere or nowhere; any
/// other known lifecycle homed elsewhere.
fn base_released(node: NodeId, other: NodeId, cell: &Cell) -> bool {
    let (active, target) = cell.home.nodes(node, other);
    let home = target.or(active);
    let homed_elsewhere = home.is_some_and(|home| home != node);
    match cell.lifecycle {
        UNKNOWN_LIFECYCLE => false,
        "failed" | "deleted" => true,
        "suspended" => match cell.marker {
            Marker::Reported => cell.reported_durable,
            Marker::None | Marker::Other if homed_elsewhere => true,
            Marker::None => cell.reported_durable && cell.release_durable,
            Marker::Other => cell.pinned_durable,
        },
        "started" | "paused" | "suspending" => active != Some(node) && cell.runs_elsewhere,
        "stopped" => home != Some(node),
        _ => homed_elsewhere,
    }
}

/// The tightening this change adds to the base verdict for the cell: what
/// must also hold for it to be released.
fn tightening(node: NodeId, other: NodeId, cell: &Cell) -> bool {
    let (active, target) = cell.home.nodes(node, other);
    let homed_elsewhere = target.or(active).is_some_and(|home| home != node);
    let runs_elsewhere = active != Some(node) && cell.runs_elsewhere;
    match cell.lifecycle {
        // A user wake must restore exactly the reported artifact: a durable
        // other artifact, or a home elsewhere, no longer stands in.
        "suspended" => cell.wake_selects,
        // Unchanged.
        "failed" | "deleted" | "started" | "paused" | "suspending" => true,
        // A home elsewhere is no proof the sandbox left: an active
        // execution bound to a named other node must back it.
        _ => homed_elsewhere && runs_elsewhere,
    }
}

/// Every cell is released exactly when the base verdict released it and
/// the cell's tightening holds: the change only moves cells from released
/// to held. Every hold names the reported artifact. The base released the
/// mismatched-artifact case (a suspended row marking another artifact,
/// durable, with the reported one absent), which now holds.
#[test]
fn every_cell_is_the_base_verdict_tightened() {
    let node = NodeId::new();
    let other = NodeId::new();
    let mut tightened = 0;
    for cell in cells() {
        let verdict = decide(node, REPORTED, Some(&facts(node, other, &cell)));
        let released = matches!(verdict, EvacuationVerdict::Released(_));
        let base = base_released(node, other, &cell);
        assert_eq!(
            released,
            base && tightening(node, other, &cell),
            "{cell:?}: {verdict:?}"
        );
        tightened += usize::from(base && !released);
        if let EvacuationVerdict::Holds(reason) = &verdict {
            assert!(reason.contains(&REPORTED.to_string()), "{cell:?}: {reason}");
        }
    }
    assert!(tightened > 0);
    let mismatched = Cell {
        lifecycle: "suspended",
        home: Home::TargetOnly,
        runs_elsewhere: false,
        marker: Marker::Other,
        reported_durable: false,
        pinned_durable: true,
        release_durable: false,
        after_placement: false,
        wake_selects: false,
    };
    assert!(base_released(node, other, &mismatched));
    assert_eq!(
        decide(node, REPORTED, Some(&facts(node, other, &mismatched))),
        EvacuationVerdict::Holds(format!(
            "the catalog holds no ready full snapshot of the reported artifact {REPORTED} \
             with a live storage location yet"
        ))
    );
}

/// A suspended row a wake would select the reported artifact for, but whose
/// selected location the wake would refuse as no storage URI (an S3 URI
/// without its region), holds, and says so.
#[test]
fn a_selected_location_a_wake_refuses_holds() {
    let node = NodeId::new();
    let other = NodeId::new();
    let selected = Cell {
        lifecycle: "suspended",
        home: Home::TargetOnly,
        runs_elsewhere: false,
        marker: Marker::Reported,
        reported_durable: true,
        pinned_durable: true,
        release_durable: true,
        after_placement: true,
        wake_selects: true,
    };
    let mut facts = facts(node, other, &selected);
    assert_eq!(
        decide(node, REPORTED, Some(&facts)),
        EvacuationVerdict::Released(ReleaseReason::Durable)
    );
    facts.retry_pick = Some(WakePick {
        storage_uri: "s3://test-bucket/verdict/no-region".to_owned(),
        ..reported_pick()
    });
    let EvacuationVerdict::Holds(reason) = decide(node, REPORTED, Some(&facts)) else {
        panic!("a location the wake refuses can't release the node");
    };
    assert!(reason.contains("isn't a storage URI"), "{reason}");
}

/// Released, each for its own reason: a gone row, a terminal one, the
/// tombstone among them, one running on a named other node, and a
/// suspended one a wake restores from the reported artifact.
#[test]
fn the_release_reasons() {
    let node = NodeId::new();
    let other = NodeId::new();
    assert_eq!(
        decide(node, REPORTED, None),
        EvacuationVerdict::Released(ReleaseReason::Gone)
    );
    let cell = |lifecycle, home, runs_elsewhere, wake_selects| Cell {
        lifecycle,
        home,
        runs_elsewhere,
        marker: Marker::Reported,
        reported_durable: wake_selects,
        pinned_durable: wake_selects,
        release_durable: wake_selects,
        after_placement: wake_selects,
        wake_selects,
    };
    for (lifecycle, home, runs_elsewhere, wake_selects, reason) in [
        ("failed", Home::Here, false, false, ReleaseReason::Terminal),
        ("deleted", Home::Here, false, false, ReleaseReason::Terminal),
        (
            "started",
            Home::Elsewhere,
            true,
            false,
            ReleaseReason::RunsElsewhere,
        ),
        (
            "restoring",
            Home::Elsewhere,
            true,
            false,
            ReleaseReason::RunsElsewhere,
        ),
        (
            "suspended",
            Home::TargetOnly,
            false,
            true,
            ReleaseReason::Durable,
        ),
    ] {
        assert_eq!(
            decide(
                node,
                REPORTED,
                Some(&facts(
                    node,
                    other,
                    &cell(lifecycle, home, runs_elsewhere, wake_selects)
                ))
            ),
            EvacuationVerdict::Released(reason),
            "{lifecycle}"
        );
    }
}

/// Every hold reason `decide` gives, by its exact text, each for one
/// representative row: a lifecycle this build doesn't know; a running row
/// active on the node (its suspend not projected yet), and one running
/// nowhere the control plane knows of; a stopped row; a row in another
/// known lifecycle with no execution on another node; and each reason of
/// the `suspended` branch, in the order it checks them: a tie at the
/// newest timestamp, a pick of another artifact, a pick with no artifact
/// identity, selectors that disagree, a location a wake refuses, no ready
/// full snapshot, a capture before the placement, and no pick at all.
#[test]
fn each_hold_reason() {
    const OTHER_ARTIFACT: Uuid = Uuid::from_u128(0xb2);
    let node = NodeId::new();
    let other = NodeId::new();
    let held = |lifecycle, home, reported_durable, after_placement| {
        facts(
            node,
            other,
            &Cell {
                lifecycle,
                home,
                runs_elsewhere: false,
                marker: Marker::None,
                reported_durable,
                pinned_durable: false,
                release_durable: false,
                after_placement,
                wake_selects: false,
            },
        )
    };
    let picked = |fresh: Option<WakePick>, retry: Option<WakePick>| EvacuationFacts {
        fresh_pick: fresh,
        retry_pick: retry,
        ..held("suspended", Home::TargetOnly, true, true)
    };
    for (case, facts, reason) in [
        (
            "unknown lifecycle",
            held(UNKNOWN_LIFECYCLE, Home::Here, false, false),
            format!(
                "the row's lifecycle {UNKNOWN_LIFECYCLE:?} is unknown to this controller \
                 (reported artifact {REPORTED})"
            ),
        ),
        (
            "started, active here",
            held("started", Home::Here, false, false),
            format!(
                "the node's suspend isn't projected onto the row yet (reported artifact \
                 {REPORTED})"
            ),
        ),
        (
            "started, homed elsewhere, no execution elsewhere",
            held("started", Home::Elsewhere, false, false),
            format!(
                "the row runs nowhere the control plane knows of yet (reported artifact \
                 {REPORTED})"
            ),
        ),
        (
            "stopped",
            held("stopped", Home::Here, false, false),
            format!("{STOPPED_HELD} (reported artifact {REPORTED})"),
        ),
        (
            "restoring, no execution elsewhere",
            held("restoring", Home::Here, false, false),
            format!(
                "the row is restoring with no active execution bound to another node: it may \
                 still need the node (reported artifact {REPORTED})"
            ),
        ),
        (
            "suspended, another candidate at the same timestamp",
            picked(
                Some(WakePick {
                    tied: true,
                    ..reported_pick()
                }),
                Some(reported_pick()),
            ),
            format!(
                "a wake could load more than one capture taken at the same time, so it may \
                 not restore the reported artifact {REPORTED}"
            ),
        ),
        (
            "suspended, a wake picks another artifact",
            picked(
                Some(WakePick {
                    artifact_id: Some(OTHER_ARTIFACT),
                    ..reported_pick()
                }),
                Some(reported_pick()),
            ),
            format!(
                "a wake would restore artifact {OTHER_ARTIFACT}, not the reported artifact \
                 {REPORTED}"
            ),
        ),
        (
            "suspended, a wake picks a snapshot with no artifact identity",
            picked(
                Some(reported_pick()),
                Some(WakePick {
                    artifact_id: None,
                    ..reported_pick()
                }),
            ),
            format!(
                "a wake would restore a snapshot with no artifact identity, not the reported \
                 artifact {REPORTED}"
            ),
        ),
        (
            "suspended, the selectors disagree",
            picked(Some(reported_pick()), None),
            format!(
                "the wake's selectors disagree on what to restore (reported artifact \
                 {REPORTED})"
            ),
        ),
        (
            "suspended, selected at a location a wake refuses",
            picked(
                Some(reported_pick()),
                Some(WakePick {
                    storage_uri: "s3://test-bucket/verdict/no-region".to_owned(),
                    ..reported_pick()
                }),
            ),
            format!(
                "a wake would select the reported artifact {REPORTED}, but its storage \
                 location isn't a storage URI a wake accepts"
            ),
        ),
        (
            "suspended, no ready full snapshot",
            held("suspended", Home::TargetOnly, false, false),
            format!(
                "the catalog holds no ready full snapshot of the reported artifact {REPORTED} \
                 with a live storage location yet"
            ),
        ),
        (
            "suspended, captured before the placement",
            held("suspended", Home::TargetOnly, true, false),
            format!(
                "the reported artifact {REPORTED} was captured before the row's last \
                 placement: a wake wouldn't restore it"
            ),
        ),
        (
            "suspended, no pick",
            held("suspended", Home::TargetOnly, true, true),
            format!(
                "a wake would load no snapshot from the catalog for the row (reported artifact \
                 {REPORTED})"
            ),
        ),
    ] {
        assert_eq!(
            decide(node, REPORTED, Some(&facts)),
            EvacuationVerdict::Holds(reason),
            "{case}"
        );
    }
}

const NODE_NAME: &str = "worker-evacuation-verdict.synthetic.internal";

async fn insert_node(pool: &PgPool, name: &str) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by)
         VALUES ($1, '10.0.0.7'::INET, 'worker', $2)"
    ))
    .bind(node_id)
    .bind(SubstrateKind::Kubernetes)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid)
         VALUES ($1, $2, 'uid')"
    ))
    .bind(node_id)
    .bind(name)
    .execute(pool)
    .await?;
    Ok(node_id)
}

/// A row in `lifecycle` homed on `home`, placed an hour ago.
async fn insert_sandbox(
    pool: &PgPool,
    lifecycle: &str,
    home: Option<NodeId>,
) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, placement,
             active_node_id, target_node_id, network_policy_generation,
             placement_changed_at)
         VALUES ($1, $2::UUID, $3::UUID, $4, $5,
                 CASE WHEN $6::UUID IS NULL THEN 'unplaced' ELSE 'on_node' END,
                 $6, $6, 1, NOW() - INTERVAL '1 hour')"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(lifecycle)
    .bind(home)
    .execute(pool)
    .await?;
    Ok(id)
}

/// A full snapshot of the row for `artifact`, in `state`, stored, taken
/// `age_secs` ago.
async fn full_snapshot(
    pool: &PgPool,
    id: SandboxId,
    artifact: Uuid,
    state: &str,
    age_secs: i64,
) -> TestResult<Uuid> {
    let snapshot = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id,
                                artifact_kind, artifact_origin, org_id)
         VALUES ($1, $2, 'full', $3, NOW() - make_interval(secs => $4::BIGINT), $5, 'full',
                 'suspend', $6::UUID)"
    ))
    .bind(snapshot)
    .bind(id)
    .bind(state)
    .bind(age_secs)
    .bind(artifact)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, 's3://test-bucket/evacuation-verdict?region=us-east-1', $3::UUID)"
    ))
    .bind(Uuid::now_v7())
    .bind(snapshot)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    Ok(snapshot)
}

/// An active execution of the row on the node named `node_name`, or on none.
async fn insert_execution(pool: &PgPool, id: SandboxId, node_name: Option<&str>) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active)
         VALUES ($1, 1, $2, 'sandboxes', $3, 'creating', TRUE)"
    ))
    .bind(id)
    .bind(format!("space-sbx-{}", id.as_uuid().simple()))
    .bind(node_name)
    .execute(pool)
    .await?;
    Ok(())
}

/// A full snapshot of the row for `artifact`, in `state`, taken `age_secs`
/// ago, stored at `uri`, its location orphaned or live.
async fn snapshot_at(
    pool: &PgPool,
    id: SandboxId,
    artifact: Uuid,
    state: &str,
    age_secs: i64,
    uri: &str,
    orphaned: bool,
) -> TestResult<Uuid> {
    let snapshot = full_snapshot(pool, id, artifact, state, age_secs).await?;
    sqlx::query(sql!(
        "UPDATE snapshot_storage_locations
            SET storage_connection_string = $2,
                orphaned_at = CASE WHEN $3 THEN NOW() END
          WHERE snapshot_id = $1"
    ))
    .bind(snapshot)
    .bind(uri)
    .bind(orphaned)
    .execute(pool)
    .await?;
    Ok(snapshot)
}

/// Give snapshot `snapshot` exactly the timestamp of `like`.
async fn same_time(pool: &PgPool, snapshot: Uuid, like: Uuid) -> TestResult {
    sqlx::query(sql!(
        "UPDATE snapshots
            SET timestamp = (SELECT timestamp FROM snapshots WHERE id = $2)
          WHERE id = $1"
    ))
    .bind(snapshot)
    .bind(like)
    .execute(pool)
    .await?;
    Ok(())
}

/// Mark `artifact` the row's current full local artifact, as a suspend does.
async fn mark(pool: &PgPool, id: SandboxId, artifact: Uuid) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'full',
                current_local_artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(id)
    .bind(artifact)
    .execute(pool)
    .await?;
    Ok(())
}

async fn verdict(
    pool: &PgPool,
    node: NodeId,
    id: SandboxId,
    artifact: Uuid,
) -> TestResult<EvacuationVerdict> {
    let reported = ReportedEvacuation {
        sandbox_id: id,
        artifact_id: artifact,
    };
    evacuation_verdicts(pool, node, &[reported])
        .await?
        .pop()
        .ok_or_else(|| "one verdict per entry".into())
}

/// What a user wake of the suspended row would load: the placement-fresh
/// selector's URI as the suspended row reads it, and the restore-retry
/// selector's once a user wake claims the row (`restoring`, its
/// `lifecycle_changed_at` moved to now by the trigger, the placement clock
/// left, the restore marker cleared), the claim rolled back.
async fn wake_loads(pool: &PgPool, id: SandboxId) -> TestResult<(Option<String>, Option<String>)> {
    let fresh =
        suspend_restore_storage_uri(pool, id, SuspendRestoreSnapshot::PlacementFresh).await?;
    let mut tx = pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'restoring', evacuation_restore_target = NULL
          WHERE id = $1"
    ))
    .bind(id)
    .execute(&mut *tx)
    .await?;
    let retry =
        suspend_restore_storage_uri(&mut *tx, id, SuspendRestoreSnapshot::RestoreRetrySource)
            .await?;
    tx.rollback().await?;
    Ok((fresh, retry))
}

/// A suspended row's reported artifact X is released exactly when both
/// user-wake selectors, on the same rows, load X; each case reads the
/// verdict and both selectors. The row is placed an hour ago and its pin
/// varies (here, elsewhere, none): no case depends on it. Released: X
/// marked, newest, after the placement; X newest and unmarked; X with a
/// newer failed retry of itself. Held, naming X: a newer marked Y (a
/// durable Y doesn't stand in for X); a marked Y older than X (the
/// selectors disagree); X before the placement (neither loads it); a newer
/// upload in flight (the retry selector loads nothing); X unknown to the
/// catalog while a marked Y is ready, which the base verdict released; X
/// behind an orphaned location; the evacuation-restore marker with X not
/// the newest, and with a newer upload in flight (the retry selector loads
/// nothing); X and another capture Y ready at exactly the same time,
/// marked or not, where the real order can't say which a wake loads; X
/// selected at a location the wake would refuse as no storage URI.
#[tokio::test(flavor = "current_thread")]
async fn a_suspended_row_releases_only_on_the_artifact_a_wake_restores() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool, NODE_NAME).await?;
    let other = insert_node(pool, "worker-elsewhere.synthetic.internal").await?;
    const BEFORE_PLACEMENT: i64 = 7_200;
    const AFTER_PLACEMENT: i64 = 600;
    const NEWER: i64 = 300;
    let uri = |name: &str| format!("s3://test-bucket/verdict/{name}?region=us-east-1");
    for case in [
        "X marked, newest",
        "X unmarked, newest",
        "X with a newer failed retry of itself",
        "a newer marked Y",
        "a marked Y older than X",
        "X before the placement",
        "a newer upload in flight",
        "X unknown, a marked Y ready",
        "X behind an orphaned location",
        "the evacuation-restore marker, a newer Y ready",
        "the evacuation-restore marker, a newer upload in flight",
        "X and Y unmarked, ready at the same time",
        "X marked, ready at the same time as an unmarked Y",
        "X selected, its location no storage URI",
    ] {
        for home in [Some(node), Some(other), None] {
            let id = insert_sandbox(pool, "suspended", home).await?;
            sqlx::query(sql!(
                "UPDATE sandboxes SET active_node_id = NULL WHERE id = $1"
            ))
            .bind(id)
            .execute(pool)
            .await?;
            let x = Uuid::now_v7();
            let y = Uuid::now_v7();
            let (released, loads) = match case {
                "X marked, newest" => {
                    snapshot_at(pool, id, x, "ready", AFTER_PLACEMENT, &uri("x"), false).await?;
                    mark(pool, id, x).await?;
                    (true, (Some(uri("x")), Some(uri("x"))))
                }
                "X unmarked, newest" => {
                    snapshot_at(pool, id, y, "ready", BEFORE_PLACEMENT, &uri("y"), false).await?;
                    snapshot_at(pool, id, x, "ready", AFTER_PLACEMENT, &uri("x"), false).await?;
                    (true, (Some(uri("x")), Some(uri("x"))))
                }
                "X with a newer failed retry of itself" => {
                    snapshot_at(pool, id, x, "ready", AFTER_PLACEMENT, &uri("x"), false).await?;
                    snapshot_at(pool, id, x, "failed", NEWER, &uri("x-retry"), false).await?;
                    mark(pool, id, x).await?;
                    (true, (Some(uri("x")), Some(uri("x"))))
                }
                "a newer marked Y" => {
                    snapshot_at(pool, id, x, "ready", AFTER_PLACEMENT, &uri("x"), false).await?;
                    snapshot_at(pool, id, y, "ready", NEWER, &uri("y"), false).await?;
                    mark(pool, id, y).await?;
                    (false, (Some(uri("y")), Some(uri("y"))))
                }
                "a marked Y older than X" => {
                    snapshot_at(pool, id, y, "ready", AFTER_PLACEMENT, &uri("y"), false).await?;
                    snapshot_at(pool, id, x, "ready", NEWER, &uri("x"), false).await?;
                    mark(pool, id, y).await?;
                    (false, (Some(uri("y")), Some(uri("x"))))
                }
                "X before the placement" => {
                    snapshot_at(pool, id, x, "ready", BEFORE_PLACEMENT, &uri("x"), false).await?;
                    (false, (None, None))
                }
                "a newer upload in flight" => {
                    snapshot_at(pool, id, x, "ready", AFTER_PLACEMENT, &uri("x"), false).await?;
                    snapshot_at(pool, id, y, "creating", NEWER, &uri("y"), false).await?;
                    (false, (Some(uri("x")), None))
                }
                "X unknown, a marked Y ready" => {
                    snapshot_at(pool, id, y, "ready", AFTER_PLACEMENT, &uri("y"), false).await?;
                    mark(pool, id, y).await?;
                    (false, (Some(uri("y")), Some(uri("y"))))
                }
                "X behind an orphaned location" => {
                    snapshot_at(pool, id, x, "ready", AFTER_PLACEMENT, &uri("x"), true).await?;
                    (false, (None, None))
                }
                "the evacuation-restore marker, a newer upload in flight" => {
                    // Held: X is ready, after the placement and unmarked,
                    // and the placement-fresh selector loads it, but a newer
                    // full snapshot still uploads and the retry selector
                    // loads nothing; the marker changes neither.
                    sqlx::query(sql!(
                        "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1"
                    ))
                    .bind(id)
                    .execute(pool)
                    .await?;
                    snapshot_at(pool, id, x, "ready", AFTER_PLACEMENT, &uri("x"), false).await?;
                    snapshot_at(pool, id, y, "creating", NEWER, &uri("y"), false).await?;
                    (false, (Some(uri("x")), None))
                }
                "X and Y unmarked, ready at the same time" => {
                    let xs = snapshot_at(pool, id, x, "ready", AFTER_PLACEMENT, &uri("x"), false)
                        .await?;
                    let ys = snapshot_at(pool, id, y, "ready", AFTER_PLACEMENT, &uri("y"), false)
                        .await?;
                    same_time(pool, ys, xs).await?;
                    // The real order can't tell them apart: either may load.
                    (false, (None, None))
                }
                "X marked, ready at the same time as an unmarked Y" => {
                    let xs = snapshot_at(pool, id, x, "ready", AFTER_PLACEMENT, &uri("x"), false)
                        .await?;
                    let ys = snapshot_at(pool, id, y, "ready", AFTER_PLACEMENT, &uri("y"), false)
                        .await?;
                    same_time(pool, ys, xs).await?;
                    mark(pool, id, x).await?;
                    // The placement-fresh selector takes the marked X; the
                    // retry window takes either.
                    (false, (Some(uri("x")), None))
                }
                "X selected, its location no storage URI" => {
                    snapshot_at(
                        pool,
                        id,
                        x,
                        "ready",
                        AFTER_PLACEMENT,
                        "s3://test-bucket/verdict/no-region",
                        false,
                    )
                    .await?;
                    mark(pool, id, x).await?;
                    (
                        false,
                        (
                            Some("s3://test-bucket/verdict/no-region".to_owned()),
                            Some("s3://test-bucket/verdict/no-region".to_owned()),
                        ),
                    )
                }
                _ => {
                    sqlx::query(sql!(
                        "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1"
                    ))
                    .bind(id)
                    .execute(pool)
                    .await?;
                    snapshot_at(pool, id, x, "ready", AFTER_PLACEMENT, &uri("x"), false).await?;
                    snapshot_at(pool, id, y, "ready", NEWER, &uri("y"), false).await?;
                    (false, (Some(uri("y")), Some(uri("y"))))
                }
            };
            if case.contains("at the same time") {
                // The fixture is a real tie: the newest ready full snapshots
                // of the sandbox are exactly X and Y, at one timestamp.
                let mut newest: Vec<Uuid> = sqlx::query_scalar(sql!(
                    "SELECT local_artifact_id FROM snapshots
                      WHERE sandbox_id = $1 AND type = 'full' AND state = 'ready'
                        AND timestamp = (SELECT MAX(timestamp) FROM snapshots
                                          WHERE sandbox_id = $1 AND type = 'full'
                                            AND state = 'ready')"
                ))
                .bind(id)
                .fetch_all(pool)
                .await?;
                newest.sort();
                let mut tied = vec![x, y];
                tied.sort();
                assert_eq!(newest, tied, "{case}: the fixture must tie X and Y");
            }
            let base = case;
            let case = format!("{case}, home {home:?}");
            let answer = verdict(pool, node, id, x).await?;
            assert_eq!(
                answer == EvacuationVerdict::Released(ReleaseReason::Durable),
                released,
                "{case}: {answer:?}"
            );
            if let EvacuationVerdict::Holds(reason) = &answer {
                assert!(reason.contains(&x.to_string()), "{case}: {reason}");
            }
            let loaded = wake_loads(pool, id).await?;
            if case.contains("at the same time") {
                // A tie: the real selection returns one of the tied rows,
                // which one unspecified; `None` in `loads` marks the
                // selector that may return either.
                for (got, want) in [(&loaded.0, &loads.0), (&loaded.1, &loads.1)] {
                    match want {
                        Some(want) => assert_eq!(got.as_ref(), Some(want), "{case}"),
                        None => assert!(
                            got.as_deref() == Some(uri("x").as_str())
                                || got.as_deref() == Some(uri("y").as_str()),
                            "{case}: {got:?}"
                        ),
                    }
                }
            } else {
                assert_eq!(loaded, loads, "{case}");
            }
            if base == "X selected, its location no storage URI" {
                let EvacuationVerdict::Holds(reason) = &answer else {
                    panic!("{case}: {answer:?}");
                };
                assert!(reason.contains("isn't a storage URI"), "{case}: {reason}");
            }
            if case.contains("at the same time") {
                let EvacuationVerdict::Holds(reason) = &answer else {
                    panic!("{case}: {answer:?}");
                };
                assert!(reason.contains("same time"), "{case}: {reason}");
            }
        }
    }
    Ok(())
}

/// A running row homed on no node, and one homed elsewhere, holds the node
/// while its only active execution is bound to no node yet: it runs nowhere
/// the control plane knows of. Once the execution is bound to another node
/// by name it has moved on; bound to the draining node, it holds. A row in
/// a transient lifecycle homed elsewhere holds without such an execution.
#[tokio::test(flavor = "current_thread")]
async fn only_an_execution_on_a_named_other_node_moves_a_running_row_on() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool, NODE_NAME).await?;
    let other = insert_node(pool, "worker-elsewhere.synthetic.internal").await?;
    let artifact = Uuid::now_v7();
    for (lifecycle, home) in [("started", None), ("restoring", Some(other))] {
        let id = insert_sandbox(pool, lifecycle, home).await?;
        assert!(
            matches!(
                verdict(pool, node, id, artifact).await?,
                EvacuationVerdict::Holds(_)
            ),
            "{lifecycle}: no execution"
        );
        insert_execution(pool, id, None).await?;
        assert!(
            matches!(
                verdict(pool, node, id, artifact).await?,
                EvacuationVerdict::Holds(_)
            ),
            "{lifecycle}: unbound"
        );
        for (name, released) in [
            (NODE_NAME, false),
            (
                "worker-elsewhere.synthetic.internal",
                lifecycle == "started" || home.is_some(),
            ),
        ] {
            sqlx::query(sql!(
                "UPDATE sandbox_k8s_executions SET k8s_node_name = $2 WHERE sandbox_id = $1"
            ))
            .bind(id)
            .bind(name)
            .execute(pool)
            .await?;
            let answer = verdict(pool, node, id, artifact).await?;
            assert_eq!(
                answer == EvacuationVerdict::Released(ReleaseReason::RunsElsewhere),
                released,
                "{lifecycle} on {name}: {answer:?}"
            );
        }
    }
    Ok(())
}

/// One read answers a whole report, in its order, a repeated entry each
/// time it is listed: a gone row is released, a held row names its
/// artifact.
#[tokio::test(flavor = "current_thread")]
async fn one_read_answers_the_whole_report_in_order() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool, NODE_NAME).await?;
    let durable = insert_sandbox(pool, "suspended", None).await?;
    let ready = Uuid::now_v7();
    snapshot_at(
        pool,
        durable,
        ready,
        "ready",
        60,
        "s3://test-bucket/verdict/ready?region=us-east-1",
        false,
    )
    .await?;
    let missing = Uuid::now_v7();
    let entry = |sandbox_id, artifact_id| ReportedEvacuation {
        sandbox_id,
        artifact_id,
    };
    let gone = entry(SandboxId::new(), Uuid::now_v7());
    let verdicts = evacuation_verdicts(
        pool,
        node,
        &[gone, entry(durable, ready), entry(durable, missing), gone],
    )
    .await?;
    assert_eq!(verdicts.len(), 4);
    assert_eq!(
        verdicts[0],
        EvacuationVerdict::Released(ReleaseReason::Gone)
    );
    assert_eq!(
        verdicts[1],
        EvacuationVerdict::Released(ReleaseReason::Durable)
    );
    assert!(
        matches!(&verdicts[2], EvacuationVerdict::Holds(reason) if reason.contains(&missing.to_string()))
    );
    assert_eq!(verdicts[3], verdicts[0]);
    assert!(evacuation_verdicts(pool, node, &[]).await?.is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn batch_verdicts_preserve_missing_duplicate_and_mismatched_reports() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool, NODE_NAME).await?;
    let id = insert_sandbox(pool, "suspended", Some(node)).await?;
    let artifact = Uuid::now_v7();
    full_snapshot(pool, id, artifact, "ready", 60).await?;
    let gone = SandboxId::new();
    let entry = |sandbox_id, artifact_id| ReportedEvacuation {
        sandbox_id,
        artifact_id,
    };
    let reports = [
        entry(id, artifact),
        entry(gone, artifact),
        entry(id, Uuid::now_v7()),
        entry(id, artifact),
    ];
    let mut tx = pool.begin().await?;
    sqlx::query(sql!(
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
    ))
    .execute(&mut *tx)
    .await?;
    let batch = evacuation_verdicts(&mut *tx, node, &reports).await?;
    assert_eq!(batch.len(), reports.len());
    assert_eq!(
        batch[0],
        EvacuationVerdict::Released(ReleaseReason::Durable)
    );
    assert_eq!(batch[1], EvacuationVerdict::Released(ReleaseReason::Gone));
    assert!(matches!(batch[2], EvacuationVerdict::Holds(_)));
    assert_eq!(batch[3], batch[0]);
    for (report, actual) in reports.into_iter().zip(batch) {
        assert_eq!(
            [actual],
            evacuation_verdicts(&mut *tx, node, &[report]).await?[..]
        );
    }
    assert!(evacuation_verdicts(&mut *tx, node, &[]).await?.is_empty());
    tx.rollback().await?;
    Ok(())
}
