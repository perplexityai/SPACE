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
use crate::restore_source::{RestoreSourceMode, RestoreSourcePlacement, select_restore_source};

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
        pin_agrees_with_history: true,
        unordered: false,
        newer_upload: false,
        claim_clock_blocked: false,
        legacy_disagrees: false,
        reported_after_placement: cell.after_placement,
        fresh_pick: cell.wake_selects.then(reported_pick),
        retry_pick: cell.wake_selects.then(reported_pick),
        reported_uris: if cell.reported_durable {
            vec![SELECTED_URI.to_owned()]
        } else {
            Vec::new()
        },
        home_k8s_name: None,
        node_k8s_name: Some(NODE_NAME.to_owned()),
        has_active_execution: false,
        volume_on_node: false,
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

/// With a bound volume on the node, every cell holds for the volume, a cell
/// the verdict releases without it among them; only the terminal cells, and
/// the cell whose lifecycle is unknown, answer as they do without it.
#[test]
fn a_bound_volume_on_the_node_holds_every_cell_that_is_not_terminal() {
    let node = NodeId::new();
    let other = NodeId::new();
    let held = EvacuationVerdict::Holds(format!(
        "{VOLUME_BOUND_HELD} (reported artifact {REPORTED})"
    ));
    let mut released_without = 0;
    for cell in cells() {
        let without = facts(node, other, &cell);
        let with = EvacuationFacts {
            volume_on_node: true,
            ..without.clone()
        };
        let before = decide(node, REPORTED, Some(&without));
        let after = decide(node, REPORTED, Some(&with));
        assert_ne!(before, held, "{cell:?}");
        if matches!(cell.lifecycle, "failed" | "deleted") || cell.lifecycle == UNKNOWN_LIFECYCLE {
            assert_eq!(after, before, "{cell:?}");
        } else {
            assert_eq!(after, held, "{cell:?}");
            released_without += usize::from(matches!(before, EvacuationVerdict::Released(_)));
        }
    }
    assert!(released_without > 0);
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
/// newest timestamp, selectors that disagree, a location a wake refuses,
/// no ready full snapshot, a capture before the placement, and no pick at
/// all. A pick of another capture holds only for why the reported
/// artifact's listed copy can't release the row: each of those reasons is
/// one change to a row whose listed copy releases it.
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
                "different captures of the same rank registered at the same time; a wake's \
                 tiebreaker cannot prove the reported artifact {REPORTED} safe to discard"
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
                 {REPORTED}, and the row is still placed for this node"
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
    const OTHER_NAME: &str = "worker-elsewhere.synthetic.internal";
    let other_pick = |artifact_id| WakePick {
        artifact_id,
        storage_uri: "s3://test-bucket/verdict/other?region=us-east-1".to_owned(),
        ..reported_pick()
    };
    // Homed on another node by another Kubernetes name, nothing of it
    // active, the reported artifact listed at a location a wake accepts,
    // and both selectors loading the same other full capture from one
    // location: the listed copy releases it.
    let copy = EvacuationFacts {
        fresh_pick: Some(other_pick(Some(OTHER_ARTIFACT))),
        retry_pick: Some(other_pick(Some(OTHER_ARTIFACT))),
        home_k8s_name: Some(OTHER_NAME.to_owned()),
        ..held("suspended", Home::Elsewhere, true, true)
    };
    for (mut facts, reason) in [
        (
            picked(Some(reported_pick()), Some(reported_pick())),
            ReleaseReason::Durable,
        ),
        (copy.clone(), ReleaseReason::ReportedCopyDurable),
    ] {
        assert_eq!(
            decide(node, REPORTED, Some(&facts)),
            EvacuationVerdict::Released(reason)
        );
        facts.legacy_disagrees = true;
        assert_eq!(
            decide(node, REPORTED, Some(&facts)),
            EvacuationVerdict::Holds(format!(
                "the legacy restore reader does not agree on the source (reported artifact {REPORTED})"
            )),
            "{reason:?}"
        );
    }
    let another = format!(
        "a wake would restore artifact {OTHER_ARTIFACT}, not the reported artifact {REPORTED}"
    );
    for (case, facts, reason) in [
        (
            "the reported artifact has no listed copy",
            EvacuationFacts {
                reported_uris: Vec::new(),
                ..copy.clone()
            },
            format!(
                "{another}, and the catalog holds no ready full copy of the reported artifact \
                 {REPORTED} at a live storage location"
            ),
        ),
        (
            "no listed location is a storage URI",
            EvacuationFacts {
                reported_uris: vec!["s3://test-bucket/verdict/no-region".to_owned()],
                ..copy.clone()
            },
            format!(
                "{another}, and no live storage location of the reported artifact {REPORTED} \
                 is a storage URI a wake accepts"
            ),
        ),
        (
            "active on the node",
            EvacuationFacts {
                active_node_id: Some(node),
                ..copy.clone()
            },
            format!("{another}, and the row is still active on this node"),
        ),
        (
            "placed for the node",
            EvacuationFacts {
                target_node_id: Some(node),
                ..copy.clone()
            },
            format!("{another}, and the row is still placed for this node"),
        ),
        (
            "no home",
            EvacuationFacts {
                active_node_id: None,
                target_node_id: None,
                ..copy.clone()
            },
            format!("{another}, and the row has no home on another node"),
        ),
        (
            "a home with no Kubernetes name",
            EvacuationFacts {
                home_k8s_name: None,
                ..copy.clone()
            },
            format!("{another}, and its home node {other} has no Kubernetes name"),
        ),
        (
            "the node with no Kubernetes name",
            EvacuationFacts {
                node_k8s_name: None,
                ..copy.clone()
            },
            format!("{another}, and this node has no Kubernetes name to tell its home from"),
        ),
        (
            "a home with the node's Kubernetes name",
            EvacuationFacts {
                home_k8s_name: Some(NODE_NAME.to_owned()),
                ..copy.clone()
            },
            format!(
                "{another}, and its home node {other} has this node's Kubernetes name \
                 {NODE_NAME}"
            ),
        ),
        (
            "an active execution",
            EvacuationFacts {
                has_active_execution: true,
                ..copy.clone()
            },
            format!("{another}, and the row has an active execution"),
        ),
        (
            "the retry selector loads nothing",
            EvacuationFacts {
                retry_pick: None,
                ..copy.clone()
            },
            format!("{another}, and the wake's selectors disagree on what to restore"),
        ),
        (
            "a pick with no artifact identity",
            EvacuationFacts {
                fresh_pick: Some(other_pick(None)),
                ..copy.clone()
            },
            format!(
                "a wake would restore a snapshot with no artifact identity, not the reported \
                 artifact {REPORTED}, and a wake would restore a snapshot with no artifact \
                 identity"
            ),
        ),
        (
            "the selectors pick different captures",
            EvacuationFacts {
                retry_pick: Some(other_pick(Some(Uuid::from_u128(0xc3)))),
                ..copy.clone()
            },
            format!("{another}, and the wake's selectors would restore different captures"),
        ),
        (
            "the picked capture isn't full",
            EvacuationFacts {
                fresh_pick: Some(WakePick {
                    artifact_kind: Some("disk".to_owned()),
                    ..other_pick(Some(OTHER_ARTIFACT))
                }),
                ..copy.clone()
            },
            format!(
                "{another}, and the capture {OTHER_ARTIFACT} a wake would restore isn't a full \
                 one"
            ),
        ),
        (
            "the selectors load it from different locations",
            EvacuationFacts {
                retry_pick: Some(WakePick {
                    storage_uri: "s3://test-bucket/verdict/elsewhere?region=us-east-1".to_owned(),
                    ..other_pick(Some(OTHER_ARTIFACT))
                }),
                ..copy.clone()
            },
            format!(
                "{another}, and the wake's selectors would load {OTHER_ARTIFACT} from different \
                 locations"
            ),
        ),
        (
            "the picked location isn't a storage URI",
            EvacuationFacts {
                fresh_pick: Some(WakePick {
                    storage_uri: "s3://test-bucket/verdict/no-region".to_owned(),
                    ..other_pick(Some(OTHER_ARTIFACT))
                }),
                retry_pick: Some(WakePick {
                    storage_uri: "s3://test-bucket/verdict/no-region".to_owned(),
                    ..other_pick(Some(OTHER_ARTIFACT))
                }),
                ..copy.clone()
            },
            format!(
                "{another}, and the location a wake would restore {OTHER_ARTIFACT} from isn't a \
                 storage URI a wake accepts"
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
    let fresh = select_restore_source(
        pool,
        id,
        RestoreSourceMode::PlacementFresh,
        RestoreSourcePlacement::Any,
    )
    .await?
    .selected()
    .map(|source| source.storage_connection_string);
    let mut tx = pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'restoring', evacuation_restore_target = NULL
          WHERE id = $1"
    ))
    .bind(id)
    .execute(&mut *tx)
    .await?;
    let retry = select_restore_source(
        &mut *tx,
        id,
        RestoreSourceMode::Retry,
        RestoreSourcePlacement::Any,
    )
    .await?
    .selected()
    .map(|source| source.storage_connection_string);
    tx.rollback().await?;
    Ok((fresh, retry))
}

/// Compare a sealed report to both production restore modes, including
/// retries of the same bytes, pins, placement, and unorderable local copies.
/// Only a row homed elsewhere with both copies proven can release a report
/// the wake doesn't load, and not when only its pin makes that capture win.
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
    let mut report = Vec::new();
    let mut expected = Vec::new();
    for case in [
        "an older generation uploads last",
        "X marked, newest",
        "X pinned before placement",
        "X pinned, newer upload in flight",
        "X deleting",
        "X without a location",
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
        // Home changes only the listed-copy exception. The pure table
        // exercises every home; vary it here when two copies compete.
        let homes = [Some(node), Some(other), None];
        let cross_homes = matches!(
            case,
            "a newer marked Y"
                | "a marked Y older than X"
                | "the evacuation-restore marker, a newer Y ready"
                | "an older generation uploads last"
                | "X pinned before placement"
                | "X marked, ready at the same time as an unmarked Y"
        );
        for &home in if cross_homes { &homes[..] } else { &homes[..1] } {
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
                "an older generation uploads last" => {
                    snapshot_at(pool, id, y, "ready", 1200, &uri("y-initial"), false).await?;
                    snapshot_at(pool, id, x, "ready", AFTER_PLACEMENT, &uri("x"), false).await?;
                    snapshot_at(pool, id, y, "ready", NEWER, &uri("y"), false).await?;
                    sqlx::query(sql!(
                        "UPDATE snapshots
                            SET generation = CASE WHEN local_artifact_id = $2 THEN 2 ELSE 1 END
                          WHERE sandbox_id = $1"
                    ))
                    .bind(id)
                    .bind(x)
                    .execute(pool)
                    .await?;
                    assert_eq!(
                        crate::restore_source::suspend_restore_storage_uri(
                            pool,
                            id,
                            SuspendRestoreSnapshot::PlacementFresh
                        )
                        .await?,
                        Some(uri("y"))
                    );
                    assert!(
                        !crate::durably_restorable(pool, id).await?,
                        "readers disagree"
                    );
                    // Neither reporting the old reader's Y nor the current
                    // reader's X is sufficient for disposal.
                    report.push(ReportedEvacuation {
                        sandbox_id: id,
                        artifact_id: y,
                    });
                    expected.push(("old reader's pick", home, x, false, false));
                    (false, (Some(uri("x")), Some(uri("x"))))
                }
                "X marked, newest"
                | "X pinned before placement"
                | "X pinned, newer upload in flight" => {
                    let age = if case == "X pinned before placement" {
                        BEFORE_PLACEMENT
                    } else {
                        AFTER_PLACEMENT
                    };
                    snapshot_at(pool, id, x, "ready", age, &uri("x"), false).await?;
                    mark(pool, id, x).await?;
                    let uploading = case == "X pinned, newer upload in flight";
                    if uploading {
                        snapshot_at(pool, id, y, "creating", NEWER, &uri("y"), false).await?;
                    }
                    // The old retry window excludes a pre-placement pin.
                    (case == "X marked, newest", (Some(uri("x")), Some(uri("x"))))
                }
                "X deleting" | "X without a location" => {
                    let state = if case == "X deleting" {
                        "deleting"
                    } else {
                        "ready"
                    };
                    let snap = full_snapshot(pool, id, x, state, AFTER_PLACEMENT).await?;
                    if state == "ready" {
                        sqlx::query(sql!(
                            "DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1"
                        ))
                        .bind(snap)
                        .execute(pool)
                        .await?;
                    }
                    (false, (None, None))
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
                    (false, (Some(uri("y")), Some(uri("y"))))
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
                    let mut newest: Vec<Uuid> = sqlx::query_scalar(sql!(
                        "SELECT local_artifact_id FROM snapshots
                          WHERE sandbox_id = $1 AND type = 'full' AND state = 'ready'
                          ORDER BY timestamp DESC FETCH FIRST 1 ROW WITH TIES"
                    ))
                    .bind(id)
                    .fetch_all(pool)
                    .await?;
                    newest.sort_unstable();
                    assert_eq!(newest, [x.min(y), x.max(y)]);
                    // The UUID tiebreak is deterministic, but does not prove
                    // which of the two captures contains the last writes.
                    let winner = if x > y { "x" } else { "y" };
                    (false, (Some(uri(winner)), Some(uri(winner))))
                }
                "X marked, ready at the same time as an unmarked Y" => {
                    let xs = snapshot_at(pool, id, x, "ready", AFTER_PLACEMENT, &uri("x"), false)
                        .await?;
                    let ys = snapshot_at(pool, id, y, "ready", AFTER_PLACEMENT, &uri("y"), false)
                        .await?;
                    same_time(pool, ys, xs).await?;
                    mark(pool, id, x).await?;
                    // A strictly newer Y would also veto release. Verify both
                    // are possible first rows for the timestamp reader.
                    let mut newest: Vec<Uuid> = sqlx::query_scalar(sql!(
                        "SELECT local_artifact_id FROM snapshots
                          WHERE sandbox_id = $1 AND type = 'full' AND state = 'ready'
                          ORDER BY timestamp DESC FETCH FIRST 1 ROW WITH TIES"
                    ))
                    .bind(id)
                    .fetch_all(pool)
                    .await?;
                    newest.sort_unstable();
                    assert_eq!(newest, [x.min(y), x.max(y)]);
                    // The old retry can pick either artifact.
                    (false, (Some(uri("x")), Some(uri("x"))))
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
            let copy_kept = home == Some(other)
                && matches!(
                    case,
                    "a newer marked Y" | "the evacuation-restore marker, a newer Y ready"
                );
            report.push(ReportedEvacuation {
                sandbox_id: id,
                artifact_id: x,
            });
            expected.push((case, home, y, released, copy_kept));
            if matches!(
                case,
                "X pinned before placement"
                    | "X pinned, newer upload in flight"
                    | "X deleting"
                    | "X without a location"
                    | "X selected, its location no storage URI"
            ) {
                assert_eq!(
                    crate::durably_restorable(pool, id).await?,
                    released,
                    "{case}"
                );
            }
            if home == Some(node) {
                assert_eq!(wake_loads(pool, id).await?, loads, "{case}");
            }
        }
    }
    let answers = evacuation_verdicts(pool, node, &report).await?;
    assert_eq!(answers.len(), expected.len());
    for ((entry, answer), (base, home, y, released, copy_kept)) in
        report.iter().zip(answers).zip(expected)
    {
        let x = entry.artifact_id;
        let case = format!("{base}, home {home:?}");
        match (released, copy_kept) {
            (true, _) => assert_eq!(
                answer,
                EvacuationVerdict::Released(ReleaseReason::Durable),
                "{case}"
            ),
            (false, true) => assert_eq!(
                answer,
                EvacuationVerdict::Released(ReleaseReason::ReportedCopyDurable),
                "{case}"
            ),
            (false, false) => assert!(
                matches!(answer, EvacuationVerdict::Holds(_)),
                "{case}: {answer:?}"
            ),
        }
        if let EvacuationVerdict::Holds(reason) = &answer {
            assert!(reason.contains(&x.to_string()), "{case}: {reason}");
        }
        if base == "a marked Y older than X" {
            // Both paths load Y. A pin alone doesn't supersede X.
            let gap = if home == Some(node) {
                "the row is still placed for this node"
            } else if home.is_some() {
                "the pin alone does not prove the reported copy superseded"
            } else {
                "the row has no home on another node"
            };
            assert_eq!(
                answer,
                EvacuationVerdict::Holds(format!(
                    "a wake would restore artifact {y}, not the reported artifact {x}, and \
                         {gap}"
                )),
                "{case}"
            );
        }
        if matches!(
            base,
            "an older generation uploads last"
                | "X pinned before placement"
                | "X marked, ready at the same time as an unmarked Y"
        ) {
            assert!(
                matches!(&answer, EvacuationVerdict::Holds(why) if why.contains("legacy restore reader")),
                "{case}: {answer:?}"
            );
        }
        if base == "X selected, its location no storage URI" {
            let EvacuationVerdict::Holds(reason) = &answer else {
                panic!("{case}: {answer:?}");
            };
            assert!(reason.contains("isn't a storage URI"), "{case}: {reason}");
        }
        if base == "X and Y unmarked, ready at the same time" {
            let EvacuationVerdict::Holds(reason) = &answer else {
                panic!("{case}: {answer:?}");
            };
            assert!(reason.contains("same time"), "{case}: {reason}");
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

/// Binds a new volume to `sandbox`, as a reserved mount leaves it: the
/// volume row names the sandbox and `node`, the node that holds its bytes,
/// and the slot row names both.
async fn bind_volume(pool: &PgPool, sandbox: SandboxId, node: NodeId) -> TestResult {
    sqlx::query(sql!(
        "WITH volume AS (
             INSERT INTO volumes (
                 id, org_id, user_id, limit_mib, bind_state, bound_sandbox_id, node_id
             ) VALUES (gen_random_uuid(), $1::UUID, $2::UUID, 1, 'attached', $3, $4)
             RETURNING id, bound_sandbox_id
         )
         INSERT INTO volume_device_slots (sandbox_id, slot, volume_id)
         SELECT bound_sandbox_id, 0, id FROM volume"
    ))
    .bind(SEED_ORG_ID)
    .bind(SEED_USER_ID)
    .bind(sandbox)
    .bind(node)
    .execute(pool)
    .await?;
    Ok(())
}

/// A running row whose execution is bound to a named other node is released,
/// also when a volume on that other node is bound to it. With a bound volume
/// whose bytes the draining node holds it holds the node, and says why. A
/// `failed` row with such a volume is released as terminal.
#[tokio::test(flavor = "current_thread")]
async fn a_bound_volume_on_the_draining_node_holds_a_row_that_runs_elsewhere() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool, NODE_NAME).await?;
    let other = insert_node(pool, "worker-elsewhere.synthetic.internal").await?;
    let artifact = Uuid::now_v7();
    let released = EvacuationVerdict::Released(ReleaseReason::RunsElsewhere);

    let control = insert_sandbox(pool, "started", Some(other)).await?;
    insert_execution(pool, control, Some("worker-elsewhere.synthetic.internal")).await?;
    bind_volume(pool, control, other).await?;
    assert_eq!(verdict(pool, node, control, artifact).await?, released);

    let bound = insert_sandbox(pool, "started", Some(other)).await?;
    insert_execution(pool, bound, Some("worker-elsewhere.synthetic.internal")).await?;
    assert_eq!(verdict(pool, node, bound, artifact).await?, released);
    bind_volume(pool, bound, node).await?;
    assert_eq!(
        verdict(pool, node, bound, artifact).await?,
        EvacuationVerdict::Holds(format!(
            "{VOLUME_BOUND_HELD} (reported artifact {artifact})"
        ))
    );

    let failed = insert_sandbox(pool, "failed", Some(node)).await?;
    bind_volume(pool, failed, node).await?;
    assert_eq!(
        verdict(pool, node, failed, artifact).await?,
        EvacuationVerdict::Released(ReleaseReason::Terminal)
    );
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

/// A node row with no Kubernetes mapping.
async fn insert_unmapped_node(pool: &PgPool) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by)
         VALUES ($1, '10.0.0.8'::INET, 'worker', $2)"
    ))
    .bind(node_id)
    .bind(SubstrateKind::Kubernetes)
    .execute(pool)
    .await?;
    Ok(node_id)
}

/// A snapshot of the row of `snapshot_type`, for `artifact` of
/// `artifact_kind`, in `state`, taken `age_secs` ago, with one location at
/// `uri`, orphaned or live.
#[allow(clippy::too_many_arguments)]
async fn snapshot_of(
    pool: &PgPool,
    id: SandboxId,
    artifact: Option<Uuid>,
    snapshot_type: &str,
    artifact_kind: Option<&str>,
    state: &str,
    age_secs: i64,
    uri: &str,
) -> TestResult<Uuid> {
    let snapshot = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id,
                                artifact_kind, artifact_origin, org_id)
         VALUES ($1, $2, $3, $4, NOW() - make_interval(secs => $5::BIGINT), $6, $7,
                 CASE WHEN $6::UUID IS NULL THEN NULL ELSE 'suspend' END, $8::UUID)"
    ))
    .bind(snapshot)
    .bind(id)
    .bind(snapshot_type)
    .bind(state)
    .bind(age_secs)
    .bind(artifact)
    .bind(artifact_kind)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    add_location(pool, snapshot, uri, false).await?;
    Ok(snapshot)
}

/// The storage location of `snapshot`, at `uri`, orphaned or live: one per
/// snapshot (`idx_snapshot_storage_locations_snapshot_id_unique`).
async fn add_location(pool: &PgPool, snapshot: Uuid, uri: &str, orphaned: bool) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
            (id, snapshot_id, storage_connection_string, org_id, orphaned_at)
         VALUES ($1, $2, $3, $4::UUID, CASE WHEN $5 THEN NOW() END)"
    ))
    .bind(Uuid::now_v7())
    .bind(snapshot)
    .bind(uri)
    .bind(SEED_ORG_ID)
    .bind(orphaned)
    .execute(pool)
    .await?;
    Ok(())
}

/// An execution of the row at `generation`, on `node_name` or on none, in
/// `state`, active or not, last updated `age_secs` ago.
async fn execution(
    pool: &PgPool,
    id: SandboxId,
    generation: i64,
    node_name: Option<&str>,
    state: &str,
    active: bool,
    age_secs: i64,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, k8s_node_name, state, active,
             updated_at)
         VALUES ($1, $2, $3, 'sandboxes', $4, $5, $6, NOW() - make_interval(secs => $7::BIGINT))"
    ))
    .bind(id)
    .bind(generation)
    .bind(format!("space-sbx-{}-g{generation}", id.as_uuid().simple()))
    .bind(node_name)
    .bind(state)
    .bind(active)
    .bind(age_secs)
    .execute(pool)
    .await?;
    Ok(())
}

/// Remove every snapshot of the row's `artifact`, its locations first.
async fn drop_artifact(pool: &PgPool, id: SandboxId, artifact: Uuid) -> TestResult {
    sqlx::query(sql!(
        "DELETE FROM snapshot_storage_locations l
          USING snapshots sn
          WHERE l.snapshot_id = sn.id AND sn.sandbox_id = $1 AND sn.local_artifact_id = $2"
    ))
    .bind(id)
    .bind(artifact)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "DELETE FROM snapshots WHERE sandbox_id = $1 AND local_artifact_id = $2"
    ))
    .bind(id)
    .bind(artifact)
    .execute(pool)
    .await?;
    Ok(())
}

/// Every column of the rows of `ids` and of their executions, snapshots and
/// locations, as text: equal before and after iff nothing wrote them.
async fn images(pool: &PgPool, ids: &[SandboxId]) -> TestResult<String> {
    let ids: Vec<Uuid> = ids.iter().map(|id| id.as_uuid()).collect();
    Ok(sqlx::query_scalar(sql!(
        "SELECT COALESCE(string_agg(image, '|' ORDER BY image), '') FROM (
             SELECT to_jsonb(s)::TEXT AS image FROM sandboxes s WHERE s.id = ANY($1)
             UNION ALL
             SELECT to_jsonb(e)::TEXT FROM sandbox_k8s_executions e WHERE e.sandbox_id = ANY($1)
             UNION ALL
             SELECT to_jsonb(sn)::TEXT FROM snapshots sn WHERE sn.sandbox_id = ANY($1)
             UNION ALL
             SELECT to_jsonb(l)::TEXT FROM snapshot_storage_locations l
               JOIN snapshots sn ON sn.id = l.snapshot_id WHERE sn.sandbox_id = ANY($1)
         ) images"
    ))
    .bind(ids)
    .fetch_one(pool)
    .await?)
}

const BEFORE_PLACEMENT: i64 = 7_200;
const AFTER_PLACEMENT: i64 = 600;
const NEWER: i64 = 300;

fn uri(name: &str) -> String {
    format!("s3://test-bucket/listed-copy/{name}?region=us-east-1")
}

/// A `suspended` row placed an hour ago, pinned to `home` and active
/// nowhere, as a suspend leaves it; the reported X ready before the
/// placement at a location of its own, and Y ready since, marked, which
/// both selectors load.
async fn copy_kept_row(pool: &PgPool, home: Option<NodeId>) -> TestResult<(SandboxId, Uuid, Uuid)> {
    let id = insert_sandbox(pool, "suspended", home).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = NULL, placement = 'unplaced' WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    let x = Uuid::now_v7();
    let y = Uuid::now_v7();
    snapshot_at(pool, id, x, "ready", BEFORE_PLACEMENT, &uri("x"), false).await?;
    snapshot_at(pool, id, y, "ready", AFTER_PLACEMENT, &uri("y"), false).await?;
    mark(pool, id, y).await?;
    Ok((id, x, y))
}

/// The listed older-copy release over real rows and both real selectors.
/// The baseline: a suspended row pinned to another node B, active nowhere,
/// no active execution, the reported X ready before the placement (so no
/// timestamp or placement rule decides it: X needn't be the newer, or even
/// fresh), and a marked Y both selectors load, is released for that reason;
/// so is the same with Y unmarked and newest, with X newer than the
/// placement but older than Y, and with X at one malformed location and,
/// retried as another snapshot of the same artifact, a valid
/// one. Nothing is written, to it or to an unlisted row of the same
/// shape. Held, each for the reason the verdict gives first: X absent; X on
/// another sandbox only; X not ready, failed, of a non-full kind or type;
/// X only behind an orphaned or a malformed location; Y tied with another
/// capture; Y without artifact identity; Y of a non-full kind;
/// Y winning only by pin; Y at a location a wake refuses; no Y at
/// all; either pointer on the draining node (a failed wake's revert leaves
/// its target there); no home; a home with no Kubernetes mapping, even with
/// an execution history naming another node; a home under the draining
/// node's name; a draining node with no name; an active execution, stale,
/// unbound or on a third node.
#[tokio::test(flavor = "current_thread")]
async fn a_listed_capture_a_wake_wont_load_releases_only_with_both_copies_proven() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool, NODE_NAME).await?;
    let other_name = "worker-elsewhere.synthetic.internal";
    let other = insert_node(pool, other_name).await?;
    let same_name = insert_node(pool, NODE_NAME).await?;
    let unmapped = insert_unmapped_node(pool).await?;
    let unnamed_draining = insert_unmapped_node(pool).await?;
    let released = || EvacuationVerdict::Released(ReleaseReason::ReportedCopyDurable);
    let mut report = Vec::new();
    let mut expected = Vec::new();
    let (unlisted, _, _) = copy_kept_row(pool, Some(other)).await?;
    for case in [
        "proven",
        "proven, Y unmarked and newest",
        "proven, X newer than the placement, older than Y",
        "proven, X at a malformed and, retried, a valid location",
        "X absent",
        "X on another sandbox only",
        "X not ready",
        "X failed",
        "X of a non-full kind",
        "X of type disk",
        "X behind an orphaned location only",
        "X behind a malformed location only",
        "Y tied",
        "Y without artifact identity",
        "Y of a non-full kind",
        "Y wins only by pin",
        "Y at a location a wake refuses",
        "no Y",
        "target on the draining node",
        "active on the draining node",
        "no home",
        "home unmapped, history elsewhere",
        "home under the draining node's name",
        "a stale active execution",
        "an unbound active execution",
        "an active execution on a third node",
    ] {
        let (id, x, y) = copy_kept_row(pool, Some(other)).await?;
        let mut loads = Some((Some(uri("y")), Some(uri("y"))));
        let expect: Result<(), &str> = match case {
            "proven" => {
                let unnamed = verdict(pool, unnamed_draining, id, x).await?;
                assert!(matches!(unnamed, EvacuationVerdict::Holds(why)
                    if why.contains("this node has no Kubernetes name") && why.contains(&x.to_string())));
                Ok(())
            }
            "proven, Y unmarked and newest" => {
                sqlx::query(sql!(
                    "UPDATE sandboxes SET current_local_artifact_id = NULL,
                            current_local_artifact_kind = NULL,
                            current_local_artifact_origin = NULL
                      WHERE id = $1"
                ))
                .bind(id)
                .execute(pool)
                .await?;
                Ok(())
            }
            "proven, X newer than the placement, older than Y" => {
                sqlx::query(sql!(
                    "UPDATE snapshots SET timestamp = NOW() - INTERVAL '1200 seconds'
                      WHERE sandbox_id = $1 AND local_artifact_id = $2"
                ))
                .bind(id)
                .bind(x)
                .execute(pool)
                .await?;
                Ok(())
            }
            "proven, X at a malformed and, retried, a valid location" => {
                sqlx::query(sql!(
                    "UPDATE snapshot_storage_locations l
                        SET storage_connection_string = 's3://test-bucket/listed-copy/no-region'
                       FROM snapshots sn
                      WHERE l.snapshot_id = sn.id AND sn.sandbox_id = $1
                        AND sn.local_artifact_id = $2"
                ))
                .bind(id)
                .bind(x)
                .execute(pool)
                .await?;
                // One location per snapshot: a retried backup of the same
                // artifact is another snapshot row, here at a valid location.
                snapshot_at(
                    pool,
                    id,
                    x,
                    "ready",
                    BEFORE_PLACEMENT,
                    &uri("x-valid"),
                    false,
                )
                .await?;
                Ok(())
            }
            "X absent" | "X on another sandbox only" => {
                drop_artifact(pool, id, x).await?;
                if case == "X on another sandbox only" {
                    let elsewhere = insert_sandbox(pool, "suspended", Some(other)).await?;
                    snapshot_at(
                        pool,
                        elsewhere,
                        x,
                        "ready",
                        AFTER_PLACEMENT,
                        &uri("x"),
                        false,
                    )
                    .await?;
                }
                Err("no ready full copy of the reported artifact")
            }
            "X not ready" | "X failed" => {
                sqlx::query(sql!(
                    "UPDATE snapshots SET state = $3 WHERE sandbox_id = $1 AND local_artifact_id = $2"
                ))
                .bind(id)
                .bind(x)
                .bind(if case == "X failed" { "failed" } else { "creating" })
                .execute(pool)
                .await?;
                Err("no ready full copy of the reported artifact")
            }
            "X of a non-full kind" | "X of type disk" => {
                drop_artifact(pool, id, x).await?;
                // Each case fails one predicate alone: a full snapshot
                // whose artifact kind is disk, or a disk snapshot whose
                // artifact kind is full.
                let (snapshot_type, artifact_kind) = if case == "X of type disk" {
                    ("disk", "full")
                } else {
                    ("full", "disk")
                };
                snapshot_of(
                    pool,
                    id,
                    Some(x),
                    snapshot_type,
                    Some(artifact_kind),
                    "ready",
                    BEFORE_PLACEMENT,
                    &uri("x"),
                )
                .await?;
                Err("no ready full copy of the reported artifact")
            }
            "X behind an orphaned location only" => {
                sqlx::query(sql!(
                    "UPDATE snapshot_storage_locations l SET orphaned_at = NOW()
                       FROM snapshots sn
                      WHERE l.snapshot_id = sn.id AND sn.sandbox_id = $1
                        AND sn.local_artifact_id = $2"
                ))
                .bind(id)
                .bind(x)
                .execute(pool)
                .await?;
                Err("no ready full copy of the reported artifact")
            }
            "X behind a malformed location only" => {
                sqlx::query(sql!(
                    "UPDATE snapshot_storage_locations l
                        SET storage_connection_string = 's3://test-bucket/listed-copy/no-region'
                       FROM snapshots sn
                      WHERE l.snapshot_id = sn.id AND sn.sandbox_id = $1
                        AND sn.local_artifact_id = $2"
                ))
                .bind(id)
                .bind(x)
                .execute(pool)
                .await?;
                Err("is a storage URI a wake accepts")
            }
            "Y tied" => {
                // The deterministic winner doesn't prove supersession.
                sqlx::query(sql!(
                    "UPDATE sandboxes SET current_local_artifact_id = NULL,
                            current_local_artifact_kind = NULL,
                            current_local_artifact_origin = NULL
                      WHERE id = $1"
                ))
                .bind(id)
                .execute(pool)
                .await?;
                let ys: Uuid = sqlx::query_scalar(sql!(
                    "SELECT id FROM snapshots WHERE sandbox_id = $1 AND local_artifact_id = $2"
                ))
                .bind(id)
                .bind(y)
                .fetch_one(pool)
                .await?;
                let zs = snapshot_at(
                    pool,
                    id,
                    Uuid::now_v7(),
                    "ready",
                    AFTER_PLACEMENT,
                    &uri("z"),
                    false,
                )
                .await?;
                same_time(pool, zs, ys).await?;
                loads = None;
                Err("same time")
            }
            "Y without artifact identity" | "Y of a non-full kind" => {
                sqlx::query(sql!(
                    "UPDATE sandboxes SET current_local_artifact_id = NULL,
                            current_local_artifact_kind = NULL,
                            current_local_artifact_origin = NULL
                      WHERE id = $1"
                ))
                .bind(id)
                .execute(pool)
                .await?;
                let (artifact, kind) = if case == "Y of a non-full kind" {
                    (Some(Uuid::now_v7()), Some("disk"))
                } else {
                    (None, None)
                };
                snapshot_of(pool, id, artifact, "full", kind, "ready", NEWER, &uri("w")).await?;
                loads = Some((Some(uri("w")), Some(uri("w"))));
                Err(if case == "Y of a non-full kind" {
                    "isn't a full one"
                } else {
                    "no artifact identity"
                })
            }
            "Y wins only by pin" => {
                snapshot_at(pool, id, Uuid::now_v7(), "ready", NEWER, &uri("w"), false).await?;
                Err("pin alone")
            }
            "Y at a location a wake refuses" => {
                sqlx::query(sql!(
                    "UPDATE snapshot_storage_locations l
                        SET storage_connection_string = 's3://test-bucket/listed-copy/y-no-region'
                       FROM snapshots sn
                      WHERE l.snapshot_id = sn.id AND sn.sandbox_id = $1
                        AND sn.local_artifact_id = $2"
                ))
                .bind(id)
                .bind(y)
                .execute(pool)
                .await?;
                loads = Some((
                    Some("s3://test-bucket/listed-copy/y-no-region".to_owned()),
                    Some("s3://test-bucket/listed-copy/y-no-region".to_owned()),
                ));
                Err("isn't a storage URI a wake accepts")
            }
            "no Y" => {
                drop_artifact(pool, id, y).await?;
                loads = Some((None, None));
                Err("before the row's last placement")
            }
            "target on the draining node" => {
                sqlx::query(sql!(
                    "UPDATE sandboxes SET target_node_id = $2 WHERE id = $1"
                ))
                .bind(id)
                .bind(node)
                .execute(pool)
                .await?;
                Err("still placed for this node")
            }
            "active on the draining node" => {
                sqlx::query(sql!(
                    "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
                ))
                .bind(id)
                .bind(node)
                .execute(pool)
                .await?;
                Err("still active on this node")
            }
            "no home" => {
                sqlx::query(sql!(
                    "UPDATE sandboxes SET target_node_id = NULL WHERE id = $1"
                ))
                .bind(id)
                .execute(pool)
                .await?;
                Err("no home on another node")
            }
            "home unmapped, history elsewhere" => {
                sqlx::query(sql!(
                    "UPDATE sandboxes SET target_node_id = $2 WHERE id = $1"
                ))
                .bind(id)
                .bind(unmapped)
                .execute(pool)
                .await?;
                execution(pool, id, 1, Some(other_name), "suspended", false, 3_600).await?;
                Err("has no Kubernetes name")
            }
            "home under the draining node's name" => {
                sqlx::query(sql!(
                    "UPDATE sandboxes SET target_node_id = $2 WHERE id = $1"
                ))
                .bind(id)
                .bind(same_name)
                .execute(pool)
                .await?;
                Err("has this node's Kubernetes name")
            }
            "a stale active execution" => {
                execution(pool, id, 1, Some(other_name), "suspended", true, 86_400).await?;
                Err("an active execution")
            }
            "an unbound active execution" => {
                execution(pool, id, 1, None, "creating", true, 0).await?;
                Err("an active execution")
            }
            _ => {
                execution(
                    pool,
                    id,
                    1,
                    Some("worker-third.synthetic.internal"),
                    "running",
                    true,
                    0,
                )
                .await?;
                Err("an active execution")
            }
        };
        report.push(ReportedEvacuation {
            sandbox_id: id,
            artifact_id: x,
        });
        expected.push((case, expect));
        // Cases changing only the reported copy, home or execution
        // reuse the proven row's wake. Recheck changed winners.
        if let Some(loads) = loads
            && (case.starts_with("proven") || case.starts_with('Y') || case == "no Y")
        {
            assert_eq!(wake_loads(pool, id).await?, loads, "{case}");
        }
    }
    let mut ids: Vec<_> = report.iter().map(|entry| entry.sandbox_id).collect();
    ids.push(unlisted);
    let before = images(pool, &ids).await?;
    let answers = evacuation_verdicts(pool, node, &report).await?;
    assert_eq!(answers.len(), expected.len());
    assert_eq!(images(pool, &ids).await?, before, "nothing written");
    for ((entry, answer), (case, expect)) in report.iter().zip(answers).zip(expected) {
        let x = entry.artifact_id;
        match expect {
            Ok(()) => assert_eq!(answer, released(), "{case}"),
            Err(why) => {
                let EvacuationVerdict::Holds(reason) = &answer else {
                    panic!("{case}: {answer:?}");
                };
                assert!(reason.contains(why), "{case}: {reason}");
                assert!(reason.contains(&x.to_string()), "{case}: {reason}");
            }
        }
    }
    Ok(())
}

/// A user wake's restore claim of the row, as the API takes it, in the
/// caller's transaction: whether it claimed.
async fn claim(conn: &mut sqlx::PgConnection, id: SandboxId) -> TestResult<bool> {
    Ok(
        crate::restore_lease::claim_user_restore(&mut *conn, id, 300, Uuid::now_v7(), 120, None)
            .await?
            .is_some(),
    )
}

/// The row's pointers, placement, placement clock and marker.
type Placed = (
    Option<NodeId>,
    Option<NodeId>,
    String,
    Option<String>,
    Option<Uuid>,
);

async fn placement(pool: &PgPool, id: SandboxId) -> TestResult<Placed> {
    Ok(sqlx::query_as(sql!(
        "SELECT active_node_id, target_node_id, placement, placement_changed_at::TEXT,
                current_local_artifact_id
           FROM sandboxes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// Every execution row of the sandbox, as text.
async fn executions(pool: &PgPool, id: SandboxId) -> TestResult<String> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT COALESCE(string_agg(to_jsonb(e)::TEXT, '|' ORDER BY e.generation), '')
           FROM sandbox_k8s_executions e WHERE e.sandbox_id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// A user wake racing the listed older-copy verdict, on its own connection
/// and transaction, ordered by its commit, not by time. A wake whose claim
/// committed before the verdict leaves the row `restoring`: it holds. A
/// claim still open while the verdict reads (its row lock held) neither
/// blocks the verdict nor is seen by it: the verdict, reading the committed
/// `suspended` row, releases, and the claim then commits on a row the
/// verdict didn't write, its pointers, placement, clock, marker and
/// execution history as they were; the next verdict holds.
#[tokio::test(flavor = "current_thread")]
async fn a_user_wake_racing_the_listed_copy_verdict() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool, NODE_NAME).await?;
    let other_name = "worker-elsewhere.synthetic.internal";
    let other = insert_node(pool, other_name).await?;

    let (committed, x, _) = copy_kept_row(pool, Some(other)).await?;
    execution(
        pool,
        committed,
        1,
        Some(other_name),
        "suspended",
        false,
        3_600,
    )
    .await?;
    let mut wake = pool.begin().await?;
    assert!(claim(&mut wake, committed).await?, "the claim");
    wake.commit().await?;
    let EvacuationVerdict::Holds(reason) = verdict(pool, node, committed, x).await? else {
        panic!("a committed wake holds the node");
    };
    assert!(reason.contains("restoring"), "{reason}");

    let (racing, x, _) = copy_kept_row(pool, Some(other)).await?;
    execution(pool, racing, 1, Some(other_name), "suspended", false, 3_600).await?;
    let placed_before = placement(pool, racing).await?;
    let executions_before = executions(pool, racing).await?;
    let mut wake = pool.begin().await?;
    assert!(claim(&mut wake, racing).await?, "the claim");
    // The claim holds the row's lock, uncommitted: the verdict, on another
    // connection, neither waits for it nor sees it.
    let mut reader = pool.acquire().await?;
    sqlx::query(sql!("SET lock_timeout = '1s'"))
        .execute(&mut *reader)
        .await?;
    let answer = evacuation_verdicts(
        &mut *reader,
        node,
        &[ReportedEvacuation {
            sandbox_id: racing,
            artifact_id: x,
        }],
    )
    .await?;
    sqlx::query(sql!("RESET lock_timeout"))
        .execute(&mut *reader)
        .await?;
    drop(reader);
    assert_eq!(
        answer,
        [EvacuationVerdict::Released(
            ReleaseReason::ReportedCopyDurable
        )]
    );
    wake.commit().await?;
    assert_eq!(
        placement(pool, racing).await?,
        placed_before,
        "the verdict moved nothing"
    );
    assert_eq!(
        executions(pool, racing).await?,
        executions_before,
        "nor retired anything"
    );
    let lifecycle: String =
        sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(racing)
            .fetch_one(pool)
            .await?;
    assert_eq!(lifecycle, "restoring", "the claim's own write");
    assert!(matches!(
        verdict(pool, node, racing, x).await?,
        EvacuationVerdict::Holds(_)
    ));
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
