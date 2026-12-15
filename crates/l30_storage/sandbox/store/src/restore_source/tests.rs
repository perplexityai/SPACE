//! [`select_restore_source`] against Postgres across all four
//! [`RestoreSourceMode`]s and [`RestoreSourcePlacement`]s.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::RestoreSourceMode::{self, NewestFull, NodeLookup, PlacementFresh, Retry};
use super::{
    RestoreSourcePlacement, RestoreSourceSelection, SuspendRestoreSnapshot, disk_pin_node_name,
    select_restore_source, suspend_restore_storage_uri, unordered_restore_source_message,
};
use crate::action_stamp::{
    ActionStamp, StartSubstrate, stamp_action_lifecycle, stamp_started_after_start,
};
use crate::drain_terminate::evacuation_verdict::{
    EvacuationVerdict, ReleaseReason, ReportedEvacuation, evacuation_verdicts,
};
use crate::drain_terminate::{node_references, pin_repair::repair_pins};
use crate::durably_restorable;
use crate::restore_lease::claim_user_restore;

struct H<'a>(&'a PgPool);

impl H<'_> {
    async fn sb(&self, lc: &str, lcm: Option<i32>, plm: Option<i32>) -> TestResult<SandboxId> {
        let id = SandboxId::new();
        sqlx::query(sql!(
            "INSERT INTO sandboxes (id, user_id, org_id, lifecycle, network_policy_generation, lifecycle_changed_at, placement_changed_at)
             VALUES ($1, $2::UUID, $3::UUID, $4, 1, COALESCE(NOW() - make_interval(mins => $5::INT), NOW()), NOW() - make_interval(mins => $6::INT))"
        ))
        .bind(id)
        .bind(SEED_USER_ID)
        .bind(SEED_ORG_ID)
        .bind(lc)
        .bind(lcm)
        .bind(plm)
        .execute(self.0)
        .await?;
        Ok(id)
    }

    async fn bk(
        &self,
        sb: SandboxId,
        (art, o, st, g, m): (Option<Uuid>, &str, &str, Option<i64>, i32),
    ) -> TestResult<SnapshotId> {
        let id = SnapshotId::new();
        sqlx::query(sql!(
            "WITH s AS (
                 INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind, artifact_origin, artifact_snapshot_name, generation, org_id)
                 VALUES ($1, $2, 'full', $3, NOW() - make_interval(mins => $4::INT), $5, CASE WHEN $5::UUID IS NOT NULL THEN 'full' END, CASE WHEN $5::UUID IS NOT NULL THEN $6 END, CASE WHEN $5::UUID IS NOT NULL AND $6 = 'snapshot' THEN 'named' END, $7, $8) RETURNING id
             ) INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id) SELECT id, $9, $8 FROM s"
        ))
        .bind(id)
        .bind(sb)
        .bind(st)
        .bind(m)
        .bind(art)
        .bind(o)
        .bind(g)
        .bind(SEED_ORG_ID)
        .bind(format!("s3://test-bucket/{id}?region=us-east-1"))
        .execute(self.0)
        .await?;
        Ok(id)
    }

    async fn rd(&self, sb: SandboxId, art: Uuid, g: Option<i64>, m: i32) -> TestResult<SnapshotId> {
        self.bk(sb, (Some(art), "suspend", "ready", g, m)).await
    }

    async fn pin(&self, sb: SandboxId, art: Uuid) -> TestResult {
        sqlx::query(sql!(
            "UPDATE sandboxes SET current_local_artifact_id = $2, current_local_artifact_kind = 'full', current_local_artifact_origin = 'suspend' WHERE id = $1"
        ))
        .bind(sb)
        .bind(art)
        .execute(self.0)
        .await?;
        Ok(())
    }

    async fn kubernetes(&self, sb: SandboxId) -> TestResult {
        sqlx::query(sql!("UPDATE sandboxes SET managed_by = $2 WHERE id = $1"))
            .bind(sb)
            .bind(SubstrateKind::Kubernetes)
            .execute(self.0)
            .await?;
        Ok(())
    }

    async fn sel(&self, sb: SandboxId, mode: RestoreSourceMode) -> TestResult<Option<SnapshotId>> {
        let got = select_restore_source(self.0, sb, mode, RestoreSourcePlacement::Any).await?;
        Ok(got.selected().map(|s| s.snapshot_id))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn capture_generation_unordered_refusal_and_named_exclusion_across_modes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let h = H(&db.pool);
    assert_eq!(
        RestoreSourceMode::or_retry(PlacementFresh, false),
        PlacementFresh
    );
    assert_eq!(RestoreSourceMode::or_retry(PlacementFresh, true), Retry);

    let sb = h.sb("restoring", Some(5), Some(60)).await?;
    let [a5, a6] = [Uuid::now_v7(), Uuid::now_v7()];
    h.rd(sb, a5, Some(5), 40).await?;
    let g6 = h.rd(sb, a6, Some(6), 30).await?;
    let late = h.rd(sb, a5, Some(5), 20).await?;
    // Direct already selected by capture generation. Only a Kubernetes
    // rollback would retry the late backup of generation five.
    assert_eq!(
        suspend_restore_storage_uri(h.0, sb, SuspendRestoreSnapshot::RestoreRetrySource).await?,
        Some(format!("s3://test-bucket/{late}?region=us-east-1"))
    );
    assert!(durably_restorable(h.0, sb).await?);
    h.kubernetes(sb).await?;
    assert!(!durably_restorable(h.0, sb).await?);
    h.bk(sb, (Some(Uuid::now_v7()), "snapshot", "ready", None, 10))
        .await?;
    for mode in [PlacementFresh, NewestFull, Retry, NodeLookup] {
        assert_eq!(h.sel(sb, mode).await?, Some(g6), "{mode:?}");
    }

    // A release through either a sealed report or its locked pin repair
    // must leave the claimed sandbox recoverable without this node.
    let node = NodeId::new();
    insert_ready_worker_node(h.0, node).await?;
    let mut report = Vec::new();
    let mut cases = Vec::new();
    for (exec_mins, later_g, pinned, want_unord) in [
        (None, None, false, true),
        (Some(35_i32), Some(6_i64), false, true),
        (Some(25_i32), Some(6_i64), false, false),
        (None, None, true, false),
    ] {
        let csb = h.sb("suspended", Some(5), Some(50)).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET target_node_id = $2, managed_by = $3 WHERE id = $1"
        ))
        .bind(csb)
        .bind(node)
        .bind(SubstrateKind::Kubernetes)
        .execute(h.0)
        .await?;
        let [s_art, u_art] = [Uuid::now_v7(), Uuid::now_v7()];
        h.rd(csb, s_art, Some(5), 40).await?;
        let mut want_id = h.rd(csb, u_art, None, 30).await?;
        if let Some(m) = exec_mins {
            sqlx::query(sql!(
                "INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, state, active, created_at)
                 VALUES ($1, 6, $3, 'ns', 'terminated', FALSE, NOW() - make_interval(mins => $2::INT))"
            ))
            .bind(csb)
            .bind(m)
            .bind(format!("p6-{csb}"))
            .execute(h.0)
            .await?;
        }
        if let Some(g) = later_g {
            want_id = h.rd(csb, Uuid::now_v7(), Some(g), 15).await?;
        }
        if pinned {
            h.pin(csb, u_art).await?;
        }
        report.push(ReportedEvacuation {
            sandbox_id: csb,
            artifact_id: u_art,
        });
        let durable = durably_restorable(h.0, csb).await?;
        cases.push((csb, want_id, pinned, want_unord, durable));
    }
    let verdicts = evacuation_verdicts(h.0, node, &report).await?;
    assert_eq!(verdicts.len(), cases.len());
    let ids: Vec<_> = report.iter().map(|r| r.sandbox_id).collect();
    let listed = report
        .iter()
        .map(|r| (r.sandbox_id, r.artifact_id))
        .collect();
    let mut tx = h.0.begin().await?;
    sqlx::query(sql!("SELECT id FROM nodes WHERE id = $1 FOR UPDATE"))
        .bind(node)
        .fetch_one(&mut *tx)
        .await?;
    let repair = repair_pins(&mut *tx, node, None, &ids, &listed, 30).await?;
    tx.commit().await?;
    let references = node_references(h.0, node, None, 5).await?;
    for ((csb, want_id, pinned, want_unord, durable), verdict) in cases.into_iter().zip(verdicts) {
        assert!(
            claim_user_restore(h.0, csb, 60, Uuid::now_v7(), 30, None)
                .await?
                .is_some()
        );
        for mode in [PlacementFresh, NewestFull, Retry, NodeLookup] {
            let res = select_restore_source(h.0, csb, mode, RestoreSourcePlacement::Any).await?;
            if want_unord {
                assert_eq!(res, RestoreSourceSelection::Unordered, "{mode:?}");
                assert!(unordered_restore_source_message(csb).contains(&csb.to_string()));
            } else {
                assert_eq!(
                    res.selected().map(|s| s.snapshot_id),
                    Some(want_id),
                    "{mode:?}"
                );
            }
        }
        let retry_durable = durably_restorable(h.0, csb).await?;
        assert_eq!((durable, retry_durable), (!want_unord, !want_unord));
        // Only the pin makes the reported unversioned capture the winner.
        if pinned {
            assert_eq!(verdict, EvacuationVerdict::Released(ReleaseReason::Durable));
            assert_eq!(repair.released, [csb]);
        } else {
            assert!(matches!(verdict, EvacuationVerdict::Holds(_)));
            assert!(!repair.released.contains(&csb));
            if want_unord {
                assert!(
                    repair
                        .held
                        .iter()
                        .any(|(id, why)| *id == csb && why.contains("unordered"))
                );
            }
        }
        assert_eq!(references.target.contains(&csb), !pinned);
    }

    // A failed attempt cannot win selection, but its raw timestamp can
    // prevent the claim the report and the locked repair are counting on.
    for (same_pin, future_placement) in [(false, false), (true, false), (false, true)] {
        let id = h.sb("suspended", Some(5), Some(30)).await?;
        let pin = Uuid::now_v7();
        let ready = h.rd(id, pin, Some(5), 1).await?;
        h.pin(id, pin).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET target_node_id = $2, managed_by = $3,
                    placement_changed_at = CASE WHEN $4 THEN NOW() + INTERVAL '1 minute'
                                                ELSE placement_changed_at END
              WHERE id = $1"
        ))
        .bind(id)
        .bind(node)
        .bind(SubstrateKind::Kubernetes)
        .bind(future_placement)
        .execute(h.0)
        .await?;
        let failed = if same_pin { pin } else { Uuid::now_v7() };
        h.bk(id, (Some(failed), "suspend", "failed", Some(5), -1))
            .await?;
        assert_eq!(h.sel(id, PlacementFresh).await?, Some(ready));
        let report = ReportedEvacuation {
            sandbox_id: id,
            artifact_id: pin,
        };
        let verdict = evacuation_verdicts(h.0, node, &[report]).await?;
        let mut tx = h.0.begin().await?;
        sqlx::query(sql!("SELECT id FROM nodes WHERE id = $1 FOR UPDATE"))
            .bind(node)
            .fetch_one(&mut *tx)
            .await?;
        let batch = repair_pins(&mut *tx, node, None, &[id], &[(id, pin)].into(), 30).await?;
        tx.rollback().await?;
        let blocked = same_pin || future_placement;
        assert_eq!(durably_restorable(h.0, id).await?, !blocked);
        if blocked {
            assert!(
                matches!(verdict.as_slice(), [EvacuationVerdict::Holds(why)] if why.contains("clock"))
            );
            assert!(batch.released.is_empty());
            assert!(
                matches!(batch.held.as_slice(), [(held, why)] if *held == id && why.contains("clock"))
            );
        } else {
            assert_eq!(
                verdict,
                [EvacuationVerdict::Released(ReleaseReason::Durable)]
            );
            assert_eq!(batch.released, [id]);
        }
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn freshness_inflight_retry_window_node_lookup_and_placement_filters() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let h = H(&db.pool);

    let pre_sb = h.sb("suspended", Some(10), Some(20)).await?;
    let pre_art = Uuid::now_v7();
    h.rd(pre_sb, pre_art, Some(5), 30).await?;
    let pre_reup = h.rd(pre_sb, pre_art, Some(5), 15).await?;
    assert_eq!(h.sel(pre_sb, PlacementFresh).await?, None);
    assert_eq!(h.sel(pre_sb, NewestFull).await?, Some(pre_reup));
    let named = h.sb("suspended", Some(10), Some(20)).await?;
    let named_art = Uuid::now_v7();
    h.bk(named, (Some(named_art), "snapshot", "ready", Some(5), 15))
        .await?;
    assert_eq!(h.sel(named, PlacementFresh).await?, None);
    for (sandbox_id, artifact_id) in [(pre_sb, pre_art), (named, named_art)] {
        let report = ReportedEvacuation {
            sandbox_id,
            artifact_id,
        };
        let verdict = evacuation_verdicts(h.0, NodeId::new(), &[report]).await?;
        assert!(matches!(verdict.as_slice(), [EvacuationVerdict::Holds(_)]));
        assert!(!durably_restorable(h.0, sandbox_id).await?);
    }
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'started' WHERE id = $1"
    ))
    .bind(pre_sb)
    .execute(h.0)
    .await?;
    assert_eq!(h.sel(pre_sb, NodeLookup).await?, Some(pre_reup));

    // The restore places its pod after the capture. Its claim is over
    // when a former host checks the full pin that activation preserved.
    let [na, nb] = [NodeId::new(), NodeId::new()];
    insert_ready_worker_node(h.0, na).await?;
    insert_ready_worker_node(h.0, nb).await?;
    for lifecycle in ["started", "paused"] {
        let sb = h.sb("suspended", Some(5), None).await?;
        h.kubernetes(sb).await?;
        let pin = Uuid::now_v7();
        let ready = h.rd(sb, pin, Some(5), 30).await?;
        h.pin(sb, pin).await?;
        assert!(
            claim_user_restore(h.0, sb, 60, Uuid::now_v7(), 30, None)
                .await?
                .is_some()
        );
        let mut tx = h.0.begin().await?;
        assert!(crate::row_locks::lock_exists(&mut *tx, sb).await?);
        crate::wake::record_pod_node_placement(&mut *tx, sb, nb).await?;
        tx.commit().await?;
        // A later named backup is outside the actual claim. After recovery
        // it would be inside the next claim and win only the legacy retry.
        let named = h
            .bk(sb, (Some(Uuid::now_v7()), "snapshot", "ready", Some(6), 0))
            .await?;
        assert_eq!(h.sel(sb, Retry).await?, Some(ready));
        assert!(durably_restorable(h.0, sb).await?, "real claim cutoff");
        assert!(stamp_started_after_start(h.0, sb, StartSubstrate::ClaimsRestoring).await?);
        if lifecycle == "paused" {
            assert!(stamp_action_lifecycle(h.0, sb, ActionStamp::Pause).await?);
        }
        let placed = RestoreSourcePlacement::PlacedOn(&[nb]);
        let lookup = select_restore_source(h.0, sb, NodeLookup, placed).await?;
        assert_eq!(
            lookup.selected().map(|s| s.snapshot_id),
            Some(ready),
            "{lifecycle}"
        );
        assert!(
            !durably_restorable(h.0, sb).await?,
            "{lifecycle} with a later named full backup"
        );
        // Direct already retried by capture order on the same history.
        let mut tx = h.0.begin().await?;
        sqlx::query(sql!("UPDATE sandboxes SET managed_by = $2 WHERE id = $1"))
            .bind(sb)
            .bind(SubstrateKind::Space)
            .execute(&mut *tx)
            .await?;
        assert!(
            durably_restorable(&mut *tx, sb).await?,
            "Direct {lifecycle}"
        );
        tx.rollback().await?;
        sqlx::query(sql!(
            "WITH removed AS (DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1)
             DELETE FROM snapshots WHERE id = $1"
        ))
        .bind(named)
        .execute(h.0)
        .await?;
        assert!(
            durably_restorable(h.0, sb).await?,
            "{lifecycle} with a full pin captured before placement"
        );
        // Lost-runtime recovery clears placement before the fresh claim.
        let mut tx = h.0.begin().await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET placement_changed_at = NOW() + INTERVAL '1 minute' WHERE id = $1"
        ))
        .bind(sb)
        .execute(&mut *tx)
        .await?;
        assert!(durably_restorable(&mut *tx, sb).await?, "{lifecycle}");
        tx.rollback().await?;
        for mode in [PlacementFresh, NewestFull, Retry] {
            assert_eq!(
                select_restore_source(h.0, sb, mode, RestoreSourcePlacement::Any).await?,
                RestoreSourceSelection::Unavailable,
                "{lifecycle} {mode:?}"
            );
        }
        sqlx::query(sql!(
            "UPDATE sandboxes SET current_local_artifact_id = NULL,
                    current_local_artifact_kind = NULL, current_local_artifact_origin = NULL
              WHERE id = $1"
        ))
        .bind(sb)
        .execute(h.0)
        .await?;
        assert!(
            !durably_restorable(h.0, sb).await?,
            "{lifecycle} without a pin"
        );
        sqlx::query(sql!(
            "UPDATE sandboxes SET current_local_artifact_id = $2,
                    current_local_artifact_kind = 'disk', current_local_artifact_origin = 'stop'
              WHERE id = $1"
        ))
        .bind(sb)
        .bind(Uuid::now_v7())
        .execute(h.0)
        .await?;
        assert!(
            !durably_restorable(h.0, sb).await?,
            "{lifecycle} with a disk pin"
        );
        h.pin(sb, Uuid::now_v7()).await?;
        assert!(
            !durably_restorable(h.0, sb).await?,
            "{lifecycle} with only another artifact backed"
        );
        h.pin(sb, pin).await?;
        // Two backup attempts of the pin at different locations tie for
        // the timestamp reader. Roll back the tie before testing uploads.
        let another = h.rd(sb, pin, Some(5), 20).await?;
        let mut tx = h.0.begin().await?;
        sqlx::query(sql!(
            "UPDATE snapshots SET timestamp = (SELECT timestamp FROM snapshots WHERE id = $1)
              WHERE id = $2"
        ))
        .bind(ready)
        .bind(another)
        .execute(&mut *tx)
        .await?;
        assert!(
            !durably_restorable(&mut *tx, sb).await?,
            "{lifecycle} with tied locations"
        );
        tx.rollback().await?;
        assert!(
            durably_restorable(h.0, sb).await?,
            "{lifecycle} after a backup retry"
        );
        h.bk(
            sb,
            (Some(Uuid::now_v7()), "suspend", "creating", Some(6), 10),
        )
        .await?;
        assert!(
            !durably_restorable(h.0, sb).await?,
            "{lifecycle} with a newer upload"
        );
    }

    for (fg, pf_ok, nf_ok) in [(6_i64, true, false), (7, false, false)] {
        let sb = h.sb("suspended", Some(5), Some(30)).await?;
        let r = h.rd(sb, Uuid::now_v7(), Some(6), 20).await?;
        h.bk(
            sb,
            (Some(Uuid::now_v7()), "suspend", "failed", Some(fg), 10),
        )
        .await?;
        assert_eq!(h.sel(sb, PlacementFresh).await?, pf_ok.then_some(r));
        assert_eq!(h.sel(sb, NewestFull).await?, nf_ok.then_some(r));
    }

    let blk = h.sb("restoring", Some(10), Some(50)).await?;
    h.rd(blk, Uuid::now_v7(), Some(5), 30).await?;
    h.bk(blk, (None, "suspend", "failed", None, 20)).await?;
    assert_eq!(h.sel(blk, Retry).await?, None);

    let rsb = h.sb("restoring", Some(15), Some(50)).await?;
    let [w_art, p_art] = [Uuid::now_v7(), Uuid::now_v7()];
    h.bk(rsb, (Some(w_art), "suspend", "creating", Some(5), 25))
        .await?;
    let post_reup = h.rd(rsb, w_art, Some(5), 5).await?;
    h.rd(rsb, p_art, Some(6), 4).await?;
    h.pin(rsb, p_art).await?;
    assert_eq!(h.sel(rsb, Retry).await?, None);
    assert_eq!(h.sel(rsb, NodeLookup).await?, Some(post_reup));
    assert!(!durably_restorable(h.0, rsb).await?, "node-only fallback");
    sqlx::query(sql!(
        "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1"
    ))
    .bind(rsb)
    .execute(h.0)
    .await?;
    assert!(h.sel(rsb, NewestFull).await?.is_some());
    assert!(
        !durably_restorable(h.0, rsb).await?,
        "the evacuation still has no pre-claim source"
    );

    let psb = h.sb("suspended", Some(5), None).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2 WHERE id = $1"
    ))
    .bind(psb)
    .bind(na)
    .execute(h.0)
    .await?;
    h.rd(psb, Uuid::now_v7(), Some(5), 30).await?;
    h.rd(psb, Uuid::now_v7(), None, 20).await?;
    for (n, want) in [
        (na, RestoreSourceSelection::Unordered),
        (nb, RestoreSourceSelection::Unavailable),
    ] {
        let p = RestoreSourcePlacement::PlacedOn(std::slice::from_ref(&n));
        assert_eq!(
            select_restore_source(h.0, psb, PlacementFresh, p).await?,
            want
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn disk_pin_node_name_returns_only_untargeted_or_self_targeted_active_node() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let h = H(&db.pool);
    let [node_a, node_b] = [NodeId::new(), NodeId::new()];
    insert_ready_worker_node(h.0, node_a).await?;
    insert_ready_worker_node(h.0, node_b).await?;
    sqlx::query(sql!(
        "UPDATE node_k8s SET k8s_node_name = 'k8s-node-a' WHERE node_id = $1"
    ))
    .bind(node_a)
    .execute(h.0)
    .await?;
    sqlx::query(sql!("DELETE FROM node_k8s WHERE node_id = $1"))
        .bind(node_b)
        .execute(h.0)
        .await?;

    let sb = h.sb("stopped", None, None).await?;
    assert_eq!(disk_pin_node_name(h.0, sb).await?, None);

    for (active, target, want) in [
        (Some(node_a), None, Some("k8s-node-a")),
        (Some(node_a), Some(node_a), Some("k8s-node-a")),
        (Some(node_a), Some(node_b), None),
        (Some(node_b), None, None),
    ] {
        sqlx::query(sql!(
            "UPDATE sandboxes SET active_node_id = $2, target_node_id = $3 WHERE id = $1"
        ))
        .bind(sb)
        .bind(active)
        .bind(target)
        .execute(h.0)
        .await?;
        assert_eq!(
            disk_pin_node_name(h.0, sb).await?.as_deref(),
            want,
            "active={active:?} target={target:?}"
        );
    }
    assert_eq!(disk_pin_node_name(h.0, SandboxId::new()).await?, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn retry_window_fences_pre_relocation_reuploads_and_preserves_markerless_after_post_claim_pin()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let h = H(&db.pool);

    // A later attempt can first supply the pin's generation after claim.
    // Both readers still pick its original backup. Disposal must compare
    // the earlier-registered upload of generation two against the whole history.
    for (initial, later, durable) in [
        (None, Some(1), false),
        (Some(1), Some(1), false),
        (None, Some(3), true),
        (None, None, true),
    ] {
        let id = h.sb("suspended", Some(5), Some(30)).await?;
        h.kubernetes(id).await?;
        h.bk(
            id,
            (Some(Uuid::now_v7()), "suspend", "creating", Some(2), 20),
        )
        .await?;
        let pin = Uuid::now_v7();
        let ready = h.rd(id, pin, initial, 10).await?;
        h.pin(id, pin).await?;
        assert!(
            claim_user_restore(h.0, id, 60, Uuid::now_v7(), 30, None)
                .await?
                .is_some()
        );
        h.bk(id, (Some(pin), "suspend", "creating", later, 0))
            .await?;
        assert_eq!(h.sel(id, Retry).await?, Some(ready));
        assert_eq!(
            suspend_restore_storage_uri(h.0, id, SuspendRestoreSnapshot::RestoreRetrySource)
                .await?,
            Some(format!("s3://test-bucket/{ready}?region=us-east-1"))
        );
        assert_eq!(
            durably_restorable(h.0, id).await?,
            durable,
            "{initial:?} -> {later:?}"
        );
    }

    // A failed restore branch can publish a perfectly good backup of the
    // wrong bytes. It cannot cover a lost or unreadable pre-claim source.
    let retry = h.sb("restoring", Some(10), Some(30)).await?;
    h.kubernetes(retry).await?;
    let a = h.rd(retry, Uuid::now_v7(), Some(1), 20).await?;
    let post_claim = Uuid::now_v7();
    let b = h.rd(retry, post_claim, Some(2), 5).await?;
    h.pin(retry, post_claim).await?;
    for (mode, expected) in [
        (Retry, a),
        (NodeLookup, a),
        (PlacementFresh, b),
        (NewestFull, b),
    ] {
        assert_eq!(h.sel(retry, mode).await?, Some(expected), "{mode:?}");
    }
    assert_eq!(
        suspend_restore_storage_uri(h.0, retry, SuspendRestoreSnapshot::RestoreRetrySource).await?,
        Some(format!("s3://test-bucket/{a}?region=us-east-1"))
    );
    assert!(durably_restorable(h.0, retry).await?);
    sqlx::query(sql!(
        "UPDATE snapshot_storage_locations SET storage_connection_string = 'invalid' WHERE snapshot_id = $1"
    ))
    .bind(a)
    .execute(h.0)
    .await?;
    assert!(
        !durably_restorable(h.0, retry).await?,
        "retry still needs A, not B"
    );

    // 1. Pre-relocation capture (first registered at -30m) re-uploaded after
    //    relocation (-20m) and before restore claim (-10m) must stay fenced
    //    out of both `Retry` and `NodeLookup`, while a capture first
    //    registered after relocation (-15m) is admitted.
    let reloc_sb = h.sb("restoring", Some(10), Some(20)).await?;
    let pre_art = Uuid::now_v7();
    let _pre_first = h
        .bk(reloc_sb, (Some(pre_art), "suspend", "failed", Some(1), 30))
        .await?;
    let _pre_reupload = h.rd(reloc_sb, pre_art, Some(1), 12).await?;
    for mode in [Retry, NodeLookup] {
        assert_eq!(
            h.sel(reloc_sb, mode).await?,
            None,
            "pre-relocation re-upload must be fenced in {mode:?}"
        );
    }
    let post_art = Uuid::now_v7();
    let post_snap = h.rd(reloc_sb, post_art, Some(2), 15).await?;
    for mode in [Retry, NodeLookup] {
        assert_eq!(
            h.sel(reloc_sb, mode).await?,
            Some(post_snap),
            "post-relocation capture must be admitted in {mode:?}"
        );
    }

    // 2. A markerless pre-claim suspend snapshot remains eligible on `Retry`
    //    and `NodeLookup` when `current_local_artifact_id` is proved to belong
    //    to a post-claim execution (failed restore branch).
    let markerless_sb = h.sb("restoring", Some(10), Some(30)).await?;
    let legacy = h
        .bk(markerless_sb, (None, "suspend", "ready", None, 20))
        .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, state, active, created_at)
         VALUES ($1, 2, $2, 'ns', 'terminated', FALSE, NOW() - INTERVAL '5 minutes')"
    ))
    .bind(markerless_sb)
    .bind(format!("p2-{markerless_sb}"))
    .execute(h.0)
    .await?;
    let post_claim_art = Uuid::now_v7();
    let _post_claim_snap = h.rd(markerless_sb, post_claim_art, Some(2), 2).await?;
    h.pin(markerless_sb, post_claim_art).await?;
    for mode in [Retry, NodeLookup] {
        assert_eq!(
            h.sel(markerless_sb, mode).await?,
            Some(legacy),
            "{mode:?}: post-claim execution pin must not hide pre-claim markerless snapshot"
        );
    }

    // 3. When `current_local_artifact_id` has only a late first backup
    //    registration after the claim with no post-claim execution proof (e.g.
    //    a pre-claim pin whose upload started late), or no backup row at all,
    //    stale markerless snapshots stay excluded.
    let late_backup_sb = h.sb("restoring", Some(10), Some(30)).await?;
    let _stale_legacy = h
        .bk(late_backup_sb, (None, "suspend", "ready", None, 20))
        .await?;
    let pre_pin_art = Uuid::now_v7();
    let _late_first = h
        .bk(
            late_backup_sb,
            (Some(pre_pin_art), "suspend", "creating", Some(1), 2),
        )
        .await?;
    h.pin(late_backup_sb, pre_pin_art).await?;
    for mode in [Retry, NodeLookup] {
        assert_eq!(
            h.sel(late_backup_sb, mode).await?,
            None,
            "{mode:?}: late backup of pre-claim pin must not fall back to markerless snapshot"
        );
    }

    let unuploaded_sb = h.sb("restoring", Some(10), Some(30)).await?;
    let _legacy2 = h
        .bk(unuploaded_sb, (None, "suspend", "ready", None, 20))
        .await?;
    h.pin(unuploaded_sb, Uuid::now_v7()).await?;
    assert_eq!(
        h.sel(unuploaded_sb, Retry).await?,
        None,
        "un-uploaded pre-claim pin must not fall back to markerless snapshot"
    );

    Ok(())
}
