//! Stored-lifecycle matrix for the drained-node terminator's mark-lost, run
//! through [`NodeDbStore`] (which claims before it flips) against a row and
//! node that satisfy every other guard, so the stored lifecycle is the only
//! variable. The node drain give-ups of the same shape are swept through
//! their sink in node drain's `lifecycle_writer_tests`.
//!
//! The expected table is written out rather than derived from the statement.
//! The other guards are pinned at the query level in
//! `inflight_upload_terminate_gate_tests`.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{pg_test_db, publish_ready_disk_artifact};
use pplx_space_node_model::NodeRole;
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::debug_reads::record;
use pplx_space_sandbox_store::test_support::stored_lifecycle_matrix;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId, SnapshotState};
use pplx_space_snapshot_store::upload::finalize_attempt;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::*;
use crate::lifecycle_writer_test_support::{
    ExecutionSeed, SandboxSeed, bounded, insert_execution, insert_node, insert_sandbox,
};

/// The kube uid every node here registers and the mark-lost binds.
const NODE_UID: &str = "uid-synthetic";

/// `A`: the mark-lost moves the row to `failed`; `.`: it refuses and the row
/// keeps its lifecycle. The statement compares the lifecycle exactly, so
/// neither non-canonical value is claimed.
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
    "suspended         A",
    "stopping          .",
    "stopped           A",
    "deleting          .",
    "checkpointing     .",
    "quarantined       .",
    "failed            .",
    "deleted           .",
    "bogus             .",
    "_Suspended_       .",
];

/// A `drained` `k8s` worker registered under [`NODE_UID`].
async fn insert_drained_node(pool: &PgPool) -> TestResult<NodeId> {
    let node_id = insert_node(pool, Some(PHASE_DRAINED), None).await?;
    let mut tx = pool.begin().await?;
    register_k8s_node(
        &mut *tx,
        K8sNodeRegistration {
            node_id,
            name: "ip-10-0-0-99.synthetic.internal",
            uid: NODE_UID,
            role: NodeRole::Worker,
            address: None,
            state: "registered",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    Ok(node_id)
}

async fn lifecycle_of(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<String> {
    Ok(record(pool, sandbox_id)
        .await?
        .ok_or("the sandbox row is gone")?
        .lifecycle)
}

#[tokio::test(flavor = "current_thread")]
async fn drained_node_mark_lost_fails_only_suspended_rows() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let ev = ResidencyEvidence::default();
    let store = NodeDbStore::with_fail_gone_node_stopped_residents(pool.clone(), ev, true);

    let mut mismatches = Vec::new();
    for (stored, [(_, fails)]) in stored_lifecycle_matrix(["mark_lost"], EXPECTED) {
        let fails = fails.applies();
        // An hour-old unmarked `k8s` row in `stored`, active and targeted on
        // its own drained node, with no snapshot.
        let node_id = insert_drained_node(pool).await?;
        let sandbox_id = SandboxId::new();
        insert_sandbox(
            pool,
            sandbox_id,
            &SandboxSeed::new(stored, "k8s").on_node(node_id),
        )
        .await?;

        let flipped = store
            .mark_unrecoverable_sandboxes_lost(node_id, Some(NODE_UID.to_owned()))
            .await?
            .contains(&sandbox_id);

        let row = record(pool, sandbox_id)
            .await?
            .ok_or("the sandbox row is gone")?;
        let exp_lc = if fails { "failed" } else { stored };
        let exp_pl = if fails || stored == "created" {
            "unplaced"
        } else {
            "on_node"
        };
        if flipped != fails || row.lifecycle != exp_lc || row.placement != exp_pl {
            mismatches.push(format!(
                "from {stored}: reported {flipped}, row now {}/{}",
                row.lifecycle, row.placement
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn mark_lost_converges_created_and_unbacked_stopped_residents_for_reap() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let ev = ResidencyEvidence::NodeCensusAware;
    let store_default = NodeDbStore::new(pool.clone(), ev);
    let (waiter_pool, waiter_pid) =
        crate::lifecycle_writer_test_support::single_backend_pool(&db).await?;
    let store_fail = NodeDbStore::with_fail_gone_node_stopped_residents(waiter_pool, ev, true);
    let node_id = insert_drained_node(pool).await?;

    let [created, ms, dur_sp, sup_sp, full_dead, cross_dead, full_fin] =
        std::array::from_fn(|_| SandboxId::new());
    let on = |lc| SandboxSeed::new(lc, "k8s").on_node(node_id);
    insert_sandbox(pool, created, &on("created")).await?;
    for id in [dur_sp, sup_sp, full_dead, cross_dead, full_fin] {
        insert_sandbox(pool, id, &on("stopped")).await?;
    }
    insert_sandbox(pool, ms, &on("stopped").marked("stopped")).await?;
    insert_execution(pool, created, ExecutionSeed::RUNNING).await?;
    publish_ready_disk_artifact(pool, dur_sp, LocalArtifactId::new(), "s3://b/d.disk").await?;
    crate::lifecycle_writer_test_support::insert_snapshot(pool, sup_sp, "ready", -60).await?;
    crate::lifecycle_writer_test_support::pin_local_artifact(pool, sup_sp).await?;
    let q_age = (DEAD_UPLOAD_SETTLE.as_secs() + 60).cast_signed();
    let (qa, other_node) = (LocalArtifactId::new(), NodeId::new());
    let [qu, fu_dead, fu_cross_dead, fu_fin] = std::array::from_fn(|_| SnapshotId::new());
    let up_sbx = [ms, full_dead, cross_dead, full_fin];
    let up_ids = [qu, fu_dead, fu_cross_dead, fu_fin];
    let up_src = [node_id, node_id, other_node, other_node];
    sqlx::query(sql!("WITH u AS (UPDATE sandboxes SET current_local_artifact_id = $3, current_local_artifact_kind = 'disk', current_local_artifact_origin = 'stop' WHERE id IN ($1[1], $1[3], $1[4])), ins AS (INSERT INTO snapshots (id, sandbox_id, type, state, source_node_id, local_artifact_id, artifact_kind, artifact_origin, timestamp) SELECT u_id, s_id, CASE WHEN ord = 1 THEN 'disk' ELSE 'full' END, 'creating', src, CASE WHEN ord = 1 THEN $3 WHEN ord >= 3 THEN space_uuid_v7() END, CASE WHEN ord = 1 THEN 'disk' WHEN ord >= 3 THEN 'full' END, CASE WHEN ord = 1 THEN 'stop' WHEN ord >= 3 THEN 'suspend' END, NOW() - make_interval(secs => $5::BIGINT) FROM UNNEST($2::uuid[], $1::uuid[], $4::uuid[]) WITH ORDINALITY AS t(u_id, s_id, src, ord)) INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string) VALUES ($2[4], 's3://b/f.full')"))
        .bind(&up_sbx[..]).bind(&up_ids[..]).bind(qa).bind(&up_src[..]).bind(q_age).execute(pool).await?;

    let uid = Some(NODE_UID.to_owned());
    let refused = |snap, n| {
        OrphanDeleteOutcome::Refused(OrphanDeleteRefusal {
            snapshot_blockers: snap,
            active_residents: n,
            ..Default::default()
        })
    };
    let check_reap =
        async |s: &NodeDbStore| s.delete_drained_node_if_orphan(node_id, uid.clone()).await;
    assert_eq!(check_reap(&store_default).await?, refused(1, 7));
    assert!(
        store_default
            .mark_unrecoverable_sandboxes_lost(node_id, uid.clone())
            .await?
            .is_empty()
    );
    assert_eq!(check_reap(&store_default).await?, refused(1, 6));
    let mut tx_fin = pool.begin().await?;
    let fin_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *tx_fin)
        .await?;
    let rdy = SnapshotState::Ready;
    assert!(
        finalize_attempt(&mut *tx_fin, fu_fin, rdy, None, None)
            .await?
            .is_some()
    );
    let release_fin = bounded(async {
        crate::lifecycle_writer_test_support::wait_until_blocked(pool, waiter_pid, fin_pid).await?;
        Ok(tx_fin.commit().await?)
    });
    let mark_fut = store_fail.mark_unrecoverable_sandboxes_lost(node_id, uid.clone());
    let (lost_ids, release_res) = tokio::join!(mark_fut, release_fin);
    release_res?;
    let (mut flipped, mut exp_flipped) = (lost_ids?, vec![ms, full_dead, cross_dead]);
    flipped.sort();
    exp_flipped.sort();
    assert_eq!(flipped, exp_flipped);
    for id in [fu_dead, fu_cross_dead] {
        assert!(finalize_attempt(pool, id, rdy, None, None).await?.is_none());
    }
    assert_eq!(check_reap(&store_fail).await?, refused(0, 3));

    let post: (String, String, String, bool, String) = sqlx::query_as(sql!("SELECT s.lifecycle, s.placement, e.state, e.active, (SELECT state FROM snapshots WHERE id = $2) FROM sandboxes s JOIN sandbox_k8s_executions e ON e.sandbox_id = s.id AND e.generation = 1 WHERE s.id = $1")).bind(created).bind(qu).fetch_one(pool).await?;
    assert_eq!(
        (&*post.0, &*post.1, &*post.2, post.3, &*post.4),
        ("created", "unplaced", "forgotten", false, "failed")
    );
    for id in [dur_sp, sup_sp, full_fin] {
        let r = record(pool, id).await?.ok_or("the sandbox row is gone")?;
        assert_eq!(
            (&*r.lifecycle, r.active_node_id),
            ("stopped", Some(node_id))
        );
    }
    sqlx::query(sql!("UPDATE sandboxes SET lifecycle = 'deleted', placement = 'unplaced', active_node_id = NULL WHERE id = ANY($1)")).bind(&[dur_sp, sup_sp, full_fin][..]).execute(pool).await?;
    assert_eq!(check_reap(&store_fail).await?, OrphanDeleteOutcome::Deleted);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn resident_mark_lost_failure_preserves_committed_suspended_ids_and_errors_when_empty()
-> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let ev = ResidencyEvidence::default();
    let store = NodeDbStore::with_fail_gone_node_stopped_residents(pool.clone(), ev, true);
    let node_id = insert_drained_node(pool).await?;

    let (suspended, stopped) = (SandboxId::new(), SandboxId::new());
    for (id, lc) in [(suspended, "suspended"), (stopped, "stopped")] {
        insert_sandbox(pool, id, &SandboxSeed::new(lc, "k8s").on_node(node_id)).await?;
    }
    sqlx::raw_sql("CREATE FUNCTION fail_stopped_mark_lost() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic resident mark_lost failure'; END; $$; CREATE TRIGGER trg_fail_stopped_mark_lost BEFORE UPDATE ON sandboxes FOR EACH ROW WHEN (OLD.lifecycle = 'stopped') EXECUTE FUNCTION fail_stopped_mark_lost();").execute(pool).await?;

    let uid = Some(NODE_UID.to_owned());
    let mark = || store.mark_unrecoverable_sandboxes_lost(node_id, uid.clone());
    assert_eq!(mark().await?, vec![suspended]);
    assert_eq!(lifecycle_of(pool, suspended).await?, "failed");
    assert_eq!(lifecycle_of(pool, stopped).await?, "stopped");
    mark().await.unwrap_err();
    sqlx::raw_sql("DROP TRIGGER trg_fail_stopped_mark_lost ON sandboxes; DROP FUNCTION fail_stopped_mark_lost();").execute(pool).await?;
    assert_eq!(mark().await?, vec![stopped]);
    assert_eq!(lifecycle_of(pool, stopped).await?, "failed");
    Ok(())
}
