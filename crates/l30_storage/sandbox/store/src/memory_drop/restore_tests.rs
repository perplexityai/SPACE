use std::time::Duration;

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::{Value, json};
use time::OffsetDateTime;
use uuid::Uuid;

use super::super::{
    MemoryDropCandidate, MemoryDropRefusal, commit,
    coverage::{MemoryDropCoverageGroup, MemoryDropEndpointPolicy, coverage_groups},
    dropped,
    restore::{
        RestoreDropRefusal, candidate_for_restore, commit_for_restore, full_pinned_artifact_id,
        lock_candidate_for_restore, park_unplaced_restore_as_suspended, refusal_for_restore,
        renew_for_restore,
    },
};
use super::{Fixture, TTL, insert_node, insert_snapshot_in, seal_row, storage_uri};

macro_rules! exec {
    ($pool:expr, $stmt:literal $(, $arg:expr)* $(,)?) => {
        sqlx::query(sql!($stmt))$(.bind($arg))*.execute($pool).await?
    };
}

type Pool = sqlx::PgPool;
type ArtId = LocalArtifactId;
type Cand = MemoryDropCandidate;
type Group = MemoryDropCoverageGroup;
type LeaseRow = (String, Option<String>, Option<Uuid>, Option<OffsetDateTime>);

async fn insert_with_meta(pool: &Pool, meta: &Value) -> TestResult<Fixture> {
    let f = Fixture::insert(pool).await?;
    exec! { pool, "UPDATE snapshots SET execution_metadata = $2 WHERE id = $1", f.snapshot_id, meta };
    Ok(f)
}

async fn set_pin(p: &Pool, id: SandboxId, lc: &str, ko: Option<(ArtId, &str, &str)>) -> TestResult {
    let (a, k, o) = ko.map_or((None, None, None), |(a, k, o)| (Some(a), Some(k), Some(o)));
    exec! { p, "UPDATE sandboxes SET lifecycle = $2, current_local_artifact_id = $3, current_local_artifact_kind = $4, current_local_artifact_origin = $5 WHERE id = $1", id, lc, a, k, o };
    Ok(())
}

async fn set_full_pin(p: &Pool, id: SandboxId, lc: &str, art: ArtId) -> TestResult {
    set_pin(p, id, lc, Some((art, "full", "suspend"))).await
}

async fn insert_ready_disk_stop(p: &Pool, id: SandboxId) -> TestResult<(ArtId, Uuid)> {
    let (art, snap) = (ArtId::new(), Uuid::now_v7());
    exec! { p, "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind, artifact_origin, org_id) VALUES ($1, $2, 'disk', 'ready', NOW(), $3, 'disk', 'stop', $4::UUID)", snap, id, art, SEED_ORG_ID };
    exec! { p, "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string) VALUES ($1, $2)", snap, storage_uri(id, pplx_space_snapshot_model::SnapshotId::from_uuid(snap)) };
    Ok((art, snap))
}

async fn commit_tx(p: &Pool, id: SandboxId, tok: Uuid, c: &Cand, art: ArtId) -> TestResult<bool> {
    let mut tx = p.begin().await?;
    let ok = commit_for_restore(&mut tx, id, tok, c, art).await?;
    tx.commit().await?;
    Ok(ok)
}

async fn claim_restore(p: &Pool, id: SandboxId) -> Uuid {
    let (tok, res) = (Uuid::now_v7(), crate::restore_lease::claim_user_restore);
    res(p, id, 300, tok, 60, None).await.unwrap().unwrap();
    tok
}

async fn lease_state(pool: &Pool, id: SandboxId) -> Result<LeaseRow, sqlx::Error> {
    let q = sql!(
        "SELECT lifecycle, current_local_artifact_kind, restore_lease_token, restore_lease_expires_at FROM sandboxes WHERE id = $1"
    );
    sqlx::query_as(q).bind(id).fetch_one(pool).await
}

fn group_for<'a>(gs: &'a [Group], m: &Value) -> &'a Group {
    gs.iter()
        .find(|g| g.execution_metadata.as_ref() == Some(m))
        .unwrap()
}

fn flags(g: &Group) -> (bool, bool, bool) {
    let gone = g.unplaced_on_gone_node;
    (gone, g.needs_droppable_pin, g.droppable_pin)
}

#[tokio::test]
async fn restore_drop_lifecycle_lease_guards_and_unplaced_park() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (p, other) = (&db.pool, Uuid::now_v7());
    let f = Fixture::insert(p).await?;
    let (id, lost) = (f.sandbox_id, Some(RestoreDropRefusal::LostLease));
    assert_eq!(full_pinned_artifact_id(p, id).await?, Some(f.artifact_id));
    assert_eq!(refusal_for_restore(p, id, other).await?, lost);
    let (tok, mut ltx) = (claim_restore(p, id).await, p.begin().await?);
    let locked = lock_candidate_for_restore(&mut ltx, id, tok).await?;
    ltx.commit().await?;
    let mut rr_tx = p.begin().await?;
    exec! { &mut *rr_tx, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ" };
    lock_candidate_for_restore(&mut rr_tx, id, tok)
        .await
        .unwrap_err();
    rr_tx.rollback().await?;
    let cand = candidate_for_restore(p, id, tok).await?.expect("cand");
    assert_eq!(locked.as_ref(), Some(&cand));
    assert_eq!(cand.pinned_artifact_id, f.artifact_id);
    assert_eq!(refusal_for_restore(p, id, tok).await?, None);
    assert_eq!(refusal_for_restore(p, id, other).await?, lost);

    let before = lease_state(p, id).await?.3.expect("live lease");
    assert!(renew_for_restore(p, id, tok, Duration::from_secs(60)).await?);
    assert_eq!(lease_state(p, id).await?.3, Some(before));
    assert!(renew_for_restore(p, id, tok, Duration::from_secs(600)).await?);
    assert!(lease_state(p, id).await?.3.unwrap() > before);

    let (disk_art, disk_snap) = insert_ready_disk_stop(p, id).await?;
    exec! { p, "UPDATE sandboxes SET restore_lease_expires_at = NOW() - INTERVAL '1 second' WHERE id = $1", id };
    assert!(!renew_for_restore(p, id, tok, Duration::from_secs(60)).await?);
    assert!(!commit_tx(p, id, tok, &cand, disk_art).await? && !dropped(p, id).await?);
    let (lc, kind, _, _) = lease_state(p, id).await?;
    assert_eq!((lc.as_str(), kind.as_deref()), ("restoring", Some("full")));

    exec! { p, "UPDATE sandboxes SET restore_lease_expires_at = NOW() + INTERVAL '5 minutes' WHERE id = $1", id };
    assert!(!commit_tx(p, id, other, &cand, disk_art).await?);
    assert!(!commit_tx(p, id, tok, &cand, ArtId::new()).await?);
    exec! { p, "UPDATE snapshot_storage_locations SET orphaned_at = NOW() WHERE snapshot_id = $1", disk_snap };
    assert!(!commit_tx(p, id, tok, &cand, disk_art).await?);
    exec! { p, "UPDATE snapshot_storage_locations SET orphaned_at = NULL WHERE snapshot_id = $1", disk_snap };
    assert!(
        commit_tx(p, id, tok, &cand, disk_art).await?
            && full_pinned_artifact_id(p, id).await?.is_none()
    );
    assert!(dropped(p, id).await?);
    let dropped_err = Some(RestoreDropRefusal::AlreadyDropped);
    assert_eq!(refusal_for_restore(p, id, tok).await?, dropped_err);
    let (lc, kind, ltok, _) = lease_state(p, id).await?;
    assert_eq!((lc.as_str(), kind.as_deref()), ("suspended", Some("disk")));
    assert_eq!(ltok, None);

    let (parked, mut ptx) = (Fixture::insert(p).await?, p.begin().await?);
    let park_tok = claim_restore(p, parked.sandbox_id).await;
    assert!(!park_unplaced_restore_as_suspended(&mut ptx, parked.sandbox_id, other).await?);
    assert!(park_unplaced_restore_as_suspended(&mut ptx, parked.sandbox_id, park_tok).await?);
    ptx.commit().await?;
    let (p_lc, _, p_tok, p_exp) = lease_state(p, parked.sandbox_id).await?;
    assert_eq!((p_lc.as_str(), p_tok, p_exp), ("suspended", None, None));

    let enc = Fixture::insert(p).await?;
    exec! { p, "UPDATE sandboxes SET volume_encryption = TRUE, content_hash = 'sha256:enc' WHERE id = $1", enc.sandbox_id };
    let enc_tok = claim_restore(p, enc.sandbox_id).await;
    assert_eq!(refusal_for_restore(p, enc.sandbox_id, enc_tok).await?, None);
    let enc_cand = candidate_for_restore(p, enc.sandbox_id, enc_tok)
        .await?
        .expect("encrypted restore candidate");
    assert!(enc_cand.volume_encryption);
    assert_eq!(enc_cand.sandbox_content_hash.as_deref(), Some("sha256:enc"));
    let (enc_disk, _) = insert_ready_disk_stop(p, enc.sandbox_id).await?;
    let mut bad_enc = enc_cand.clone();
    bad_enc.volume_encryption = false;
    assert!(!commit_tx(p, enc.sandbox_id, enc_tok, &bad_enc, enc_disk).await?);
    let mut bad_hash = enc_cand.clone();
    bad_hash.sandbox_content_hash = Some("sha256:other".to_owned());
    assert!(!commit_tx(p, enc.sandbox_id, enc_tok, &bad_hash, enc_disk).await?);
    assert!(commit_tx(p, enc.sandbox_id, enc_tok, &enc_cand, enc_disk).await?);
    assert!(dropped(p, enc.sandbox_id).await?);
    Ok(())
}

#[tokio::test]
async fn coverage_groups_classify_placement_encryption_lifecycle_and_dropped_rows() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (p, def) = (&db.pool, MemoryDropEndpointPolicy::DefaultEndpoints);
    let (e0, e1) = (json!({"environment": "e0"}), json!({"environment": "e1"}));
    let _covered = insert_with_meta(p, &e0).await?;
    let node_held = insert_with_meta(p, &e0).await?;
    insert_node(p, node_held.target_node_id, "worker-live-e0").await?;
    let enc_e0 = insert_with_meta(p, &e0).await?;
    let enc_e1 = insert_with_meta(p, &e1).await?;
    insert_node(p, enc_e1.target_node_id, "worker-live-e1").await?;
    exec! { p, "UPDATE sandboxes SET volume_encryption = TRUE WHERE id = ANY($1)", vec![enc_e0.sandbox_id.as_uuid(), enc_e1.sandbox_id.as_uuid()] };
    let drop_row = insert_with_meta(p, &e0).await?;
    let sum = |gs: Vec<Group>| gs.iter().map(|g| g.sandboxes).sum::<u64>();
    let (before, dtok) = (sum(coverage_groups(p, def).await?), Uuid::now_v7());
    let dcand = seal_row(p, drop_row.sandbox_id, dtok, TTL).await?.unwrap();
    assert!(commit(p, drop_row.sandbox_id, dtok, &dcand, ArtId::new()).await?);
    assert_eq!(sum(coverage_groups(p, def).await?) + 1, before);
    let (stopped_up, stopped_e0) = (Fixture::insert(p).await?, Fixture::insert(p).await?);
    let (up_disk, stop_node) = (ArtId::new(), NodeId::new());
    insert_node(p, stop_node, "worker-stop-obs").await?;
    for sbx in [stopped_up.sandbox_id, stopped_e0.sandbox_id] {
        exec! { p, "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status, execution_metadata) VALUES ($1, $2, 'stopped', $3)", sbx, stop_node, &e0 };
    }
    exec! { p, "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind, artifact_origin, execution_metadata, org_id) VALUES ($1, $2, 'disk', 'ready', NOW(), $3, 'disk', 'stop', $4, $5::UUID)", Uuid::now_v7(), stopped_up.sandbox_id, up_disk, &e1, SEED_ORG_ID };
    let stop_pin = Some((up_disk, "disk", "stop"));
    set_pin(p, stopped_up.sandbox_id, "stopped", stop_pin).await?;
    set_pin(p, stopped_e0.sandbox_id, "stopped", None).await?;
    let (sh, bad_art) = (insert_with_meta(p, &e0).await?, ArtId::new());
    set_pin(p, sh.sandbox_id, "suspended", None).await?;
    exec! { p, "UPDATE sandboxes SET placement_changed_at = NULL WHERE id = $1", sh.sandbox_id };
    let bad_e1 = insert_snapshot_in(p, sh.sandbox_id, bad_art, "1 second", "failed").await?;
    exec! { p, "UPDATE snapshots SET execution_metadata = $2 WHERE id = $1", bad_e1, &e1 };
    let f_ok = insert_with_meta(p, &e0).await?;
    let f_bad = insert_with_meta(p, &e0).await?;
    set_full_pin(p, f_ok.sandbox_id, "failed", f_ok.artifact_id).await?;
    set_full_pin(p, f_bad.sandbox_id, "failed", ArtId::new()).await?;

    let gs = coverage_groups(p, def).await?;
    let count_for = |m: &Value| -> u64 {
        gs.iter()
            .filter(|g| g.execution_metadata.as_ref() == Some(m))
            .map(|g| g.sandboxes)
            .sum()
    };
    assert_eq!((count_for(&e0), count_for(&e1)), (7, 2));
    for (gone, enc, needs, drop_pin, n) in [
        (true, false, true, true, 2_u64),
        (true, false, true, false, 2),
        (false, false, true, true, 1),
        (false, false, false, false, 1),
        (true, true, true, true, 1),
    ] {
        assert!(gs.iter().any(|g| {
            let (gn, nd) = (g.unplaced_on_gone_node, g.needs_droppable_pin);
            let k = (gn, g.encrypted, nd, g.sandboxes);
            g.execution_metadata.as_ref() == Some(&e0)
                && g.kubernetes
                && k == (gone, enc, needs, n)
                && (!needs || g.droppable_pin == drop_pin)
        }));
    }
    Ok(())
}

#[tokio::test]
async fn coverage_and_restore_drop_enforce_lease_clocks_uri_policies_and_pin_invariants()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (p, act_m, pre_m, post_m) = (&db.pool, json!({"e": 1}), json!({"e": 2}), json!({"e": 3}));
    let active = insert_with_meta(p, &act_m).await?;
    claim_restore(p, active.sandbox_id).await;

    let (ow, ow_art) = (insert_with_meta(p, &pre_m).await?, ArtId::new());
    let (ow_id, ow_tok) = (ow.sandbox_id, claim_restore(p, ow.sandbox_id).await);
    let ow_snap = insert_snapshot_in(p, ow_id, ow_art, "-5 seconds", "ready").await?;
    exec! { p, "UPDATE snapshots SET execution_metadata = $2 WHERE id = $1", ow_snap, &post_m };
    set_full_pin(p, ow_id, "restoring", ow_art).await?;
    assert_eq!(candidate_for_restore(p, ow_id, ow_tok).await?, None);
    let no_copy = Some(RestoreDropRefusal::Refused(
        MemoryDropRefusal::NoDurableCopy,
    ));
    assert_eq!(refusal_for_restore(p, ow_id, ow_tok).await?, no_copy);
    let synth = MemoryDropCandidate {
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        pinned_artifact_id: ow_art,
        full_snapshot_id: ow_snap,
        storage_connection_string: storage_uri(ow.sandbox_id, ow_snap),
        volume_encryption: false,
        sandbox_content_hash: None,
        snapshot_content_hash: None,
    };
    let (ow_disk, _) = insert_ready_disk_stop(p, ow.sandbox_id).await?;
    assert!(!commit_tx(p, ow.sandbox_id, ow_tok, &synth, ow_disk).await?);
    exec! { p, "UPDATE sandboxes SET restore_lease_expires_at = NOW() - INTERVAL '1 second' WHERE id = $1", ow.sandbox_id };

    let uri_m = json!({"e": 4});
    let uf = insert_with_meta(p, &uri_m).await?;
    let (sid, snap_id) = (uf.sandbox_id, uf.snapshot_id);
    let pfx = format!("s3://test-bucket/suspend_snapshots/00/{sid}/{snap_id}");
    use MemoryDropEndpointPolicy as Pol;
    let policies = [
        Pol::DefaultEndpoints,
        Pol::AllowHttpsOverrides,
        Pol::AllowPlaintextEndpoints,
    ];
    let u_leg = "s3://test-bucket/legacy-prefix?region=us-east-1".to_owned();
    let u_https = format!("{pfx}?region=us-east-1&endpoint=https://s3.example.test");
    let u_http = format!("{pfx}?region=us-east-1&endpoint=http://s3.example.test:7070");
    for (uri, wants) in [
        (u_leg, [false; 3]),
        (format!("{pfx}?path_style=trueregion=us-east-1"), [false; 3]),
        (u_https, [false, true, true]),
        (u_http, [false, false, true]),
    ] {
        exec! { p, "UPDATE snapshot_storage_locations SET storage_connection_string = $2 WHERE snapshot_id = $1", snap_id, &uri };
        for (pol, want) in policies.into_iter().zip(wants) {
            let gs = coverage_groups(p, pol).await?;
            assert_eq!(group_for(&gs, &uri_m).droppable_pin, want);
        }
    }

    let pre_meta = Fixture::insert(p).await?;
    exec! { p, "UPDATE snapshots SET execution_metadata = NULL, runtime = 'firecracker', runtime_version = '1.7.0', state_format_name = 'firecracker-snapshot', state_format_version = '1' WHERE id = $1", pre_meta.snapshot_id };
    let (unrec, live_node) = (Fixture::insert(p).await?, NodeId::new());
    insert_node(p, live_node, "worker-exec-less-obs").await?;
    set_pin(p, unrec.sandbox_id, "started", None).await?;
    exec! { p, "UPDATE sandboxes SET placement = 'placed', target_node_id = $2 WHERE id = $1", unrec.sandbox_id, live_node };
    exec! { p, "DELETE FROM snapshot_storage_locations WHERE snapshot_id = $1", unrec.snapshot_id };
    exec! { p, "DELETE FROM snapshots WHERE sandbox_id = $1", unrec.sandbox_id };
    exec! { p, "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status, runtime) VALUES ($1, $2, 'started', 'firecracker')", unrec.sandbox_id, live_node };
    let stop_m =
        json!({"environment": {"runtime": "firecracker"}, "guest_kernel_release": "6.1-s"});
    let stop_ev = insert_with_meta(p, &stop_m).await?;
    exec! { p, "UPDATE snapshots SET type = 'disk', artifact_origin = 'stop' WHERE id = $1", stop_ev.snapshot_id };
    exec! { p, "UPDATE sandboxes SET lifecycle = 'restoring', evacuation_restore_target = 'stopped', current_local_artifact_kind = 'disk', current_local_artifact_origin = 'stop' WHERE id = $1", stop_ev.sandbox_id };

    let lease_m =
        json!({"environment": {"runtime": "firecracker"}, "guest_kernel_release": "6.1-l"});
    let (probe, mut open_tx) = (insert_with_meta(p, &lease_m).await?, p.begin().await?);
    exec! { &mut *open_tx, "SELECT 1" };
    exec! { p, "UPDATE sandboxes SET lifecycle = 'restoring', lifecycle_changed_at = clock_timestamp() + INTERVAL '5 seconds', restore_lease_token = $2, restore_lease_expires_at = clock_timestamp() + INTERVAL '50 milliseconds' WHERE id = $1", probe.sandbox_id, Uuid::now_v7() };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let q = sql!(
        "SELECT transaction_timestamp() < restore_lease_expires_at, statement_timestamp() > restore_lease_expires_at FROM sandboxes WHERE id = $1"
    );
    loop {
        let (tx_ok, stmt_exp): (bool, bool) = sqlx::query_as(q)
            .bind(probe.sandbox_id)
            .fetch_one(&mut *open_tx)
            .await?;
        assert!(tx_ok && (stmt_exp || tokio::time::Instant::now() < deadline));
        if stmt_exp {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let gs = coverage_groups(&mut *open_tx, MemoryDropEndpointPolicy::DefaultEndpoints).await?;
    assert!(!group_for(&gs, &act_m).unplaced_on_gone_node);
    assert_eq!(flags(group_for(&gs, &pre_m)), (true, true, false));
    assert!(
        gs.iter()
            .all(|g| g.execution_metadata.as_ref() != Some(&post_m))
    );
    let v1 = gs
        .iter()
        .find(|g| g.recorded && g.execution_metadata.is_none())
        .unwrap();
    let unrec_n = gs.iter().find(|g| !g.recorded).unwrap().sandboxes;
    assert_eq!(v1.runtime_version.as_deref(), Some("1.7.0"));
    assert_eq!((flags(v1), unrec_n), ((true, true, false), 1));
    let sg = group_for(&gs, &stop_m);
    assert!(!sg.needs_droppable_pin && !sg.unplaced_on_gone_node);
    assert!(group_for(&gs, &lease_m).unplaced_on_gone_node);
    Ok(())
}

#[tokio::test]
async fn renew_and_lock_candidate_refuse_lease_expired_under_row_lock() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let poll_q = sql!(
        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))), clock_timestamp() > restore_lease_expires_at FROM sandboxes WHERE id = $1"
    );
    for check_cand in [false, true] {
        let (f, tok) = (Fixture::insert(&db.pool).await?, Uuid::now_v7());
        exec! { &db.pool, "UPDATE sandboxes SET lifecycle = 'restoring', restore_lease_token = $2, restore_lease_expires_at = clock_timestamp() + INTERVAL '400 milliseconds' WHERE id = $1", f.sandbox_id, tok };
        let mut lock_tx = db.pool.begin().await?;
        exec! { &mut *lock_tx, "SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE", f.sandbox_id };
        let (pool, sbx) = (db.pool.clone(), f.sandbox_id);
        let waiter = tokio::spawn(async move {
            if check_cand {
                let mut tx = pool.begin().await?;
                let ok = lock_candidate_for_restore(&mut tx, sbx, tok)
                    .await?
                    .is_some();
                tx.commit().await?;
                TestResult::Ok(ok)
            } else {
                TestResult::Ok(renew_for_restore(&pool, sbx, tok, TTL).await?)
            }
        });
        let (deadline, mut saw_pre) = (tokio::time::Instant::now() + Duration::from_secs(5), false);
        loop {
            let (w, exp): (bool, bool) = sqlx::query_as(poll_q)
                .bind(sbx)
                .fetch_one(&mut *lock_tx)
                .await?;
            saw_pre |= w && !exp;
            if saw_pre && w && exp {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        lock_tx.rollback().await?;
        assert!(!waiter.await??, "cand={check_cand}");
    }
    Ok(())
}
