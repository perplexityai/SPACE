//! The restore candidate reads against Postgres, with the workers'
//! `node_direct` rows seeded: both shapes of each statement.
//!
//! The sandbox entered `restoring` between two full snapshots: a ready one
//! its nodes can load, from before the claim, and a newer failed one they
//! can't, from after it. A fresh restore reads the newest; a retry reads the
//! pre-claim source, even once a post-claim snapshot its nodes can load is
//! ready and stored.

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, TestDbResult, insert_suspended_sandbox, pg_test_db,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_sql_locator::sql;
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    RestoreCandidateRow, remote_candidates, remote_candidates_for_selected, source_candidates,
};
use crate::restore_source::{
    RestoreSourceMode, RestoreSourcePlacement, RestoreSourceSelection, select_restore_source,
};

const STORAGE_URI: &str = "s3://bucket/snapshots/sandbox/source";
const POST_CLAIM_STORAGE_URI: &str = "s3://bucket/snapshots/sandbox/post-claim";

/// A registered, reachable, ready Direct worker that can load
/// `firecracker-snapshot` 9.x on `fc` 1.15.1 for linux/aarch64.
async fn insert_ready_worker(pool: &PgPool, node_id: NodeId, endpoint: &str) -> TestDbResult<()> {
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state)
         VALUES ($1, '127.0.0.1', 'worker', 'space', 'registered')"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_direct (node_id, node_api_endpoint) VALUES ($1, $2)"
    ))
    .bind(node_id)
    .bind(endpoint)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_status_snapshots (
             node_id, observed_at, stale_after, reachable, role,
             scheduling_status, health_healthy, services, updated_at
         )
         VALUES (
             $1, NOW(), NOW() + INTERVAL '1 hour', TRUE, 'worker',
             'ready', TRUE, '[]'::JSONB, NOW()
         )"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_runtime_installations (node_id, runtime, runtime_version)
         VALUES ($1, 'fc', '1.15.1')"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_runtime_guests
             (node_id, runtime, runtime_version, guest_os, guest_arch)
         VALUES ($1, 'fc', '1.15.1', 'linux', 'aarch64')"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO node_runtime_state_formats (
             node_id, runtime, runtime_version, state_format_name,
             state_format_version, can_create, can_load
         )
         VALUES ($1, 'fc', '1.15.1', 'firecracker-snapshot', '9.0.0', TRUE, TRUE)"
    ))
    .bind(node_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// A full snapshot of `sandbox_id` from `source_node_id`, taken
/// `offset_ms` after the row entered its lifecycle.
async fn insert_full_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    source_node_id: NodeId,
    state: &str,
    state_format_version: &str,
    offset_ms: i64,
) -> TestDbResult<Uuid> {
    let snapshot_id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO snapshots (
             id, sandbox_id, type, state, source_node_id, org_id, timestamp,
             template_id, content_hash, runtime, runtime_version, guest_os,
             guest_arch, state_format_name, state_format_version
         )
         SELECT $1, s.id, 'full', $3, $4, s.org_id,
                s.lifecycle_changed_at + make_interval(secs => $6),
                'seed', 'hash-seed', 'fc', '1.15.1', 'linux',
                'aarch64', 'firecracker-snapshot', $5
           FROM sandboxes s
          WHERE s.id = $2"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(state)
    .bind(source_node_id)
    .bind(state_format_version)
    .bind(offset_ms as f64 / 1000.0)
    .execute(pool)
    .await?;
    Ok(snapshot_id)
}

struct Seeded {
    sandbox_id: SandboxId,
    source: NodeId,
    alternate: NodeId,
    after_claim: Uuid,
}

async fn seed(pool: &PgPool) -> TestDbResult<Seeded> {
    let (source, alternate) = (NodeId::new(), NodeId::new());
    insert_ready_worker(pool, source, "http://10.0.0.1:9800").await?;
    insert_ready_worker(pool, alternate, "http://10.0.0.2:9800").await?;
    let sandbox_id = insert_suspended_sandbox(
        pool,
        OrgId::from_uuid(SEED_ORG_ID),
        UserId::from_uuid(SEED_USER_ID),
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'restoring',
                placement = 'unplaced',
                placement_changed_at = NULL,
                active_node_id = NULL,
                target_node_id = $2
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(source)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status, snapshots_enabled)
         VALUES ($1, $2, 'suspended', TRUE)"
    ))
    .bind(sandbox_id)
    .bind(source)
    .execute(pool)
    .await?;
    let before_claim =
        insert_full_snapshot(pool, sandbox_id, source, "ready", "9.0.0", -2_000).await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, $3)"
    ))
    .bind(before_claim)
    .bind(STORAGE_URI)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    let after_claim =
        insert_full_snapshot(pool, sandbox_id, source, "failed", "10.0.0", 1_000).await?;
    Ok(Seeded {
        sandbox_id,
        source,
        alternate,
        after_claim,
    })
}

#[tokio::test(flavor = "current_thread")]
async fn each_mode_reads_its_own_source_snapshot() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let seeded = seed(pool).await?;
    let source_row = RestoreCandidateRow {
        id: seeded.source,
        node_api_endpoint: "http://10.0.0.1:9800".to_owned(),
        storage_uri: None,
        source_node_id: Some(seeded.source),
        expected_local_artifact_id: None,
        environment_refusal: None,
    };
    let remote_row = RestoreCandidateRow {
        id: seeded.alternate,
        node_api_endpoint: "http://10.0.0.2:9800".to_owned(),
        storage_uri: Some(STORAGE_URI.to_owned()),
        source_node_id: Some(seeded.source),
        expected_local_artifact_id: None,
        environment_refusal: None,
    };
    let id = seeded.sandbox_id;

    // Fresh: the newest snapshot is the failed one no node can load, and it
    // also leaves the older ready copy stale.
    assert_eq!(source_candidates(pool, id, false, false).await?, vec![]);
    assert_eq!(remote_candidates(pool, id, false, 7, false).await?, vec![]);

    // Retry: the pre-claim source qualifies both legs.
    assert_eq!(
        source_candidates(pool, id, true, false).await?,
        vec![source_row.clone()]
    );
    assert_eq!(
        remote_candidates(pool, id, true, 7, false).await?,
        vec![remote_row.clone()]
    );
    assert_eq!(remote_candidates(pool, id, true, 0, false).await?, vec![]);
    let (pre_art, fid, sc, rc) = (
        Uuid::now_v7(),
        Uuid::now_v7(),
        vec![source_row.clone()],
        vec![remote_row.clone()],
    );
    let pre_art_id = Some(LocalArtifactId::from_uuid(pre_art));
    let pre_art_sc = vec![RestoreCandidateRow {
        expected_local_artifact_id: pre_art_id,
        ..source_row.clone()
    }];
    let pre_art_rc = vec![RestoreCandidateRow {
        expected_local_artifact_id: pre_art_id,
        ..remote_row.clone()
    }];
    let qa = sql!(
        "WITH u AS (UPDATE snapshots SET local_artifact_id=$2,artifact_kind='full',artifact_origin='suspend' WHERE sandbox_id=$1 AND state='ready') INSERT INTO snapshots(id,sandbox_id,type,state,source_node_id,org_id,timestamp,local_artifact_id,artifact_kind,artifact_origin) SELECT $3,s.id,'full','failed',$4,s.org_id,s.lifecycle_changed_at-INTERVAL '1s',$2,'full','suspend' FROM sandboxes s WHERE s.id=$1"
    );
    let q = sqlx::query(qa).bind(id).bind(pre_art);
    q.bind(fid).bind(seeded.source).execute(pool).await?;
    assert_eq!(source_candidates(pool, id, true, false).await?, pre_art_sc);
    assert_eq!(
        remote_candidates(pool, id, true, 7, false).await?,
        pre_art_rc
    );

    let u2_uri = "s3://bucket/snapshots/sandbox/retry-u2";
    let u1 = insert_full_snapshot(pool, id, seeded.source, "ready", "9.0.0", -500).await?;
    let u2 = insert_full_snapshot(pool, id, seeded.source, "ready", "9.0.0", -100).await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, $3)"
    ))
    .bind(u2)
    .bind(u2_uri)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    let u2_rc = vec![RestoreCandidateRow {
        storage_uri: Some(u2_uri.to_owned()),
        ..remote_row.clone()
    }];
    assert_eq!(remote_candidates(pool, id, true, 7, false).await?, u2_rc);
    let qg = sql!("UPDATE snapshots SET generation = 2 WHERE id = $1");
    sqlx::query(qg).bind(u1).execute(pool).await?;
    assert_eq!(source_candidates(pool, id, true, false).await?, vec![]);
    assert_eq!(remote_candidates(pool, id, true, 7, false).await?, vec![]);
    let qd = sql!(
        "WITH dl AS (DELETE FROM snapshot_storage_locations WHERE snapshot_id = ANY($1))
         DELETE FROM snapshots WHERE id = ANY($1)"
    );
    sqlx::query(qd).bind([u1, u2]).execute(pool).await?;

    // Without the post-claim attempt the ready copy is the newest, and the
    // fresh statements agree with the retry ones.
    sqlx::query(sql!("DELETE FROM snapshots WHERE id = $1"))
        .bind(seeded.after_claim)
        .execute(pool)
        .await?;
    for restore_retry in [false, true] {
        assert_eq!(
            source_candidates(pool, id, restore_retry, false).await?,
            pre_art_sc,
            "restore_retry = {restore_retry}"
        );
        assert_eq!(
            remote_candidates(pool, id, restore_retry, 7, false).await?,
            pre_art_rc,
            "restore_retry = {restore_retry}"
        );
    }

    // Markerless (`local_artifact_id IS NULL`) snapshots still qualify both
    // fresh (`restore_retry = false`) and retry (`restore_retry = true`)
    // priority-1 branches on both legs.
    sqlx::query(sql!("DELETE FROM snapshots WHERE id = $1"))
        .bind(fid)
        .execute(pool)
        .await?;
    sqlx::query(sql!(
        "UPDATE snapshots
            SET local_artifact_id = NULL,
                artifact_kind = NULL,
                artifact_origin = NULL
          WHERE sandbox_id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    for restore_retry in [false, true] {
        assert_eq!(
            source_candidates(pool, id, restore_retry, false).await?,
            sc,
            "restore_retry = {restore_retry}"
        );
        assert_eq!(
            remote_candidates(pool, id, restore_retry, 7, false).await?,
            rc,
            "restore_retry = {restore_retry}"
        );
    }

    // A post-claim attempt that is ready, loadable and stored: the claim's
    // cutoff alone keeps the retry on the pre-claim copy. Only the remote leg
    // names the snapshot it read, by its storage URI.
    let post_claim = insert_full_snapshot(pool, id, seeded.source, "ready", "9.0.0", 1_000).await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, $3)"
    ))
    .bind(post_claim)
    .bind(POST_CLAIM_STORAGE_URI)
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    assert_eq!(
        remote_candidates(pool, id, false, 7, false).await?,
        vec![RestoreCandidateRow {
            storage_uri: Some(POST_CLAIM_STORAGE_URI.to_owned()),
            ..remote_row.clone()
        }]
    );
    assert_eq!(
        remote_candidates(pool, id, true, 7, false).await?,
        vec![remote_row.clone()]
    );
    let (mode, place) = (RestoreSourceMode::Retry, RestoreSourcePlacement::Any);
    let RestoreSourceSelection::Selected(sel) =
        select_restore_source(pool, id, mode, place).await?
    else {
        panic!()
    };
    let sib = insert_full_snapshot(pool, id, seeded.source, "ready", "9.0.0", -1_500).await?;
    let sib_art = Uuid::now_v7();
    let sib_rc = vec![RestoreCandidateRow {
        expected_local_artifact_id: Some(LocalArtifactId::from_uuid(sib_art)),
        ..remote_row.clone()
    }];
    let q_sib = sql!(
        "WITH u AS (UPDATE snapshots SET local_artifact_id = $3, artifact_kind = 'full', artifact_origin = 'suspend' WHERE id IN ($1, $2)) INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id) VALUES ($2, 's3://bucket/snapshots/sandbox/sib', $4)"
    );
    sqlx::query(q_sib)
        .bind(sel.snapshot_id)
        .bind(sib)
        .bind(sib_art)
        .bind(SEED_ORG_ID)
        .execute(pool)
        .await?;
    for exp in [sib_rc.as_slice(), &[]] {
        assert!(matches!(
            select_restore_source(pool, id, mode, place).await?,
            RestoreSourceSelection::Selected(s) if s.snapshot_id.as_uuid() == sib
        ));
        assert_eq!(
            remote_candidates_for_selected(pool, id, &sel, 7, false).await?,
            exp
        );
        sqlx::query(sql!(
            "UPDATE snapshots SET state = 'deleting' WHERE id = $1"
        ))
        .bind(sel.snapshot_id)
        .execute(pool)
        .await?;
    }
    let q_dl = sql!(
        "WITH a AS (DELETE FROM snapshot_storage_locations WHERE snapshot_id IN (SELECT id FROM snapshots WHERE sandbox_id=$1)) DELETE FROM snapshots WHERE sandbox_id=$1"
    );
    sqlx::query(q_dl).bind(id).execute(pool).await?;
    assert_eq!(source_candidates(pool, id, false, false).await?, vec![]);
    let q_env = sql!(
        "UPDATE sandbox_observed_states SET runtime = 'fc', runtime_version = '1.15.1', guest_os = 'linux', guest_arch = 'aarch64', state_format_name = 'firecracker-snapshot', state_format_version = '9.0.0' WHERE sandbox_id = $1"
    );
    sqlx::query(q_env).bind(id).execute(pool).await?;
    let q_pre_claim_obs = sql!(
        "UPDATE sandbox_observed_states sos SET observed_at = s.lifecycle_changed_at - INTERVAL '2 seconds' FROM sandboxes s WHERE sos.sandbox_id = s.id AND s.id = $1"
    );
    sqlx::query(q_pre_claim_obs).bind(id).execute(pool).await?;
    let q_mk = sql!(
        "UPDATE sandboxes SET current_local_artifact_id=$2,current_local_artifact_kind=$3,current_local_artifact_origin=$4 WHERE id=$1"
    );
    for o in [None, Some("suspend"), Some("stop")] {
        let k = o.map(|x| if x == "stop" { "disk" } else { "full" });
        let art = k.map(|_| Uuid::now_v7());
        let q = sqlx::query(q_mk).bind(id).bind(art);
        q.bind(k).bind(o).execute(pool).await?;
        let pinned_s1 = RestoreCandidateRow {
            expected_local_artifact_id: if k == Some("full") {
                art.map(LocalArtifactId::from_uuid)
            } else {
                None
            },
            ..source_row.clone()
        };
        for r in [false, true] {
            let exp: &[RestoreCandidateRow] = if o == Some("stop") {
                &[]
            } else {
                std::slice::from_ref(&pinned_s1)
            };
            assert_eq!(source_candidates(pool, id, r, false).await?, exp);
        }
    }
    let q = sqlx::query(q_mk).bind(id).bind(Uuid::now_v7());
    q.bind("full").bind("suspend").execute(pool).await?;
    let post_b = insert_full_snapshot(pool, id, seeded.source, "failed", "99.0.0", 500).await?;
    let q_post_b = sql!(
        "UPDATE snapshots SET local_artifact_id = space_uuid_v7(), artifact_kind = 'full', artifact_origin = 'snapshot', artifact_snapshot_name = 'snap1' WHERE id = $1"
    );
    sqlx::query(q_post_b).bind(post_b).execute(pool).await?;
    assert_eq!(source_candidates(pool, id, true, false).await?, vec![]);
    let q_del_snap = sql!("DELETE FROM snapshots WHERE id = $1");
    sqlx::query(q_del_snap).bind(post_b).execute(pool).await?;
    let q_post_claim_obs = sql!(
        "UPDATE sandbox_observed_states sos SET observed_at = s.lifecycle_changed_at + INTERVAL '1 second' FROM sandboxes s WHERE sos.sandbox_id = s.id AND s.id = $1"
    );
    sqlx::query(q_post_claim_obs).bind(id).execute(pool).await?;
    assert_eq!(source_candidates(pool, id, true, false).await?, vec![]);
    sqlx::query(q_pre_claim_obs).bind(id).execute(pool).await?;
    insert_full_snapshot(pool, id, seeded.source, "failed", "99.0.0", -500).await?;
    assert_eq!(source_candidates(pool, id, true, false).await?, vec![]);
    let q_u = sql!(
        "UPDATE sandboxes SET current_local_artifact_id=NULL,current_local_artifact_kind=NULL,current_local_artifact_origin=NULL,active_node_id=$2,target_node_id=$2,placement_changed_at=NOW() WHERE id=$1"
    );
    sqlx::query(q_u)
        .bind(id)
        .bind(seeded.alternate)
        .execute(pool)
        .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_observed_states sos SET observed_at = s.placement_changed_at FROM sandboxes s WHERE sos.sandbox_id = s.id AND s.id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    assert_eq!(source_candidates(pool, id, false, false).await?, vec![]);
    pplx_space_sandbox_teardown::direct::observed_publication::write_degraded_observed_states(
        pool,
        seeded.alternate,
        &[
            pplx_space_sandbox_teardown::direct::observed_publication::DegradedObservedState {
                sandbox_id: id,
                status: Some("suspended".to_owned()),
            },
        ],
    )
    .await?;
    assert_eq!(
        source_candidates(pool, id, false, false).await?,
        vec![],
        "a degraded publish on the new node must not reuse the previous node's execution metadata"
    );
    sqlx::query(q_u)
        .bind(id)
        .bind(seeded.source)
        .execute(pool)
        .await?;
    pplx_space_sandbox_teardown::direct::observed_publication::write_published_observed_states(
        pool,
        seeded.source,
        &[
            pplx_space_sandbox_teardown::direct::observed_publication::PublishedObservedState {
                sandbox_id: id,
                status: Some("suspended"),
                state_changed_at: None,
                template: None,
                runtime: Some("fc"),
                spaced_version: None,
                runtime_version: Some("1.15.1"),
                guest_os: Some("linux"),
                guest_arch: Some("aarch64"),
                state_format_name: Some("firecracker-snapshot"),
                state_format_version: Some("9.0.0"),
                execution_metadata: None,
                pid: None,
                namespace: None,
                uptime: None,
                sandbox_owner: None,
                sandbox_user: None,
                image_hash: None,
                snapshots_enabled: true,
                pool_template: None,
                failure_reason: None,
                observed_created_at: None,
                network_tx_bytes: None,
                network_rx_bytes: None,
                disk_usage_bytes: None,
                auto_lifecycle_authority: None,
            },
        ],
    )
    .await?;
    assert_eq!(source_candidates(pool, id, false, false).await?, sc);

    // Captures recorded on another worker (`seeded.alternate`) must not wake
    // `seeded.source` locally via priority 2 (`sos`), priority 0 (pinned), or
    // priority 1 (a superseded older capture on `seeded.source`).
    sqlx::query(q_dl).bind(id).execute(pool).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET placement_changed_at = NULL WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    sqlx::query(q_pre_claim_obs).bind(id).execute(pool).await?;
    for r in [false, true] {
        assert_eq!(source_candidates(pool, id, r, false).await?, sc);
    }
    let other_art = Uuid::now_v7();
    let other_sn = insert_full_snapshot(pool, id, seeded.alternate, "ready", "9.0.0", -500).await?;
    sqlx::query(sql!(
        "UPDATE snapshots
            SET generation = 2,
                local_artifact_id = $2,
                artifact_kind = 'full',
                artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(other_sn)
    .bind(other_art)
    .execute(pool)
    .await?;
    for r in [false, true] {
        assert_eq!(source_candidates(pool, id, r, false).await?, vec![]);
    }
    sqlx::query(q_mk)
        .bind(id)
        .bind(other_art)
        .bind("full")
        .bind("suspend")
        .execute(pool)
        .await?;
    for r in [false, true] {
        assert_eq!(source_candidates(pool, id, r, false).await?, vec![]);
    }
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = NULL,
                current_local_artifact_kind = NULL,
                current_local_artifact_origin = NULL
          WHERE id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    let stale_local = insert_full_snapshot(pool, id, seeded.source, "ready", "9.0.0", -100).await?;
    sqlx::query(sql!("UPDATE snapshots SET generation = 1 WHERE id = $1"))
        .bind(stale_local)
        .execute(pool)
        .await?;
    for r in [false, true] {
        assert_eq!(source_candidates(pool, id, r, false).await?, vec![]);
    }

    sqlx::query(q_dl).bind(id).execute(pool).await?;
    assert_eq!(source_candidates(pool, id, false, false).await?, sc);
    let q_d = sql!("DELETE FROM sandbox_observed_states WHERE sandbox_id=$1");
    sqlx::query(q_d).bind(id).execute(pool).await?;
    assert_eq!(source_candidates(pool, id, false, false).await?, vec![]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn artifact_pins_and_stop_disk_filter_source_and_remote_candidates() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let seeded = seed(pool).await?;
    let id = seeded.sandbox_id;
    sqlx::query(sql!("DELETE FROM snapshots WHERE id = $1"))
        .bind(seeded.after_claim)
        .execute(pool)
        .await?;

    sqlx::query(sql!(
        "UPDATE sandbox_observed_states
            SET runtime = 'fc',
                runtime_version = '1.15.1',
                guest_os = 'linux',
                guest_arch = 'aarch64',
                state_format_name = 'firecracker-snapshot',
                state_format_version = '9.0.0'
          WHERE sandbox_id = $1"
    ))
    .bind(id)
    .execute(pool)
    .await?;

    let snap_artifact = LocalArtifactId::from_uuid(Uuid::now_v7());
    let pinned_artifact = LocalArtifactId::from_uuid(Uuid::now_v7());
    sqlx::query(sql!(
        "UPDATE snapshots
            SET local_artifact_id = $2,
                artifact_kind = 'full',
                artifact_origin = 'suspend'
          WHERE sandbox_id = $1"
    ))
    .bind(id)
    .bind(snap_artifact)
    .execute(pool)
    .await?;
    // Unpinned remote selection returns the ready snapshot's `local_artifact_id`.
    let unpinned_remote = remote_candidates(pool, id, false, 7, false).await?;
    assert_eq!(unpinned_remote.len(), 1);
    assert_eq!(
        unpinned_remote[0].expected_local_artifact_id,
        Some(snap_artifact)
    );

    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'full',
                current_local_artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(id)
    .bind(pinned_artifact)
    .execute(pool)
    .await?;

    // Fresh source uses the sandbox's live `full` pin via observed state when
    // no backup for the pinned artifact exists yet; retry source falls back to
    // the pre-claim snapshot's `local_artifact_id`, and remote refuses to load
    // an unpinned snapshot while pinned to `pinned_artifact`.
    let fresh_source = source_candidates(pool, id, false, false).await?;
    assert_eq!(fresh_source.len(), 1);
    assert_eq!(
        fresh_source[0].expected_local_artifact_id,
        Some(pinned_artifact)
    );
    let retry_source = source_candidates(pool, id, true, false).await?;
    assert_eq!(retry_source.len(), 1);
    assert_eq!(
        retry_source[0].expected_local_artifact_id,
        Some(snap_artifact)
    );
    assert_eq!(remote_candidates(pool, id, false, 7, false).await?, vec![]);

    // When the pinned full artifact also has a pre-claim ready snapshot row,
    // both retry source and remote selection preserve that proven pre-claim pin
    // even if another artifact has a newer timestamp in the pre-claim window.
    let pinned_snap =
        insert_full_snapshot(pool, id, seeded.source, "ready", "9.0.0", -4_000).await?;
    sqlx::query(sql!(
        "UPDATE snapshots
            SET local_artifact_id = $2,
                artifact_kind = 'full',
                artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(pinned_snap)
    .bind(pinned_artifact)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, $3)"
    ))
    .bind(pinned_snap)
    .bind("s3://bucket/snapshots/sandbox/pinned")
    .bind(SEED_ORG_ID)
    .execute(pool)
    .await?;
    let retry_source_pinned = source_candidates(pool, id, true, false).await?;
    assert_eq!(retry_source_pinned.len(), 1);
    assert_eq!(
        retry_source_pinned[0].expected_local_artifact_id,
        Some(pinned_artifact)
    );
    let remote_pinned = remote_candidates(pool, id, false, 7, false).await?;
    assert_eq!(remote_pinned.len(), 1);
    assert_eq!(
        remote_pinned[0].expected_local_artifact_id,
        Some(pinned_artifact)
    );

    // Once repinned to a `(disk, stop)` artifact, neither the holding node nor
    // the retained full snapshot is selected as a full-restore candidate.
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'disk',
                current_local_artifact_origin = 'stop'
          WHERE id = $1"
    ))
    .bind(id)
    .bind(LocalArtifactId::from_uuid(Uuid::now_v7()))
    .execute(pool)
    .await?;
    for restore_retry in [false, true] {
        assert_eq!(
            source_candidates(pool, id, restore_retry, false).await?,
            vec![],
            "source restore_retry = {restore_retry}"
        );
        assert_eq!(
            remote_candidates(pool, id, restore_retry, 7, false).await?,
            vec![],
            "remote restore_retry = {restore_retry}"
        );
    }
    Ok(())
}
