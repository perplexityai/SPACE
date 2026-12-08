use std::collections::HashMap;
use std::str::FromStr;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, explain_prepared};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, TestDb, try_pg_test_db};
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use serde_json::{Value, json};
use sqlx::PgPool;

use crate::runtime_population::{SandboxPopulationRow, sandbox_population};

use super::{
    CANDIDATES_AFTER_PAGE_QUERY, CANDIDATES_FIRST_PAGE_QUERY, PinnedCheckpointExecution,
    SandboxPinState, SuspendedPinnedCandidate, candidates_page, pin_state, pin_states,
};

fn env(ch: char) -> EnvironmentReference {
    let hex: String = std::iter::repeat_n(ch, 64).collect();
    EnvironmentReference::from_str(&format!("sha256:{hex}")).expect("valid sha256")
}

fn env_meta(environment: EnvironmentReference) -> Option<Value> {
    Some(json!({ "environment": environment.to_string() }))
}

struct Snap {
    snapshot_type: &'static str,
    state: &'static str,
    artifact: Option<(LocalArtifactId, &'static str)>,
    age: Duration,
    execution: PinnedCheckpointExecution,
    storage_orphaned: Option<bool>,
}

impl Snap {
    fn full(execution_metadata: Option<Value>) -> Self {
        Self::full_at(LocalArtifactId::new(), execution_metadata)
    }

    fn full_env(environment: EnvironmentReference) -> Self {
        Self::full(env_meta(environment))
    }

    fn full_at(artifact: LocalArtifactId, execution_metadata: Option<Value>) -> Self {
        Self {
            snapshot_type: "full",
            state: "ready",
            artifact: Some((artifact, "full")),
            age: Duration::from_secs(30),
            execution: PinnedCheckpointExecution {
                execution_metadata,
                runtime: None,
                runtime_version: None,
                state_format_name: None,
                state_format_version: None,
            },
            storage_orphaned: Some(false),
        }
    }

    fn disk_env(environment: EnvironmentReference) -> Self {
        let artifact = LocalArtifactId::new();
        Self {
            snapshot_type: "disk",
            artifact: Some((artifact, "disk")),
            ..Self::full_at(artifact, env_meta(environment))
        }
    }

    fn in_state(mut self, state: &'static str) -> Self {
        self.state = state;
        self
    }

    fn unbacked(mut self) -> Self {
        self.storage_orphaned = None;
        self
    }

    fn orphaned(mut self) -> Self {
        self.storage_orphaned = Some(true);
        self
    }

    fn aged(mut self, age: Duration) -> Self {
        self.age = age;
        self
    }

    fn markerless(mut self) -> Self {
        self.artifact = None;
        self
    }

    fn firecracker(
        mut self,
        version: Option<&str>,
        state_fmt: Option<(&str, Option<&str>)>,
    ) -> Self {
        self.execution.runtime = Some("firecracker".to_owned());
        self.execution.runtime_version = version.map(str::to_owned);
        if let Some((name, ver)) = state_fmt {
            self.execution.state_format_name = Some(name.to_owned());
            self.execution.state_format_version = ver.map(str::to_owned);
        }
        self
    }

    fn artifact_id(&self) -> LocalArtifactId {
        self.artifact.expect("pinned artifact").0
    }

    fn pinned(&self, kind: ArtifactKind) -> SandboxPinState {
        SandboxPinState::SuspendedPinned {
            artifact_id: self.artifact_id(),
            kind,
            execution: self.execution.clone(),
        }
    }
}

async fn seed_sandbox(
    pool: &PgPool,
    id: SandboxId,
    managed_by: SubstrateKind,
    lifecycle: &str,
    pin: Option<(LocalArtifactId, &'static str)>,
    snapshots: impl IntoIterator<Item = Snap>,
) -> TestResult {
    let unpack = |p: Option<(LocalArtifactId, &'static str)>| {
        let origin = p.map(|(_, k)| if k == "disk" { "stop" } else { "suspend" });
        (p.map(|(i, _)| i), p.map(|(_, k)| k), origin)
    };
    let (art_id, art_kind, art_origin) = unpack(pin);
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement,
             current_local_artifact_id, current_local_artifact_kind, current_local_artifact_origin,
             placement_changed_at, network_policy_generation
         ) VALUES ($1, $2, $3, $4, $5, 'unplaced', $6, $7, $8, NOW() - INTERVAL '1 hour', 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(managed_by)
    .bind(lifecycle)
    .bind(art_id)
    .bind(art_kind)
    .bind(art_origin)
    .execute(pool)
    .await?;

    for s in snapshots {
        let (snap_id, snap_kind, snap_origin) = unpack(s.artifact);
        let exec = s.execution;
        // `$13` is `NULL` for a checkpoint with no storage row, else whether it's orphaned.
        sqlx::query(sql!(
            "WITH snap AS (
                 INSERT INTO snapshots (
                     sandbox_id, type, state, timestamp,
                     local_artifact_id, artifact_kind, artifact_origin, execution_metadata,
                     runtime, runtime_version, state_format_name, state_format_version
                 ) VALUES ($1, $2, $3, NOW() - make_interval(secs => $4), $5, $6, $7, $8, $9, $10, $11, $12)
                 RETURNING id
             )
             INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, orphaned_at)
             SELECT id, 's3://synthetic-bucket/checkpoint', CASE WHEN $13 THEN NOW() END
               FROM snap WHERE $13::boolean IS NOT NULL"
        ))
        .bind(id)
        .bind(s.snapshot_type)
        .bind(s.state)
        .bind(s.age.as_secs_f64())
        .bind(snap_id)
        .bind(snap_kind)
        .bind(snap_origin)
        .bind(exec.execution_metadata)
        .bind(exec.runtime)
        .bind(exec.runtime_version)
        .bind(exec.state_format_name)
        .bind(exec.state_format_version)
        .bind(s.storage_orphaned)
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// Exercises [`candidates_page`], [`pin_state`], and [`pin_states`] across
/// substrates, lifecycles, checkpoint readiness/orphan states, `full`-to-`disk`
/// re-pins with distinct execution payloads, lenient `execution_metadata` JSON
/// shapes, and multi-attempt backups, then cross-checks `sandbox_population`.
#[tokio::test(flavor = "current_thread")]
async fn selects_only_suspended_rows_pinned_to_environment_full_checkpoint() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (e0, e1, disk_env) = (env('a'), env('b'), env('e'));
    let (k8s, direct) = (SubstrateKind::Kubernetes, SubstrateKind::Space);
    let not_pinned = |lc: &str| SandboxPinState::NotPinned {
        lifecycle: lc.to_owned(),
    };

    let full_case = |label, sub, s: Snap, in_e0: bool| {
        let (art, cand, pin) = (
            s.artifact_id(),
            in_e0.then(|| s.execution.clone()),
            s.pinned(ArtifactKind::Full),
        );
        (
            (label, SandboxId::new(), sub, cand, pin),
            "suspended",
            Some((art, "full")),
            vec![s],
        )
    };
    let unpinned_case = |label, sub, s: Snap| {
        let pin = s.artifact;
        (
            (label, SandboxId::new(), sub, None, not_pinned("suspended")),
            "suspended",
            pin,
            vec![s],
        )
    };
    let dropped_case = |label, sub, disk: Snap| {
        let (full_art, disk_art) = (LocalArtifactId::new(), disk.artifact_id());
        let state = if disk.state == "ready" {
            disk.pinned(ArtifactKind::Disk)
        } else {
            not_pinned("suspended")
        };
        let snaps = vec![
            Snap::full_at(full_art, env_meta(e0)).aged(Duration::from_secs(120)),
            disk,
        ];
        (
            full_art,
            (
                (label, SandboxId::new(), sub, None, state),
                "suspended",
                Some((disk_art, "disk")),
                snaps,
            ),
        )
    };

    // Seed `k8s_dropped` with an environment and runtime version distinct from
    // every `full` row so `pin_state` and `pin_states` prove `SuspendedPinned`
    // carries each row's own `ArtifactKind` and `PinnedCheckpointExecution`.
    let k8s_disk = Snap::disk_env(disk_env).firecracker(Some("1.15.1"), None);
    let dropped_disk_art = k8s_disk.artifact_id();
    let (dropped_full_art, k8s_dropped_case) = dropped_case("k8s_dropped", k8s, k8s_disk);
    let dropped_id = (k8s_dropped_case.0).1;

    let unbound = Snap::full(Some(
        json!({ "components": [{ "kind": "kernel", "version": "6.1.155" }] }),
    ))
    .firecracker(
        Some("1.15.1"),
        Some(("firecracker-snapshot", Some("9.0.0"))),
    );
    let pre_meta = Snap::full(None).firecracker(None, Some(("firecracker-snapshot", None)));
    let superseded_art = LocalArtifactId::new();
    let superseded_new = Snap::full_at(superseded_art, env_meta(e1)).aged(Duration::from_secs(10));
    let superseded_state = superseded_new.pinned(ArtifactKind::Full);
    let mut k8s_eligible = full_case("k8s_eligible", k8s, Snap::full_env(e0), true);
    let eligible_art = k8s_eligible.2.expect("pinned").0;
    k8s_eligible.3.push(
        Snap::full_at(eligible_art, env_meta(e1))
            .in_state("failed")
            .aged(Duration::from_secs(5)),
    );
    let uploading_b = Snap::full_env(e1)
        .in_state("creating")
        .unbacked()
        .aged(Duration::from_secs(5));
    let uploading_b_art = uploading_b.artifact_id();
    let multi_case = |label, pin, state, snaps| {
        (
            (label, SandboxId::new(), k8s, None, state),
            "suspended",
            Some((pin, "full")),
            snaps,
        )
    };

    let mut cases = vec![
        k8s_eligible,
        k8s_dropped_case,
        unpinned_case("k8s_markerless", k8s, Snap::full_env(e0).markerless()),
        unpinned_case("k8s_creating", k8s, Snap::full_env(e0).in_state("creating")),
        unpinned_case("k8s_orphaned", k8s, Snap::full_env(e0).orphaned()),
        full_case("direct_eligible", direct, Snap::full_env(e0), true),
        unpinned_case(
            "direct_creating",
            direct,
            Snap::full_env(e0).in_state("creating").unbacked(),
        ),
        unpinned_case("direct_orphaned", direct, Snap::full_env(e0).orphaned()),
        dropped_case("direct_dropped", direct, Snap::disk_env(disk_env)).1,
        dropped_case(
            "direct_dropped_creating",
            direct,
            Snap::disk_env(disk_env).in_state("creating").unbacked(),
        )
        .1,
        full_case("unbound_omitted", k8s, unbound, true),
        full_case(
            "unbound_null",
            k8s,
            Snap::full(Some(json!({ "environment": null }))),
            true,
        ),
        full_case("pre_metadata", k8s, pre_meta, true),
        full_case("bound_e1", k8s, Snap::full_env(e1), false),
        multi_case(
            "superseded_by_newer_e1_upload",
            superseded_art,
            superseded_state,
            vec![
                Snap::full_at(superseded_art, env_meta(e0)).aged(Duration::from_secs(90)),
                superseded_new,
            ],
        ),
        multi_case(
            "re_suspended_uploading_new_artifact",
            uploading_b_art,
            not_pinned("suspended"),
            vec![
                Snap::full_env(e0).aged(Duration::from_secs(90)),
                uploading_b,
            ],
        ),
    ];

    for (label, meta) in [
        ("lenient_json_null", Some(Value::Null)),
        ("lenient_scalar", Some(json!(7))),
        ("lenient_non_string_env", Some(json!({ "environment": 7 }))),
    ] {
        cases.push(full_case(label, k8s, Snap::full(meta), true));
    }
    for lc in crate::StoredSandboxLifecycle::all_as_str() {
        if lc == "suspended" {
            continue;
        }
        let s = Snap::full_env(e0);
        let art = s.artifact_id();
        cases.push((
            (lc, SandboxId::new(), k8s, None, not_pinned(lc)),
            lc,
            Some((art, "full")),
            vec![s],
        ));
    }

    let mut rows = Vec::with_capacity(cases.len());
    for (row, lifecycle, pin, snapshots) in cases {
        seed_sandbox(&db.pool, row.1, row.2, lifecycle, pin, snapshots).await?;
        rows.push(row);
    }

    let missing_id = SandboxId::new();
    let mut query_ids: Vec<SandboxId> = rows.iter().map(|r| r.1).collect();
    query_ids.push(missing_id);

    for substrate in [k8s, direct] {
        let actual = candidates_page(&db.pool, substrate, e0, None, 50).await?;
        let mut expected: Vec<SuspendedPinnedCandidate> = rows
            .iter()
            .filter(|r| r.2 == substrate)
            .filter_map(|r| {
                r.3.clone().map(|execution| SuspendedPinnedCandidate {
                    sandbox_id: r.1,
                    execution,
                })
            })
            .collect();
        expected.sort_by_key(|r| r.sandbox_id);
        assert_eq!(actual, expected, "candidates_page mismatch on {substrate}");

        assert!(pin_states(&db.pool, substrate, &[]).await?.is_empty());
        let expected_states: HashMap<SandboxId, SandboxPinState> = rows
            .iter()
            .filter(|r| r.2 == substrate)
            .map(|r| (r.1, r.4.clone()))
            .collect();
        let batch_states = pin_states(&db.pool, substrate, &query_ids).await?;
        assert_eq!(
            batch_states, expected_states,
            "pin_states mismatch on {substrate}"
        );
        assert!(!batch_states.contains_key(&missing_id));
        assert_eq!(
            pin_state(&db.pool, substrate, missing_id).await?,
            SandboxPinState::Absent
        );
    }

    for &(label, id, sub, _, ref state) in &rows {
        let other = if sub == k8s { direct } else { k8s };
        assert_eq!(&pin_state(&db.pool, sub, id).await?, state, "{label}");
        assert_eq!(
            pin_state(&db.pool, other, id).await?,
            SandboxPinState::Absent,
            "{label}"
        );
    }

    // Cross-check against `sandbox_population`: on Kubernetes, re-pinning
    // `k8s_dropped` from `full` (`dropped_full_art`, bound to E0) to `disk`
    // (`dropped_disk_art`) removes 1 sandbox from E0's bound `suspended`
    // population (`8 -> 7`) and adds 1 sandbox to `unrecorded` `suspended`.
    let suspended_counts = |pop: &[SandboxPopulationRow]| -> (i64, i64) {
        let e0_str = e0.to_string();
        let sum = |f: &dyn Fn(&SandboxPopulationRow) -> bool| {
            pop.iter()
                .filter(|r| r.lifecycle == "suspended" && f(r))
                .map(|r| r.sandboxes)
                .sum()
        };
        (
            sum(&|r| r.environment_ref.as_deref() == Some(e0_str.as_str())),
            sum(&|r| r.environment_ref.is_none() && !r.recorded),
        )
    };
    let set_pin_sql = sql!(
        "UPDATE sandboxes SET current_local_artifact_id = $2, current_local_artifact_kind = $3 WHERE id = $1"
    );
    let mut counts = Vec::new();
    for (art, kind) in [(dropped_full_art, "full"), (dropped_disk_art, "disk")] {
        let q = sqlx::query(set_pin_sql)
            .bind(dropped_id)
            .bind(art)
            .bind(kind);
        q.execute(&db.pool).await?;
        counts.push(suspended_counts(&sandbox_population(&db.pool).await?));
    }
    assert_eq!((counts[0].0, counts[1].0), (8, 7));
    assert_eq!(counts[1].1, counts[0].1 + 1);

    Ok(())
}

/// Keyset pagination walks strictly ascending `SandboxId`s across pages, skips
/// off-source and cross-substrate rows inside SQL without returning an empty
/// page, and short-circuits `limit == 0`.
#[tokio::test(flavor = "current_thread")]
async fn candidates_page_walks_ids_in_keyset_order() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (e0, e1) = (env('c'), env('d'));
    let (k8s, direct) = (SubstrateKind::Kubernetes, SubstrateKind::Space);

    // Seed 7 eligible Kubernetes rows plus 1 interleaved off-source (`e1`) row
    // and 1 interleaved `Space` (`e0`) row with `limit = 1` so continuation
    // queries cross PostgreSQL's 5-execution generic-plan threshold and enforce
    // both `environment` and `managed_by` filters between continuation results.
    let mut ids: Vec<SandboxId> = (0..9).map(|_| SandboxId::new()).collect();
    ids.sort();
    let mut expected = Vec::with_capacity(7);
    for (index, &id) in ids.iter().enumerate() {
        let (sub, seed, eligible) = match index {
            2 => (k8s, Snap::full_env(e1), false),
            4 => (direct, Snap::full_env(e0), false),
            6 => (
                k8s,
                Snap::full(None).firecracker(None, Some(("firecracker-snapshot", None))),
                true,
            ),
            _ => (k8s, Snap::full_env(e0), true),
        };
        let art = seed.artifact_id();
        if eligible {
            expected.push(SuspendedPinnedCandidate {
                sandbox_id: id,
                execution: seed.execution.clone(),
            });
        }
        seed_sandbox(&db.pool, id, sub, "suspended", Some((art, "full")), [seed]).await?;
    }

    let zero_page = candidates_page(&db.pool, k8s, e0, None, 0).await?;
    assert!(zero_page.is_empty());

    let mut after = None;
    for expected_candidate in &expected {
        let page = candidates_page(&db.pool, k8s, e0, after, 1).await?;
        assert_eq!(page, vec![expected_candidate.clone()]);
        after = Some(expected_candidate.sandbox_id);
    }
    let tail_page = candidates_page(&db.pool, k8s, e0, after, 1).await?;
    assert!(tail_page.is_empty());

    Ok(())
}

async fn measure_candidates_page_plans(
    db: &TestDb,
    sandbox_count: i64,
) -> TestResult<Vec<(String, f64, String)>> {
    let node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    let (source_str, other_env_str) = (env('a').to_string(), env('b').to_string());

    let mut bulk = db.pool.begin().await?;
    sqlx::query(sql!("SET LOCAL session_replication_role = replica"))
        .execute(&mut *bulk)
        .await?;
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, managed_by, target_node_id,
             placement_changed_at, lifecycle_changed_at, current_local_artifact_id,
             current_local_artifact_kind, current_local_artifact_origin, network_policy_generation
         )
         SELECT ('10000000-0000-7000-8000-' || lpad(to_hex(gs), 12, '0'))::uuid,
                $1, $2, CASE WHEN gs % 4 = 1 THEN 'stopped' ELSE 'suspended' END, 'unplaced', $3, $4,
                NOW() - INTERVAL '1 hour', NOW() - INTERVAL '1 hour',
                CASE WHEN gs % 4 = 1 THEN NULL ELSE ('20000000-0000-7000-8000-' || lpad(to_hex(gs), 12, '0'))::uuid END,
                CASE WHEN gs % 4 = 1 THEN NULL WHEN gs % 4 = 2 THEN 'disk' ELSE 'full' END,
                CASE WHEN gs % 4 = 1 THEN NULL WHEN gs % 4 = 2 THEN 'stop' ELSE 'suspend' END, 1
           FROM generate_series(1, $5) gs"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(node_id)
    .bind(sandbox_count)
    .execute(&mut *bulk)
    .await?;
    sqlx::query(sql!(
        "WITH classified AS (
             SELECT id, current_local_artifact_id, current_local_artifact_kind,
                    row_number() OVER (ORDER BY id) AS ord,
                    row_number() OVER (PARTITION BY current_local_artifact_kind ORDER BY id) AS kind_ord
               FROM sandboxes WHERE current_local_artifact_id IS NOT NULL
         )
         INSERT INTO snapshots (
             id, sandbox_id, type, state, source_node_id, org_id, timestamp,
             local_artifact_id, artifact_kind, artifact_origin, execution_metadata
         )
         SELECT ('30000000-0000-7000-8000-' || lpad(to_hex((s.ord - 1) * 12 + g), 12, '0'))::uuid,
                s.id, CASE WHEN s.current_local_artifact_kind = 'disk' THEN 'disk' ELSE 'full' END,
                'ready', $1, $2, NOW() - (g * INTERVAL '1 minute'),
                CASE WHEN g = 12 THEN s.current_local_artifact_id
                     ELSE ('40000000-0000-7000-8000-' || lpad(to_hex((s.ord - 1) * 12 + g), 12, '0'))::uuid END,
                s.current_local_artifact_kind,
                CASE WHEN s.current_local_artifact_kind = 'disk' THEN 'stop' ELSE 'suspend' END,
                jsonb_build_object('environment', CASE
                    WHEN s.current_local_artifact_kind = 'full' AND s.kind_ord % 2 = 0 THEN $4::text
                    ELSE $3::text END)
           FROM classified s CROSS JOIN generate_series(1, 12) g"
    ))
    .bind(node_id)
    .bind(SEED_ORG_ID)
    .bind(&source_str)
    .bind(&other_env_str)
    .execute(&mut *bulk)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string, org_id)
         SELECT ('50000000-0000-7000-8000-' || lpad(to_hex(row_number() OVER (ORDER BY id)), 12, '0'))::uuid,
                id, 's3://synthetic-bucket/checkpoint', $1
           FROM snapshots"
    ))
    .bind(SEED_ORG_ID)
    .execute(&mut *bulk)
    .await?;
    bulk.commit().await?;
    sqlx::query(sql!(
        "ANALYZE sandboxes, snapshots, snapshot_storage_locations"
    ))
    .execute(&db.pool)
    .await?;

    let midpoint: uuid::Uuid = sqlx::query_scalar(sql!(
        "SELECT id FROM sandboxes ORDER BY id OFFSET $1 LIMIT 1"
    ))
    .bind(sandbox_count / 2)
    .fetch_one(&db.pool)
    .await?;
    let k8s = SubstrateKind::Kubernetes.as_str();
    let cases = [
        (
            "candidates_page first page",
            format!(
                "PREPARE plan_under_test(text, text, bigint) AS {}",
                CANDIDATES_FIRST_PAGE_QUERY.as_str()
            ),
            format!("EXECUTE plan_under_test('{k8s}', '{source_str}', 20)"),
        ),
        (
            "candidates_page after cursor",
            format!(
                "PREPARE plan_under_test(text, text, uuid, bigint) AS {}",
                CANDIDATES_AFTER_PAGE_QUERY.as_str()
            ),
            format!("EXECUTE plan_under_test('{k8s}', '{source_str}', '{midpoint}', 20)"),
        ),
    ];

    let mut measured = Vec::new();
    for (label, prepare, execute) in cases {
        for mode in PLAN_CACHE_MODES {
            let plan = explain_prepared(&db.pool, &prepare, &execute, mode).await?;
            let (rows, outline) = (plan.rows_handled(), plan.outline());
            assert!(
                rows > 0.0,
                "{label} ({mode}): no rows parsed; plan was:{outline}"
            );
            assert!(
                rows <= 450.0,
                "{label} ({mode}, {sandbox_count}) handled {rows} rows; plan:{outline}"
            );
            measured.push((format!("{label} ({mode})"), plan.blocks_touched(), outline));
        }
    }
    Ok(measured)
}

#[tokio::test(flavor = "current_thread")]
async fn candidates_page_bounds_plan_rows_and_block_growth() -> TestResult {
    let (Some(small_db), Some(large_db)) = (try_pg_test_db().await?, try_pg_test_db().await?)
    else {
        return Ok(());
    };
    let (small, large) = tokio::try_join!(
        measure_candidates_page_plans(&small_db, 300),
        measure_candidates_page_plans(&large_db, 1_200),
    )?;
    for ((label, small_blocks, _), (_, large_blocks, outline)) in small.iter().zip(&large) {
        let growth = large_blocks / small_blocks.max(1.0);
        assert!(
            growth <= 2.5,
            "{label}: touched {small_blocks} blocks at 300 and {large_blocks} at 1200 ({growth:.2}x > 2.50x);{outline}",
        );
    }
    Ok(())
}
