//! The reads a sandbox campaign's driver finds and re-reads its sandboxes
//! with.

use super::*;

const K8S: &str = SubstrateKind::Kubernetes.as_str();

async fn candidates(
    pool: &PgPool,
    campaign: CampaignId,
    lifecycles: &[SandboxLifecycle],
    after: Option<Uuid>,
    limit: u32,
) -> TestResult<Vec<Uuid>> {
    Ok(
        sandbox_candidates(pool, campaign, K8S, lifecycles, after, limit, MAX_ATTEMPTS)
            .await?
            .into_iter()
            .map(|candidate| candidate.sandbox_id)
            .collect(),
    )
}

#[tokio::test(flavor = "current_thread")]
async fn candidates_are_published_sandboxes_of_the_substrate_and_lifecycles_without_items()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let campaign = insert_campaign(&db.pool, CampaignSeed::default()).await?;
    let node = node(&db.pool).await?;
    let k8s = SubstrateKind::Kubernetes;
    let mut stopped = Vec::new();
    for _ in 0..3 {
        stopped.push(insert_sandbox(&db.pool, k8s, SandboxLifecycle::Stopped, Some(node)).await?);
    }
    stopped.sort();
    let started = insert_sandbox(&db.pool, k8s, SandboxLifecycle::Started, Some(node)).await?;
    // Out of scope: another substrate, another lifecycle, or never published.
    insert_sandbox(
        &db.pool,
        SubstrateKind::Space,
        SandboxLifecycle::Stopped,
        Some(node),
    )
    .await?;
    insert_sandbox(&db.pool, k8s, SandboxLifecycle::Suspended, Some(node)).await?;
    insert_sandbox(&db.pool, k8s, SandboxLifecycle::Stopped, None).await?;

    let stopped_only = [SandboxLifecycle::Stopped];
    let page = sandbox_candidates(
        &db.pool,
        campaign,
        K8S,
        &stopped_only,
        None,
        2,
        MAX_ATTEMPTS,
    )
    .await?;
    assert_eq!(
        page.iter()
            .map(|candidate| candidate.sandbox_id)
            .collect::<Vec<_>>(),
        stopped[..2]
    );
    assert_eq!(page[0].runtime_version.as_deref(), Some("1.15.1"));
    assert_eq!(
        page[0].execution_metadata.as_ref(),
        Some(&serde_json::json!({ "environment": environment(0).to_string() }))
    );
    assert_eq!(
        candidates(&db.pool, campaign, &stopped_only, Some(stopped[1]), 2).await?,
        stopped[2..]
    );

    // A sandbox the campaign already has is no longer a candidate.
    insert_pending(
        &Db::from(db.pool.clone()),
        campaign,
        SubjectKind::Sandbox,
        &stopped[..1],
        MAX_ATTEMPTS,
    )
    .await?;
    let with_running = [SandboxLifecycle::Stopped, SandboxLifecycle::Started];
    let mut all = candidates(&db.pool, campaign, &with_running, None, 10).await?;
    all.sort();
    let mut expected = vec![stopped[1], stopped[2], started];
    expected.sort();
    assert_eq!(all, expected);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn candidates_bound_to_another_environment_are_left_out() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let campaign = insert_campaign(&db.pool, CampaignSeed::default()).await?;
    let node = node(&db.pool).await?;
    let k8s = SubstrateKind::Kubernetes;
    let on_source = insert_sandbox(&db.pool, k8s, SandboxLifecycle::Stopped, Some(node)).await?;
    let mut by_metadata = Vec::new();
    for metadata in [
        serde_json::json!({ "environment": environment(9).to_string() }),
        // Not a string: unbound, so the caller attributes it.
        serde_json::json!({ "environment": 7 }),
        serde_json::json!({}),
    ] {
        let sandbox = insert_sandbox(&db.pool, k8s, SandboxLifecycle::Stopped, Some(node)).await?;
        sqlx::query(sql!(
            "UPDATE sandbox_observed_states SET execution_metadata = $2 WHERE sandbox_id = $1"
        ))
        .bind(sandbox)
        .bind(metadata)
        .execute(&db.pool)
        .await?;
        by_metadata.push(sandbox);
    }

    let mut found = candidates(&db.pool, campaign, &[SandboxLifecycle::Stopped], None, 10).await?;
    found.sort();
    let mut expected = vec![on_source, by_metadata[1], by_metadata[2]];
    expected.sort();
    assert_eq!(found, expected);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn only_a_skipped_item_with_leases_left_is_a_candidate_again() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let campaign = insert_campaign(
        &db.pool,
        CampaignSeed {
            per_node: 4,
            per_cluster: 4,
            ..CampaignSeed::default()
        },
    )
    .await?;
    let node = node(&db.pool).await?;
    let sandboxes = pending_on(&db, campaign, Some(node), 4).await?;
    let leased = lease(&db, campaign).await?;
    let outcome_of = |sandbox: Uuid| match sandboxes.iter().position(|id| *id == sandbox) {
        Some(0) => ItemOutcome::Skipped(ItemError::new("the sandbox had started")),
        Some(1) => ItemOutcome::Done,
        Some(2) => ItemOutcome::Failed(ItemError::new("the boot failed")),
        _ => ItemOutcome::Retry(ItemError::new("busy")),
    };
    for item in &leased {
        finish_item(&db.pool, item, &outcome_of(item.subject_id)).await?;
    }
    // A fifth sandbox, skipped after using up its leases, and a sixth,
    // retired.
    let stopped = |pool| {
        insert_sandbox(
            pool,
            SubstrateKind::Kubernetes,
            SandboxLifecycle::Stopped,
            Some(node),
        )
    };
    let exhausted = stopped(&db.pool).await?;
    skipped(&db.pool, campaign, exhausted, MAX_ATTEMPTS as i64).await?;
    let retired = stopped(&db.pool).await?;
    skipped(&db.pool, campaign, retired, 1).await?;
    retire_skipped(&db.pool, campaign, SubjectKind::Sandbox, &[retired]).await?;

    // Only the skipped sandbox with leases left is a candidate again; the
    // others keep their items.
    assert_eq!(
        candidates(&db.pool, campaign, &[SandboxLifecycle::Stopped], None, 10).await?,
        vec![sandboxes[0]]
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_subject_sandbox_reads_its_lifecycle_and_published_execution() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node = node(&db.pool).await?;
    let published = insert_sandbox(
        &db.pool,
        SubstrateKind::Kubernetes,
        SandboxLifecycle::Paused,
        Some(node),
    )
    .await?;
    let unpublished = insert_sandbox(
        &db.pool,
        SubstrateKind::Kubernetes,
        SandboxLifecycle::Stopped,
        None,
    )
    .await?;

    let read = subject_sandbox(&db.pool, published)
        .await?
        .expect("the sandbox exists");
    assert_eq!(read.lifecycle, "paused");
    let execution = read
        .execution
        .expect("the sandbox's publish carries an execution");
    assert_eq!(execution.sandbox_id, published);
    assert_eq!(
        execution
            .execution_metadata
            .as_ref()
            .and_then(|metadata| metadata.get("environment"))
            .and_then(serde_json::Value::as_str),
        Some(environment(0).to_string().as_str())
    );
    assert_eq!(execution.runtime_version.as_deref(), Some("1.15.1"));
    let read = subject_sandbox(&db.pool, unpublished)
        .await?
        .expect("an unpublished sandbox still exists");
    assert_eq!(read.lifecycle, "stopped");
    assert!(
        !read.pinned_stop_disk && read.execution.is_none() && read.stop_disk_execution.is_none()
    );
    let art = Uuid::now_v7();
    let env1 = serde_json::json!({ "environment": environment(1).to_string() });
    sqlx::query(sql!("INSERT INTO snapshots (id, sandbox_id, org_id, type, state, local_artifact_id, artifact_kind, artifact_origin, runtime, runtime_version, state_format_name, state_format_version, execution_metadata) VALUES ($1, $2, $3, 'disk', 'ready', $4, 'disk', 'stop', 'firecracker', '1.15.1', 'firecracker-snapshot', '9.0.0', $5)"))
        .bind(Uuid::now_v7()).bind(unpublished).bind(SEED_ORG_ID).bind(art).bind(&env1).execute(&db.pool).await?;
    sqlx::query(sql!("UPDATE sandboxes SET current_local_artifact_id = $2, current_local_artifact_kind = 'disk', current_local_artifact_origin = 'stop' WHERE id = $1"))
        .bind(unpublished).bind(art).execute(&db.pool).await?;
    let evac = subject_sandbox(&db.pool, unpublished)
        .await?
        .expect("exists");
    assert!(evac.pinned_stop_disk && evac.execution.is_none());
    assert_eq!(
        evac.effective_execution()
            .and_then(|e| e.execution_metadata.as_ref()),
        Some(&env1)
    );
    let env0 = serde_json::json!({ "environment": environment(0).to_string() });
    sqlx::query(sql!("INSERT INTO sandbox_observed_states (sandbox_id, node_id, status, runtime, runtime_version, execution_metadata) VALUES ($1, $2, 'stopped', 'firecracker', '1.15.1', $3)"))
        .bind(unpublished).bind(node).bind(&env0).execute(&db.pool).await?;
    let stale_and_disk = subject_sandbox(&db.pool, unpublished)
        .await?
        .expect("exists");
    assert!(stale_and_disk.execution.is_some() && stale_and_disk.stop_disk_execution.is_some());
    assert_eq!(
        stale_and_disk
            .effective_execution()
            .and_then(|e| e.execution_metadata.as_ref()),
        Some(&env1)
    );
    assert_eq!(subject_sandbox(&db.pool, Uuid::now_v7()).await?, None);
    Ok(())
}

/// A campaign and a start judge a publish by one rule: a sandbox is a
/// candidate, and its subject read carries an execution, exactly when the
/// start's read of its published execution finds one.
#[tokio::test(flavor = "current_thread")]
async fn a_campaign_and_a_start_agree_on_which_publishes_are_evidence() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let campaign = insert_campaign(&db.pool, CampaignSeed::default()).await?;
    let node = node(&db.pool).await?;
    // (execution_metadata, runtime_version, state_format_version), and
    // whether the start reads it as evidence.
    let shapes: [(Option<serde_json::Value>, Option<&str>, Option<&str>); 5] = [
        (
            Some(serde_json::json!({ "environment": environment(0).to_string() })),
            None,
            None,
        ),
        (None, Some("1.15.1"), None),
        (None, None, Some("9.0.0")),
        // An object without an environment is still a published execution.
        (Some(serde_json::json!({})), None, None),
        (None, None, None),
    ];
    let mut sandboxes = Vec::new();
    for (metadata, runtime_version, state_format_version) in shapes {
        let sandbox = insert_sandbox(
            &db.pool,
            SubstrateKind::Kubernetes,
            SandboxLifecycle::Stopped,
            Some(node),
        )
        .await?;
        sqlx::query(sql!(
            "UPDATE sandbox_observed_states
             SET execution_metadata = $2, runtime_version = $3, state_format_version = $4
             WHERE sandbox_id = $1"
        ))
        .bind(sandbox)
        .bind(metadata)
        .bind(runtime_version)
        .bind(state_format_version)
        .execute(&db.pool)
        .await?;
        sandboxes.push(sandbox);
    }

    let found = candidates(&db.pool, campaign, &[SandboxLifecycle::Stopped], None, 10).await?;
    let mut evidence = Vec::new();
    for sandbox in &sandboxes {
        let start = pplx_space_sandbox_teardown::observed_states::last_published_execution(
            &db.pool,
            pplx_space_sandbox_model::SandboxId::from_uuid(*sandbox),
        )
        .await?
        .is_some();
        let subject = subject_sandbox(&db.pool, *sandbox)
            .await?
            .expect("the sandbox exists")
            .execution
            .is_some();
        assert_eq!(
            found.contains(sandbox),
            start,
            "candidate vs start for {sandbox}"
        );
        assert_eq!(subject, start, "subject read vs start for {sandbox}");
        evidence.push(start);
    }
    assert_eq!(evidence, [true, true, true, true, false]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn force_restart_candidates_and_pending_target_queries_enforce_scope_gates_and_receipts()
-> TestResult {
    use SandboxLifecycle::{Paused, Restoring, Started, Stopped};
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let store_db = Db::from(db.pool.clone());
    let seed = CampaignSeed {
        kind: CampaignKind::SandboxForceRestarts,
        per_node: 1,
        per_cluster: 2,
        ..CampaignSeed::default()
    };
    let campaign = insert_campaign(&db.pool, seed).await?;
    let (node_a, node_b) = (node(&db.pool).await?, node(&db.pool).await?);
    let k8s = SubstrateKind::Kubernetes;
    let s_pub = insert_sandbox(&db.pool, k8s, Started, Some(node_a)).await?;
    let s_unpub = insert_sandbox(&db.pool, k8s, Started, None).await?;
    let s_trans = insert_sandbox(&db.pool, k8s, Restoring, None).await?;
    let s_other_env = insert_sandbox(&db.pool, k8s, Started, Some(node_a)).await?;
    insert_sandbox(&db.pool, k8s, Stopped, None).await?;
    insert_sandbox(&db.pool, SubstrateKind::Space, Started, Some(node_a)).await?;
    let env1 = serde_json::json!({ "environment": environment(1).to_string() });
    let set_env =
        sql!("UPDATE sandbox_observed_states SET execution_metadata = $2 WHERE sandbox_id = $1");
    sqlx::query(set_env)
        .bind(s_other_env)
        .bind(&env1)
        .execute(&db.pool)
        .await?;

    let pool = &db.pool;
    let lcs = [Started, Paused, Restoring];
    let probe = |after, limit| {
        force_restart_candidates(pool, campaign, k8s, &lcs, after, limit, MAX_ATTEMPTS)
    };
    assert_eq!(probe(None, 0).await?.probed, 0);
    assert_eq!(probe(Some(Uuid::max()), 10).await?.probed, 0);
    let found = probe(None, 10).await?;
    assert!(found.probed >= 3 && found.last_probed.is_some());
    let mut ids: Vec<Uuid> = found.candidates.iter().map(|r| r.sandbox_id).collect();
    ids.sort();
    let mut expected = vec![s_pub, s_unpub, s_trans];
    expected.sort();
    assert_eq!(ids, expected);
    let unpub = found.candidates.iter().find(|r| r.sandbox_id == s_unpub);
    assert!(unpub.unwrap().execution.is_none());

    let t_stopped = insert_sandbox(pool, k8s, Stopped, Some(node_b)).await?;
    let t_art = Uuid::now_v7();
    sqlx::query(sql!("INSERT INTO snapshots (id, sandbox_id, org_id, type, state, local_artifact_id, artifact_kind, artifact_origin, runtime, runtime_version, state_format_name, state_format_version, execution_metadata) VALUES ($1, $2, $3, 'disk', 'ready', $4, 'disk', 'stop', 'firecracker', '1.15.1', 'firecracker-snapshot', '9.0.0', $5)"))
        .bind(Uuid::now_v7()).bind(t_stopped).bind(SEED_ORG_ID).bind(t_art).bind(&env1).execute(pool).await?;
    sqlx::query(sql!("UPDATE sandboxes SET current_local_artifact_id = $2, current_local_artifact_kind = 'disk', current_local_artifact_origin = 'stop' WHERE id = $1"))
        .bind(t_stopped).bind(t_art).execute(pool).await?;
    use SubjectKind::Sandbox as Sbx;
    let t_settled = insert_sandbox(pool, k8s, Started, Some(node_b)).await?;
    let t_deleted = Uuid::now_v7();
    let sub = [s_pub, t_stopped, t_settled, t_deleted];
    insert_pending(&store_db, campaign, Sbx, &sub, MAX_ATTEMPTS).await?;
    let lease_1 = |id: Uuid| {
        let store_db = &store_db;
        async move {
            let mut cur = Some(Uuid::from_u128(id.as_u128() - 1));
            let [item] = lease_items_after(store_db, campaign, &mut cur, LEASE, 1)
                .await
                .unwrap()
                .try_into()
                .unwrap();
            assert_eq!(item.subject_id, id);
            item
        }
    };
    let retry = |m: &str| ItemOutcome::Retry(ItemError::new(m));
    let rel_busy = ItemOutcome::Release(ItemError::new("busy"));
    let r_stop = retry("stopped on target");
    let r_starting = retry("poll lost");
    for (id, partial, starting, out) in [
        (s_pub, false, false, rel_busy),
        (t_stopped, true, false, r_stop),
        (t_deleted, true, true, r_starting),
    ] {
        let item = lease_1(id).await;
        if partial {
            let mut tx = store_db.begin().await?;
            assert!(mark_leased_partial_move(&mut tx, &item).await?);
            if starting {
                assert!(mark_leased_starting_on_target(&mut tx, &item).await?);
            }
            tx.commit().await?;
        }
        assert!(finish_item(pool, &item, &out).await?);
    }
    // Mark `t_settled` started on target after starting its run, then return it
    // to pending with its settled target receipt intact.
    let item_settled = lease_1(t_settled).await;
    let mut tx = store_db.begin().await?;
    assert!(mark_leased_partial_move(&mut tx, &item_settled).await?);
    assert!(mark_started_on_target(&mut tx, campaign, Sbx, t_settled).await?);
    tx.commit().await?;
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET phase = 'pending', lease_token = NULL, lease_expires_at = NULL
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(t_settled)
    .execute(pool)
    .await?;
    lease_1(t_deleted).await;
    super::lapse_in(pool, campaign, -1_000).await?;
    assert_eq!(
        redrive_expired(pool, campaign, MAX_ATTEMPTS)
            .await?
            .requeued,
        1
    );

    type Spt = crate::StartedPendingTargetSandbox;
    let held_settled = lease_1(t_settled).await;
    let st_page = stopped_pending_target_sandboxes(pool, campaign, k8s, &[], None, 10).await?;
    let st_row = |i: &Spt| {
        (
            i.sandbox_id,
            i.remaining_node_slots,
            i.remaining_cluster_slots,
        )
    };
    let st_items: Vec<_> = st_page.items.iter().map(st_row).collect();
    assert_eq!(st_items, vec![(t_stopped, Some(1), 1)]);
    // Return `t_settled` to pending with its settled target receipt intact so
    // `started_pending_target_sandboxes` observes both settled and starting items.
    sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET phase = 'pending', lease_token = NULL, lease_expires_at = NULL
         WHERE campaign_id = $1 AND subject_id = $2"
    ))
    .bind(campaign)
    .bind(t_settled)
    .execute(pool)
    .await?;
    let _ = held_settled;
    let started_q = async |nodes: &[NodeId], cur, lim| {
        started_pending_target_sandboxes(pool, campaign, k8s, nodes, cur, lim).await
    };
    let ex = started_q(&[node_b], None, 10).await?;
    let ex_row = |i: &Spt| {
        (
            i.sandbox_id,
            i.started_on_target,
            i.starting_on_target,
            i.sandbox.is_some(),
        )
    };
    let mut got: Vec<_> = ex.items.iter().map(ex_row).collect();
    got.sort_by_key(|t| t.0);
    let mut want = vec![
        (t_settled, true, false, true),
        (t_deleted, false, true, false),
    ];
    want.sort_by_key(|t| t.0);
    assert_eq!(got, want);
    let set_reach = async |r: bool| {
        let q = sql!("UPDATE node_status_snapshots SET reachable = $2 WHERE node_id = $1");
        sqlx::query(q)
            .bind(node_b.as_uuid())
            .bind(r)
            .execute(pool)
            .await
    };
    set_reach(false).await?;
    let nl_ids = [t_stopped, t_settled, t_deleted];
    let leased_nl = lease_selected_items(&store_db, campaign, &nl_ids, LEASE, 3).await?;
    let nl_pairs: Vec<_> = leased_nl
        .iter()
        .map(|i| (i.subject_id, i.node_id))
        .collect();
    assert_eq!(nl_pairs, vec![(t_settled, None), (t_deleted, None)]);
    for item in &leased_nl {
        let want = if item.subject_id == t_settled {
            ItemPhase::Done
        } else {
            ItemPhase::Pending
        };
        assert_eq!(
            finish_item_phase(pool, item, &retry("rpc timeout")).await?,
            Some(want)
        );
    }
    set_reach(true).await?;
    let w1 = started_q(&[], None, 2).await?;
    let w2 = started_q(&[], w1.last_probed, 10).await?;
    assert_eq!(
        (w1.probed + w2.probed, w1.items.len() + w2.items.len()),
        (3, 2)
    );
    let t_k8s = insert_sandbox(pool, k8s, Stopped, Some(node_a)).await?;
    let t_space = insert_sandbox(pool, SubstrateKind::Space, Stopped, Some(node_a)).await?;
    let t_space_settled = insert_sandbox(pool, SubstrateKind::Space, Stopped, Some(node_a)).await?;
    let t_unstarted = insert_sandbox(pool, k8s, Started, Some(node_a)).await?;
    sqlx::query(set_env)
        .bind(t_unstarted)
        .bind(&env1)
        .execute(pool)
        .await?;
    insert_pending(
        &store_db,
        campaign,
        Sbx,
        &[t_k8s, t_space, t_space_settled, t_unstarted],
        MAX_ATTEMPTS,
    )
    .await?;
    let u1 = lease_1(t_unstarted).await;
    assert!(finish_item(pool, &u1, &retry("")).await?);
    assert!(
        started_q(&[], None, 10)
            .await?
            .items
            .iter()
            .all(|i| i.sandbox_id != t_unstarted)
    );
    let u2 = lease_1(t_unstarted).await;
    assert!(finish_item(pool, &u2, &ItemOutcome::Release(ItemError::new("busy"))).await?);
    let cleanup = format!(
        "{}err",
        crate::items::receipts::TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX
    );
    for (id, settled) in [(t_k8s, false), (t_space, false), (t_space_settled, true)] {
        let item = lease_1(id).await;
        let mut tx = pool.begin().await?;
        assert!(crate::mark_leased_partial_move(&mut *tx, &item).await?);
        assert!(crate::mark_leased_starting_on_target(&mut *tx, &item).await?);
        if settled {
            assert!(crate::mark_leased_started_on_target(&mut *tx, &item).await?);
        } else {
            assert!(crate::mark_leased_target_start_failed(&mut *tx, &item, "err").await?);
        }
        tx.commit().await?;
        assert!(finish_item(pool, &item, &retry("err")).await?);
    }
    let cross: Vec<_> = started_q(&[], None, 10)
        .await?
        .items
        .into_iter()
        .map(|i| (i.sandbox_id, i.starting_on_target))
        .collect();
    assert!(
        cross.contains(&(t_k8s, true))
            && cross
                .iter()
                .all(|i| i.0 != t_space && i.0 != t_space_settled && i.0 != t_unstarted)
    );
    pause_campaign(&store_db, campaign, &PhaseChange::default()).await?;
    assert!(!started_q(&[], None, 10).await?.gate_open);
    resume_campaign(&store_db, campaign, &PhaseChange::default(), false).await?;
    lease_1(t_k8s).await;
    abort_campaign(&store_db, campaign, &PhaseChange::default()).await?;
    super::lapse_in(pool, campaign, -1_000).await?;
    assert_eq!(release_lapsed_in_finished(pool).await?, 1);
    let err_q = sql!(
        "SELECT last_error FROM runtime_upgrade_items WHERE campaign_id = $1 AND subject_id = $2"
    );
    let stored_err: Option<String> = sqlx::query_scalar(err_q)
        .bind(campaign)
        .bind(t_k8s)
        .fetch_one(pool)
        .await?;
    assert_eq!(stored_err.as_deref(), Some(cleanup.as_str()));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn force_restart_candidates_bounds_enrolled_prefix_scan_under_both_plan_modes() -> TestResult
{
    use SandboxLifecycle::{Paused, Restoring, Started};
    use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, explain_prepared};

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, k8s) = (&db.pool, SubstrateKind::Kubernetes);
    let seed = CampaignSeed {
        kind: CampaignKind::SandboxForceRestarts,
        ..CampaignSeed::default()
    };
    let campaign = insert_campaign(pool, seed).await?;
    let (worker, env0_buf) = (node(pool).await?, environment(0).to_string());
    let env0 = env0_buf.as_str();
    let analyze = || {
        let q = sql!("ANALYZE sandboxes, sandbox_observed_states, runtime_upgrade_items");
        sqlx::query(q).execute(pool)
    };
    let lifecycles = [Started, Paused, Restoring];
    let probe = |after, limit| {
        force_restart_candidates(pool, campaign, k8s, &lifecycles, after, limit, MAX_ATTEMPTS)
    };
    let seed_stopped_batch = |start: i64, count: i64| async move {
        sqlx::query_scalar::<_, Uuid>(sql!(
            "WITH batch AS (
                 SELECT ('00000000-0000-7000-8000-' || lpad(to_hex(seq), 12, '0'))::uuid AS id
                 FROM generate_series($1, $1 + $2 - 1) AS seq
             ),
             ins AS (
                 INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, network_policy_generation)
                 SELECT id, $3, $4, $5, 'stopped', 'off_node', 1 FROM batch RETURNING id
             ) SELECT id FROM ins ORDER BY id DESC LIMIT 1"
        ))
        .bind(start).bind(count).bind(SEED_USER_ID).bind(SEED_ORG_ID).bind(k8s)
        .fetch_one(pool).await
    };
    let seed_enrolled_batch = |start: i64, count: i64| async move {
        sqlx::query_scalar::<_, Uuid>(sql!(
            "WITH batch AS (
                 SELECT ('00000000-0000-7000-8000-' || lpad(to_hex(seq), 12, '0'))::uuid AS id
                 FROM generate_series($1, $1 + $2 - 1) AS seq
             ),
             ins_s AS (
                 INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, network_policy_generation)
                 SELECT id, $3, $4, $5, 'started', 'on_node', 1 FROM batch
             ),
             ins_o AS (
                 INSERT INTO sandbox_observed_states (sandbox_id, node_id, status, runtime, runtime_version, execution_metadata)
                 SELECT id, $6, 'started', 'firecracker', '1.15.1', jsonb_build_object('environment', $7::text) FROM batch
             ),
             ins_i AS (
                 INSERT INTO runtime_upgrade_items (campaign_id, subject_kind, subject_id, phase, attempts)
                 SELECT $8, 'sandbox', id, 'done', 1 FROM batch RETURNING subject_id
             ) SELECT subject_id FROM ins_i ORDER BY subject_id LIMIT 1"
        ))
        .bind(start).bind(count).bind(SEED_USER_ID).bind(SEED_ORG_ID).bind(k8s).bind(worker).bind(env0).bind(campaign)
        .fetch_one(pool).await
    };
    let seed_candidate = |seq: i64| async move {
        sqlx::query_scalar::<_, Uuid>(sql!(
            "WITH s AS (
                 INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, network_policy_generation)
                 VALUES (('00000000-0000-7000-8000-' || lpad(to_hex($1::bigint), 12, '0'))::uuid, $2, $3, $4, 'started', 'on_node', 1)
                 RETURNING id
             ),
             o AS (
                 INSERT INTO sandbox_observed_states (sandbox_id, node_id, status, runtime, runtime_version, execution_metadata)
                 SELECT id, $5, 'started', 'firecracker', '1.15.1', jsonb_build_object('environment', $6::text) FROM s
             ) SELECT id FROM s"
        ))
        .bind(seq).bind(SEED_USER_ID).bind(SEED_ORG_ID).bind(k8s).bind(worker).bind(env0)
        .fetch_one(pool).await
    };

    let last_stopped = seed_stopped_batch(1, 256).await?;
    let first_enrolled = seed_enrolled_batch(257, 256).await?;
    let tail_512 = seed_candidate(513).await?;
    analyze().await?;

    let first = probe(None, 1).await?;
    assert_eq!((first.probed, first.candidates.len()), (1, 0));
    assert!(first.last_probed.is_some());
    let enrolled_1 = probe(Some(last_stopped), 1).await?;
    assert_eq!(
        (
            enrolled_1.probed,
            enrolled_1.candidates.len(),
            enrolled_1.last_probed
        ),
        (1, 0, Some(first_enrolled))
    );

    let (mut cursor, mut found, mut pages) = (None, Vec::new(), 0usize);
    while pages < 8 {
        pages += 1;
        let page = probe(cursor, 128).await?;
        found.extend(page.candidates.into_iter().map(|c| c.sandbox_id));
        if page.probed < 128 {
            break;
        }
        assert!(page.last_probed > cursor);
        cursor = page.last_probed;
    }
    assert!(pages < 8);
    assert_eq!(found, vec![tail_512]);

    let frc = crate::sandboxes::FORCE_RESTART_CANDIDATES.as_str();
    let prepare = format!(
        "PREPARE frc_probe (uuid, text, text[], bigint, text, text, bigint, uuid) AS {frc}"
    );
    let exec_at = |start: Uuid| {
        format!(
            "EXECUTE frc_probe ('{campaign}', '{}', ARRAY['started','paused','restoring'], 1, 'sandbox', 'skipped', 5, '{start}')",
            k8s.as_str()
        )
    };
    let starts = [Uuid::nil(), first_enrolled];
    let measure = async || {
        let mut out = Vec::new();
        for start in starts {
            let execute = exec_at(start);
            for mode in PLAN_CACHE_MODES {
                let p = explain_prepared(pool, &prepare, &execute, mode).await?;
                let (r, b, o) = (p.rows_handled(), p.blocks_touched(), p.outline());
                out.push((start, mode, r, b, o));
            }
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(out)
    };
    let small = measure().await?;

    sqlx::query(sql!("INSERT INTO runtime_upgrade_items (campaign_id, subject_kind, subject_id, phase, attempts) VALUES ($1, 'sandbox', $2, 'done', 1)"))
        .bind(campaign).bind(tail_512).execute(pool).await?;
    seed_enrolled_batch(514, 511).await?;
    seed_stopped_batch(1025, 1024).await?;
    let _tail_2048 = seed_candidate(2049).await?;
    analyze().await?;

    for ((_, _, rows_512, blocks_512, _), (start, mode, rows, blocks, outline)) in
        small.into_iter().zip(measure().await?)
    {
        assert!(
            rows <= 30.0 && rows <= rows_512 * 1.5 + 6.0,
            "{start} {mode}: {rows_512} -> {rows}: {outline}"
        );
        assert!(
            blocks <= blocks_512 * 1.5 + 12.0,
            "{start} {mode}: {blocks_512} -> {blocks}: {outline}"
        );
    }
    Ok(())
}
