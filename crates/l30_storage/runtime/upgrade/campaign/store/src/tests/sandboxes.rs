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
    let r_settled = retry("after target start settled");
    let r_starting = retry("while starting on target: poll lost");
    for (id, partial, out) in [
        (s_pub, false, rel_busy),
        (t_stopped, true, r_stop),
        (t_settled, true, r_settled),
        (t_deleted, true, r_starting),
    ] {
        let item = lease_1(id).await;
        if partial {
            let mut tx = store_db.begin().await?;
            assert!(mark_leased_partial_move(&mut tx, &item).await?);
            tx.commit().await?;
        }
        assert!(finish_item(pool, &item, &out).await?);
    }
    for id in [t_settled, t_deleted] {
        lease_1(id).await;
    }
    super::lapse_in(pool, campaign, -1_000).await?;
    assert_eq!(
        redrive_expired(pool, campaign, MAX_ATTEMPTS)
            .await?
            .requeued,
        2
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
    assert!(finish_item(pool, &held_settled, &retry("after target start settled")).await?);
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
        assert!(finish_item(pool, item, &retry("rpc timeout")).await?);
    }
    set_reach(true).await?;
    let w1 = started_q(&[], None, 2).await?;
    let w2 = started_q(&[], w1.last_probed, 10).await?;
    assert_eq!(
        (w1.probed + w2.probed, w1.items.len() + w2.items.len()),
        (4, 3)
    );
    let t_k8s = insert_sandbox(pool, k8s, Stopped, Some(node_a)).await?;
    let t_space = insert_sandbox(pool, SubstrateKind::Space, Stopped, Some(node_a)).await?;
    insert_pending(&store_db, campaign, Sbx, &[t_k8s, t_space], MAX_ATTEMPTS).await?;
    let cleanup = format!(
        "{}err",
        crate::sandboxes::TARGET_START_FAILED_CLEANUP_PREFIX
    );
    for id in [t_k8s, t_space] {
        let item = lease_1(id).await;
        assert!(finish_item(pool, &item, &retry(&cleanup)).await?);
    }
    let cross: Vec<_> = started_q(&[], None, 10)
        .await?
        .items
        .into_iter()
        .map(|i| (i.sandbox_id, i.starting_on_target))
        .collect();
    assert!(cross.contains(&(t_k8s, true)) && cross.iter().all(|i| i.0 != t_space));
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
async fn external_operation_and_stopped_ownership_fences_classify_races_and_handoffs() -> TestResult
{
    use ExternalOperation::{InFlight as OpFly, None as OpNone, Succeeded as OpOk};
    use StoppedExecutionOwnership::{InFlight, Owned, Superseded};
    use pplx_space_public_api::OperationKind::{
        RollbackSandbox as Roll, StartSandbox as Start, StopSandbox as Stop, WakeSandbox as Wake,
    };
    use pplx_space_public_api::OperationState::{Failed, Queued, Running, Succeeded as OkSt};
    use pplx_space_public_api::PublicSandboxId;
    use pplx_space_sandbox_model::SandboxId;

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, node, k8s) = (&db.pool, node(&db.pool).await?, SubstrateKind::Kubernetes);
    let since = time::OffsetDateTime::from_unix_timestamp(1_760_000_000)?;
    let (mid, disp) = (
        since + time::Duration::seconds(5),
        since + time::Duration::seconds(10),
    );
    let j0 = serde_json::json!({});
    let jd = serde_json::json!({"controller_response": {"already_completed": true}});
    let ja = serde_json::json!({"rollback": {"auto_restart": true}});
    let ins_op = sql!(
        "INSERT INTO public_operations (operation_id, org_id, actor_user_id, kind, target_type, target_id, state, payload_json, result_json, requested_at, completed_at)
         VALUES ($1, $2, $3, $4, 'sandbox', $5, $6, $7, $8, $9, $10)"
    );

    let put_op = async |tid: &str,
                        ok: pplx_space_public_api::OperationKind,
                        ost: pplx_space_public_api::OperationState,
                        req,
                        done,
                        opay,
                        ores| {
        let q = sqlx::query(ins_op)
            .bind(Uuid::now_v7())
            .bind(SEED_ORG_ID)
            .bind(SEED_USER_ID);
        q.bind(ok.as_str())
            .bind(tid)
            .bind(ost.as_str())
            .bind(opay)
            .bind(ores)
            .bind(req)
            .bind(done)
            .execute(pool)
            .await
    };
    for (k, st, at, pay, res, wake, es, ea) in [
        (Stop, Queued, since, &j0, &j0, None, OpFly, OpNone),
        (Wake, Running, since, &j0, &j0, None, OpNone, OpFly),
        (Stop, Failed, disp, &j0, &j0, None, OpNone, OpNone),
        (Start, OkSt, disp, &j0, &j0, None, OpNone, OpOk),
        (Stop, OkSt, mid, &j0, &jd, None, OpNone, OpNone),
        (Roll, OkSt, mid, &ja, &j0, None, OpNone, OpOk),
        (Roll, OkSt, mid, &j0, &j0, None, OpOk, OpOk),
        (Stop, OkSt, mid, &j0, &j0, Some(&j0), OpNone, OpOk),
        (Stop, OkSt, mid, &j0, &j0, Some(&jd), OpOk, OpOk),
    ] {
        let sbx = insert_sandbox(pool, k8s, SandboxLifecycle::Stopped, Some(node)).await?;
        let tid = PublicSandboxId::from(SandboxId::from_uuid(sbx)).to_string();
        let wt = mid + time::Duration::seconds(1);
        for (ok, ost, oat, opay, ores) in
            std::iter::once((k, st, at, pay, res)).chain(wake.map(|wr| (Wake, OkSt, wt, &j0, wr)))
        {
            let done = (ost != Queued && ost != Running).then_some(oat);
            put_op(&tid, ok, ost, oat, done, opay, ores).await?;
        }
        assert_eq!(external_stop_since(pool, sbx, since, disp).await?, es);
        assert_eq!(external_activation_since(pool, sbx, since).await?, ea);
    }
    let sbx_idem = insert_sandbox(pool, k8s, SandboxLifecycle::Stopped, Some(node)).await?;
    let tid_idem = PublicSandboxId::from(SandboxId::from_uuid(sbx_idem)).to_string();
    put_op(
        &tid_idem,
        Wake,
        OkSt,
        since - time::Duration::seconds(5),
        Some(mid),
        &j0,
        &jd,
    )
    .await?;
    assert_eq!(
        external_activation_since(pool, sbx_idem, since).await?,
        OpNone
    );

    let sbx = insert_sandbox(pool, k8s, SandboxLifecycle::Stopped, Some(node)).await?;
    let stopped_at: time::OffsetDateTime = sqlx::query_scalar(sql!(
        "SELECT lifecycle_changed_at FROM sandboxes WHERE id = $1"
    ))
    .bind(sbx)
    .fetch_one(pool)
    .await?;
    let snap_at = stopped_at + time::Duration::seconds(5);
    let halted_at = stopped_at + time::Duration::seconds(6);
    let replaced_at = stopped_at + time::Duration::seconds(7);
    let pod_ok = pplx_space_k8s_ids::PodUid::parse("pod-gen-1")?;
    let pod_bad = pplx_space_k8s_ids::PodUid::parse("pod-other")?;
    let (art_1, art_2) = (Uuid::now_v7(), Uuid::now_v7());
    sqlx::query(sql!("INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, pod_uid, pod_materialized_at, state, active, created_at, updated_at) VALUES ($1, 1, 'sbx-g1', 'space', $2, $3, 'stopped', TRUE, $3, $3)"))
        .bind(sbx).bind(pod_ok.as_str()).bind(stopped_at - time::Duration::seconds(5)).execute(pool).await?;
    sqlx::query(sql!("INSERT INTO snapshots (id, sandbox_id, org_id, type, state, local_artifact_id, artifact_kind, artifact_origin, runtime, state_format_name, timestamp) VALUES ($1, $2, $3, 'disk', 'ready', $4, 'disk', 'stop', 'firecracker', 'firecracker-snapshot', $5), ($6, $2, $3, 'disk', 'ready', $7, 'disk', 'stop', 'firecracker', 'firecracker-snapshot', $8)"))
        .bind(Uuid::now_v7()).bind(sbx).bind(SEED_ORG_ID).bind(art_1).bind(snap_at).bind(Uuid::now_v7()).bind(art_2).bind(halted_at + time::Duration::seconds(2)).execute(pool).await?;

    let own = |settled, pod| stopped_execution_ownership(pool, sbx, stopped_at, settled, 1, pod);
    let run_id = |q: &'static str, id: Uuid| sqlx::query(q).bind(id).execute(pool);
    assert_eq!(own(stopped_at, &pod_ok).await?, Owned);
    assert_eq!(own(stopped_at, &pod_bad).await?, Superseded);
    let dr_on =
        sql!("UPDATE nodes SET drain_phase = 'draining', drain_mode = 'forced' WHERE id = $1");
    let dr_off = sql!("UPDATE nodes SET drain_phase = NULL, drain_mode = NULL WHERE id = $1");
    run_id(dr_on, node.as_uuid()).await?;
    sqlx::query(sql!("UPDATE sandboxes SET active_node_id = $2, evacuation_restore_target = 'stopped', current_local_artifact_id = $3, current_local_artifact_kind = 'disk', current_local_artifact_origin = 'stop' WHERE id = $1")).bind(sbx).bind(node).bind(Uuid::now_v7()).execute(pool).await?;
    assert_eq!(own(stopped_at, &pod_ok).await?, InFlight);
    run_id(dr_off, node.as_uuid()).await?;
    assert_eq!(own(stopped_at, &pod_ok).await?, Owned);
    run_id(sql!("UPDATE sandboxes SET evacuation_restore_target = NULL, current_local_artifact_id = NULL, current_local_artifact_kind = NULL, current_local_artifact_origin = NULL WHERE id = $1"), sbx).await?;
    sqlx::query(sql!("UPDATE sandbox_k8s_executions SET state = 'replaced', active = FALSE, terminated_at = $2, updated_at = $2 WHERE sandbox_id = $1 AND generation = 1")).bind(sbx).bind(halted_at).execute(pool).await?;
    sqlx::query(sql!("INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, pod_uid, pod_materialized_at, state, active, activation_attempt_id, activation_attempt_expires_at, route_activation_id) VALUES ($1, 2, 'sbx-g2', 'space', 'pod-gen-2', $2, 'running', TRUE, $3, NOW() + INTERVAL '5 minutes', $4)"))
        .bind(sbx).bind(halted_at).bind(Uuid::now_v7()).bind(Uuid::now_v7()).execute(pool).await?;
    assert_eq!(own(stopped_at, &pod_ok).await?, InFlight);
    run_id(sql!("UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() - INTERVAL '1 second' WHERE sandbox_id = $1 AND generation = 2"), sbx).await?;
    assert_eq!(own(stopped_at, &pod_ok).await?, Superseded);
    run_id(sql!("UPDATE sandbox_k8s_executions SET pod_uid = NULL, pod_materialized_at = NULL, state = 'creating', route_activation_id = NULL WHERE sandbox_id = $1 AND generation = 2"), sbx).await?;
    assert_eq!(own(stopped_at, &pod_ok).await?, Owned);
    run_id(sql!("UPDATE sandbox_k8s_executions SET state = 'stopped' WHERE sandbox_id = $1 AND generation = 1"), sbx).await?;
    let route_id = Uuid::now_v7();
    sqlx::query(sql!("UPDATE sandbox_k8s_executions SET pod_uid = 'pod-gen-2', pod_materialized_at = $2, state = 'running', route_activation_id = $3, activation_attempt_id = $4, activation_attempt_expires_at = NOW() + INTERVAL '5 minutes', activation_attempt_target_state = 'stopped' WHERE sandbox_id = $1 AND generation = 2")).bind(sbx).bind(halted_at).bind(route_id).bind(Uuid::now_v7()).execute(pool).await?;
    sqlx::query(sql!("UPDATE sandboxes SET placement = 'on_node', active_node_id = $2, current_local_artifact_id = $3, current_local_artifact_kind = 'disk', current_local_artifact_origin = 'stop', lifecycle_changed_at = $4 WHERE id = $1")).bind(sbx).bind(node).bind(art_1).bind(replaced_at).execute(pool).await?;
    assert_eq!(own(stopped_at, &pod_ok).await?, InFlight);
    assert_eq!(own(replaced_at, &pod_ok).await?, InFlight);
    run_id(sql!("UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() - INTERVAL '1 second' WHERE sandbox_id = $1 AND generation = 2"), sbx).await?;
    assert_eq!(own(stopped_at, &pod_ok).await?, Owned);
    assert_eq!(own(replaced_at, &pod_ok).await?, Owned);
    run_id(sql!("UPDATE sandbox_k8s_executions SET activation_attempt_target_state = 'started' WHERE sandbox_id = $1 AND generation = 2"), sbx).await?;
    assert_eq!(own(stopped_at, &pod_ok).await?, Superseded);
    assert_eq!(own(replaced_at, &pod_ok).await?, Superseded);
    run_id(sql!("UPDATE sandbox_k8s_executions SET pod_uid = NULL, pod_materialized_at = NULL, state = 'creating', activation_attempt_target_state = 'stopped' WHERE sandbox_id = $1 AND generation = 2"), sbx).await?;
    assert_eq!(own(replaced_at, &pod_ok).await?, Superseded);
    sqlx::query(sql!("UPDATE sandbox_k8s_executions SET pod_uid = 'pod-gen-2', pod_materialized_at = $2, state = 'running', activation_attempt_id = NULL, activation_attempt_expires_at = NULL, activation_attempt_target_state = NULL WHERE sandbox_id = $1 AND generation = 2")).bind(sbx).bind(halted_at).execute(pool).await?;
    assert_eq!(own(stopped_at, &pod_ok).await?, Owned);
    assert_eq!(own(replaced_at, &pod_ok).await?, Owned);
    let set_art = sql!("UPDATE sandboxes SET current_local_artifact_id = $2 WHERE id = $1");
    sqlx::query(set_art)
        .bind(sbx)
        .bind(art_2)
        .execute(pool)
        .await?;
    assert_eq!(own(replaced_at, &pod_ok).await?, Superseded);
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
    let seed_stopped_batch = |count: i32| async move {
        sqlx::query_scalar::<_, Uuid>(sql!(
            "WITH batch AS (SELECT space_uuid_v7() AS id FROM generate_series(1, $1)),
             ins AS (
                 INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, network_policy_generation)
                 SELECT id, $2, $3, $4, 'stopped', 'off_node', 1 FROM batch RETURNING id
             ) SELECT id FROM ins ORDER BY id DESC LIMIT 1"
        ))
        .bind(count).bind(SEED_USER_ID).bind(SEED_ORG_ID).bind(k8s)
        .fetch_one(pool).await
    };
    let seed_enrolled_batch = |count: i32| async move {
        sqlx::query_scalar::<_, Uuid>(sql!(
            "WITH batch AS (SELECT space_uuid_v7() AS id FROM generate_series(1, $1)),
             ins_s AS (
                 INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, network_policy_generation)
                 SELECT id, $2, $3, $4, 'started', 'on_node', 1 FROM batch
             ),
             ins_o AS (
                 INSERT INTO sandbox_observed_states (sandbox_id, node_id, status, runtime, runtime_version, execution_metadata)
                 SELECT id, $5, 'started', 'firecracker', '1.15.1', jsonb_build_object('environment', $6::text) FROM batch
             ),
             ins_i AS (
                 INSERT INTO runtime_upgrade_items (campaign_id, subject_kind, subject_id, phase, attempts)
                 SELECT $7, 'sandbox', id, 'done', 1 FROM batch RETURNING subject_id
             ) SELECT subject_id FROM ins_i ORDER BY subject_id LIMIT 1"
        ))
        .bind(count).bind(SEED_USER_ID).bind(SEED_ORG_ID).bind(k8s).bind(worker).bind(env0).bind(campaign)
        .fetch_one(pool).await
    };

    let last_stopped = seed_stopped_batch(256).await?;
    let first_enrolled = seed_enrolled_batch(256).await?;
    let tail_512 = insert_sandbox(pool, k8s, Started, Some(worker)).await?;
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
    seed_enrolled_batch(511).await?;
    seed_stopped_batch(1024).await?;
    let _tail_2048 = insert_sandbox(pool, k8s, Started, Some(worker)).await?;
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

#[tokio::test(flavor = "current_thread")]
async fn cross_stack_user_stop_veto_and_live_execution_evidence_cover_retained_and_gc_erased_history()
-> TestResult {
    use ExternalOperation::{None as OpNone, Succeeded as OpOk};
    use LiveExecutionEvidence::{Halted, Unverified, VerifiedLive};
    use pplx_space_public_api::{OperationKind, OperationState, PublicSandboxId};
    use pplx_space_sandbox_model::SandboxId;

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, worker) = (&db.pool, node(&db.pool).await?);
    let now = time::OffsetDateTime::now_utc();
    let started_12d = now - time::Duration::days(12);
    let stopped_8d = now - time::Duration::days(8);
    let exec_id = |q: &'static str, id: Uuid| sqlx::query(q).bind(id).execute(pool);
    let exec_at = |q: &'static str, id: Uuid, at: time::OffsetDateTime| {
        sqlx::query(q).bind(id).bind(at).execute(pool)
    };

    for substrate in [SubstrateKind::Space, SubstrateKind::Kubernetes] {
        let sbx = insert_sandbox(pool, substrate, SandboxLifecycle::Started, Some(worker)).await?;
        sqlx::query(sql!("UPDATE sandboxes SET active_node_id = $2, lifecycle_changed_at = $3, placement_changed_at = $3 WHERE id = $1"))
            .bind(sbx).bind(worker).bind(started_12d).execute(pool).await?;
        let op_id = Uuid::now_v7();
        let tid = PublicSandboxId::from(SandboxId::from_uuid(sbx)).to_string();
        sqlx::query(sql!(
            "INSERT INTO public_operations (operation_id, org_id, actor_user_id, kind, target_type, target_id, state, payload_json, result_json, requested_at, completed_at, gc_after)
             VALUES ($1, $2, $3, $4, 'sandbox', $5, $6, '{}'::jsonb, '{}'::jsonb, $7, $7, $8)"
        ))
        .bind(op_id).bind(SEED_ORG_ID).bind(SEED_USER_ID).bind(OperationKind::StopSandbox.as_str())
        .bind(&tid).bind(OperationState::Succeeded.as_str()).bind(stopped_8d).bind(now - time::Duration::days(1))
        .execute(pool).await?;

        let ext_stop = || external_stop_since(pool, sbx, started_12d, now);
        assert_eq!(ext_stop().await?, OpOk);
        let del_op = sql!("DELETE FROM public_operations WHERE operation_id = $1");
        exec_id(del_op, op_id).await?;
        assert_eq!(ext_stop().await?, OpNone);

        let check =
            || live_execution_evidence(pool, sbx, LIVE_CENSUS_MAX_AGE, LIVE_PLACEMENT_SETTLE);
        use pplx_space_sandbox_teardown::direct::observed_publication::{
            DegradedObservedState, PublishedObservedState, write_degraded_observed_states,
            write_published_observed_states,
        };
        let sbx_id = SandboxId::from_uuid(sbx);
        let pub_meta = serde_json::json!({"environment": environment(0).to_string()});
        let pub_obs = |status: &'static str, generation: Option<i64>, uid: Option<&'static str>| {
            let row = PublishedObservedState {
                sandbox_id: sbx_id,
                status: Some(status),
                state_changed_at: None,
                template: None,
                runtime: Some("firecracker"),
                spaced_version: None,
                runtime_version: Some("1.15.1"),
                guest_os: None,
                guest_arch: None,
                state_format_name: Some("firecracker-snapshot"),
                state_format_version: Some("2"),
                execution_metadata: Some(&pub_meta),
                pid: None,
                namespace: None,
                uptime: None,
                sandbox_owner: None,
                sandbox_user: None,
                image_hash: None,
                snapshots_enabled: false,
                pool_template: None,
                failure_reason: None,
                observed_created_at: None,
                network_tx_bytes: None,
                network_rx_bytes: None,
                disk_usage_bytes: None,
                auto_lifecycle_authority: None,
                execution_generation: generation,
                pod_uid: uid,
            };
            async move { write_published_observed_states(pool, worker, &[row]).await }
        };
        pub_obs("stopped", None, None).await?;
        exec_at(sql!("UPDATE node_facet_observed_status SET observed_at = $2, updated_at = $2 WHERE facet = 'sandbox-inventory' AND element = $1::text"), sbx, stopped_8d).await?;
        assert_eq!(check().await?, Halted);
        exec_at(sql!("UPDATE node_facet_observed_status SET observed_at = $2, updated_at = $2 WHERE facet = 'sandbox-inventory' AND element = $1::text"), sbx, started_12d - time::Duration::seconds(5)).await?;
        assert_eq!(check().await?, Unverified);

        exec_id(sql!("UPDATE node_status_snapshots SET reachable = TRUE, stale_after = NOW() + INTERVAL '5 minutes', sandbox_inventory_pruned_at = NOW() WHERE node_id = $1"), worker.as_uuid()).await?;
        if substrate == SubstrateKind::Kubernetes {
            sqlx::query(sql!("INSERT INTO sandbox_k8s_executions (sandbox_id, generation, pod_name, pod_namespace, pod_uid, pod_materialized_at, state, active, created_at, updated_at) VALUES ($1, 1, 'sbx-live', 'space', 'pod-live', $2, 'running', TRUE, $2, $2)"))
                .bind(sbx).bind(started_12d).execute(pool).await?;
        }
        let (generation, uid) = (substrate == SubstrateKind::Kubernetes)
            .then_some((1, "pod-live"))
            .unzip();
        pub_obs("paused", generation, uid).await?;
        exec_at(sql!("UPDATE node_facet_observed_status SET observed_at = $2, updated_at = $2 WHERE facet = 'sandbox-inventory' AND element = $1::text"), sbx, stopped_8d).await?;
        assert_eq!(check().await?, Unverified);
        let deg_obs = |status: Option<&str>| {
            let deg = DegradedObservedState {
                sandbox_id: sbx_id,
                status: status.map(str::to_owned),
            };
            async move { write_degraded_observed_states(pool, worker, &[deg]).await }
        };
        for status in [None, Some("paused")] {
            deg_obs(status).await?;
            assert_eq!(check().await?, Unverified);
        }
        // Unchanged healthy publish refreshes stale guest confirmation (`updated = false`).
        let refreshed = pub_obs("paused", generation, uid).await?;
        assert!(!refreshed[0].updated);
        assert_eq!(check().await?, VerifiedLive);
        deg_obs(Some("stopped")).await?;
        assert_eq!(check().await?, Unverified);
        pub_obs("paused", generation, uid).await?;
        assert_eq!(check().await?, VerifiedLive);
        exec_id(sql!("UPDATE sandboxes SET placement_changed_at = NOW() + INTERVAL '5 seconds' WHERE id = $1"), sbx).await?;
        assert_eq!(check().await?, Unverified);
        exec_at(
            sql!("UPDATE sandboxes SET placement_changed_at = $2 WHERE id = $1"),
            sbx,
            started_12d,
        )
        .await?;

        exec_id(sql!("UPDATE node_status_snapshots SET sandbox_inventory_pruned_at = NOW() - INTERVAL '6 minutes' WHERE node_id = $1"), worker.as_uuid()).await?;
        assert_eq!(check().await?, Unverified);
        exec_id(sql!("UPDATE node_status_snapshots SET sandbox_inventory_pruned_at = NOW() WHERE node_id = $1"), worker.as_uuid()).await?;
        assert_eq!(check().await?, VerifiedLive);

        let del_obs = sql!("DELETE FROM sandbox_observed_states WHERE sandbox_id = $1");
        if substrate == SubstrateKind::Kubernetes {
            use pplx_space_sandbox_store::k8s_executions::{
                claim, materialize::record_pod_metadata, pod_placement::record_confirmed_pod_ip,
            };
            let pub_k8s = |st, g, u| pub_obs(st, Some(g), Some(u));
            pub_obs("started", generation, uid).await?;
            assert_eq!(check().await?, VerifiedLive);
            exec_id(sql!("UPDATE sandbox_k8s_executions SET pod_ip = NULL, state = 'created' WHERE sandbox_id = $1 AND generation = 1"), sbx).await?;
            assert!(record_pod_metadata(pool, sbx_id, 1, Some("pod-same-2"), None).await?);
            assert!(record_confirmed_pod_ip(pool, sbx_id, 1, "pod-same-2", "10.0.0.2").await?);
            assert_eq!(check().await?, Unverified);
            assert!(pub_k8s("started", 1, "pod-live").await?.is_empty());
            assert_eq!(check().await?, Unverified);
            assert_eq!(pub_k8s("started", 1, "pod-same-2").await?.len(), 1);
            assert_eq!(check().await?, VerifiedLive);

            pub_k8s("stopped", 1, "pod-same-2").await?;
            assert_eq!(check().await?, Halted);
            exec_id(sql!("UPDATE sandbox_k8s_executions SET state = 'replaced', active = FALSE, terminated_at = NOW() WHERE sandbox_id = $1 AND generation = 1"), sbx).await?;
            claim::insert_creating_claim(pool, sbx_id, 2, "sbx-g2", "space").await?;
            assert_eq!(check().await?, Unverified);
            exec_id(del_obs, sbx).await?;
            assert_eq!(check().await?, Unverified);
            assert!(record_pod_metadata(pool, sbx_id, 2, Some("pod-gen-2"), None).await?);
            assert!(record_confirmed_pod_ip(pool, sbx_id, 2, "pod-gen-2", "10.0.0.3").await?);
            assert_eq!(check().await?, Unverified);
            pub_k8s("started", 2, "pod-gen-2").await?;
            assert_eq!(check().await?, VerifiedLive);

            exec_at(sql!("UPDATE sandbox_k8s_executions SET state = 'stopped', active = FALSE, terminated_at = $2, updated_at = $2 WHERE sandbox_id = $1 AND generation = 2"), sbx, stopped_8d).await?;
            assert_eq!(pub_k8s("stopped", 2, "pod-gen-2").await?.len(), 1);
            assert_eq!(check().await?, Halted);
            assert!(pub_k8s("started", 2, "pod-gen-2").await?.is_empty());
            assert_eq!(check().await?, Halted);
            let del_exec = sql!("DELETE FROM sandbox_k8s_executions WHERE sandbox_id = $1");
            exec_id(del_exec, sbx).await?;
        }

        exec_id(del_obs, sbx).await?;
        assert_eq!(check().await?, Halted);
        exec_id(sql!("UPDATE sandboxes SET placement_changed_at = NOW() - INTERVAL '2 minutes' WHERE id = $1"), sbx).await?;
        exec_id(sql!("UPDATE node_status_snapshots SET sandbox_inventory_pruned_at = NOW() - INTERVAL '3 minutes' WHERE node_id = $1"), worker.as_uuid()).await?;
        let census_5m = Duration::from_mins(5);
        let settle_1m = Duration::from_mins(1);
        assert_eq!(
            live_execution_evidence(pool, sbx, census_5m, settle_1m).await?,
            Unverified
        );
        exec_id(sql!("UPDATE sandboxes SET placement_changed_at = NOW() - INTERVAL '1 minute' WHERE id = $1"), sbx).await?;
        assert_eq!(check().await?, Unverified);
    }
    Ok(())
}
