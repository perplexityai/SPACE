use super::*;

#[tokio::test(flavor = "current_thread")]
async fn external_operation_and_stopped_ownership_fences_classify_races_and_handoffs() -> TestResult
{
    use ExternalOperation::{InFlight as OpFly, None as OpNone, Succeeded as OpOk};
    use StoppedExecutionOwnership::{InFlight, Owned, Superseded};
    use pplx_space_public_api::OperationKind::{
        DeleteSandbox as Del, RollbackSandbox as Roll, StartSandbox as Start, StopSandbox as Stop,
        WakeSandbox as Wake,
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
    // Mixed-version rollout fallback (`last_external_*_at IS NULL`) and in-flight probes.
    for (k, st, at, pay, res, wake, es, ea) in [
        (Stop, Queued, since, &j0, &j0, None, OpFly, OpNone),
        (Wake, Running, since, &j0, &j0, None, OpNone, OpFly),
        (Stop, Failed, disp, &j0, &j0, None, OpNone, OpNone),
        (Start, OkSt, disp, &j0, &j0, None, OpNone, OpOk),
        (Stop, OkSt, mid, &j0, &jd, None, OpNone, OpNone),
        (Roll, OkSt, mid, &ja, &j0, None, OpNone, OpOk),
        (Roll, OkSt, mid, &j0, &j0, None, OpOk, OpNone),
        (Stop, OkSt, mid, &j0, &j0, Some(&j0), OpNone, OpOk),
        (Stop, OkSt, mid, &j0, &j0, Some(&jd), OpOk, OpOk),
        (Del, OkSt, disp, &j0, &j0, None, OpOk, OpNone),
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

    // Primary path on `sandboxes.last_external_stopped_at` / `last_external_activated_at`
    // with zero `public_operations` rows (simulating post-GC receipt expiry).
    let sbx_ts = insert_sandbox(pool, k8s, SandboxLifecycle::Stopped, Some(node)).await?;
    let tid_ts = PublicSandboxId::from(SandboxId::from_uuid(sbx_ts)).to_string();
    let set_ext = sql!(
        "UPDATE sandboxes SET last_external_stopped_at = $2, last_external_activated_at = $3 WHERE id = $1"
    );
    // Stop in [initiated_at, dispatched_at) with no newer activation -> Succeeded.
    sqlx::query(set_ext)
        .bind(sbx_ts)
        .bind(Some(mid))
        .bind(Option::<time::OffsetDateTime>::None)
        .execute(pool)
        .await?;
    assert_eq!(external_stop_since(pool, sbx_ts, since, disp).await?, OpOk);
    assert_eq!(
        external_activation_since(pool, sbx_ts, since).await?,
        OpNone
    );
    // Newer activation supersedes the [initiated_at, dispatched_at) stop.
    sqlx::query(set_ext)
        .bind(sbx_ts)
        .bind(Some(mid))
        .bind(Some(mid + time::Duration::seconds(1)))
        .execute(pool)
        .await?;
    assert_eq!(
        external_stop_since(pool, sbx_ts, since, disp).await?,
        OpNone
    );
    assert_eq!(external_activation_since(pool, sbx_ts, since).await?, OpOk);
    // Stop at/after dispatched_at fences even with a later activation; older stop does not.
    sqlx::query(set_ext)
        .bind(sbx_ts)
        .bind(Some(disp))
        .bind(Some(disp + time::Duration::seconds(1)))
        .execute(pool)
        .await?;
    assert_eq!(external_stop_since(pool, sbx_ts, since, disp).await?, OpOk);
    sqlx::query(set_ext)
        .bind(sbx_ts)
        .bind(Some(since - time::Duration::seconds(1)))
        .bind(Some(since - time::Duration::seconds(1)))
        .execute(pool)
        .await?;
    assert_eq!(
        external_stop_since(pool, sbx_ts, since, disp).await?,
        OpNone
    );
    assert_eq!(
        external_activation_since(pool, sbx_ts, since).await?,
        OpNone
    );
    // Mixed-version rollout: non-NULL stamps predating the window still fall back to receipts.
    put_op(&tid_ts, Stop, OkSt, mid, Some(mid), &j0, &j0).await?;
    assert_eq!(external_stop_since(pool, sbx_ts, since, disp).await?, OpOk);
    put_op(
        &tid_ts,
        Start,
        OkSt,
        mid + time::Duration::seconds(1),
        Some(mid + time::Duration::seconds(1)),
        &j0,
        &j0,
    )
    .await?;
    assert_eq!(external_activation_since(pool, sbx_ts, since).await?, OpOk);
    assert_eq!(
        external_stop_since(pool, sbx_ts, since, disp).await?,
        OpNone
    );
    // Stamped in-window stop + older non-NULL activation stamp is still superseded by a later activation receipt.
    sqlx::query(set_ext)
        .bind(sbx_ts)
        .bind(Some(mid))
        .bind(Some(since - time::Duration::seconds(1)))
        .execute(pool)
        .await?;
    assert_eq!(
        external_stop_since(pool, sbx_ts, since, disp).await?,
        OpNone
    );
    // `delete_sandbox` leaves `last_external_stopped_at` untouched, so its receipt still fences.
    put_op(&tid_ts, Del, OkSt, disp, Some(disp), &j0, &j0).await?;
    assert_eq!(external_stop_since(pool, sbx_ts, since, disp).await?, OpOk);

    // Missing sandbox row returns `ExternalOperation::None`.
    let missing = Uuid::now_v7();
    assert_eq!(
        external_stop_since(pool, missing, since, disp).await?,
        OpNone
    );
    assert_eq!(
        external_activation_since(pool, missing, since).await?,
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
async fn external_fences_stay_bounded_on_busy_sandbox_under_both_plan_modes() -> TestResult {
    use pplx_space_db_test_fixtures::plan::{PLAN_CACHE_MODES, explain_prepared};
    use pplx_space_public_api::PublicSandboxId;
    use pplx_space_sandbox_model::SandboxId;

    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (pool, worker) = (&db.pool, node(&db.pool).await?);
    let sbx = insert_sandbox(
        pool,
        SubstrateKind::Kubernetes,
        SandboxLifecycle::Started,
        Some(worker),
    )
    .await?;
    let tid = PublicSandboxId::from(SandboxId::from_uuid(sbx)).to_string();
    let tid_str = tid.as_str();

    let seed_history = |count: i32| async move {
        sqlx::query(sql!(
            "INSERT INTO public_operations (
                 operation_id, org_id, actor_user_id, kind, target_type, target_id,
                 state, payload_json, result_json, requested_at, completed_at
             )
             SELECT space_uuid_v7(), $1, $2,
                    CASE g % 4
                        WHEN 0 THEN 'checkpoint_sandbox'
                        WHEN 1 THEN 'update_sandbox'
                        WHEN 2 THEN 'wake_sandbox'
                        ELSE 'stop_sandbox'
                    END,
                    'sandbox', $3, 'succeeded', '{}'::jsonb, '{}'::jsonb,
                    CASE WHEN g % 4 < 2 THEN NOW() - INTERVAL '1 hour'
                         ELSE NOW() - INTERVAL '4 days' - (g || ' seconds')::interval END,
                    CASE WHEN g % 4 < 2 THEN NOW() - INTERVAL '30 minutes'
                         ELSE NOW() - INTERVAL '3 days' - (g || ' seconds')::interval END
             FROM generate_series(1, $4) AS g"
        ))
        .bind(SEED_ORG_ID)
        .bind(SEED_USER_ID)
        .bind(tid_str)
        .bind(count)
        .execute(pool)
        .await
    };

    // Seed 256 mixed recent non-lifecycle + pre-window wake/stop receipts as baseline,
    // then grow to 3,000+ rows to verify both kind filtering and receipt time-range bounds.
    seed_history(256).await?;
    sqlx::query(sql!("ANALYZE sandboxes, public_operations"))
        .execute(pool)
        .await?;

    let stop_sql = crate::sandboxes::EXTERNAL_STOP_SINCE_SQL.as_str();
    let act_sql = crate::sandboxes::EXTERNAL_ACTIVATION_SINCE_SQL.as_str();
    let prep_stop =
        format!("PREPARE ext_stop_probe (uuid, text, timestamptz, timestamptz) AS {stop_sql}");
    let exec_stop =
        format!("EXECUTE ext_stop_probe ('{sbx}', '{tid}', NOW() - INTERVAL '1 day', NOW())");
    let prep_act = format!("PREPARE ext_act_probe (uuid, text, timestamptz) AS {act_sql}");
    let exec_act = format!("EXECUTE ext_act_probe ('{sbx}', '{tid}', NOW() - INTERVAL '1 day')");

    let measure = async || {
        let mut out = Vec::new();
        for (name, prep, exec) in [
            ("external_stop_since", &prep_stop, &exec_stop),
            ("external_activation_since", &prep_act, &exec_act),
        ] {
            for mode in PLAN_CACHE_MODES {
                let p = explain_prepared(pool, prep, exec, mode).await?;
                out.push((
                    name,
                    mode,
                    p.rows_handled(),
                    p.blocks_touched(),
                    p.outline(),
                ));
            }
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(out)
    };

    // Measure with NULL timestamps (worst-case mixed-version fallback probing public_operations).
    let small_null = measure().await?;
    seed_history(3_000).await?;
    sqlx::query(sql!("ANALYZE sandboxes, public_operations"))
        .execute(pool)
        .await?;
    let large_null = measure().await?;

    for ((_, _, rows_small, blocks_small, _), (name, mode, rows, blocks, outline)) in
        small_null.into_iter().zip(large_null)
    {
        assert!(
            rows <= 30.0 && rows <= rows_small * 1.5 + 6.0,
            "{name} ({mode}, null timestamps): rows {rows_small} -> {rows}: {outline}"
        );
        assert!(
            blocks <= blocks_small * 1.5 + 24.0,
            "{name} ({mode}, null timestamps): blocks {blocks_small} -> {blocks}: {outline}"
        );
    }

    // Measure with stamped timestamps (steady state: skips fallback, probes only active + delete).
    sqlx::query(sql!(
        "UPDATE sandboxes SET last_external_stopped_at = NOW() - INTERVAL '2 days', last_external_activated_at = NOW() - INTERVAL '2 days' WHERE id = $1"
    ))
    .bind(sbx)
    .execute(pool)
    .await?;
    for (name, mode, rows, blocks, outline) in measure().await? {
        assert!(
            rows <= 30.0,
            "{name} ({mode}, stamped timestamps): rows {rows}: {outline}"
        );
        assert!(
            blocks <= 64.0,
            "{name} ({mode}, stamped timestamps): blocks {blocks}: {outline}"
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
        // Mixed-version fallback sees the retained stop receipt, then loses it once GC deletes the row.
        assert_eq!(ext_stop().await?, OpOk);
        let del_op = sql!("DELETE FROM public_operations WHERE operation_id = $1");
        exec_id(del_op, op_id).await?;
        assert_eq!(ext_stop().await?, OpNone);

        // Once `sandboxes.last_external_stopped_at` / `last_external_activated_at` are stamped,
        // both fences survive `public_operations` GC deleting expired receipts.
        exec_at(
            sql!("UPDATE sandboxes SET last_external_stopped_at = $2 WHERE id = $1"),
            sbx,
            stopped_8d,
        )
        .await?;
        assert_eq!(ext_stop().await?, OpOk);
        exec_at(
            sql!("UPDATE sandboxes SET last_external_activated_at = $2 WHERE id = $1"),
            sbx,
            stopped_8d + time::Duration::seconds(1),
        )
        .await?;
        assert_eq!(ext_stop().await?, OpNone);
        assert_eq!(
            external_activation_since(pool, sbx, started_12d).await?,
            OpOk
        );
        sqlx::query(sql!(
            "UPDATE sandboxes SET last_external_stopped_at = NULL, last_external_activated_at = NULL WHERE id = $1"
        ))
        .bind(sbx)
        .execute(pool)
        .await?;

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
        // Unchanged healthy publish refreshes stale guest confirmation (`updated = false`).
        let refreshed = pub_obs("paused", generation, uid).await?;
        assert!(!refreshed[0].updated);
        assert_eq!(check().await?, VerifiedLive);
        let deg_obs = |status: Option<&str>| {
            let deg = DegradedObservedState {
                sandbox_id: sbx_id,
                status: status.map(str::to_owned),
            };
            async move { write_degraded_observed_states(pool, worker, &[deg]).await }
        };
        pub_obs("stopped", generation, uid).await?;
        assert_eq!(check().await?, Halted);
        for status in [Some("paused"), Some("stopped"), None] {
            deg_obs(status).await?;
            assert_eq!(check().await?, Unverified);
        }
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

            // Complete-census pruning clears `guest_execution` while preserving unrelated
            // payload keys, so a later degraded terminal publish does not reuse stale
            // confirmation to return `Halted`.
            pub_obs("stopped", None, None).await?;
            assert_eq!(check().await?, Halted);
            sqlx::query(sql!(
                "UPDATE node_facet_observed_status
                    SET observed_payload = observed_payload || jsonb_build_object('keep', 'yes')
                  WHERE node_id = $1 AND facet = 'sandbox-inventory' AND element = $2"
            ))
            .bind(worker)
            .bind(sbx.to_string())
            .execute(pool)
            .await?;
            let mut tx = pool.begin().await?;
            pplx_space_sandbox_store::ingest::prune_census_absent_sandboxes(
                &mut *tx,
                worker,
                &[sbx_id],
                "network-policy",
            )
            .await?;
            tx.commit().await?;
            let payload: Option<serde_json::Value> = sqlx::query_scalar(sql!(
                "SELECT observed_payload
                   FROM node_facet_observed_status
                  WHERE node_id = $1 AND facet = 'sandbox-inventory' AND element = $2"
            ))
            .bind(worker)
            .bind(sbx.to_string())
            .fetch_optional(pool)
            .await?;
            assert_eq!(payload, Some(serde_json::json!({ "keep": "yes" })));
            write_degraded_observed_states(
                pool,
                worker,
                &[DegradedObservedState {
                    sandbox_id: sbx_id,
                    status: Some("stopped".into()),
                }],
            )
            .await?;
            assert_eq!(check().await?, Unverified);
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
        exec_id(sql!("UPDATE sandboxes SET placement_changed_at = NOW() - INTERVAL '7 minutes' WHERE id = $1"), sbx).await?;
        exec_id(sql!("UPDATE node_status_snapshots SET sandbox_inventory_pruned_at = NOW() WHERE node_id = $1"), worker.as_uuid()).await?;
        assert_eq!(check().await?, Unverified);
    }
    Ok(())
}
