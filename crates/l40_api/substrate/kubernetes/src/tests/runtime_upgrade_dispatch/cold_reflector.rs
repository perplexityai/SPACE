//! Cold-reflector takeover, single-worker pinning, and delete fencing for
//! persisted runtime upgrade dispatches (`sandbox_runtime_upgrade_dispatches`).

use std::{sync::atomic::Ordering::SeqCst, time::Duration};

use crate::{
    metrics::sandbox::restore::RedrivePath::Retry, pod_ops::RedriveOutcome::PodRetained,
    tests::runtime_upgrade_fixture::worker_node,
};
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_api_sim::enter_sim_worker_process as sim_worker;
use pplx_space_node_model::NodeRole::Worker;
use pplx_space_node_test_fixtures::register_k8s_node_fixture;
use pplx_space_sandbox_model::{
    ExecutionGeneration as ExecGen, SandboxTransitionTargetState::Started as TgtStarted,
};
use pplx_space_sandbox_pod::{ENVIRONMENT_USABLE_LABEL_VALUE as USABLE, environment_label_key};
use pplx_space_sandbox_store::{
    artifact_marker::set_current_local_artifact,
    runtime_upgrade_dispatches::{
        self as store, NewRuntimeUpgradeDispatch as NewRow, RuntimeUpgradeAttemptId as AttemptId,
        RuntimeUpgradeDispatchRow as Row, RuntimeUpgradeDispatchTargetState::Started,
    },
};
use pplx_space_snapshot_model::ArtifactOrigin::Suspend;
use pplx_space_substrate::SubstrateError as SubErr;
use pplx_space_substrate_placement::environment_placement::EnvironmentPlacementGate::On;

use super::*;

type TestRes = Result<(), BoxError>;

async fn age_restore_lease(pool: &sqlx::PgPool, sbx: SandboxId) -> TestRes {
    let q1 =
        sql!("UPDATE sandboxes SET restore_lease_expires_at = NOW() - INTERVAL '1s' WHERE id = $1");
    sqlx::query(q1).bind(sbx).execute(pool).await?;
    let q2 = sql!(
        "UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() - INTERVAL '1s', updated_at = NOW() - INTERVAL '1h' WHERE sandbox_id = $1 AND active"
    );
    sqlx::query(q2).bind(sbx).execute(pool).await?;
    Ok(())
}

async fn row_of(p: &sqlx::PgPool, sbx: SandboxId) -> Result<Row, BoxError> {
    Ok(store::get(p, sbx).await?.expect("row"))
}

fn enable_upgrade(mut sub: KubernetesSubstrate) -> KubernetesSubstrate {
    sub.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    sub
}

#[rstest::rstest]
#[tokio::test(flavor = "current_thread")]
async fn cold_reflector_takeover(
    #[values("rb", "refused", "absent", "pre_create", "in_progress", "upgraded")] case: &str,
) -> TestRes {
    if !sim_worker() {
        return Ok(());
    }
    let (db, sbx) = (pg_test_db().await?, SandboxId::new());
    let (first, cluster) = user_restore_subject(&db.pool, sbx).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    let first = enable_upgrade(first);

    if case == "pre_create" {
        cluster.pods.creates_fail_uncommitted.store(true, SeqCst);
        let r = restore_within(&first, sbx, Duration::from_millis(250)).await;
        assert!(matches!(r, Err(SubErr::Unavailable { .. })), "{r:?}");
        cluster.pods.creates_fail_uncommitted.store(false, SeqCst);
    } else {
        cluster.node.report(Report::InProgress);
        cluster.pods.keep_creating();
        let r = restore_within(&first, sbx, Duration::from_millis(120)).await;
        assert!(matches!(r, Err(SubErr::Timeout { .. })), "{r:?}");
        let uid = cluster.pods.current_uid().expect("created pod uid");
        match case {
            "rb" => cluster.node.report(Report::RolledBack),
            "refused" => cluster.node.report(Report::Refused),
            "absent" => cluster.pods.created.lock().unwrap().clear(),
            "in_progress" => cluster.node.report(Report::InProgress),
            _ => cluster.node.report(Report::AlreadyOnTarget),
        }
        assert_eq!(row_of(&db.pool, sbx).await?.attempt_id.as_str(), uid);
        *cluster.pods.pod.lock().unwrap() = None;
        cluster.pods.run_containers();
    }

    let op_0 = row_of(&db.pool, sbx).await?.operation_id;
    age_restore_lease(&db.pool, sbx).await?;
    let mut cold = cluster.substrate(&db.pool);
    if case != "upgraded" {
        cold = enable_upgrade(cold);
    }
    if matches!(case, "absent" | "pre_create") {
        cluster.node.report(Report::Upgraded { publish: true });
    }

    let out = restore(&cold, sbx).await;
    let abandoned = cluster.node.abandon_calls.lock().unwrap().clone();
    let row = row_of(&db.pool, sbx).await?;
    match case {
        "rb" => {
            assert!(matches!(out, Err(SubErr::Unavailable { .. })));
            assert!(abandoned.is_empty() && row.is_settled() && row.fence_epoch == 0);
            age_restore_lease(&db.pool, sbx).await?;
            cluster.node.report(Report::Upgraded { publish: true });
            restore(&cold, sbx).await?;
            assert_eq!(wakes(&cluster).len(), 1);
        }
        "refused" => {
            assert!(matches!(out, Err(SubErr::FailedPrecondition { .. })));
            assert!(abandoned.is_empty() && row.is_settled() && row.fence_epoch == 0);
        }
        "absent" | "pre_create" => {
            out?;
            assert_eq!(abandoned, vec![op_0.to_string()]);
            assert!(row.is_settled() && row.fence_epoch == 1 && row.operation_id != op_0);
            assert_eq!(wakes(&cluster).len(), 1);
        }
        "in_progress" => {
            assert!(matches!(out, Err(SubErr::RestoreInFlight { .. })));
            let q = sql!("SELECT lifecycle FROM sandboxes WHERE id = $1");
            let lc: String = sqlx::query_scalar(q).bind(sbx).fetch_one(&db.pool).await?;
            assert!(lc == "restoring" && !row.is_settled() && row.fence_epoch == 0);
            assert!(!cluster.pods.exists());
        }
        _ => {
            assert!(matches!(out, Err(SubErr::RestoreInFlight { .. })));
            let q = sql!("SELECT lifecycle FROM sandboxes WHERE id = $1");
            let lc: String = sqlx::query_scalar(q).bind(sbx).fetch_one(&db.pool).await?;
            assert_eq!(abandoned, vec![op_0.to_string()]);
            assert!(lc == "restoring" && !row.is_settled() && row.fence_epoch == 0);
            assert!(!cluster.pods.exists() && wakes(&cluster).is_empty());
        }
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn portable_upgrade_pins_worker_and_delete_fences() -> TestRes {
    if !sim_worker() {
        return Ok(());
    }
    let (db, sbx) = (pg_test_db().await?, SandboxId::new());
    let (sub, cluster) = user_restore_subject(&db.pool, sbx).await?;
    let mut tx = db.pool.begin().await?;
    set_current_local_artifact(&mut *tx, sbx, None, Suspend).await?;
    tx.commit().await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    let sub = enable_upgrade(sub);
    cluster.node.report(Report::InProgress);
    cluster.pods.keep_creating();

    let _ = restore_within(&sub, sbx, Duration::from_millis(120)).await;
    let raw = cluster.pods.created.lock().unwrap()[0].clone();
    assert!(raw.pointer("/spec/nodeName").is_none());
    let na = raw.pointer("/spec/affinity/nodeAffinity").unwrap();
    let pref_key = "preferredDuringSchedulingIgnoredDuringExecution";
    assert!(na.get(pref_key).is_none());
    let term = "/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms/0/matchFields/0";
    let exp = serde_json::json!({ "key": "metadata.name", "operator": "In", "values": ["node-a"] });
    assert_eq!(na.pointer(term), Some(&exp));

    {
        let mut g = cluster.pods.pod.lock().unwrap();
        let c = serde_json::json!([{ "type": "PodScheduled", "status": "False", "reason": "Unschedulable" }]);
        g.as_mut().unwrap()["status"] = serde_json::json!({ "phase": "Pending", "conditions": c });
    }
    let claim = sub.store.ensure_active_execution_claim(sbx).await?;
    let sr = sub.store.require_sandbox(sbx).await?;
    let lc = SandboxLifecycle::Restoring;
    let uri = Some(CHECKPOINT_URI);
    let rd = sub
        .redrive_unschedulable_restore_cross_node_recorded(
            Retry,
            &sr,
            &claim,
            lc,
            Some("node-a"),
            uri,
            None,
            None,
        )
        .await?;
    assert!(matches!(rd, PodRetained { .. }) && cluster.pods.deletes.load(SeqCst) == 0);

    let op_id = row_of(&db.pool, sbx).await?.operation_id;
    *cluster.pods.pod.lock().unwrap() = None;
    assert!(
        !sub.delete_execution_with_no_active_execution(sbx, worker_node_id())
            .await?
    );
    assert!(
        cluster.node.abandon_calls.lock().unwrap().is_empty()
            && !row_of(&db.pool, sbx).await?.is_settled()
    );
    let q = sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'retired' WHERE sandbox_id = $1"
    );
    sqlx::query(q).bind(sbx).execute(&db.pool).await?;

    let mismatched = sub
        .fence_dispatched_runtime_upgrade_for_delete(sbx, Some(99), None)
        .await;
    assert!(matches!(
        mismatched,
        Err(SubErr::NodeDeleteNotAdmitted { .. })
    ));
    assert!(
        cluster.node.abandon_calls.lock().unwrap().is_empty()
            && cluster
                .worker
                .received("WorkerApi/DeleteSandbox")
                .is_empty()
            && !row_of(&db.pool, sbx).await?.is_settled()
    );

    *cluster.node.abandon_error.lock().unwrap() = Some(tonic::Code::Unavailable);
    let del_err = sub.delete_execution(sbx).await;
    assert!(matches!(del_err, Err(SubErr::NodeDeleteNotAdmitted { .. })));
    assert!(!row_of(&db.pool, sbx).await?.is_settled());
    *cluster.node.abandon_error.lock().unwrap() = None;
    cluster.pods.created.lock().unwrap().clear();
    sub.delete_execution(sbx).await?;
    assert!(
        cluster
            .node
            .abandon_calls
            .lock()
            .unwrap()
            .contains(&op_id.to_string())
    );
    assert_eq!(cluster.worker.received("WorkerApi/DeleteSandbox").len(), 1);
    let row = row_of(&db.pool, sbx).await?;
    assert!(row.is_settled() && row.fence_epoch == 1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn upgrade_worker_filters_by_required_environment() -> TestRes {
    if !sim_worker() {
        return Ok(());
    }
    let (db, sbx2) = (pg_test_db().await?, SandboxId::new());
    let (_, c2) = user_restore_subject(&db.pool, sbx2).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    let node_b_id = register_k8s_node_fixture(&db.pool, "node-b", Worker, "10.0.0.2").await?;
    let mut node_b = worker_node();
    (node_b.metadata.name, node_b.metadata.uid) = (Some("node-b".into()), Some("b-uid".into()));
    let lbls = node_b.metadata.labels.get_or_insert_with(Default::default);
    lbls.insert(environment_label_key(&E1.parse()?), USABLE.into());
    let nodes = vec![worker_node(), node_b];
    let mut sub2 = enable_upgrade(c2.substrate_with_nodes(&db.pool, nodes));
    sub2.k8s.environment_placement = On;
    c2.node.report(Report::InProgress);
    c2.pods.keep_creating();
    let _ = restore_within(&sub2, sbx2, Duration::from_millis(120)).await;
    assert_eq!(row_of(&db.pool, sbx2).await?.node_id, node_b_id);
    let raw2 = &c2.pods.created.lock().unwrap()[0];
    let pin = "/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms/0/matchFields/0/values/0";
    assert_eq!(raw2.pointer(pin), Some(&serde_json::json!("node-b")));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn start_respects_live_owner_and_ready_timeout() -> TestRes {
    if !sim_worker() {
        return Ok(());
    }
    let (db, sbx, owner, cluster) = start_subject("stopped", false).await?;
    let req = Some((SandboxActivationAttemptId::new(), TgtStarted));
    let lc = SandboxLifecycle::Stopped;
    let st = &owner.store;
    let claim = st
        .ensure_active_execution_claim_for_lifecycle(sbx, lc, None, req, None, None)
        .await?;
    let op_id = uuid::Uuid::now_v7();
    let pre = AttemptId::pre_create(uuid::Uuid::now_v7());
    let cg = ExecGen::try_from(claim.row.generation)?;
    let loc = (worker_node_id(), Some(cg));
    let tgt = (Started, E1.parse()?, None);
    let new_row = NewRow::pod((sbx, op_id, pre), loc, tgt, 0);
    store::record_dispatch(&db.pool, &new_row).await?;
    let cold = enable_upgrade(cluster.substrate(&db.pool));
    let joined = start_within(&cold, sbx, Duration::from_millis(120)).await;
    assert!(matches!(joined, Err(SubErr::Timeout { .. })), "{joined:?}");
    assert!(cluster.node.abandon_calls.lock().unwrap().is_empty());
    let row = row_of(&db.pool, sbx).await?;
    assert!(!row.is_settled() && row.fence_epoch == 0 && row.operation_id == op_id);
    cluster.pods.pod_reads_hang.store(true, SeqCst);
    let rt = Duration::from_millis(200);
    let max = rt + crate::pod_runtime_upgrade::NODE_READ_FLOOR + Duration::from_millis(700);
    for age in [false, true] {
        if age {
            age_restore_lease(&db.pool, sbx).await?;
        }
        let t0 = std::time::Instant::now();
        let res = start_within(&cold, sbx, rt).await;
        assert!(matches!(res, Err(SubErr::Timeout { .. })), "{res:?}");
        assert!(t0.elapsed() < max);
    }
    assert!(cluster.node.abandon_calls.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn confirmed_rollback_releases_lease_when_settle_write_fails() -> TestRes {
    if !sim_worker() {
        return Ok(());
    }
    let (db, sbx, mut sub, cluster) = start_subject("stopped", false).await?;
    sub.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    sqlx::raw_sql(
        "CREATE FUNCTION fail_dispatch_settle() RETURNS trigger AS $$
         BEGIN
             IF NEW.settled_at IS NOT NULL THEN
                 RAISE EXCEPTION 'simulated settle failure';
             END IF;
             RETURN NEW;
         END;
         $$ LANGUAGE plpgsql;
         CREATE TRIGGER fail_dispatch_settle
             BEFORE UPDATE ON sandbox_runtime_upgrade_dispatches
             FOR EACH ROW EXECUTE FUNCTION fail_dispatch_settle();",
    )
    .execute(&db.pool)
    .await?;
    cluster.node.report(Report::RolledBack);
    let err = start_within(&sub, sbx, Duration::from_secs(3))
        .await
        .expect_err("simulated settle failure must surface");
    assert!(!cluster.pods.exists(), "rolled-back pod should be deleted");
    assert!(!row_of(&db.pool, sbx).await?.is_settled(), "{err:?}");
    sqlx::raw_sql(
        "DROP TRIGGER fail_dispatch_settle ON sandbox_runtime_upgrade_dispatches;
         DROP FUNCTION fail_dispatch_settle();",
    )
    .execute(&db.pool)
    .await?;
    let retry = start_within(&sub, sbx, Duration::from_secs(3)).await;
    assert!(
        matches!(retry, Err(SubErr::Unavailable { .. })),
        "retry should immediately take ownership and settle the rolled-back dispatch: {retry:?}"
    );
    assert!(row_of(&db.pool, sbx).await?.is_settled());
    cluster.pods.keep_creating();
    let _ = start_within(&sub, sbx, Duration::from_millis(200)).await;
    assert_eq!(
        cluster.pods.created.lock().unwrap().len(),
        2,
        "next start should immediately create a replacement pod"
    );
    Ok(())
}
