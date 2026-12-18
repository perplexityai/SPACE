use std::collections::BTreeMap;

use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_content_digest::Digest;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_execution_spec::{DiskIoLimits, EnvironmentReference as EnvRef};
use pplx_space_node_model::{NodeDrain, NodeDrainPhase::Draining, SubstrateKind};
use pplx_space_postgres_pool::Executor;
use pplx_space_sandbox_model::{
    ExecutionGeneration as ExecGen, SandboxId, SandboxLifecycle as Life,
};
use pplx_space_sandbox_store::{
    SandboxMetadata,
    action_stamp::{ActionStamp, stamp_action_lifecycle},
    create::{SandboxCreate, insert_unplaced},
    runtime_upgrade_dispatches::{
        self as store, NewRuntimeUpgradeDispatch as NewRow, RuntimeUpgradeAttemptId as AttemptId,
        RuntimeUpgradeDispatchRow as Row, RuntimeUpgradeDispatchTargetState as TargetState,
        SettlementFence::KeepEpoch,
    },
};
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_test_env::TestResult;
use time::Duration as TimeDur;
use uuid::Uuid;

use super::{
    GonePodDispatchContext as Ctx, GonePodDispatchTakeover as Out, SelectedUpgradeWorker as Sel,
    UpgradeWorkerInventory as Inv, UpgradeWorkerPlacement as Place, UpgradeWorkerStatus as Status,
    WorkerRuntimeUpgradeObservation as Obs, select_runtime_upgrade_worker,
    settle_gone_pod_dispatch_with,
};
use crate::SubstrateError as SubErr;

async fn seed_sandbox(
    pool: impl Executor<'_>
    + pplx_space_sandbox_store::runtime_upgrade_dispatches::GuardedWriteHandle
    + Copy,
    lc: Life,
) -> TestResult<SandboxId> {
    let (id, env) = (SandboxId::new(), BTreeMap::new());
    let (meta, auto) = (SandboxMetadata::default(), Default::default());
    let req = SandboxCreate {
        id,
        name: None,
        user_id: UserId::from_uuid(SEED_USER_ID),
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        managed_by: SubstrateKind::Kubernetes.as_str(),
        template: "base",
        content_hash: "sha256:0000000000000000000000000000000000000000000000000000000000000000",
        vcpu: Some(1),
        memory_mib: Some(512),
        disk_mib: Some(1024),
        disk_io_limits: DiskIoLimits::default(),
        env: &env,
        metadata: &meta,
        auto_lifecycle: &auto,
        network_policy_override_json: None,
        egress_profiles: &[],
        activating_client_id: None,
    };
    let lease = (lc == Life::Restoring).then(Uuid::now_v7);
    insert_unplaced(pool, &req, false, lease, 300).await?;
    if lc == Life::Suspended {
        assert!(stamp_action_lifecycle(pool, id, ActionStamp::Suspend).await?);
    } else if lc == Life::Stopped {
        assert!(stamp_action_lifecycle(pool, id, ActionStamp::Stop).await?);
    }
    Ok(id)
}

fn mk_row(sbx: SandboxId, op: Uuid, node: NodeId, cp: Option<SnapshotId>) -> NewRow {
    let att = AttemptId::new("pod-1").unwrap();
    let tgt = (
        TargetState::Started,
        EnvRef::new(Digest::sha256([0x11; 32])),
        cp,
    );
    NewRow::pod((sbx, op, att), (node, ExecGen::new(1).ok()), tgt, 0)
}

async fn mk_ctx(
    pool: impl Executor<'_>,
    r: &Row,
    lc: Life,
    cp: Option<SnapshotId>,
    pub_env: Option<EnvRef>,
) -> TestResult<Ctx> {
    let s = pplx_space_sandbox_store::get(pool, r.sandbox_id)
        .await?
        .expect("sandbox");
    Ok(Ctx {
        sandbox_id: r.sandbox_id,
        operation_id: r.operation_id,
        attempt_id: r.attempt_id.clone(),
        lifecycle: lc,
        sandbox_updated_at: s.updated_at,
        active_checkpoint_id: cp,
        published_environment: pub_env,
    })
}

async fn run(p: impl Executor<'_> + Copy, c: Ctx, obs: Option<Obs>) -> TestResult<Out> {
    Ok(settle_gone_pod_dispatch_with(p, c, |_| async { Ok(obs.expect("untouched")) }).await?)
}

#[tokio::test]
async fn dispatch_takeover_guards_active_and_stale_contexts() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let p = &test_db.pool;
    let sbx0 = seed_sandbox(p, Life::Restoring).await?;
    let fake_row = mk_row(sbx0, Uuid::now_v7(), NodeId::new(), None);
    let s0 = pplx_space_sandbox_store::get(p, sbx0).await?.unwrap();
    let c0 = Ctx {
        sandbox_id: sbx0,
        operation_id: fake_row.operation_id,
        attempt_id: fake_row.attempt_id,
        lifecycle: Life::Restoring,
        sandbox_updated_at: s0.updated_at,
        active_checkpoint_id: None,
        published_environment: None,
    };
    assert!(matches!(run(p, c0, None).await?, Out::Unknown(_)));

    let sbx = seed_sandbox(p, Life::Restoring).await?;
    let (c1, c2) = (SnapshotId::new(), SnapshotId::new());
    let mut d = mk_row(sbx, Uuid::now_v7(), NodeId::new(), Some(c1));
    let e1 = d.target_environment_ref;
    let r = store::record_dispatch(p, &d).await?.unwrap();

    // Stale sandbox_updated_at refuses inactive KeepEpoch settlement without touching worker.
    let mut stale_ts = mk_ctx(p, &r, Life::Restoring, Some(c2), None).await?;
    stale_ts.sandbox_updated_at += TimeDur::seconds(1);
    assert!(matches!(run(p, stale_ts, None).await?, Out::Unknown(_)));
    assert!(!store::get(p, sbx).await?.unwrap().is_settled());

    let r1 = run(
        p,
        mk_ctx(p, &r, Life::Restoring, Some(c2), None).await?,
        None,
    )
    .await?;
    assert!(matches!(r1, Out::Proceed(0)));
    assert!(store::get(p, sbx).await?.unwrap().is_settled());

    // Suspended on the same checkpoint `c1` remains active and must observe/fence worker.
    let sbx_susp = seed_sandbox(p, Life::Suspended).await?;
    let d_susp = mk_row(sbx_susp, Uuid::now_v7(), NodeId::new(), Some(c1));
    let r_susp_only = store::record_dispatch(p, &d_susp).await?.unwrap();
    let susp_ctx = mk_ctx(p, &r_susp_only, Life::Suspended, Some(c1), None).await?;
    let r_susp_out = run(p, susp_ctx, Some(Obs::Unknown("reverting".into()))).await?;
    assert!(matches!(
        r_susp_out,
        Out::Unknown(SubErr::RestoreInFlight { .. })
    ));
    assert!(!store::get(p, sbx_susp).await?.unwrap().is_settled());

    d.operation_id = Uuid::now_v7();
    let r_susp = store::record_dispatch(p, &d).await?.unwrap();
    let act = mk_ctx(p, &r_susp, Life::Restoring, Some(c1), None).await?;
    let r3 = run(p, act.clone(), Some(Obs::ReachedTarget)).await?;
    assert!(matches!(
        r3,
        Out::LeftOnTarget(SubErr::RestoreInFlight { .. })
    ));
    assert!(!store::get(p, sbx).await?.unwrap().is_settled());

    // Pre-create attempt promoted BEFORE takeover refuses to fence the newly created pod.
    let pre = AttemptId::pre_create(Uuid::now_v7());
    let promoted = AttemptId::new("pod-live").unwrap();
    assert!(store::record_attempt_id(p, sbx, r_susp.operation_id, &r_susp.attempt_id, &pre).await?);
    let pre_row = store::get(p, sbx).await?.unwrap();
    let pre_ctx = mk_ctx(p, &pre_row, Life::Restoring, Some(c1), None).await?;
    assert!(store::record_attempt_id(p, sbx, r_susp.operation_id, &pre, &promoted).await?);
    assert!(matches!(run(p, pre_ctx, None).await?, Out::Unknown(_)));

    // Concurrent attempt promotion DURING worker fencing still bumps `fence_epoch`.
    let live_row = store::get(p, sbx).await?.unwrap();
    let live_ctx = mk_ctx(p, &live_row, Life::Restoring, Some(c1), None).await?;
    let late = AttemptId::new("pod-late").unwrap();
    let fenced = settle_gone_pod_dispatch_with(p, live_ctx, |req| async move {
        store::record_attempt_id(p, req.sandbox_id, req.operation_id, &req.attempt_id, &late)
            .await
            .expect("promote during rpc");
        Ok(Obs::Fenced)
    })
    .await?;
    assert!(matches!(fenced, Out::Proceed(1)));

    (d.operation_id, d.expected_fence_epoch) = (Uuid::now_v7(), 1);
    let r_fail = store::record_dispatch(p, &d).await?.unwrap();
    let fail_ctx = mk_ctx(p, &r_fail, Life::Restoring, Some(c1), None).await?;
    // If `r_fail` settles without a bump and is replaced on another worker while worker X's
    // fence RPC is in flight, X's acknowledgement must not settle the replacement.
    let mut repl = d.clone();
    (repl.node_id, repl.attempt_id) = (NodeId::new(), AttemptId::new("pod-y").unwrap());
    let stale_fence = settle_gone_pod_dispatch_with(p, fail_ctx, |req| {
        let repl = repl.clone();
        async move {
            store::settle(
                p,
                req.sandbox_id,
                req.operation_id,
                KeepEpoch(&req.attempt_id),
            )
            .await
            .expect("settle x");
            store::record_dispatch(p, &repl)
                .await
                .expect("replace on y");
            Ok(Obs::Fenced)
        }
    })
    .await?;
    assert!(matches!(stale_fence, Out::Unknown(_)));
    let y_row = store::get(p, sbx).await?.unwrap();
    assert!(!y_row.is_settled() && y_row.fence_epoch == 1 && y_row.node_id == repl.node_id);

    let y_ctx = mk_ctx(p, &y_row, Life::Restoring, Some(c1), None).await?;
    let bad = Obs::SettledFailure(
        SubErr::FailedPrecondition {
            message: "bad".into(),
        },
        false,
    );
    assert!(matches!(
        run(p, y_ctx, Some(bad)).await?,
        Out::SettledFailure(_)
    ));
    assert_eq!(store::fence_epoch(p, sbx).await?, 1);

    // Stopped -> Started (`checkpoint_id = None, target_state = Started`) also holds on `ReachedTarget`
    // until `e1` publishes, preserving `fence_epoch`.
    assert!(stamp_action_lifecycle(p, sbx, ActionStamp::Stop).await?);
    (d.operation_id, d.target_state, d.checkpoint_id) =
        (Uuid::now_v7(), TargetState::Started, None);
    let r_start = store::record_dispatch(p, &d).await?.unwrap();
    let start_ctx = mk_ctx(p, &r_start, Life::Stopped, None, None).await?;
    let r_start_hold = run(p, start_ctx, Some(Obs::ReachedTarget)).await?;
    assert!(matches!(
        r_start_hold,
        Out::LeftOnTarget(SubErr::Unavailable { .. })
    ));
    assert!(!store::get(p, sbx).await?.unwrap().is_settled());
    let pub_ctx = mk_ctx(p, &r_start, Life::Stopped, None, Some(e1)).await?;
    assert!(matches!(run(p, pub_ctx, None).await?, Out::Proceed(1)));
    assert_eq!(
        store::settle(p, sbx, r_start.operation_id, KeepEpoch(&r_start.attempt_id)).await?,
        None
    );
    Ok(())
}

#[tokio::test]
async fn worker_selection_enforces_pin_and_backup_fence() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let p = &test_db.pool;
    let (sw, ow) = (seed_sandbox(p, Life::Restoring).await?, Uuid::now_v7());
    let (n_a, n_b) = (NodeId::new(), NodeId::new());
    let dr = NodeDrain::from_columns(Some("v2"), Some(Draining.as_str()), None);
    let pick_at = |ep, op, src: Option<&'static str>, (port, cons), inv: Inv<&'static str>| async move {
        let req = Place {
            sandbox_id: sw,
            operation_id: op,
            expected_fence_epoch: ep,
            source_worker: src,
            portable: port,
            environment_constrained: cons,
        };
        let pr = |w: &str| {
            let (live_node_id, drain) = match w {
                "drain" => (Some(n_a), dr),
                "node-a" => (Some(n_a), None),
                "node-b" => (Some(n_b), None),
                _ => (None, None),
            };
            std::future::ready(Ok(Status {
                live_node_id,
                drain,
            }))
        };
        let pin = |id| async move { Ok((id == n_a).then_some("node-a")) };
        select_runtime_upgrade_worker(p, req, || inv, pin, pr).await
    };
    let pick = |op, src, flags, inv| pick_at(0, op, src, flags, inv);
    assert!(matches!(
        pick_at(1, ow, Some("node-a"), (false, false), Inv::SourceOnly).await,
        Err(SubErr::Unavailable { .. })
    ));
    assert!(matches!(
        pick(ow, None, (false, false), Inv::SourceOnly).await,
        Err(SubErr::FailedPrecondition { .. })
    ));
    assert!(matches!(
        pick(ow, Some("drain"), (false, false), Inv::SourceOnly).await,
        Err(SubErr::NodeSealed { .. })
    ));
    assert!(matches!(
        pick(ow, Some("dead"), (false, false), Inv::SourceOnly).await,
        Err(SubErr::Unavailable { .. })
    ));
    assert_eq!(
        pick(ow, Some("node-a"), (false, false), Inv::SourceOnly)
            .await?
            .node_id,
        n_a
    );
    for inv in [Inv::Unready, Inv::SourceOnly] {
        assert!(matches!(
            pick(ow, Some("node-a"), (true, true), inv).await,
            Err(SubErr::Unavailable { .. })
        ));
    }
    let inv1 = Inv::Eligible(vec!["dead", "drain", "node-b"]);
    let Sel {
        node_id,
        worker,
        existing_attempt_id,
    } = pick(ow, Some("drain"), (true, false), inv1).await?;
    assert_eq!(
        (node_id, worker, existing_attempt_id),
        (n_b, "node-b", None)
    );
    let inv2 = Inv::Eligible(vec!["node-b", "node-a"]);
    assert_eq!(
        pick(ow, Some("node-a"), (true, false), inv2).await?.worker,
        "node-a"
    );

    let mut dw = mk_row(sw, ow, n_a, None);
    store::record_dispatch(p, &dw).await?;
    let pinned = pick(ow, None, (true, true), Inv::Unready).await?;
    assert_eq!(
        (pinned.node_id, pinned.worker, pinned.existing_attempt_id),
        (n_a, "node-a", Some(dw.attempt_id.clone()))
    );
    // Unsettled dispatch for a different operation blocks selecting another worker.
    assert!(matches!(
        pick(
            Uuid::now_v7(),
            Some("node-b"),
            (true, false),
            Inv::Eligible(vec!["node-b"])
        )
        .await,
        Err(SubErr::Unavailable { .. })
    ));
    store::settle(p, sw, ow, KeepEpoch(&dw.attempt_id)).await?;

    // Settled dispatch that still owes a disk backup blocks portable cross-worker selection.
    let op_owed = Uuid::now_v7();
    (dw.operation_id, dw.target_state, dw.disk_backup_owed) = (op_owed, TargetState::Stopped, true);
    let r_owed = store::record_dispatch(p, &dw).await?.unwrap();
    store::settle(p, sw, op_owed, KeepEpoch(&r_owed.attempt_id)).await?;
    assert!(matches!(
        pick(
            Uuid::now_v7(),
            Some("node-b"),
            (true, false),
            Inv::Eligible(vec!["node-b"])
        )
        .await,
        Err(SubErr::Unavailable { .. })
    ));
    Ok(())
}
