use std::str::FromStr;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle as Life};
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use time::Duration as TimeDur;
use uuid::Uuid;

use super::{
    InvalidRuntimeUpgradeAttemptId as BadId, NewRuntimeUpgradeDispatch as NewDispatch,
    RuntimeUpgradeAttemptId as AttemptId, RuntimeUpgradeDispatchTargetState as TargetState,
    SettlementFence::{self as Fence, BumpEpoch, KeepEpoch, KeepEpochIfSandboxUnchanged},
    fence_epoch, get, record_attempt_id, record_dispatch, settle,
};

fn env(ch: char) -> EnvironmentReference {
    let hex: String = std::iter::repeat_n(ch, 64).collect();
    EnvironmentReference::from_str(&format!("sha256:{hex}")).expect("valid sha256")
}

#[test]
fn attempt_id_enforces_printable_ascii_bounds() {
    assert_eq!(AttemptId::new(""), Err(BadId::Empty));
    assert_eq!(AttemptId::new("a".repeat(257)), Err(BadId::TooLong(257)));
    for bad in [" leading", "trailing ", " ", "line\nbreak", "\u{00e9}"] {
        assert_eq!(AttemptId::new(bad), Err(BadId::InvalidCharacters));
    }
    let pre = AttemptId::pre_create(Uuid::now_v7());
    assert!(pre.as_str().starts_with("pre-create:") && pre.known_attempt_uid().is_none());
    let ok = AttemptId::new("pod-1").unwrap();
    assert_eq!(ok.known_attempt_uid(), Some("pod-1"));
}

#[tokio::test]
async fn lifecycle_preserves_fence_epoch_and_enforces_guards() -> TestResult {
    let Some(test_db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (p, sbx) = (&test_db.pool, SandboxId::new());
    let ins = sql!(
        "INSERT INTO sandboxes (id, user_id, org_id, managed_by, lifecycle, placement, placement_changed_at, network_policy_generation) VALUES ($1, $2, $3, $4, 'restoring', 'unplaced', NOW(), 1)"
    );
    let q = sqlx::query(ins).bind(sbx).bind(SEED_USER_ID);
    q.bind(SEED_ORG_ID)
        .bind(SubstrateKind::Kubernetes)
        .execute(p)
        .await?;
    let sbx_updated_at = crate::get(p, sbx).await?.unwrap().updated_at;
    let (node_a, node_b) = (NodeId::new(), NodeId::new());
    let g = |n| ExecutionGeneration::new(n).unwrap();
    let (op1, op2, op3) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    assert_eq!((fence_epoch(p, sbx).await?, get(p, sbx).await?), (0, None));

    let mut tx = p.begin().await?;
    let pre = || AttemptId::pre_create(Uuid::now_v7());
    let (pre1, pre2, stale) = (pre(), pre(), pre());
    let tgt = (TargetState::Started, env('1'), Some(SnapshotId::new()));
    let mut d = NewDispatch::pod((sbx, op1, pre1.clone()), (node_a, Some(g(1))), tgt, 1);
    assert_eq!(record_dispatch(&mut *tx, &d).await?, None);
    d.expected_fence_epoch = 0;
    let r = record_dispatch(&mut *tx, &d).await?.unwrap();
    assert!(r.fence_epoch == 0 && !r.is_settled() && r.attempt_id.known_attempt_uid().is_none());

    let mut conflict = d.clone();
    (conflict.operation_id, conflict.node_id) = (op2, node_b);
    assert_eq!(record_dispatch(&mut *tx, &conflict).await?, None);
    let uid = AttemptId::new("pod-uid-a").unwrap();
    let uid2 = AttemptId::new("pod-uid-b").unwrap();
    assert!(!record_attempt_id(&mut *tx, sbx, op2, &pre1, &uid).await?);
    assert!(!record_attempt_id(&mut *tx, sbx, op1, &stale, &uid).await?);
    assert!(record_attempt_id(&mut *tx, sbx, op1, &pre1, &uid).await?);
    assert_eq!(
        record_dispatch(&mut *tx, &d).await?.unwrap().attempt_id,
        uid
    );

    let wrong_lc = KeepEpochIfSandboxUnchanged {
        attempt_id: &uid,
        lifecycle: Life::Stopped,
        sandbox_updated_at: sbx_updated_at,
    };
    assert_eq!(settle(&mut *tx, sbx, op1, wrong_lc).await?, None);
    let wrong_ts = KeepEpochIfSandboxUnchanged {
        attempt_id: &uid,
        lifecycle: Life::Restoring,
        sandbox_updated_at: sbx_updated_at + TimeDur::seconds(1),
    };
    assert_eq!(settle(&mut *tx, sbx, op1, wrong_ts).await?, None);
    let ok_guard = KeepEpochIfSandboxUnchanged {
        attempt_id: &uid,
        lifecycle: Life::Restoring,
        sandbox_updated_at: sbx_updated_at,
    };
    assert_eq!(settle(&mut *tx, sbx, op1, ok_guard).await?, Some(0));
    d.attempt_id = pre2.clone();
    let r2 = record_dispatch(&mut *tx, &d).await?.unwrap();
    assert_eq!(r2.attempt_id, pre2);
    assert!(r2.dispatched_at > r.dispatched_at);
    // Stale fence acknowledgement for `r` (pre-replacement) must not settle `r2`.
    assert_eq!(settle(&mut *tx, sbx, op1, Fence::bump_for(&r)).await?, None);
    assert!(!record_attempt_id(&mut *tx, sbx, op1, &pre1, &uid).await?);
    assert_eq!(settle(&mut *tx, sbx, op1, KeepEpoch(&uid)).await?, None);

    assert!(record_attempt_id(&mut *tx, sbx, op1, &pre2, &uid2).await?);
    let wrong_node = BumpEpoch {
        node_id: node_b,
        dispatched_at: r2.dispatched_at,
        expected_fence_epoch: 0,
    };
    assert_eq!(settle(&mut *tx, sbx, op1, wrong_node).await?, None);
    assert_eq!(
        settle(&mut *tx, sbx, op2, Fence::bump_for(&r2)).await?,
        None
    );
    let wrong_epoch = BumpEpoch {
        node_id: node_a,
        dispatched_at: r2.dispatched_at,
        expected_fence_epoch: 1,
    };
    assert_eq!(settle(&mut *tx, sbx, op1, wrong_epoch).await?, None);
    assert_eq!(
        settle(&mut *tx, sbx, op1, Fence::bump_for(&r2)).await?,
        Some(1)
    );
    assert_eq!(
        settle(&mut *tx, sbx, op1, Fence::bump_for(&r2)).await?,
        None
    );
    tx.commit().await?;

    let s = get(p, sbx).await?.expect("settled row retained");
    assert!(s.is_settled() && s.fence_epoch == 1 && fence_epoch(p, sbx).await? == 1);
    assert!(s.settled_at.unwrap() >= s.dispatched_at);
    // Dispatch prepared before the fence-epoch bump (`expected_fence_epoch = 0`) is rejected.
    assert_eq!(record_dispatch(p, &d).await?, None);

    (d.operation_id, d.node_id, d.expected_fence_epoch) = (op2, node_b, 1);
    (d.execution_generation, d.target_environment_ref) = (Some(g(2)), env('2'));
    let next = record_dispatch(p, &d).await?.unwrap();
    let mut replay_ep1 = d.clone();
    replay_ep1.attempt_id = AttemptId::new("pod-ep1-replay").unwrap();
    assert_eq!(
        record_dispatch(p, &replay_ep1).await?.unwrap().attempt_id,
        next.attempt_id
    );
    let s2 = settle(p, sbx, op2, KeepEpoch(&next.attempt_id)).await?;
    assert_eq!((next.fence_epoch, s2), (1, Some(1)));

    let stop_id = AttemptId::new("stay-stopped-1").unwrap();
    (d.operation_id, d.attempt_id, d.execution_generation) = (op3, stop_id.clone(), None);
    (d.target_state, d.checkpoint_id, d.disk_backup_owed) = (TargetState::Stopped, None, true);
    assert!(record_dispatch(p, &d).await?.is_some());
    let mut retry_owed = d.clone();
    retry_owed.attempt_id = AttemptId::new("stay-stopped-retry").unwrap();
    assert_eq!(
        record_dispatch(p, &retry_owed).await?.unwrap().attempt_id,
        stop_id
    );
    assert_eq!(settle(p, sbx, op3, KeepEpoch(&stop_id)).await?, Some(1));
    assert_eq!(record_dispatch(p, &d).await?, None);
    (d.operation_id, d.disk_backup_owed) = (Uuid::now_v7(), false);
    assert_eq!(record_dispatch(p, &d).await?, None);
    Ok(())
}
