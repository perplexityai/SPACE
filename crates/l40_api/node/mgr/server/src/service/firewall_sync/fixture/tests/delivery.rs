//! The whole delivery path: a round opened in Postgres is fetched by node-ctl
//! through the reviewed cluster API, answered by this binding over its socket,
//! and reported; node-ctl's fault cases are its own tests, and the server's
//! the Report's.

use std::ffi::OsStr;

use pplx_space_firewall_rules_store::test_support::{make_checks_due, rollout, save_targets};
use pplx_space_firewall_rules_store::{
    Check, CheckPolicy, Issuance, LeasedTarget, NodeInstructions, Opening, PendingRound,
    RecheckWakeup, RolloutId, Unproven, Wakeup, check_target, fetch_instructions,
    issue_first_assignment, lease_targets, open_round, rollout_has_failed,
};
use pplx_space_node_model::NodeRole;
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_node_status_store::test_support::{SnapshotSeed, upsert_snapshot};
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_rpc_auth::test_support::{pod_bound_service_account_status, projected_token};
use pplx_space_sql_locator::sql;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::proto::node_manager_server::NodeManagerServer;
use crate::slot_pool::firewall_rules::tests::REFUSAL;

const TOKEN_PATH: &str = "SPACE_CLUSTER_API_TOKEN_PATH";

/// Queues nothing: node-ctl's startup Fetch finds the round.
struct Unqueued;

impl Wakeup for Unqueued {
    async fn wake<C>(&mut self, _tx: &mut C, _node: NodeId) -> Result<u64, DbError>
    where
        for<'a> &'a mut C: Executor<'a>,
    {
        Ok(1)
    }
}

impl RecheckWakeup for Unqueued {
    async fn held<C>(&mut self, _tx: &mut C, _node: NodeId) -> Result<bool, DbError>
    where
        for<'a> &'a mut C: Executor<'a>,
    {
        Ok(false)
    }
}

/// `NODE`'s observation row and its rollout item, as JSON.
async fn observation_and_item(pool: &sqlx::PgPool) -> (serde_json::Value, String) {
    let observation = sqlx::query_scalar::<_, String>(sql!(
        "SELECT row_to_json(o)::text FROM firewall_rules_node_observations o WHERE node_id = $1"
    ))
    .bind(NODE)
    .fetch_one(pool)
    .await
    .unwrap();
    let item = sqlx::query_scalar::<_, String>(sql!(
        "SELECT row_to_json(i)::text FROM firewall_rules_rollout_items i WHERE node_id = $1"
    ))
    .bind(NODE)
    .fetch_one(pool)
    .await
    .unwrap();
    (serde_json::from_str(&observation).unwrap(), item)
}

/// In the child process node-ctl's real client needs, the token file it
/// reads; `None` in the parent.
fn node_ctl_process(dir: &Path) -> Option<PathBuf> {
    let token = dir.join("cluster-api.token");
    // node-ctl's real client reads both from its process.
    let child = pplx_space_test_env::enter_test_process(&[
        ("SPACE_INTERNAL_RPC_INSECURE_DEV", Some(OsStr::new("true"))),
        (TOKEN_PATH, Some(token.as_os_str())),
    ]);
    child.then(|| PathBuf::from(std::env::var_os(TOKEN_PATH).unwrap()))
}

/// `NODE` registered, issued its first assignment as the first of a rolling
/// rollout's `targets`, and asked a round.
async fn asked(pool: &sqlx::PgPool, targets: &[NodeId]) -> (RolloutId, LeasedTarget, PendingRound) {
    let mut conn = pool.acquire().await.unwrap();
    let registration = K8sNodeRegistration {
        node_id: NODE,
        name: "worker-a",
        uid: "uid-a",
        role: NodeRole::Worker,
        address: Some("192.0.2.10"),
        state: "ready",
        manage_state: true,
        instance_id: None,
    };
    if !register_k8s_node(&mut *conn, registration, |_| {})
        .await
        .unwrap()
    {
        panic!("{NODE} was already registered");
    }
    upsert_snapshot(pool, NODE, SnapshotSeed::default())
        .await
        .unwrap();
    let rollout = rollout(pool, "rolling").await.unwrap();
    save_targets(pool, rollout, targets).await.unwrap();
    let lease = Duration::from_secs(600);
    let target = lease_targets(&mut conn, rollout, 1, lease, 1)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(target.node_id, NODE);
    let check_in = Duration::from_secs(90);
    let issued = issue_first_assignment(&mut conn, &target, check_in, &mut Unqueued).await;
    assert!(matches!(issued, Ok(Issuance::Issued(_))), "{issued:?}");
    let Ok(Opening::Opened(round)) = open_round(&mut conn, &target, EPOCH, &mut Unqueued).await
    else {
        panic!("no round was opened");
    };
    (rollout, target, round)
}

/// Serves `bound` to a node-ctl that fetches through the reviewed cluster API
/// with `token`, until the pending round is answered; what it then fetches.
async fn answered(
    pool: &sqlx::PgPool,
    dir: &Path,
    token: &Path,
    bound: &Bound,
) -> NodeInstructions {
    let manager_socket = dir.join("node-mgr.sock");
    let manager = tokio::net::UnixListener::bind(&manager_socket).unwrap();
    let stamp = |mut request: Request<()>| {
        request.extensions_mut().insert(node_ctl());
        Ok(request)
    };
    let service = NodeManagerServer::with_interceptor(bound.service.clone(), stamp);
    let _manager = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(manager)),
    ));
    let bearer = projected_token("node-ctl-a");
    std::fs::write(token, &bearer).unwrap();
    let review = move |spec: k8s_openapi::api::authentication::v1::TokenReviewSpec| {
        assert_eq!(spec.token.as_deref(), Some(bearer.as_str()));
        let node_ctl = "system:serviceaccount:space:space-node-ctl";
        pod_bound_service_account_status("space-cluster-api", node_ctl, "worker-a", "uid-a")
    };
    let cluster =
        pplx_space_internal_api_server::test_support::serve_firewall_rules(pool.clone(), review)
            .await;
    let shutdown = CancellationToken::new();
    let ctl = tokio::net::UnixListener::bind(dir.join("node-ctl.sock")).unwrap();
    let node_ctl = pplx_space_node_ctl_server::serve_firewall_wake_for_test(
        ctl,
        cluster.endpoint.clone(),
        &manager_socket,
        shutdown.clone(),
    );
    // No wake is sent: the round was pending before node-ctl started.
    let answered = async {
        let mut conn = pool.acquire().await.unwrap();
        loop {
            let instructions = fetch_instructions(&mut *conn, NODE).await.unwrap();
            if instructions.pending_round.is_none() {
                shutdown.cancel();
                return instructions;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let (served, instructions) = tokio::join!(node_ctl, bounded(answered));
    served.unwrap();
    instructions
}

// Catches a pending round left for a wake, evidence (a refusal's error too)
// lost or made favorable on the way, an answer not stored for its round, or a
// report that touches the rollout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pending_round_is_answered_with_the_managers_unfavorable_evidence() {
    let dir = tempfile::tempdir().unwrap();
    let Some(token) = node_ctl_process(dir.path()) else {
        return;
    };
    let db = pplx_space_db_test_fixtures::pg_test_db().await.unwrap();
    let pool = &db.pool;
    let (_, _, round) = asked(pool, &[NODE]).await;
    let (_, item) = observation_and_item(pool).await;

    // Slot 1 is bound and refuses the install; leased slot 0 and idle slot 2
    // keep another ruleset, and leased slot 3's namespace is gone.
    use SlotState::{Leased, Ready};
    let states = [Leased, Leased, Ready, Leased];
    let refuses = Some(Fault::Refuses);
    let bound = bind_slots(BoundSlots::One(SLOT), refuses, None, WAIT, &states).await;
    // Each slot its own lifecycle, so evidence given another slot's shows.
    let lifecycle = |slot: u32| 10 + i64::from(slot);
    for (slot, state) in (0..).zip(states) {
        set_slot(&bound.service.pool, slot, state, lifecycle(slot));
    }
    for slot in [0, 2] {
        let mut tables = bound.host.tables.lock().unwrap();
        tables.insert(bound.namespaces[slot], installed(11));
    }
    std::fs::remove_file(bound.host.link(3)).unwrap();
    let instructions = answered(pool, dir.path(), &token, &bound).await;
    let assignment = instructions.assignment.unwrap();
    let (observation, item_after) = observation_and_item(pool).await;
    assert_eq!(observation["accepted_round"], round.round);
    let slot = |slot_id, outcome: &str, reason: Option<serde_json::Value>| {
        let mut slot = serde_json::json!({
            "slot_id": slot_id,
            "slot_generation": lifecycle(slot_id),
            "outcome": outcome,
        });
        if let Some(reason) = reason {
            slot["reason"] = reason;
        }
        slot
    };
    assert_eq!(
        observation["accepted_report"],
        serde_json::json!({
            "schema_version": 1,
            "round": round.round,
            "assignment_generation": round.assignment_generation,
            "revision_id": assignment.revision_id.to_string(),
            "manager_epoch": EPOCH,
            "census": "incomplete",
            "census_gaps": [{"gap": "missing", "slot_id": 3}],
            "extra_namespaces": 0,
            "slots": [
                slot(0, "failed", Some("rules_mismatch".into())),
                slot(1, "failed", Some(serde_json::json!({"install_refused": {"error": REFUSAL}}))),
                slot(2, "failed", Some("rules_mismatch".into())),
                slot(3, "unknown", Some("namespace_missing".into())),
            ],
        })
    );
    assert_eq!(item_after, item, "the report moved the rollout");
}

// Catches a refusal that never reaches the store, is lost or made favorable on
// the way, or reaches the item only as "no current proof" at the deadline; or
// a failed item that leaves the rollout going or touches another target.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_ruleset_fails_its_item_with_nfts_error() {
    let dir = tempfile::tempdir().unwrap();
    let Some(token) = node_ctl_process(dir.path()) else {
        return;
    };
    let db = pplx_space_db_test_fixtures::pg_test_db().await.unwrap();
    let pool = &db.pool;
    let other = NodeId::from_uuid(Uuid::from_u128(2));
    let (rollout, target, round) = asked(pool, &[NODE, other]).await;
    let other_item = || async {
        sqlx::query_scalar::<_, String>(sql!(
            "SELECT row_to_json(i)::text FROM firewall_rules_rollout_items i WHERE node_id = $1"
        ))
        .bind(other)
        .fetch_one(pool)
        .await
        .unwrap()
    };
    let other_before = other_item().await;
    let bound = bind_slots(
        BoundSlots::One(SLOT),
        None,
        None,
        WAIT,
        &[SlotState::Leased; 2],
    )
    .await;
    *bound.host.scratch_fault.lock().unwrap() = Some(Fault::Refuses);
    answered(pool, dir.path(), &token, &bound).await;
    assert_eq!(bound.host.installs(), []);

    // On its last attempt.
    let policy = CheckPolicy {
        first_check_in: Duration::from_secs(90),
        revisit_in: Duration::from_secs(30),
        attempt_deadline: Duration::from_secs(3600),
        max_attempts: 1,
        proof_max_age: Duration::from_secs(600),
    };
    // The first check after the answer, long before the attempt deadline.
    make_checks_due(pool, rollout).await.unwrap();
    let mut conn = pool.acquire().await.unwrap();
    let checked = check_target(&mut conn, &target, EPOCH, &policy, &mut Unqueued).await;
    let unproven = Unproven::InstallRefused {
        round: round.round,
        slot_id: None,
        error: REFUSAL.into(),
    };
    let error = format!(
        "round {}: the node refused the install: {REFUSAL}",
        round.round
    );
    assert_eq!(unproven.to_string(), error);
    assert_eq!(
        checked.unwrap(),
        Check::Failed {
            unproven,
            attempts: 1
        }
    );
    let (_, item) = observation_and_item(pool).await;
    let item: serde_json::Value = serde_json::from_str(&item).unwrap();
    assert_eq!(item["phase"], "failed");
    assert_eq!(item["last_error"], error);
    assert!(rollout_has_failed(&mut *conn, rollout).await.unwrap());
    assert_eq!(other_item().await, other_before);
}
