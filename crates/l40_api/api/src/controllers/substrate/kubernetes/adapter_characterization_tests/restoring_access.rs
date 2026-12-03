//! No path serving a user request dials a sandbox's pod while the sandbox is
//! `restoring`: `access_runtime_client` and `runtime_client` join the
//! in-flight restore instead, and fail retryably when it doesn't reach
//! `started` in their budget; the non-recovering `reachable_runtime_client`
//! reports the runtime unreachable.

use axum::http::{Method, StatusCode};
use pplx_space_node_api_sim::{ScriptedWorker, ScriptedWorkerConfig, start_scripted_worker};

use super::super::test_fixtures::substrate_with_store_client_proxy_port_and_pod;
use super::super::test_fixtures::{KubeLog, kube_status, scripted_kube_client};
use super::super::tests::insert_ready_full_snapshot_relative_to_lifecycle;
use super::*;
use crate::controllers::ControllerRetryAfterCause;
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;

const POD_UID: &str = "restoring-pod-uid";
/// The restore's pod runs here, behind a live worker, so a client that
/// dialed it would connect.
const POD_IP: &str = "127.0.0.1";
/// The budget of an access whose restore outlives it. Past the follower
/// join's first 100 ms backoff, so the request re-checks the restore inside
/// it before it gives up.
const LINGERING_RESTORE_ACCESS_BUDGET: Duration = Duration::from_millis(300);

struct Restoring {
    substrate: KubernetesSubstrate,
    pod_name: String,
    sandbox: Sandbox,
    /// The user restore's lease token; `None` for a drain's evacuation
    /// restore, which the marker fences instead.
    lease_token: Option<Uuid>,
    kube_log: KubeLog,
    worker: ScriptedWorker,
}

/// Who holds the `restoring` row.
#[derive(Debug, Clone, Copy)]
enum RestoreOwner {
    /// A user restore whose lease is live.
    LiveLease,
    /// A user restore whose lease lapsed: the row has no live owner.
    LapsedLease,
    /// A drain's evacuation restore, fenced by the evacuation marker.
    Evacuation,
}

/// Whether the restore's pod is up yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RestorePod {
    /// `running` with the pod's UID and IP.
    Routable,
    /// Still `creating`, with no pod recorded.
    Unresolved,
}

/// The lease a user restore takes, in seconds.
const RESTORE_LEASE_SECS: i64 = 120;

/// A `restoring` sandbox whose restore pod is up, routable and dialable: its
/// execution is `running` with the pod's IP.
async fn restoring_with_live_pod(
    pool: &PgPool,
    sandbox_id: SandboxId,
    owner: RestoreOwner,
) -> Result<Restoring, BoxError> {
    restoring_with_pod(pool, sandbox_id, owner, RestorePod::Routable).await
}

/// A `restoring` sandbox held by `owner`, its restore pod at `pod`, claimed
/// through the restore's own writes.
async fn restoring_with_pod(
    pool: &PgPool,
    sandbox_id: SandboxId,
    owner: RestoreOwner,
    pod: RestorePod,
) -> Result<Restoring, BoxError> {
    let lease_token = match owner {
        RestoreOwner::LiveLease | RestoreOwner::LapsedLease => {
            Some(user_restoring_row(pool, sandbox_id, owner).await?)
        }
        RestoreOwner::Evacuation => {
            evacuation_restoring_row(pool, sandbox_id).await?;
            None
        }
    };
    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    let seed = ExecutionSeed {
        pod_ip: Some(POD_IP),
        ..ExecutionSeed::running(&pod_name, POD_UID)
    };
    let seed = match pod {
        RestorePod::Routable => seed,
        RestorePod::Unresolved => ExecutionSeed {
            pod_uid: None,
            pod_ip: None,
            k8s_node_name: None,
            state: "creating",
            ..seed
        },
    };
    insert_execution(pool, sandbox_id, seed).await?;
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    let (client, kube_log) = scripted_kube_client(|request| match request.method {
        Method::GET => kube_status(StatusCode::NOT_FOUND, "NotFound"),
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });
    let substrate = substrate_with_store_client_proxy_port_and_pod(
        pool.clone(),
        client,
        worker.port,
        Some(sandbox_pod(
            &pod_name,
            POD_UID,
            sandbox_id,
            1,
            "Running",
            Some(POD_IP),
        )),
    );
    let sandbox = crate::controllers::sandbox::fetch_sandbox(pool, sandbox_id)
        .await?
        .expect("sandbox row exists");
    Ok(Restoring {
        pod_name,
        substrate,
        sandbox,
        lease_token,
        kube_log,
        worker,
    })
}

/// A user restore of a `suspended` sandbox, its lease live or, for
/// [`RestoreOwner::LapsedLease`], released so nothing owns the row. Returns
/// the lease token.
async fn user_restoring_row(
    pool: &PgPool,
    sandbox_id: SandboxId,
    owner: RestoreOwner,
) -> Result<Uuid, BoxError> {
    use pplx_space_sandbox_store::restore_lease;

    insert_unplaced_k8s_sandbox(pool, sandbox_id, "suspended").await?;
    let lease_token = Uuid::now_v7();
    restore_lease::claim_user_restore(
        pool,
        sandbox_id,
        RESTORE_LEASE_SECS,
        lease_token,
        RESTORE_LEASE_SECS,
        None,
    )
    .await?
    .ok_or("the restore claim lost")?;
    if matches!(owner, RestoreOwner::LapsedLease) {
        restore_lease::release_user_restore_lease(pool, sandbox_id, lease_token).await?;
    }
    Ok(lease_token)
}

/// A drain's evacuation of a `started` sandbox off a force-draining node:
/// suspended under the evacuation marker, then claimed for its restore.
async fn evacuation_restoring_row(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    use pplx_space_sandbox_model::SandboxLifecycle;
    use pplx_space_sandbox_store::{create, drain, restore_lease};

    let node_id = register_worker_node(pool).await?;
    let draining = pplx_space_node_registration_store::drain_write::update_drain_columns(
        pool,
        node_id,
        pplx_space_node_registration_store::drain_write::DrainColumnsUpdate {
            phase: Some("draining"),
            set_started_at: true,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: Some(pplx_space_node_model::NodeDrainMode::Forced),
        },
    )
    .await?;
    if !draining {
        return Err("no node to drain".into());
    }
    insert_unplaced_k8s_sandbox(pool, sandbox_id, "started").await?;
    create::record_created_placement(pool, sandbox_id, node_id).await?;
    if !drain::claim_evacuation_suspend(pool, sandbox_id, node_id, SandboxLifecycle::Started)
        .await?
    {
        return Err("the evacuation suspend claim lost".into());
    }
    drain::commit_evacuation_suspend(pool, sandbox_id).await?;
    restore_lease::claim_evacuation_restore(pool, sandbox_id, 0, 0, None)
        .await?
        .ok_or("the evacuation restore claim lost")?;
    Ok(())
}

/// How the restore's owner finishes it.
#[derive(Debug, Clone, Copy)]
enum RestoreCompletion {
    /// The user restore commits `started` under its lease token.
    UserRestore(Uuid),
    /// The drain finalizes its evacuation restore.
    Evacuation,
}

impl Restoring {
    fn completion(&self) -> RestoreCompletion {
        self.lease_token.map_or(
            RestoreCompletion::Evacuation,
            RestoreCompletion::UserRestore,
        )
    }
}

/// Finish the restore as its owner does.
async fn complete_restore(
    pool: &PgPool,
    sandbox_id: SandboxId,
    completion: RestoreCompletion,
) -> TestResult {
    let completed = match completion {
        RestoreCompletion::UserRestore(lease_token) => {
            pplx_space_sandbox_store::restore_lease::complete_owned_user_restore(
                pool,
                sandbox_id,
                lease_token,
            )
            .await?
        }
        RestoreCompletion::Evacuation => {
            pplx_space_sandbox_store::drain::finalize_evacuation_restore(
                pool,
                sandbox_id,
                pplx_space_sandbox_model::SandboxLifecycle::Started,
            )
            .await?
        }
    };
    if !completed {
        return Err("the restore's completion matched no row".into());
    }
    Ok(())
}

/// The restore's owner finishes it after `delay`.
fn complete_restore_after(
    pool: &PgPool,
    sandbox_id: SandboxId,
    completion: RestoreCompletion,
    delay: Duration,
) -> tokio::task::JoinHandle<Result<(), BoxError>> {
    let pool = pool.clone();
    tokio::spawn(async move {
        tokio::time::sleep(delay).await;
        complete_restore(&pool, sandbox_id, completion).await
    })
}

/// Register [`WORKER_NODE`] as a ready Kubernetes worker, as node sync does,
/// under the UID the test apiserver reports for it, and return its id.
async fn register_worker_node(pool: &PgPool) -> Result<pplx_space_accounts::NodeId, BoxError> {
    use super::super::test_fixtures::{POD_IP, WORKER_NODE};

    let node_id = pplx_space_k8s_node_id::space_k8s_node_id(WORKER_NODE, "worker");
    let uid = format!("{WORKER_NODE}-uid");
    let mut tx = pool.begin().await?;
    let registered = pplx_space_node_registration_store::register_k8s_node(
        &mut *tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id,
            name: WORKER_NODE,
            uid: &uid,
            role: pplx_space_node_model::NodeRole::Worker,
            address: Some(POD_IP),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    if !registered {
        return Err("the node registration wrote nothing".into());
    }
    tx.commit().await?;
    Ok(node_id)
}

/// Place the restoring sandbox on the worker node its restore pod was
/// scheduled on, as tracking the pod does, and return the node's id.
async fn place_restore_pod(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> Result<pplx_space_accounts::NodeId, BoxError> {
    let node_id = register_worker_node(pool).await?;
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::wake::record_pod_node_placement(&mut *tx, sandbox_id, node_id)
        .await?;
    tx.commit().await?;
    Ok(node_id)
}

fn access_identity() -> SandboxApiMetricIdentity {
    SandboxApiMetricIdentity::native("restoring_access")
}

fn assert_retryable_restore_in_flight(error: &ControllerError) {
    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error:?}");
    assert_eq!(
        error.retry_after_cause(),
        Some(ControllerRetryAfterCause::RestoreInFlight),
        "{error:?}"
    );
}

/// An access request on a restoring sandbox waits for the restore and gets a
/// client only once the sandbox is `started`, although its pod was dialable
/// the whole time.
#[tokio::test(flavor = "current_thread")]
async fn access_on_a_restoring_sandbox_joins_the_restore_before_dialing() -> TestResult {
    // The joined client connects to the worker over internal RPC.
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let restoring = restoring_with_live_pod(&db.pool, sandbox_id, RestoreOwner::LiveLease).await?;
    let owner = complete_restore_after(
        &db.pool,
        sandbox_id,
        restoring.completion(),
        Duration::from_millis(300),
    );

    let client = restoring
        .substrate
        .access_runtime_client(
            access_identity(),
            &restoring.sandbox,
            ExecutionActivityKind::Access,
            Duration::from_secs(10),
            crate::controllers::substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await;
    let lifecycle_at_return = sandbox_lifecycle(&db.pool, sandbox_id).await?;
    owner.await??;

    assert!(client.is_ok(), "{:?}", client.err());
    assert_eq!(
        lifecycle_at_return, "started",
        "no client may be handed out while the sandbox is restoring"
    );
    Ok(())
}

/// A request that wakes a `suspended` sandbox and joins an in-process
/// restore run gets the run's activation as soon as the restore's activation
/// completes, which can be before the row is `started` (the run's owner
/// commit may not have landed). The request still gets its client only once
/// the sandbox is `started`, and it keeps waiting while the row reads as
/// unowned.
///
/// The row has no live owner, so a request that didn't join the run would
/// claim the restore itself and fail at pod creation.
#[tokio::test(flavor = "current_thread")]
async fn a_restore_run_that_completes_before_started_is_dialed_only_once_started() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let restoring =
        restoring_with_live_pod(&db.pool, sandbox_id, RestoreOwner::LapsedLease).await?;
    // Time passing: the restore's execution last did work an hour ago, past
    // the execution-ownership TTL, so nothing but the run owns the restore.
    pplx_space_sandbox_test_fixtures::aged::executions_idle_for_an_hour(&db.pool, sandbox_id)
        .await?;
    let (_, _, owned_for) = restoring
        .substrate
        .store
        .fetch_restore_ownership_snapshot(sandbox_id)
        .await?;
    assert!(
        owned_for <= 0.0,
        "nothing but the run owns the restore: {owned_for} s left"
    );
    let binding = ExecutionBinding {
        execution_object_id: restoring.pod_name.clone(),
        runtime_endpoint: KubernetesSubstrate::endpoint_for_pod_ip(
            PodIp::parse(POD_IP)?,
            restoring.worker.port,
        )?,
        execution_generation: 1,
    };
    let release = std::sync::Arc::new(tokio::sync::Notify::new());
    let run_release = release.clone();
    let run_substrate = restoring.substrate.clone();
    let run = tokio::spawn(async move {
        run_substrate
            .wake_coalescer
            .join_or_start(
                sandbox_id,
                tokio::time::Instant::now() + Duration::from_secs(10),
                move || async move {
                    run_release.notified().await;
                    Ok(crate::controllers::substrate::ExecutionActivation::joined(
                        binding,
                    ))
                },
            )
            .await
            .is_ok()
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(restoring.substrate.wake_coalescer.live_runs(), 1);

    let request_substrate = restoring.substrate.clone();
    let request_sandbox = restoring.sandbox.clone();
    let request_pool = db.pool.clone();
    let request = tokio::spawn(async move {
        // The caller read the row before the restore claimed it.
        let mut suspended_view = request_sandbox;
        suspended_view.lifecycle = "suspended".to_string();
        let client = request_substrate
            .wake_and_dial_once_started(
                &suspended_view,
                Duration::from_secs(10),
                access_identity(),
                crate::controllers::substrate::RecoveryCharge::exempt_for_tests(),
            )
            .await;
        let lifecycle_at_return = sandbox_lifecycle(&request_pool, sandbox_id).await;
        (client.map(|_| ()), lifecycle_at_return)
    });
    // Let the request reach the run and join it, then finish the run.
    tokio::time::sleep(Duration::from_millis(300)).await;
    release.notify_one();
    let owner = complete_restore_after(
        &db.pool,
        sandbox_id,
        restoring.completion(),
        Duration::from_millis(300),
    );

    let (client, lifecycle_at_return) = request.await?;
    owner.await??;

    assert!(run.await?, "the seeded restore run completes");
    assert!(client.is_ok(), "{:?}", client.err());
    assert_eq!(
        lifecycle_at_return?, "started",
        "no client may be handed out while the sandbox is restoring"
    );
    Ok(())
}

/// A request that saw the sandbox `restoring` and finds it `started` when
/// it joins dials it, rather than failing a restore that already succeeded.
#[tokio::test(flavor = "current_thread")]
async fn a_restore_that_finished_before_the_join_is_dialed() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let restoring = restoring_with_live_pod(&db.pool, sandbox_id, RestoreOwner::LiveLease).await?;
    complete_restore_after(&db.pool, sandbox_id, restoring.completion(), Duration::ZERO).await??;

    let client = restoring
        .substrate
        .join_restore_before_dial(
            sandbox_id,
            access_identity(),
            Duration::from_secs(10),
            crate::controllers::substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await;

    assert!(client.is_ok(), "{:?}", client.err());
    Ok(())
}

/// An access request whose restore doesn't finish in its budget gets a
/// retryable `RestoreInFlight`, never a client for the restoring pod.
#[tokio::test(flavor = "current_thread")]
async fn access_on_a_restoring_sandbox_is_refused_retryably_when_the_restore_lingers() -> TestResult
{
    // Credentials make the pod connectable, so only the gate can refuse it.
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let restoring = restoring_with_live_pod(&db.pool, sandbox_id, RestoreOwner::LiveLease).await?;

    let error = restoring
        .substrate
        .access_runtime_client(
            access_identity(),
            &restoring.sandbox,
            ExecutionActivityKind::Access,
            LINGERING_RESTORE_ACCESS_BUDGET,
            crate::controllers::substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await
        .expect_err("a restoring pod must not be dialed");

    assert_retryable_restore_in_flight(&error);
    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "restoring");
    Ok(())
}

/// `runtime_client`'s user paths join the restore the same way.
#[tokio::test(flavor = "current_thread")]
async fn runtime_client_on_a_restoring_sandbox_joins_the_restore_before_dialing() -> TestResult {
    // The joined client connects to the worker over internal RPC.
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let restoring = restoring_with_live_pod(&db.pool, sandbox_id, RestoreOwner::LiveLease).await?;
    let owner = complete_restore_after(
        &db.pool,
        sandbox_id,
        restoring.completion(),
        Duration::from_millis(300),
    );

    let client = restoring
        .substrate
        .runtime_client(
            sandbox_id,
            crate::controllers::substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await;
    let lifecycle_at_return = sandbox_lifecycle(&db.pool, sandbox_id).await?;
    owner.await??;

    assert!(client.is_ok(), "{:?}", client.err());
    assert_eq!(lifecycle_at_return, "started");
    Ok(())
}

/// The non-recovering `reachable_runtime_client` neither dials a restoring
/// pod nor waits for its restore: its callers are best-effort (the ECW
/// keepalive refresh) or turn an unreachable runtime into a retryable 503,
/// so it reports the runtime unreachable at once, whether or not an owner is
/// still restoring the sandbox.
#[tokio::test(flavor = "current_thread")]
async fn reachable_runtime_client_finds_no_client_for_a_restoring_sandbox() -> TestResult {
    // Credentials make the pod connectable, so only the gate can refuse it.
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    for lease in [RestoreOwner::LiveLease, RestoreOwner::LapsedLease] {
        let sandbox_id = SandboxId::new();
        let restoring = restoring_with_live_pod(&db.pool, sandbox_id, lease).await?;
        let started = std::time::Instant::now();
        let client = restoring
            .substrate
            .reachable_runtime_client(sandbox_id)
            .await?;
        assert!(
            client.is_none(),
            "{lease:?}: a restoring pod must not be dialed"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{lease:?}: the probe must not wait out the restore: {:?}",
            started.elapsed()
        );
        assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "restoring");
    }
    Ok(())
}

/// A drain's evacuation restore owns its `restoring` row through the
/// evacuation marker rather than a lease, so the row reads as unowned. A user
/// request on it waits for the drain to move it to `started` and drives no
/// wake of its own (the scripted worker answers no wake).
#[tokio::test(flavor = "current_thread")]
async fn access_on_an_evacuating_sandbox_waits_for_the_drain() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let restoring = restoring_with_live_pod(&db.pool, sandbox_id, RestoreOwner::Evacuation).await?;
    let drain = complete_restore_after(
        &db.pool,
        sandbox_id,
        restoring.completion(),
        Duration::from_millis(300),
    );

    let client = restoring
        .substrate
        .access_runtime_client(
            access_identity(),
            &restoring.sandbox,
            ExecutionActivityKind::Access,
            Duration::from_secs(10),
            crate::controllers::substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await;
    let lifecycle_at_return = sandbox_lifecycle(&db.pool, sandbox_id).await?;
    drain.await??;

    assert!(client.is_ok(), "{:?}", client.err());
    assert_eq!(lifecycle_at_return, "started");
    Ok(())
}

/// A request that joins a restore whose owner then gives up starts no
/// restore of its own: one the owner rolled back to `suspended` is refused
/// retryably, and one that went to a state that can't be woken gets that
/// state's error. Either way no pod is created; a fresh restore is for a
/// caller whose access-wake policy and admission allow it.
#[rstest::rstest]
#[tokio::test(flavor = "current_thread")]
async fn a_joined_restore_that_its_owner_abandons_starts_no_restore(
    #[values("suspended", "failed")] abandoned_to: &'static str,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let restoring = restoring_with_live_pod(&db.pool, sandbox_id, RestoreOwner::LiveLease).await?;
    // A durable source, so a fresh restore of the reverted row could
    // start.
    insert_ready_full_snapshot_relative_to_lifecycle(
        &db.pool,
        sandbox_id,
        "s3://bucket/pre-restore?region=us-east-1",
        -60,
        Uuid::now_v7(),
    )
    .await?;
    // A node holding the restore's pod, which reports it failed.
    let restore_node = if abandoned_to == "failed" {
        Some(place_restore_pod(&db.pool, sandbox_id).await?)
    } else {
        None
    };
    let owner_substrate = restoring.substrate.clone();
    let owner_pool = db.pool.clone();
    let lease_token = restoring.lease_token;
    let owner = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        if abandoned_to == "suspended" {
            owner_substrate
                .store
                .revert_restore_claim_to_suspended(
                    sandbox_id,
                    lease_token,
                    None,
                    crate::controllers::substrate::AbandonedRestoreRetirement::Enabled,
                )
                .await?;
        } else if let Some(node_id) = restore_node {
            let failed = pplx_space_sandbox_store::ingest::mark_published_failed(
                &owner_pool,
                node_id,
                serde_json::json!([{
                    "sandbox_id": sandbox_id,
                    "published_lifecycle": "failed",
                }]),
            )
            .await?;
            if failed.len() != 1 {
                return Err("the node's failed report moved no row".into());
            }
        }
        Ok::<_, BoxError>(())
    });

    let refused = restoring
        .substrate
        .access_runtime_client(
            access_identity(),
            &restoring.sandbox,
            ExecutionActivityKind::Access,
            Duration::from_secs(10),
            crate::controllers::substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await
        .expect_err("an abandoned restore serves no client");
    owner.await??;

    if abandoned_to == "suspended" {
        assert_retryable_restore_in_flight(&refused);
    } else {
        assert_eq!(refused.status(), StatusCode::CONFLICT, "{refused:?}");
    }
    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, abandoned_to);
    let pod_writes = restoring
        .kube_log
        .lock()
        .expect("kube log")
        .iter()
        .filter(|request| request.method != Method::GET)
        .count();
    assert_eq!(pod_writes, 0, "{abandoned_to}: no restore may be started");
    Ok(())
}

/// A request that arrives during a restore that then fails is refused
/// without a client, so when the API rollback retires the restore's execution
/// and deletes its pod, nothing that pod served is lost: it served nothing.
#[tokio::test(flavor = "current_thread")]
async fn a_rolled_back_restore_discards_no_request_it_served() -> TestResult {
    // Credentials make the pod connectable, so only the gate can refuse it.
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let restoring = restoring_with_live_pod(&db.pool, sandbox_id, RestoreOwner::LiveLease).await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &db.pool,
        sandbox_id,
        "s3://bucket/pre-restore?region=us-east-1",
        -60,
        Uuid::now_v7(),
    )
    .await?;

    let refused = restoring
        .substrate
        .access_runtime_client(
            access_identity(),
            &restoring.sandbox,
            ExecutionActivityKind::Access,
            LINGERING_RESTORE_ACCESS_BUDGET,
            crate::controllers::substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await
        .expect_err("a restoring pod must not be dialed");
    assert_retryable_restore_in_flight(&refused);

    let revert = restoring
        .substrate
        .store
        .revert_restore_claim_to_suspended(
            sandbox_id,
            restoring.lease_token,
            None,
            crate::controllers::substrate::AbandonedRestoreRetirement::Enabled,
        )
        .await?;

    assert_eq!(
        revert,
        RestoreClaimRevert::ExecutionRetired {
            pod_name: restoring.pod_name.clone()
        }
    );
    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "suspended");
    Ok(())
}

/// The substrate's rollback of a failed fresh restore claim retires the
/// restore's execution and deletes its pod only with abandoned-restore
/// retirement enabled. Disabled, the default until every routing replica
/// refuses to route to a `restoring` sandbox, it reverts only the lifecycle
/// and deletes nothing, so a pod an older replica may have routed a request
/// to survives the rollback.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_restore_rollback_deletes_its_pod_only_with_retirement_enabled() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    for retirement in [
        crate::controllers::substrate::AbandonedRestoreRetirement::Enabled,
        crate::controllers::substrate::AbandonedRestoreRetirement::Disabled,
    ] {
        let sandbox_id = SandboxId::new();
        let mut restoring =
            restoring_with_live_pod(&db.pool, sandbox_id, RestoreOwner::LiveLease).await?;
        restoring.substrate.k8s.abandoned_restore_retirement = retirement;
        insert_ready_full_snapshot_relative_to_lifecycle(
            &db.pool,
            sandbox_id,
            "s3://bucket/pre-restore?region=us-east-1",
            -60,
            Uuid::now_v7(),
        )
        .await?;

        restoring
            .substrate
            .revert_failed_restore_claim(
                sandbox_id,
                super::super::store::RestoreClaim::FreshFromSuspended {
                    restore_lease_token: restoring.lease_token,
                },
                None,
            )
            .await;

        let deleted = restoring
            .kube_log
            .lock()
            .expect("kube log")
            .iter()
            .any(|request| request.method == Method::DELETE);
        let active = active_execution_count(&db.pool, sandbox_id).await?;
        assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "suspended");
        assert_eq!(
            (deleted, active),
            if retirement.is_enabled() {
                (true, 0)
            } else {
                (false, 1)
            },
            "{retirement:?}"
        );
    }
    Ok(())
}

/// When the restoring sandbox's pod isn't resolvable yet (its execution is
/// still `creating`), the fallback joins the restore too, rather than
/// materializing a pod of its own: both `access_runtime_client` and
/// `runtime_client` return only once the owner has brought the sandbox to
/// `started`.
#[rstest::rstest]
#[tokio::test(flavor = "current_thread")]
async fn a_restoring_sandbox_without_a_resolved_pod_joins_the_restore(
    #[values(true, false)] via_access: bool,
) -> TestResult {
    // The joined client connects to the worker over internal RPC.
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let restoring = restoring_with_pod(
        &db.pool,
        sandbox_id,
        RestoreOwner::LiveLease,
        RestorePod::Unresolved,
    )
    .await?;
    let pool = db.pool.clone();
    let completion = restoring.completion();
    let owner = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        // The restore's pod comes up, then its owner commits `started`.
        let recorded = pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
            &pool,
            sandbox_id,
            1,
            Some(POD_UID),
            Some(POD_IP),
        )
        .await?;
        if !recorded {
            return Err("no restore execution to record the pod on".into());
        }
        complete_restore(&pool, sandbox_id, completion).await?;
        Ok::<_, BoxError>(())
    });

    let client = if via_access {
        restoring
            .substrate
            .access_runtime_client(
                access_identity(),
                &restoring.sandbox,
                ExecutionActivityKind::Access,
                Duration::from_secs(10),
                crate::controllers::substrate::RecoveryCharge::exempt_for_tests(),
            )
            .await
    } else {
        restoring
            .substrate
            .runtime_client(
                sandbox_id,
                crate::controllers::substrate::RecoveryCharge::exempt_for_tests(),
            )
            .await
    };
    let lifecycle_at_return = sandbox_lifecycle(&db.pool, sandbox_id).await?;
    owner.await??;

    assert!(
        client.is_ok(),
        "via_access={via_access}: {:?}",
        client.err()
    );
    assert_eq!(lifecycle_at_return, "started", "via_access={via_access}");
    Ok(())
}

/// The reachability probe that replays a runtime RPC on a fresh client finds
/// no client for a restoring pod.
#[tokio::test(flavor = "current_thread")]
async fn probe_runtime_client_finds_no_client_for_a_restoring_pod() -> TestResult {
    // Credentials make the pod connectable, so only the gate can refuse it.
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let restoring = restoring_with_live_pod(&db.pool, sandbox_id, RestoreOwner::LiveLease).await?;
    assert!(
        restoring
            .substrate
            .probe_runtime_client(sandbox_id)
            .await?
            .is_none()
    );
    Ok(())
}
