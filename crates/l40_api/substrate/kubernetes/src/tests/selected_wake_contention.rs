//! A selected-route Wake whose dial-address refresh loses a lock race. The
//! refresh runs before any Wake goes out from that selection, so the Wake
//! wait polls it again until its readiness deadline, as it does a slow
//! apiserver, rather than handing the race to the caller.
//!
//! The race is injected as the `55P03` the refresh raises when it loses a lock
//! race under `lock_timeout`, by a trigger that refuses the first few
//! refreshes; a sequence counts every refresh tried, refused or not.

use std::sync::{Arc, Mutex};

use pplx_space_node_api_sim::{ScriptedWorker, ScriptedWorkerConfig, start_scripted_worker};
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxId, SandboxTransitionTargetState,
};
use pplx_space_sbx_mgr_client::proto as sbx;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use tokio::time::Instant;

use super::*;
use crate::execution::{
    wake_failure_should_release_restore_lease, wake_failure_should_revert_to_suspended,
};
use crate::test_fixtures::POD_IP;
use crate::test_fixtures::pooled_adoption::WAKE;

const POD_NAME: &str = "space-sbx-refresh-race-g3";
const POD_UID: &str = "refresh-race-pod-uid";

/// Refuse the first `refusals` selected-route dial-address refreshes with
/// `55P03`. Its guard on the whole route tells the refresh from the other
/// writes of the pod's address.
async fn refuse_first_pod_ip_refreshes(pool: &PgPool, refusals: u32) -> TestResult {
    let table = pplx_space_db_test_fixtures::physical_table("sandbox_k8s_executions")?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql!(format!(
        "CREATE SEQUENCE test_pod_ip_refreshes;
         CREATE FUNCTION test_pod_ip_refresh_refusal() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             IF current_query() LIKE
                 '%COALESCE(route_activation_id, activation_attempt_id) = $5%' THEN
                 -- A sequence keeps its count when the refused update rolls back.
                 IF nextval('test_pod_ip_refreshes') <= {refusals} THEN
                     RAISE EXCEPTION USING ERRCODE = '55P03',
                         MESSAGE = 'injected lost lock race on the pod IP refresh';
                 END IF;
             END IF;
             RETURN NEW;
         END $$;
         CREATE TRIGGER test_pod_ip_refresh_refusal BEFORE UPDATE OF pod_ip ON {table}
         FOR EACH ROW EXECUTE FUNCTION test_pod_ip_refresh_refusal();"
    ))))
    .execute(pool)
    .await?;
    Ok(())
}

/// How many refreshes were tried, refused or not.
async fn pod_ip_refreshes(pool: &PgPool) -> TestResult<i64> {
    let (last_value, is_called): (i64, bool) = sqlx::query_as(sql!(
        "SELECT last_value, is_called FROM test_pod_ip_refreshes"
    ))
    .fetch_one(pool)
    .await?;
    Ok(if is_called { last_value } else { 0 })
}

/// A `started` sandbox whose generation-3 execution an activation attempt
/// holds under its published route, with its pod's UID recorded but not yet
/// its address, as when Kubernetes reported the pod before the kubelet
/// published its IP; the apiserver now reports the pod Running at [`POD_IP`],
/// where a scripted worker that acknowledges every Wake answers.
struct UnaddressedExecution {
    db: pplx_space_db_test_fixtures::TestDb,
    worker: ScriptedWorker,
    substrate: KubernetesSubstrate,
    sandbox_id: SandboxId,
}

/// How the apiserver answers the selected route's Pod GET.
#[derive(Clone, Copy)]
enum PodGet {
    /// With the pod Running at [`POD_IP`].
    Answers,
    /// Never, as a stalled apiserver does.
    Stalls,
}

impl UnaddressedExecution {
    async fn start(refresh_refusals: u32) -> TestResult<Self> {
        Self::start_with(refresh_refusals, PodGet::Answers).await
    }

    async fn start_with(refresh_refusals: u32, pod_get: PodGet) -> TestResult<Self> {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = &db.pool;
        let sandbox_id = SandboxId::new();
        let route = SandboxActivationAttemptId::new();
        insert_unplaced_k8s_sandbox(pool, sandbox_id, "started").await?;
        let mut tx = pool.begin().await?;
        pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim(
            &mut *tx, sandbox_id, 3, POD_NAME, "space",
        )
        .await?
        .ok_or("the sandbox already has an active execution")?;
        pplx_space_sandbox_store::k8s_executions::activation_fence::claim_attempt_initializing_route(
            &mut *tx,
            sandbox_id,
            3,
            route,
            SandboxTransitionTargetState::Started.as_str(),
            ACTIVATION_ATTEMPT_LEASE_TTL_SECS,
        )
        .await?
        .ok_or("the activation did not claim the execution")?;
        if !pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
            &mut *tx,
            sandbox_id,
            3,
            Some(POD_UID),
            None,
        )
        .await?
        {
            return Err("the pod's UID was not recorded".into());
        }
        tx.commit().await?;
        refuse_first_pod_ip_refreshes(pool, refresh_refusals).await?;
        let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
        let live_pod = serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": { "name": POD_NAME, "namespace": "space", "uid": POD_UID },
            "status": {
                "phase": "Running",
                "podIP": POD_IP,
                "podIPs": [{ "ip": POD_IP }],
            },
        });
        let client = match pod_get {
            PodGet::Answers => running_pod_kubernetes_client_with_create_barrier(
                Arc::new(Mutex::new(Vec::new())),
                POD_IP,
                None,
                false,
                Some(live_pod),
            ),
            PodGet::Stalls => scripted_kube_client(|_| KubeReply::Hang).0,
        };
        let substrate =
            substrate_with_store_client_and_proxy_port(pool.clone(), client, worker.port);
        Ok(Self {
            db,
            worker,
            substrate,
            sandbox_id,
        })
    }

    /// Run the execution's Wake action, bounded by `deadline`; whether the
    /// Wake landed.
    async fn wake(&self, deadline: Duration) -> TestResult<Result<bool, ActivationWakeFailure>> {
        let execution = self
            .substrate
            .store
            .active_execution_status(self.sandbox_id)
            .await?
            .ok_or("the sandbox has no active execution")?;
        let action = ActivationWakeAction::Execute {
            execution_generation: execution.generation,
            route_identity: k8s_execution_route_identity(&execution)?,
            policy: WakeWaitPolicy::RequireIdentity,
            require_split_receipt_capability: false,
            publish_legacy_route_after_ack: None,
        };
        let sandbox_id = self.sandbox_id;
        Ok(self
            .substrate
            .execute_activation_wake_action(
                sandbox_id,
                action,
                Instant::now() + deadline,
                None,
                |route_identity, policy| sbx::WakeRequest {
                    sandbox_id: sandbox_id.to_string(),
                    blocking: true,
                    start_context: Some(sbx::WakeStartContext {
                        activation_auto_lifecycle: Some(policy),
                        expected_execution_generation: route_identity.execution_generation,
                        route_identity: Some(wake_request_route_identity(route_identity)),
                        ..Default::default()
                    }),
                    target_state: sbx::WakeTargetState::Started as i32,
                    ..Default::default()
                },
                || {},
            )
            .await
            .map(|(outcome, _)| outcome.landed))
    }
}

/// A refresh that loses a lock race is polled again: the Wake goes out once,
/// after the refresh lands, and the execution records the address and is
/// `running`.
#[tokio::test(flavor = "current_thread")]
async fn a_lost_pod_ip_refresh_race_is_polled_until_the_wake_goes_out() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let fixture = UnaddressedExecution::start(1).await?;

    let landed = fixture
        .wake(Duration::from_secs(10))
        .await?
        .map_err(|failure| format!("the Wake failed: {:?}", failure.error))?;

    assert!(landed, "the Wake must land");
    assert_eq!(
        pod_ip_refreshes(&fixture.db.pool).await?,
        2,
        "the refused refresh and the one that landed"
    );
    assert_eq!(fixture.worker.received(WAKE).len(), 1, "one Wake goes out");
    let execution = active_execution_row(&fixture.db.pool, fixture.sandbox_id).await?;
    assert_eq!(execution.state, "running");
    assert_eq!(execution.pod_ip.as_deref(), Some(POD_IP));
    Ok(())
}

/// The command-ready poll after a Wake re-resolves a selected route that has
/// no address yet, which runs the same refresh. A refresh that loses a lock
/// race there is polled again too, and the poll returns the execution's
/// binding once the refresh lands.
#[tokio::test(flavor = "current_thread")]
async fn a_lost_pod_ip_refresh_race_in_the_command_ready_poll_is_polled_through() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let fixture = UnaddressedExecution::start(1).await?;
    let execution = fixture
        .substrate
        .store
        .active_execution_status(fixture.sandbox_id)
        .await?
        .ok_or("the sandbox has no active execution")?;
    let route_identity = k8s_execution_route_identity(&execution)?;

    fixture
        .worker
        .sim
        .activation_shape
        .set(sbx::SandboxEffectiveShape {
            applied_vcpu: Some(2),
            ..Default::default()
        })
        .unwrap();
    let (binding, receipt) = fixture
        .substrate
        .poll_until_command_ready(
            fixture.sandbox_id,
            crate::metrics::sandbox::api::SandboxApiMetricIdentity::native("start"),
            Duration::from_secs(10),
            crate::wait_ready::CommandReadyPod::SelectedRoute {
                route_identity: &route_identity,
                pod_ip: None,
            },
            None,
        )
        .await
        .map_err(|error| format!("the command-ready poll failed: {error:?}"))?;

    assert_eq!(binding.execution_object_id, POD_NAME);
    assert_eq!(receipt.and_then(|s| s.vcpu), Some(2));
    let (legacy, legacy_receipt) = fixture
        .substrate
        .poll_until_command_ready(
            fixture.sandbox_id,
            crate::metrics::sandbox::api::SandboxApiMetricIdentity::native("start"),
            Duration::from_secs(10),
            crate::wait_ready::CommandReadyPod::ResolveLegacy,
            None,
        )
        .await
        .map_err(|error| format!("legacy readiness failed: {error:?}"))?;
    assert_eq!(legacy.execution_object_id, POD_NAME);
    assert!(legacy_receipt.is_none());
    for (generation, uid, expected) in [
        (3, Some(POD_UID), Some(2)),
        (2, Some(POD_UID), None),
        (3, Some("replaced-pod"), None),
        (3, None, None),
    ] {
        let target = crate::wait_ready::PodProxyWaitTarget {
            pod_name: POD_NAME,
            pod_uid: uid,
            generation,
        };
        let (_, receipt) = fixture
            .substrate
            .poll_until_command_ready(
                fixture.sandbox_id,
                crate::metrics::sandbox::api::SandboxApiMetricIdentity::native("create"),
                Duration::from_secs(10),
                crate::wait_ready::CommandReadyPod::PreResolved(
                    PodIp::parse(POD_IP)?,
                    Some(target),
                ),
                None,
            )
            .await
            .map_err(|error| format!("create readiness failed: {error:?}"))?;
        assert_eq!(receipt.and_then(|s| s.vcpu), expected);
    }
    assert!(
        pod_ip_refreshes(&fixture.db.pool).await? >= 2,
        "the refused refresh and the one that landed"
    );
    Ok(())
}

/// A refresh that keeps losing the race in the command-ready poll is
/// polled until the poll's deadline, and the readiness timeout then names
/// the race without its database detail, since that message can reach
/// the client.
#[tokio::test(flavor = "current_thread")]
async fn a_pod_ip_refresh_that_keeps_losing_times_out_the_command_ready_poll() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let fixture = UnaddressedExecution::start(u32::MAX >> 1).await?;
    let execution = fixture
        .substrate
        .store
        .active_execution_status(fixture.sandbox_id)
        .await?
        .ok_or("the sandbox has no active execution")?;
    let route_identity = k8s_execution_route_identity(&execution)?;

    let error = fixture
        .substrate
        .poll_until_command_ready(
            fixture.sandbox_id,
            crate::metrics::sandbox::api::SandboxApiMetricIdentity::native("start"),
            // Room for a second refresh after the 1 s slow poll interval.
            Duration::from_millis(1500),
            crate::wait_ready::CommandReadyPod::SelectedRoute {
                route_identity: &route_identity,
                pod_ip: None,
            },
            None,
        )
        .await
        .expect_err("a refresh that never lands must time the poll out");

    let suffix = format!(
        "; last pod resolution error: {}",
        crate::SELECTED_ROUTE_LOCK_RACE
    );
    assert!(
        matches!(&error, SubstrateError::Timeout { message, .. } if message.ends_with(&suffix)),
        "the lost race must reach the client without its database detail: {error:?}"
    );
    assert!(
        pod_ip_refreshes(&fixture.db.pool).await? >= 2,
        "the refused refresh must have been polled again"
    );
    Ok(())
}

/// The command-ready poll bounds a selected route's pod resolution by its
/// own deadline: a Pod GET that never answers still ends the poll in its
/// phase timeout, on time, naming the stalled lookup without apiserver
/// detail.
#[tokio::test(flavor = "current_thread")]
async fn a_stalled_pod_resolution_times_out_the_command_ready_poll_on_time() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let fixture = UnaddressedExecution::start_with(0, PodGet::Stalls).await?;
    let execution = fixture
        .substrate
        .store
        .active_execution_status(fixture.sandbox_id)
        .await?
        .ok_or("the sandbox has no active execution")?;
    let route_identity = k8s_execution_route_identity(&execution)?;
    let ready_timeout = Duration::from_millis(500);

    let started = Instant::now();
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        fixture.substrate.poll_until_command_ready(
            fixture.sandbox_id,
            crate::metrics::sandbox::api::SandboxApiMetricIdentity::native("start"),
            ready_timeout,
            crate::wait_ready::CommandReadyPod::SelectedRoute {
                route_identity: &route_identity,
                pod_ip: None,
            },
            None,
        ),
    )
    .await
    .map_err(|_| "the command-ready poll outlived its deadline behind a stalled Pod GET")?;
    let elapsed = started.elapsed();

    let error = outcome.expect_err("a pod that never resolves must time the poll out");
    let suffix = format!(
        "; last pod resolution error: {}",
        crate::SELECTED_ROUTE_RESOLUTION_TIMED_OUT
    );
    assert!(
        matches!(&error, SubstrateError::Timeout { message, phase: Some(_) }
            if message.ends_with(&suffix)),
        "the poll must end in its phase timeout, naming the stalled lookup: {error:?}"
    );
    assert!(
        elapsed < ready_timeout + Duration::from_millis(500),
        "the poll must end at its deadline: {elapsed:?}"
    );
    Ok(())
}

/// A refresh that keeps losing the race until the readiness deadline ends the
/// wait as the unsent Wake it is: `Unavailable`, not dispatched, and not the
/// retryable contention error. That is the clean failure a fresh restore
/// reverts to `suspended` on, releasing its restore lease, rather than one
/// that would leave the row `restoring` behind a held lease.
#[tokio::test(flavor = "current_thread")]
async fn a_pod_ip_refresh_that_keeps_losing_ends_as_an_unsent_wake() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let fixture = UnaddressedExecution::start(u32::MAX >> 1).await?;

    let failure = fixture
        .wake(Duration::from_millis(1500))
        .await?
        .expect_err("a refresh that never lands must fail the Wake");

    assert!(failure.operation_release_is_safe(), "{failure:?}");
    assert!(
        matches!(&failure.error, SubstrateError::Unavailable { message }
            if message == crate::SELECTED_ROUTE_LOCK_RACE),
        "the lost race must reach the client without its database detail: {failure:?}"
    );
    assert!(
        wake_failure_should_revert_to_suspended(Some(&failure.error), failure.dispatch),
        "a fresh restore must revert on it"
    );
    assert!(
        wake_failure_should_release_restore_lease(Some(&failure.error), failure.dispatch),
        "a restore must release its lease on it"
    );
    assert!(
        pod_ip_refreshes(&fixture.db.pool).await? >= 2,
        "the refresh must have been polled"
    );
    assert!(fixture.worker.received(WAKE).is_empty(), "no Wake goes out");
    Ok(())
}
