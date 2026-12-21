//! `prepare_pooled_execution` and the per-sandbox setup it applies through
//! `apply_adopted_per_sandbox_setup`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::http::StatusCode;
use pplx_space_node_api_sim::{
    CallObserver, ScriptedReply, ScriptedWorker, ScriptedWorkerConfig, start_scripted_worker,
};
use pplx_space_sbx_mgr_client::proto as sbx;
use prost::Message as _;

use super::super::wait_ready::ConnectedCommandReadiness;
use super::*;
use crate::test_fixtures::pooled_adoption::*;
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;

fn assert_setup_precedes_wake(worker: &ScriptedWorker) {
    let wake = worker.first_call(WAKE).expect("the adoption must Wake");
    for step in SETUP_STEPS {
        let setup = worker
            .first_call(step)
            .unwrap_or_else(|| panic!("{step} must run"));
        assert!(setup < wake, "{step} must reach the node before the Wake");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn started_pool_claim_uses_applied_receipt_from_readiness_when_wake_has_none() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let inputs = PooledInputs::new();
    insert_unplaced_k8s_sandbox(&db.pool, inputs.claim.sandbox_id, "started").await?;
    insert_claimed_pool_execution(&db.pool, &inputs.claim, None).await?;
    let ready = sbx::SpacedWaitReadyResponse {
        guest_uptime: None,
        effective_shape: Some(sbx::SandboxEffectiveShape {
            vcpu: Some(8),
            applied_vcpu: Some(2),
            applied_memory_mib: None,
            memory_mib: None,
            applied_limits: true,
        }),
    };
    let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
        started_setup(&inputs),
        SPACED_WAIT_READY,
        ScriptedReply::message(&ready),
    )))
    .await?;
    let shape = prepare_with_shape(
        &substrate_with_claimed_pod_store(&db.pool, worker.port),
        &inputs,
        true,
    )
    .await?;
    assert_eq!(shape.and_then(|s| s.vcpu), Some(2));
    Ok(())
}

/// A pooled adoption applies the adopter's identity, the request-resolved
/// network policy, and the auto-lifecycle policy to the booted pod, all before
/// it adopts the route identity with a Wake.
#[tokio::test(flavor = "current_thread")]
async fn pooled_adoption_applies_per_sandbox_setup_before_route_adoption() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let inputs = PooledInputs::new();
    let mut replies = inputs.accepted::<prost::bytes::Bytes>();
    let (_, ack) = replies
        .iter_mut()
        .find(|(method, _)| *method == WAKE)
        .unwrap();
    let mut response = sbx::WakeResponse::decode(ack.clone())?;
    response.effective_shape = Some(sbx::SandboxEffectiveShape {
        vcpu: Some(8),
        applied_vcpu: Some(1),
        applied_memory_mib: Some(3968),
        memory_mib: Some(3968),
        applied_limits: true,
    });
    *ack = response.encode_to_vec().into();
    let worker = start_scripted_worker(ScriptedWorkerConfig::new(
        replies
            .into_iter()
            .map(|(method, data)| (method, ScriptedReply::from(data))),
    ))
    .await?;

    let shape = prepare_with_shape(&substrate_without_store(worker.port), &inputs, false)
        .await?
        .unwrap();
    assert_eq!(shape.vcpu, Some(1));
    assert_eq!(shape.memory_mib, Some(3968));

    assert_setup_precedes_wake(&worker);
    let [update] = worker
        .received(UPDATE)
        .try_into()
        .map_err(|_| "one update")?;
    let update = sbx::UpdateRequest::decode(update)?;
    assert_eq!(update.sandbox_id, inputs.claim.sandbox_id.to_string());
    assert_eq!(
        update.expected_current_owner.as_deref(),
        Some(pplx_space_accounts::ROOT_SANDBOX_OWNER.as_str()),
        "the owner flip is conditional on the pool's root owner"
    );
    assert_eq!(
        update.owner.as_deref(),
        Some(inputs.create.actor.sandbox_owner.as_str())
    );
    assert!(update.replace_process_env);
    assert_eq!(
        update.process_env.get("SANDBOX_TYPE").map(String::as_str),
        Some("example")
    );

    let [policy] = worker
        .received(SET_NETWORK_POLICY)
        .try_into()
        .map_err(|_| "one policy update")?;
    let policy = sbx::SetNetworkPolicyRequest::decode(policy)?;
    assert!(policy.inherit_template, "no override inherits the template");
    assert_eq!(
        policy.policy_generation, 0,
        "an inherited adoption keeps the pod's own generation counter"
    );
    assert!(
        policy.sync_to_gateway,
        "the gateway must confirm before wake"
    );

    let [lifecycle] = worker
        .received(SET_AUTO_LIFECYCLE)
        .try_into()
        .map_err(|_| "one lifecycle update")?;
    let lifecycle = sbx::SetAutoLifecyclePolicyRequest::decode(lifecycle)?;
    assert_eq!(lifecycle.sandbox_id, inputs.claim.sandbox_id.to_string());
    assert_eq!(
        lifecycle.authority,
        pplx_space_net_common::proto::PolicyAuthority::Cluster as i32
    );
    Ok(())
}

/// `(activation_attempt_id, route_activation_id)` of an execution.
type ActivationIds = (Option<Uuid>, Option<Uuid>);

/// The [`ActivationIds`] of the active execution.
async fn activation_ids(pool: &PgPool, sandbox_id: SandboxId) -> Result<ActivationIds, BoxError> {
    let execution = pplx_space_sandbox_store::k8s_executions::active_execution(
        pool,
        sandbox_id,
        IGNORED_AGE_SECS,
    )
    .await?
    .ok_or("no active execution")?;
    Ok((
        execution.activation_attempt_id.map(|id| id.as_uuid()),
        execution.route_activation_id.map(|id| id.as_uuid()),
    ))
}

/// A started adoption (`wait_until_ready = true`) refuses a worker that does
/// not advertise split operation receipts before applying any setup.
#[tokio::test(flavor = "current_thread")]
async fn started_pooled_adoption_refuses_a_worker_without_split_receipts() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let inputs = PooledInputs::new();
    let worker = start_scripted_worker(ScriptedWorkerConfig {
        advertise_operation_receipts: false,
        ..ScriptedWorkerConfig::new(started_setup(&inputs))
    })
    .await?;

    let mut substrate = substrate_without_store(worker.port);
    substrate.budgets.pooled_split_receipt_wait = Duration::from_millis(300);

    let started = Instant::now();
    let outcome = prepare(&substrate, &inputs, true).await;

    assert!(outcome.is_err(), "an incapable worker must be refused");
    assert!(
        started.elapsed() < adapter::WARM_POOL_SETUP_RPC_TIMEOUT,
        "the substrate's split-receipt budget, not the production one, must end the wait"
    );
    let receipt_checks = worker
        .received("Health/Check")
        .into_iter()
        .filter_map(|message| tonic_health::pb::HealthCheckRequest::decode(message).ok())
        .filter(|check| {
            check.service == pplx_space_sbx_mgr_client::OPERATION_ACTIVATION_RECEIPT_HEALTH_SERVICE
        })
        .count();
    assert!(
        receipt_checks > 0,
        "the refusal must follow the worker's NOT_SERVING receipt capability"
    );
    for method in SETUP_STEPS.into_iter().chain([WAKE]) {
        assert!(worker.received(method).is_empty(), "{method} must not run");
    }
    Ok(())
}

/// A started adoption that reaches command readiness releases the activation
/// attempt it took, including after a Wake that first reported the runtime
/// not ready; one whose Wake failed after being sent keeps it, because the
/// node may still be acting on that Wake. A Wake refused for the adopter's
/// own credential, as once the adopting API's Pod is deleted, says nothing
/// about the sandbox and is answered retryably. Setup always precedes the
/// Wake.
#[rstest::rstest]
#[case::ready_releases_the_attempt(1, None, Ok(()))]
#[case::not_ready_wake_is_polled_until_ready(2, None, Ok(()))]
#[case::sent_wake_failure_keeps_the_attempt(
    1,
    Some(tonic::Status::invalid_argument("wake request rejected")),
    Err(StatusCode::CONFLICT)
)]
#[case::refused_credential_is_retryable(
    1,
    Some(tonic::Status::unauthenticated("token validation failed")),
    Err(StatusCode::SERVICE_UNAVAILABLE)
)]
#[tokio::test(flavor = "current_thread")]
async fn started_pooled_adoption_releases_its_attempt_only_when_no_wake_may_be_pending(
    #[case] wake_succeeds_from_attempt: usize,
    #[case] wake_failure: Option<tonic::Status>,
    #[case] expected: Result<(), StatusCode>,
) -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let inputs = PooledInputs::new();
    insert_unplaced_k8s_sandbox(&db.pool, inputs.claim.sandbox_id, "started").await?;
    insert_claimed_pool_execution(&db.pool, &inputs.claim, inputs.claim.pool_slot_id).await?;
    let mut replies = started_setup(&inputs);
    if let Some(status) = wake_failure {
        replies.push((WAKE, ScriptedReply::Status(status)));
    }
    let worker = start_scripted_worker(ScriptedWorkerConfig {
        wake_succeeds_from_attempt,
        ..ScriptedWorkerConfig::new(replies)
    })
    .await?;

    let outcome = prepare(
        &substrate_with_claimed_pod_store(&db.pool, worker.port),
        &inputs,
        true,
    )
    .await;

    assert_eq!(
        outcome.as_ref().map_err(ControllerError::status).copied(),
        expected,
        "{outcome:?}"
    );
    assert_setup_precedes_wake(&worker);
    let (attempt, route) = activation_ids(&db.pool, inputs.claim.sandbox_id).await?;
    assert_eq!(
        attempt.is_none(),
        expected.is_ok(),
        "attempt after {expected:?}: {attempt:?}"
    );
    assert_eq!(
        route, inputs.claim.pool_slot_id,
        "the pool slot keeps routing the execution"
    );
    Ok(())
}

/// A claimed execution bound before route ids were recorded gets the
/// adoption's activation attempt published as its route only after the node
/// acknowledged the Wake, which in turn lets that attempt be released.
#[tokio::test(flavor = "current_thread")]
async fn started_pooled_adoption_publishes_a_legacy_route_after_the_wake_ack() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let inputs = PooledInputs::new();
    insert_unplaced_k8s_sandbox(&db.pool, inputs.claim.sandbox_id, "started").await?;
    insert_claimed_pool_execution(&db.pool, &inputs.claim, None).await?;
    // The execution's activation ids as each Wake reaches the node.
    let ids_at_wake: Arc<Mutex<Vec<ActivationIds>>> = Arc::default();
    let observed = Arc::clone(&ids_at_wake);
    let observe_pool = db.pool.clone();
    let sandbox_id = inputs.claim.sandbox_id;
    let observe_ids: CallObserver = Arc::new(move || {
        let observed = Arc::clone(&observed);
        let observe_pool = observe_pool.clone();
        Box::pin(async move {
            let ids = activation_ids(&observe_pool, sandbox_id)
                .await
                .expect("read the activation ids at Wake");
            observed.lock().unwrap().push(ids);
        })
    });
    let worker = start_scripted_worker(ScriptedWorkerConfig {
        observers: HashMap::from([(WAKE, observe_ids)]),
        ..ScriptedWorkerConfig::new(started_setup(&inputs))
    })
    .await?;

    prepare(
        &substrate_with_claimed_pod_store(&db.pool, worker.port),
        &inputs,
        true,
    )
    .await?;

    let at_wake = ids_at_wake.lock().unwrap().clone();
    let [(Some(wake_attempt), route_at_wake)] = at_wake[..] else {
        panic!("expected one Wake under an activation attempt: {at_wake:?}");
    };
    assert_eq!(
        route_at_wake, None,
        "the route must stay unpublished until the Wake is acknowledged"
    );
    let (attempt, route) = activation_ids(&db.pool, sandbox_id).await?;
    assert_eq!(
        route,
        Some(wake_attempt),
        "the acknowledged Wake's activation attempt must be published as the route"
    );
    assert_eq!(attempt, None, "the finished attempt must be released");
    Ok(())
}

/// Make every publication of a route on an execution with none fail with
/// `55P03`, the error a route publication that loses a lock race under
/// `lock_timeout` raises.
async fn refuse_route_publications(pool: &PgPool) -> TestResult {
    let table = pplx_space_db_test_fixtures::physical_table("sandbox_k8s_executions")?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql!(format!(
        "CREATE FUNCTION test_refuse_route_publication() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION USING ERRCODE = '55P03',
                 MESSAGE = 'injected lost lock race on route publication';
         END $$;
         CREATE TRIGGER test_refuse_route_publication
         BEFORE UPDATE OF route_activation_id ON {table}
         FOR EACH ROW
         WHEN (OLD.route_activation_id IS NULL AND NEW.route_activation_id IS NOT NULL)
         EXECUTE FUNCTION test_refuse_route_publication();"
    ))))
    .execute(pool)
    .await?;
    Ok(())
}

/// A pooled adoption whose legacy route publication keeps losing a lock race
/// after the Wake activated the slot fails with a permanent error, not the
/// retryable contention one: the create path would answer a retryable error
/// by claiming another slot and activating that too. The Wake is sent once,
/// and the attempt stays held because the Wake landed.
#[tokio::test(flavor = "current_thread")]
async fn started_pooled_adoption_does_not_answer_a_lost_route_publication_race_retryably()
-> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let inputs = PooledInputs::new();
    insert_unplaced_k8s_sandbox(&db.pool, inputs.claim.sandbox_id, "started").await?;
    insert_claimed_pool_execution(&db.pool, &inputs.claim, None).await?;
    refuse_route_publications(&db.pool).await?;
    let worker = start_scripted_worker(ScriptedWorkerConfig::new(started_setup(&inputs))).await?;

    let error = prepare(
        &substrate_with_claimed_pod_store(&db.pool, worker.port),
        &inputs,
        true,
    )
    .await
    .expect_err("a route that is never published must fail the adoption");

    assert_eq!(
        error.status(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "{error:?}"
    );
    assert!(
        !error.is_lock_contention(),
        "a lost race after the Wake must not be answered retryably: {error:?}"
    );
    assert_eq!(worker.received(WAKE).len(), 1, "the Wake is sent once");
    let (attempt, route) = activation_ids(&db.pool, inputs.claim.sandbox_id).await?;
    assert!(
        attempt.is_some(),
        "the landed Wake's attempt must stay held"
    );
    assert_eq!(route, None, "no route was published");
    Ok(())
}

/// How long the node holds the first readiness probe after the pool's Wake,
/// for a guest still slow to report ready.
#[derive(Debug, Clone, Copy)]
enum SlowFirstProbe {
    /// The guest reports ready late in the node's wait, before the client's
    /// deadline.
    AnswersReady,
    /// The guest is still not ready when the client's deadline ends the
    /// probe. The node keeps waiting, as sbx-mgr's retried host-agent wait
    /// does.
    OutlivesTheClientDeadline,
}

/// The node waits for the guest for the time a readiness probe asks for,
/// after connecting to the guest's host agent, so a guest slow after the
/// pool's Wake holds the first probe past that wait. The readiness poll waits
/// out a late answer, and keeps polling to its own deadline when the client's
/// deadline ends the probe, instead of failing the adoption on that one probe.
#[rstest::rstest]
#[case::answers_ready(SlowFirstProbe::AnswersReady, 1)]
#[case::outlives_the_client_deadline(SlowFirstProbe::OutlivesTheClientDeadline, 2)]
#[tokio::test(flavor = "current_thread")]
async fn pooled_readiness_poll_outlasts_a_slow_first_probe(
    #[case] first_probe: SlowFirstProbe,
    #[case] expected_probes: usize,
) -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let client_deadline = START_WAIT_COMMAND_PROBE_TIMEOUT + START_WAIT_COMMAND_PROBE_CLIENT_MARGIN;
    let held_for = match first_probe {
        // Past the wait the probe asks for, as connecting to the host agent
        // adds.
        SlowFirstProbe::AnswersReady => {
            START_WAIT_COMMAND_PROBE_TIMEOUT + Duration::from_millis(500)
        }
        SlowFirstProbe::OutlivesTheClientDeadline => client_deadline + Duration::from_secs(1),
    };
    let ready = ScriptedReply::message(&sbx::SpacedWaitReadyResponse::default());
    let (probe_sent, mut probes) = tokio::sync::mpsc::unbounded_channel();
    let observe_probe: CallObserver = Arc::new(move || {
        let _ = probe_sent.send(());
        Box::pin(std::future::ready(()))
    });
    let worker = start_scripted_worker(ScriptedWorkerConfig {
        observers: HashMap::from([(SPACED_WAIT_READY, observe_probe)]),
        ..ScriptedWorkerConfig::new([(
            SPACED_WAIT_READY,
            ScriptedReply::Sequence(Arc::from([
                ScriptedReply::Delayed(held_for, Arc::new(ready.clone())),
                ready,
            ])),
        )])
    })
    .await?;
    let substrate = substrate_without_store(worker.port);
    let inputs = PooledInputs::new();
    let endpoint =
        KubernetesSubstrate::endpoint_for_pod_ip(PodIp::parse(&inputs.claim.pod_ip)?, worker.port)?;
    let mut node_api = NodeApiClient::with_service_name("worker-node-api", endpoint.clone());
    let binding = ExecutionBinding {
        execution_object_id: inputs.claim.pod_name.clone(),
        runtime_endpoint: endpoint,
        execution_generation: inputs.claim.execution_generation,
    };
    // Move the clock only through the `advance` calls below. A paused clock
    // still auto-advances while the runtime waits on I/O, unless a blocking
    // task is running, and could jump to the client's deadline while a reply
    // is in flight.
    let (release_clock, clock_released) = std::sync::mpsc::channel::<()>();
    // Blocks until `release_clock` is dropped.
    let clock_hold = tokio::task::spawn_blocking(move || while clock_released.recv().is_ok() {});
    tokio::time::pause();

    let poll_returned = std::cell::Cell::new(false);
    let (ready_binding, advanced) = tokio::join!(
        async {
            let ready_binding = Box::pin(substrate.poll_connected_client_until_command_ready(
                &mut node_api,
                inputs.claim.sandbox_id,
                SandboxApiMetricIdentity::native("create"),
                Duration::from_secs(10),
                binding,
                None,
            ))
            .await;
            poll_returned.set(true);
            ready_binding
        },
        async {
            // The node's delay and the client's deadline both start as the
            // first probe arrives. Timer deadlines round up to the next
            // millisecond.
            probes
                .recv()
                .await
                .ok_or("the first probe must reach the node")?;
            tokio::time::advance(held_for.min(client_deadline) + Duration::from_millis(1)).await;
            // A poll that has its answer returns on the reply alone. Move the
            // clock again only once real time shows the poll still waiting,
            // then step through its backoff until the next probe reaches the
            // node or the poll returns. Stepping while a reply travels could
            // reach the client's deadline and end the probe it answers.
            let grace_ends = std::time::Instant::now() + std::time::Duration::from_secs(1);
            for _ in 0..1_000 {
                if poll_returned.get() || probes.try_recv().is_ok() {
                    break;
                }
                tokio::task::spawn_blocking(|| {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                })
                .await?;
                if std::time::Instant::now() >= grace_ends {
                    tokio::time::advance(Duration::from_millis(50)).await;
                }
            }
            Ok::<_, BoxError>(())
        },
    );
    advanced?;
    let (ready_binding, _) = ready_binding?;
    drop(release_clock);
    clock_hold.await?;

    assert_eq!(ready_binding.execution_object_id, inputs.claim.pod_name);
    assert_eq!(worker.received(SPACED_WAIT_READY).len(), expected_probes);
    Ok(())
}

/// Every readiness probe after the pool's Wake comes back at once with a
/// status the poll treats as not ready yet, and the last backoff ends at the
/// readiness deadline. The poll gives up there and reports what the node
/// answered: a probe started with no budget left would end before it reached
/// the node, and its `DeadlineExceeded` would stand in for that answer.
#[tokio::test(flavor = "current_thread")]
async fn pooled_readiness_poll_reports_the_nodes_last_answer_at_the_deadline() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let not_started = tonic::Status::failed_precondition("sandbox not started");
    let (probe_sent, mut probes_at) = tokio::sync::mpsc::unbounded_channel();
    let observe_probe: CallObserver = Arc::new(move || {
        let _ = probe_sent.send(Instant::now());
        Box::pin(std::future::ready(()))
    });
    let worker = start_scripted_worker(ScriptedWorkerConfig {
        observers: HashMap::from([(SPACED_WAIT_READY, observe_probe)]),
        ..ScriptedWorkerConfig::new([(SPACED_WAIT_READY, ScriptedReply::Status(not_started))])
    })
    .await?;
    let inputs = PooledInputs::new();
    let endpoint =
        KubernetesSubstrate::endpoint_for_pod_ip(PodIp::parse(&inputs.claim.pod_ip)?, worker.port)?;
    let mut node_api = NodeApiClient::with_service_name("worker-node-api", endpoint);
    // Room for a second probe but not for the backoff after it, which ends
    // at the deadline.
    let ready_timeout = START_WAIT_FAST_POLL_INTERVAL + Duration::from_millis(200);

    let deadline = Instant::now() + ready_timeout;
    let outcome = Box::pin(
        KubernetesSubstrate::probe_connected_client_until_command_ready(
            &mut node_api,
            inputs.claim.sandbox_id,
            SandboxApiMetricIdentity::native("create"),
            ready_timeout,
        ),
    )
    .await?;

    let ConnectedCommandReadiness::TimedOut(probes) = outcome else {
        panic!("a guest that never reports ready must time out");
    };
    let last_status = probes
        .last_status
        .ok_or("the probes' answers must be reported")?;
    assert_eq!(
        (last_status.code(), last_status.message()),
        (tonic::Code::FailedPrecondition, "sandbox not started"),
        "the timeout must report the node's last answer"
    );
    assert_eq!(
        probes.deadline_exceeded, 0,
        "no probe ran out of time; the node answered each at once"
    );
    assert!(!probes.saw_unavailable);
    let mut probe_count = 0;
    while let Ok(probe_at) = probes_at.try_recv() {
        assert!(probe_at < deadline, "a probe started after the deadline");
        probe_count += 1;
    }
    assert_eq!(probe_count, worker.received(SPACED_WAIT_READY).len());
    assert!(probe_count > 0);
    Ok(())
}
