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
        policy.policy_generation, 3,
        "an inherited adoption carries the request's generation"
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

mod policy_reference {
    use super::*;
    use pplx_space_net_common::{
        CredentialHeaderBindingV1, EffectiveNetworkPolicyRefScope, EgressForwardRuleV1,
        EgressForwardTargetV1, NetworkCredentialDestinationV1, NetworkPolicyV1,
    };
    use pplx_space_policy_authority::{GuardedClusterPolicyWrites, expected_cluster_policy_ref};

    /// The template generation [`PooledInputs::request`] reads.
    const TEMPLATE_GENERATION: u64 = 7;

    fn rule_bearing_policy() -> NetworkPolicyV1 {
        let mut policy = NetworkPolicyV1::deny_all();
        policy.tls_interception = pplx_space_net_common::TlsInterception::On;
        policy.egress.allow = vec![
            pplx_space_net_common::EgressDestinationV1::Domain("api.example.test".parse().unwrap())
                .into(),
        ];
        policy.egress.forward_rules = vec![EgressForwardRuleV1 {
            rule_id: "r1".into(),
            destination: NetworkCredentialDestinationV1::new(
                "api.example.test".parse().unwrap(),
                None,
                None,
            )
            .unwrap(),
            target: EgressForwardTargetV1::new("proxy.example.net".parse().unwrap(), None, None)
                .unwrap(),
            credential_header_bindings: vec![CredentialHeaderBindingV1 {
                header_name: "authorization".into(),
                credential_reference_id: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
            }],
        }];
        policy
    }

    fn policy_ref(
        scope: EffectiveNetworkPolicyRefScope,
        owner: &str,
        generation: u64,
        policy: &NetworkPolicyV1,
    ) -> String {
        expected_cluster_policy_ref(
            GuardedClusterPolicyWrites::Emit,
            scope,
            owner,
            generation,
            policy,
        )
        .expect("a cluster policy at a generation has a reference")
        .to_string()
    }

    fn template_ref(generation: u64, policy: &NetworkPolicyV1) -> String {
        policy_ref(
            EffectiveNetworkPolicyRefScope::Template,
            "seed",
            generation,
            policy,
        )
    }

    /// Adopt `inputs`' pod without starting it, the gateway confirming
    /// `confirmed` and reporting `applied_policy_ref` installed. Returns the
    /// outcome, the one SetNetworkPolicy the node received, and the worker.
    async fn adopt(
        inputs: &PooledInputs,
        emit: bool,
        confirmed: &NetworkPolicyV1,
        applied_policy_ref: &str,
    ) -> Result<
        (
            Result<(), ControllerError>,
            sbx::SetNetworkPolicyRequest,
            ScriptedWorker,
        ),
        BoxError,
    > {
        let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
            inputs.accepted(),
            SET_NETWORK_POLICY,
            network_policy_installed(confirmed, applied_policy_ref),
        )))
        .await?;
        let mut substrate = substrate_without_store(worker.port);
        if emit {
            emit_policy_refs(&mut substrate);
        }
        let outcome = prepare(&substrate, inputs, false).await;
        let [request] = worker
            .received(SET_NETWORK_POLICY)
            .try_into()
            .map_err(|_| "one policy update")?;
        let request = sbx::SetNetworkPolicyRequest::decode(request)?;
        Ok((outcome, request, worker))
    }

    /// The adoption went ahead: its setup reached the node before its Wake.
    fn assert_adopted(outcome: &Result<(), ControllerError>, worker: &ScriptedWorker) {
        assert!(outcome.is_ok(), "{outcome:?}");
        assert_setup_precedes_wake(worker);
    }

    /// The adoption rolled back as one whose gateway confirmed another
    /// policy does, before any Wake.
    fn assert_rolled_back(outcome: &Result<(), ControllerError>, worker: &ScriptedWorker) {
        let Err(error) = outcome else {
            panic!("the adoption must roll back");
        };
        assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error:?}");
        assert!(
            worker.received(WAKE).is_empty(),
            "no Wake may follow a rolled-back policy update"
        );
        assert!(
            worker.received(SET_AUTO_LIFECYCLE).is_empty(),
            "no later setup step may run"
        );
    }

    /// Without a reference to send, the adoption's policy update is the one
    /// sent before references, and whatever reference the answer reports
    /// installed, a confirmed matching value adopts the pod.
    #[rstest::rstest]
    #[case::none_reported("")]
    #[case::another_reported(
        "cluster:template:other:generation:1:sha256:0000000000000000000000000000000000000000000000000000000000000000"
    )]
    #[tokio::test(flavor = "current_thread")]
    async fn adoption_without_a_reference_sends_and_checks_none(
        #[case] applied_policy_ref: &str,
    ) -> TestResult {
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let inputs = PooledInputs::new();
        let (outcome, request, worker) = adopt(
            &inputs,
            false,
            &inputs.create.template_policy,
            applied_policy_ref,
        )
        .await?;

        assert_adopted(&outcome, &worker);
        assert_eq!(
            request,
            sbx::SetNetworkPolicyRequest {
                sandbox_id: inputs.claim.sandbox_id.to_string(),
                inherit_template: true,
                policy_generation: 3,
                authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
                sync_to_gateway: true,
                ..Default::default()
            }
        );
        Ok(())
    }

    /// An inheriting adoption sends the template default it read with its
    /// reference, and adopts the pod only when the gateway installed that
    /// reference or a later generation of the template's, and confirmed the
    /// request's policy. A later generation with other content rolls back
    /// on its value, as any other policy does. A gateway that reports no
    /// reference confirms a policy without forward rules by its value.
    #[rstest::rstest]
    #[case::the_expected_reference(None, Some(TEMPLATE_GENERATION), true)]
    #[case::a_later_generation_with_the_same_content(None, Some(9), true)]
    #[case::a_later_generation_with_other_content(
        Some(NetworkPolicyV1::allow_all()),
        Some(9),
        false
    )]
    #[case::an_earlier_generation(None, Some(6), false)]
    #[case::no_reference_reported(None, None, true)]
    #[tokio::test(flavor = "current_thread")]
    async fn inheriting_adoption_checks_the_installed_reference(
        #[case] confirmed: Option<NetworkPolicyV1>,
        #[case] installed_generation: Option<u64>,
        #[case] adopted: bool,
    ) -> TestResult {
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let inputs = PooledInputs::new();
        let template_policy = inputs.create.template_policy.clone();
        let confirmed = confirmed.unwrap_or_else(|| template_policy.clone());
        let installed = installed_generation
            .map(|generation| template_ref(generation, &confirmed))
            .unwrap_or_default();

        let (outcome, request, worker) = adopt(&inputs, true, &confirmed, &installed).await?;

        assert_eq!(
            request.expected_policy_ref,
            template_ref(TEMPLATE_GENERATION, &template_policy)
        );
        assert!(request.inherit_template);
        assert_eq!(request.policy_generation, 3);
        assert_eq!(
            request.template_network_policy,
            Some((&template_policy).into()),
            "the template default the reference names"
        );
        assert_eq!(
            request.template_network_policy_generation,
            TEMPLATE_GENERATION
        );
        assert_eq!(
            request.template_network_policy_authority,
            pplx_space_net_common::proto::PolicyAuthority::Cluster as i32
        );
        if adopted {
            assert_adopted(&outcome, &worker);
        } else {
            assert_rolled_back(&outcome, &worker);
        }
        Ok(())
    }

    /// A reply whose reference names other content than its policy, as when
    /// the template changes between the two being read, or whose reference
    /// doesn't parse, rolls the adoption back. The error names no reference:
    /// a retry is decided by the error's text, and a reference holds the
    /// template's name.
    #[rstest::rstest]
    #[case::later_generation_of_other_content(true)]
    #[case::malformed(false)]
    #[tokio::test(flavor = "current_thread")]
    async fn adoption_refuses_a_reference_that_doesnt_name_the_confirmed_policy(
        #[case] parses: bool,
    ) -> TestResult {
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let mut inputs = PooledInputs::new();
        inputs.create.template = "goaway".parse()?;
        let policy = inputs.create.template_policy.clone();
        let other = NetworkPolicyV1::allow_all();
        assert_ne!(policy, other);
        let installed = if parses {
            policy_ref(
                EffectiveNetworkPolicyRefScope::Template,
                "goaway",
                TEMPLATE_GENERATION + 1,
                &other,
            )
        } else {
            "cluster:template:goaway".to_string()
        };

        let (outcome, _, worker) = adopt(&inputs, true, &policy, &installed).await?;

        assert_rolled_back(&outcome, &worker);
        let error = outcome.expect_err("rolled back").to_string();
        assert!(!error.contains("goaway"), "{error}");
        Ok(())
    }

    /// The policy a node reports for a newer override it kept.
    #[derive(Clone, Copy)]
    enum KeptPolicy {
        WithoutRules,
        ForwardRules,
        Missing,
    }

    /// The reference a node reports with a newer override it kept.
    #[derive(Clone, Copy)]
    enum KeptReference {
        ItsOwn,
        Requested,
        None,
    }

    /// An adoption whose update is skipped for the sandbox's newer cluster
    /// override goes ahead when the gateway installed that override, checked
    /// against the override's own reference and never the requested one. A
    /// gateway that reports no reference confirms only a policy without
    /// forward rules, and a reply without a policy confirms nothing.
    #[rstest::rstest]
    #[case::its_own_reference(KeptReference::ItsOwn, KeptPolicy::WithoutRules, true)]
    #[case::the_requested_reference(KeptReference::Requested, KeptPolicy::WithoutRules, false)]
    #[case::no_reference(KeptReference::None, KeptPolicy::WithoutRules, true)]
    #[case::forward_rules_with_their_reference(
        KeptReference::ItsOwn,
        KeptPolicy::ForwardRules,
        true
    )]
    #[case::forward_rules_without_one(KeptReference::None, KeptPolicy::ForwardRules, false)]
    #[case::no_policy(KeptReference::None, KeptPolicy::Missing, false)]
    #[tokio::test(flavor = "current_thread")]
    async fn adoption_checks_a_kept_newer_override_against_its_own_reference(
        #[case] reported: KeptReference,
        #[case] policy: KeptPolicy,
        #[case] adopted: bool,
    ) -> TestResult {
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let inputs = PooledInputs::new();
        let kept = match policy {
            KeptPolicy::ForwardRules => rule_bearing_policy(),
            KeptPolicy::WithoutRules | KeptPolicy::Missing => NetworkPolicyV1::allow_all(),
        };
        let sandbox = inputs.claim.sandbox_id.to_string();
        let applied_policy_ref = match reported {
            KeptReference::ItsOwn => {
                policy_ref(EffectiveNetworkPolicyRefScope::Sandbox, &sandbox, 4, &kept)
            }
            KeptReference::Requested => {
                template_ref(TEMPLATE_GENERATION, &inputs.create.template_policy)
            }
            KeptReference::None => String::new(),
        };
        let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
            inputs.accepted(),
            SET_NETWORK_POLICY,
            ScriptedReply::message(&sbx::SetNetworkPolicyResponse {
                effective_policy: (!matches!(policy, KeptPolicy::Missing)).then(|| (&kept).into()),
                inherited: false,
                effective_generation: 4,
                apply_decision: pplx_space_net_common::proto::NetworkPolicyApplyDecision::Skip
                    as i32,
                authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
                applied_policy_ref,
                ..Default::default()
            }),
        )))
        .await?;
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        insert_unplaced_k8s_sandbox(&db.pool, inputs.claim.sandbox_id, "started").await?;
        insert_claimed_pool_execution(&db.pool, &inputs.claim, None).await?;
        sqlx::query(
            "UPDATE sandboxes
             SET network_policy_override_json = $1, network_policy_generation = 4
             WHERE id = $2",
        )
        .bind(serde_json::to_value(&kept)?)
        .bind(inputs.claim.sandbox_id)
        .execute(&db.pool)
        .await?;
        let (client, _requests) = scripted_kube_client(|request| match request.method {
            axum::http::Method::PATCH => pod_reply(&sandbox_pod_on_node(
                POOLED_POD_NAME,
                "node-a",
                1,
                "Running",
            )),
            _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
        });
        let mut substrate = substrate_with_claimed_pod_store(&db.pool, worker.port);
        substrate.k8s.client = client;
        emit_policy_refs(&mut substrate);

        let outcome = prepare(&substrate, &inputs, false).await;

        if adopted {
            assert_adopted(&outcome, &worker);
        } else {
            assert_rolled_back(&outcome, &worker);
        }
        Ok(())
    }

    /// An adoption with an override records the confirmed override on the pod,
    /// whether this request applied it or the sandbox kept a newer cluster
    /// override, clearing any template-policy annotation the slot was built
    /// with.
    #[rstest::rstest]
    #[case::applied(false, true, false)]
    #[case::applied_to_a_pod_without_annotations(false, false, false)]
    #[case::newer_override_kept(true, true, true)]
    #[case::newer_override_kept_for_a_pod_without_annotations(true, false, true)]
    #[case::newer_override_kept_without_emission(true, true, false)]
    #[tokio::test(flavor = "current_thread")]
    async fn adoption_leaves_the_pod_only_the_policy_it_applied(
        #[case] kept: bool,
        #[case] annotated: bool,
        #[case] emit: bool,
    ) -> TestResult {
        use pplx_space_net_common::proto::NetworkPolicyApplyDecision::{Apply, Skip};
        use pplx_space_sandbox_pod::{
            SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION, SANDBOX_NETWORK_POLICY_ANNOTATION,
            SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION,
            SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION,
            SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION,
        };
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let mut inputs = PooledInputs::new();
        let requested = NetworkPolicyV1::allow_all();
        inputs.network_policy_override = Some(requested.clone());
        let sandbox = inputs.claim.sandbox_id.to_string();
        let (decision, generation, held, applied_ref) = if kept {
            let newer = NetworkPolicyV1::deny_all();
            let reference = emit
                .then(|| policy_ref(EffectiveNetworkPolicyRefScope::Sandbox, &sandbox, 4, &newer));
            (Skip, 4, newer, reference)
        } else {
            (Apply, 3, requested.clone(), None)
        };
        let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
            inputs.accepted(),
            SET_NETWORK_POLICY,
            ScriptedReply::message(&sbx::SetNetworkPolicyResponse {
                effective_policy: Some((&held).into()),
                effective_generation: generation,
                apply_decision: decision as i32,
                authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
                applied_policy_ref: applied_ref.clone().unwrap_or_default(),
                ..Default::default()
            }),
        )))
        .await?;
        let (client, requests) = scripted_kube_client(|request| match request.method {
            axum::http::Method::PATCH => pod_reply(&sandbox_pod_on_node(
                POOLED_POD_NAME,
                "node-a",
                1,
                "Running",
            )),
            _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
        });
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        // A kept newer override is checked against the sandbox's row.
        let mut substrate = if kept {
            insert_unplaced_k8s_sandbox(&db.pool, inputs.claim.sandbox_id, "started").await?;
            insert_claimed_pool_execution(&db.pool, &inputs.claim, None).await?;
            sqlx::query(
                "UPDATE sandboxes
                 SET network_policy_override_json = $1, network_policy_generation = $2
                 WHERE id = $3",
            )
            .bind(serde_json::to_value(&held)?)
            .bind(i64::try_from(generation)?)
            .bind(inputs.claim.sandbox_id)
            .execute(&db.pool)
            .await?;
            substrate_with_claimed_pod_store(&db.pool, worker.port)
        } else {
            substrate_without_store(worker.port)
        };
        if emit {
            emit_policy_refs(&mut substrate);
        }
        substrate.k8s.client = client;
        let mut pod = k8s_openapi::api::core::v1::Pod::default();
        pod.metadata.name = Some(inputs.claim.pod_name.clone());
        pod.metadata.namespace = Some(substrate.k8s.sandbox_namespace.clone());
        pod.metadata.uid = inputs
            .claim
            .pod_uid
            .as_ref()
            .map(|uid| uid.as_str().to_string());
        pod.metadata.annotations = annotated.then(|| {
            [
                (
                    SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION.to_string(),
                    serde_json::to_string(&requested).expect("policy encodes"),
                ),
                (
                    SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION.to_string(),
                    template_ref(TEMPLATE_GENERATION, &requested),
                ),
            ]
            .into()
        });
        let (pod_store, _, mut writer) = super::super::super::sandbox_pod_view::sandbox_pod_cache();
        writer.apply_watcher_event(&kube::runtime::watcher::Event::Apply(pod.into()));
        substrate.pod_store = pod_store;

        prepare(&substrate, &inputs, false).await?;

        let patches: Vec<_> = requests
            .lock()
            .expect("kube log mutex poisoned")
            .iter()
            .filter(|request| request.method == axum::http::Method::PATCH)
            .map(|request| request.body.clone().unwrap()["metadata"]["annotations"].clone())
            .collect();
        let policy_json = serde_json::to_string(&held)?;
        let expected = vec![serde_json::json!({
            (SANDBOX_NETWORK_POLICY_ANNOTATION): policy_json,
            (SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION): generation.to_string(),
            (SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION): "cluster",
            (SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION): null,
            (SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION): applied_ref,
        })];
        assert_eq!(patches, expected);
        Ok(())
    }

    /// A pre-annotated warm slot awaits its UID-fenced Pod annotation patch,
    /// retrying only 429 throttling and rolling back before wake on exhausted
    /// throttling or ambiguous 408/5xx errors without retrying them.
    #[rstest::rstest]
    #[case::transient_429_recovers(1, StatusCode::TOO_MANY_REQUESTS, true, 2)]
    #[case::persistent_429_rolls_back(3, StatusCode::TOO_MANY_REQUESTS, false, 3)]
    #[case::ambiguous_500_does_not_retry(1, StatusCode::INTERNAL_SERVER_ERROR, false, 1)]
    #[case::ambiguous_408_does_not_retry(1, StatusCode::REQUEST_TIMEOUT, false, 1)]
    #[tokio::test(flavor = "current_thread")]
    async fn pre_annotated_pod_patch_retries_transient_errors_and_rolls_back_on_failure(
        #[case] fail_attempts: usize,
        #[case] fail_status: StatusCode,
        #[case] adopted: bool,
        #[case] expected_attempts: usize,
    ) -> TestResult {
        use pplx_space_sandbox_pod::{
            SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION,
            SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let mut inputs = PooledInputs::new();
        let override_policy = NetworkPolicyV1::allow_all();
        inputs.network_policy_override = Some(override_policy.clone());
        let sandbox = inputs.claim.sandbox_id.to_string();
        let installed = policy_ref(
            EffectiveNetworkPolicyRefScope::Sandbox,
            &sandbox,
            3,
            &override_policy,
        );
        let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
            inputs.accepted(),
            SET_NETWORK_POLICY,
            ScriptedReply::message(&sbx::SetNetworkPolicyResponse {
                effective_policy: Some((&override_policy).into()),
                effective_generation: 3,
                authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
                applied_policy_ref: installed,
                ..Default::default()
            }),
        )))
        .await?;
        let seen = Arc::new(AtomicUsize::new(0));
        let seen_in_client = Arc::clone(&seen);
        let (client, _requests) = scripted_kube_client(move |request| {
            if request.method != axum::http::Method::PATCH {
                return kube_status(StatusCode::BAD_REQUEST, "BadRequest");
            }
            let attempt = seen_in_client.fetch_add(1, Ordering::SeqCst);
            if attempt < fail_attempts {
                kube_status(fail_status, "TransientError")
            } else {
                pod_reply(&sandbox_pod_on_node(
                    POOLED_POD_NAME,
                    "node-a",
                    1,
                    "Running",
                ))
            }
        });
        let mut substrate = substrate_without_store(worker.port);
        emit_policy_refs(&mut substrate);
        substrate.k8s.client = client;
        let mut pod = k8s_openapi::api::core::v1::Pod::default();
        pod.metadata.name = Some(inputs.claim.pod_name.clone());
        pod.metadata.namespace = Some(substrate.k8s.sandbox_namespace.clone());
        pod.metadata.uid = inputs
            .claim
            .pod_uid
            .as_ref()
            .map(|uid| uid.as_str().to_string());
        pod.metadata.annotations = Some(
            [
                (
                    SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION.to_string(),
                    serde_json::to_string(&inputs.create.template_policy)?,
                ),
                (
                    SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION.to_string(),
                    template_ref(TEMPLATE_GENERATION, &inputs.create.template_policy),
                ),
            ]
            .into(),
        );
        let (pod_store, _, mut writer) = super::super::super::sandbox_pod_view::sandbox_pod_cache();
        writer.apply_watcher_event(&kube::runtime::watcher::Event::Apply(pod.into()));
        substrate.pod_store = pod_store;

        let outcome = prepare(&substrate, &inputs, false).await;

        if adopted {
            assert_adopted(&outcome, &worker);
        } else {
            assert_rolled_back(&outcome, &worker);
        }
        assert_eq!(seen.load(Ordering::SeqCst), expected_attempts);
        Ok(())
    }

    /// An override (applied or kept newer cluster override) whose serialized
    /// JSON exceeds the 128 KiB Pod annotation cap returns a fixed-text 503
    /// before Wake instead of clearing all five Pod annotations.
    #[rstest::rstest]
    #[case::applied_override(false)]
    #[case::kept_newer_override(true)]
    #[tokio::test(flavor = "current_thread")]
    async fn oversized_override_policy_returns_service_unavailable_before_wake(
        #[case] kept_newer_override: bool,
    ) -> TestResult {
        use pplx_space_net_common::EgressDestinationV1;
        use pplx_space_net_common::proto::NetworkPolicyApplyDecision::{Apply, Skip};
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let mut oversized = NetworkPolicyV1::deny_all();
        oversized.egress.allow = (0..3_000)
            .map(|idx| {
                EgressDestinationV1::Domain(
                    format!("host-{idx:04}.oversized-policy-annotation.example.test")
                        .parse()
                        .expect("valid domain"),
                )
                .into()
            })
            .collect();
        assert!(
            serde_json::to_string(&oversized)?.len() > 128 * 1024,
            "test fixture must exceed the 128 KiB Pod annotation cap"
        );
        let mut inputs = PooledInputs::new();
        inputs.network_policy_override = Some(if kept_newer_override {
            NetworkPolicyV1::allow_all()
        } else {
            oversized.clone()
        });
        let (decision, generation) = if kept_newer_override {
            (Skip, 4)
        } else {
            (Apply, 3)
        };
        let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
            inputs.accepted(),
            SET_NETWORK_POLICY,
            ScriptedReply::message(&sbx::SetNetworkPolicyResponse {
                effective_policy: Some((&oversized).into()),
                effective_generation: generation,
                apply_decision: decision as i32,
                authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
                ..Default::default()
            }),
        )))
        .await?;
        let (client, requests) = scripted_kube_client(|_request| {
            kube_status(StatusCode::INTERNAL_SERVER_ERROR, "UnexpectedPatch")
        });
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        // A kept newer override is checked against the sandbox's row.
        let mut substrate = if kept_newer_override {
            insert_unplaced_k8s_sandbox(&db.pool, inputs.claim.sandbox_id, "started").await?;
            insert_claimed_pool_execution(&db.pool, &inputs.claim, None).await?;
            sqlx::query(
                "UPDATE sandboxes
                 SET network_policy_override_json = $1, network_policy_generation = $2
                 WHERE id = $3",
            )
            .bind(serde_json::to_value(&oversized)?)
            .bind(i64::try_from(generation)?)
            .bind(inputs.claim.sandbox_id)
            .execute(&db.pool)
            .await?;
            substrate_with_claimed_pod_store(&db.pool, worker.port)
        } else {
            substrate_without_store(worker.port)
        };
        substrate.k8s.client = client;

        let outcome = prepare(&substrate, &inputs, false).await;

        assert_rolled_back(&outcome, &worker);
        let err = outcome.unwrap_err();
        assert_eq!(err.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            err.to_string(),
            "pooled sandbox network policy exceeds pod annotation size limit; rolling back"
        );
        let patch_count = requests
            .lock()
            .expect("kube log mutex poisoned")
            .iter()
            .filter(|request| request.method == axum::http::Method::PATCH)
            .count();
        assert_eq!(
            patch_count, 0,
            "oversized override must roll back without clearing Pod annotations"
        );
        Ok(())
    }

    /// Adoption awaits the UID-fenced Pod annotation patch (rolling back on
    /// PATCH failure) when the cached Pod has a differing UID, when the cached
    /// Pod carries `space.pplx.net/network-policy`, or when keeping a newer
    /// cluster override on an unannotated exact-UID Pod.
    #[rstest::rstest]
    #[case::differing_cached_uid(false, false, false)]
    #[case::cached_network_policy_annotation(true, true, false)]
    #[case::kept_newer_override_on_unannotated_pod(true, false, true)]
    #[tokio::test(flavor = "current_thread")]
    async fn adoption_awaits_patch_on_uid_mismatch_policy_annotation_or_kept_override(
        #[case] matching_uid: bool,
        #[case] has_network_policy_annotation: bool,
        #[case] kept_newer_override: bool,
    ) -> TestResult {
        use pplx_space_net_common::proto::NetworkPolicyApplyDecision::{Apply, Skip};
        use pplx_space_sandbox_pod::SANDBOX_NETWORK_POLICY_ANNOTATION;
        use std::sync::atomic::{AtomicUsize, Ordering};
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let mut inputs = PooledInputs::new();
        let override_policy = NetworkPolicyV1::allow_all();
        inputs.network_policy_override = Some(override_policy.clone());
        let (decision, generation, held) = if kept_newer_override {
            (Skip, 4, NetworkPolicyV1::deny_all())
        } else {
            (Apply, 3, override_policy.clone())
        };
        let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
            inputs.accepted(),
            SET_NETWORK_POLICY,
            ScriptedReply::message(&sbx::SetNetworkPolicyResponse {
                effective_policy: Some((&held).into()),
                effective_generation: generation,
                apply_decision: decision as i32,
                authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
                ..Default::default()
            }),
        )))
        .await?;
        let seen = Arc::new(AtomicUsize::new(0));
        let seen_in_client = Arc::clone(&seen);
        let (client, _requests) = scripted_kube_client(move |request| {
            if request.method == axum::http::Method::PATCH {
                seen_in_client.fetch_add(1, Ordering::SeqCst);
            }
            kube_status(StatusCode::INTERNAL_SERVER_ERROR, "PatchFailed")
        });
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        // A kept newer override is checked against the sandbox's row.
        let mut substrate = if kept_newer_override {
            insert_unplaced_k8s_sandbox(&db.pool, inputs.claim.sandbox_id, "started").await?;
            insert_claimed_pool_execution(&db.pool, &inputs.claim, None).await?;
            sqlx::query(
                "UPDATE sandboxes
                 SET network_policy_override_json = $1, network_policy_generation = $2
                 WHERE id = $3",
            )
            .bind(serde_json::to_value(&held)?)
            .bind(i64::try_from(generation)?)
            .bind(inputs.claim.sandbox_id)
            .execute(&db.pool)
            .await?;
            substrate_with_claimed_pod_store(&db.pool, worker.port)
        } else {
            substrate_without_store(worker.port)
        };
        substrate.k8s.client = client;
        let mut pod = k8s_openapi::api::core::v1::Pod::default();
        pod.metadata.name = Some(inputs.claim.pod_name.clone());
        pod.metadata.namespace = Some(substrate.k8s.sandbox_namespace.clone());
        pod.metadata.uid = Some(if matching_uid {
            inputs
                .claim
                .pod_uid
                .as_ref()
                .expect("claim carries pod_uid")
                .as_str()
                .to_string()
        } else {
            "other-pod-uid".to_string()
        });
        pod.metadata.annotations = has_network_policy_annotation.then(|| {
            [(
                SANDBOX_NETWORK_POLICY_ANNOTATION.to_string(),
                serde_json::to_string(&NetworkPolicyV1::allow_all()).expect("policy encodes"),
            )]
            .into()
        });
        let (pod_store, _, mut writer) = super::super::super::sandbox_pod_view::sandbox_pod_cache();
        writer.apply_watcher_event(&kube::runtime::watcher::Event::Apply(pod.into()));
        substrate.pod_store = pod_store;

        let outcome = prepare(&substrate, &inputs, false).await;

        assert_rolled_back(&outcome, &worker);
        assert_eq!(seen.load(Ordering::SeqCst), 1);
        Ok(())
    }

    /// On an exact-UID cached Pod carrying no policy annotations on a normal
    /// apply, the best-effort Pod annotation patch completes inline before
    /// `SetAutoLifecycle` and `Wake`, and adoption still succeeds if that
    /// best-effort patch returns an error.
    #[rstest::rstest]
    #[case::succeeds(StatusCode::OK)]
    #[case::errors_but_still_adopts(StatusCode::INTERNAL_SERVER_ERROR)]
    #[tokio::test(flavor = "current_thread")]
    async fn bare_pod_patch_runs_inline_before_auto_lifecycle_and_adopts_on_error(
        #[case] patch_status: StatusCode,
    ) -> TestResult {
        use std::sync::atomic::{AtomicUsize, Ordering};
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let mut inputs = PooledInputs::new();
        let override_policy = NetworkPolicyV1::allow_all();
        inputs.network_policy_override = Some(override_policy.clone());
        let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
            inputs.accepted(),
            SET_NETWORK_POLICY,
            ScriptedReply::message(&sbx::SetNetworkPolicyResponse {
                effective_policy: Some((&override_policy).into()),
                effective_generation: 3,
                authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
                ..Default::default()
            }),
        )))
        .await?;
        let seen = Arc::new(AtomicUsize::new(0));
        let seen_in_client = Arc::clone(&seen);
        let patch_entered = Arc::new(tokio::sync::Notify::new());
        let patch_entered_in_client = Arc::clone(&patch_entered);
        let release_patch = Arc::new(tokio::sync::Notify::new());
        let release_patch_in_client = Arc::clone(&release_patch);
        let (client, _requests) = scripted_kube_client_async(move |request| {
            let seen = Arc::clone(&seen_in_client);
            let patch_entered = Arc::clone(&patch_entered_in_client);
            let release_patch = Arc::clone(&release_patch_in_client);
            async move {
                if request.method != axum::http::Method::PATCH {
                    return kube_status(StatusCode::BAD_REQUEST, "BadRequest");
                }
                seen.fetch_add(1, Ordering::SeqCst);
                let released = release_patch.notified();
                patch_entered.notify_one();
                released.await;
                if patch_status == StatusCode::OK {
                    pod_reply(&sandbox_pod_on_node(
                        POOLED_POD_NAME,
                        "node-a",
                        1,
                        "Running",
                    ))
                } else {
                    kube_status(patch_status, "BestEffortPatchFailed")
                }
            }
        });
        let mut substrate = substrate_without_store(worker.port);
        substrate.k8s.client = client;

        let entered = patch_entered.notified();
        let adoption = tokio::spawn(async move { prepare(&substrate, &inputs, false).await });
        tokio::time::timeout(Duration::from_secs(2), entered)
            .await
            .expect("bare-pod annotation patch should start before lifecycle setup");
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
        assert!(
            !adoption.is_finished(),
            "adoption must wait for the bare-pod annotation patch before continuing"
        );
        assert!(
            worker.received(SET_AUTO_LIFECYCLE).is_empty(),
            "SetAutoLifecycle must not run while the bare-pod annotation patch is pending"
        );
        assert!(
            worker.received(WAKE).is_empty(),
            "Wake must not run while the bare-pod annotation patch is pending"
        );

        release_patch.notify_one();
        let outcome = adoption.await?;

        assert_adopted(&outcome, &worker);
        assert_eq!(seen.load(Ordering::SeqCst), 1);
        Ok(())
    }

    /// A reference to another owner's policy doesn't confirm the adoption's,
    /// even at a later generation with the same content.
    #[rstest::rstest]
    #[case::another_template(EffectiveNetworkPolicyRefScope::Template, "other")]
    #[case::the_sandbox(EffectiveNetworkPolicyRefScope::Sandbox, "")]
    #[tokio::test(flavor = "current_thread")]
    async fn inheriting_adoption_refuses_another_owners_reference(
        #[case] scope: EffectiveNetworkPolicyRefScope,
        #[case] owner: &str,
    ) -> TestResult {
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let inputs = PooledInputs::new();
        let owner = if owner.is_empty() {
            inputs.claim.sandbox_id.to_string()
        } else {
            owner.to_string()
        };
        let policy = inputs.create.template_policy.clone();
        let installed = policy_ref(scope, &owner, 9, &policy);

        let (outcome, _, worker) = adopt(&inputs, true, &policy, &installed).await?;

        assert_rolled_back(&outcome, &worker);
        Ok(())
    }

    /// A template default with forward rules carries its reference with
    /// emission off, and a gateway must report the reference installed.
    #[rstest::rstest]
    #[case::installed(true)]
    #[case::not_reported(false)]
    #[tokio::test(flavor = "current_thread")]
    async fn forward_rules_need_their_installed_reference(#[case] reported: bool) -> TestResult {
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let mut inputs = PooledInputs::new();
        inputs.create.template_policy = rule_bearing_policy();
        let policy = inputs.create.template_policy.clone();
        let expected = template_ref(TEMPLATE_GENERATION, &policy);
        let installed = if reported { expected.as_str() } else { "" };

        let (outcome, request, worker) = adopt(&inputs, false, &policy, installed).await?;

        assert_eq!(request.expected_policy_ref, expected);
        if reported {
            assert_adopted(&outcome, &worker);
        } else {
            assert_rolled_back(&outcome, &worker);
        }
        Ok(())
    }

    /// A template policy with no reference to name, at generation 0: with
    /// forward rules the adoption fails before any setup step reaches the
    /// node, as a Pod with it isn't built; without, it is adopted with no
    /// reference, as before.
    #[rstest::rstest]
    #[case::forward_rules(true)]
    #[case::no_forward_rules(false)]
    #[tokio::test(flavor = "current_thread")]
    async fn a_policy_without_a_reference_to_name_is_adopted_only_without_forward_rules(
        #[case] forward_rules: bool,
    ) -> TestResult {
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let mut inputs = PooledInputs::new();
        if forward_rules {
            inputs.create.template_policy = rule_bearing_policy();
        }
        inputs.template_network_policy_generation = 0;
        let policy = inputs.create.template_policy.clone();
        let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
            inputs.accepted(),
            SET_NETWORK_POLICY,
            network_policy_confirmed(&policy),
        )))
        .await?;
        let mut substrate = substrate_without_store(worker.port);
        emit_policy_refs(&mut substrate);

        let outcome = prepare(&substrate, &inputs, false).await;

        if forward_rules {
            let Err(error) = &outcome else {
                panic!("the adoption must roll back");
            };
            assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error:?}");
            for step in SETUP_STEPS.into_iter().chain([WAKE]) {
                assert!(
                    worker.received(step).is_empty(),
                    "{step} must not reach the node"
                );
            }
        } else {
            assert_adopted(&outcome, &worker);
            let [request] = worker
                .received(SET_NETWORK_POLICY)
                .try_into()
                .map_err(|_| "one policy update")?;
            let request = sbx::SetNetworkPolicyRequest::decode(request)?;
            assert_eq!(request.expected_policy_ref, "");
            assert_eq!(request.template_network_policy, None);
        }
        Ok(())
    }

    /// An overriding adoption names the sandbox's policy at the request's
    /// generation and sends no template default.
    #[rstest::rstest]
    #[case::installed(3, true)]
    #[case::an_earlier_generation(2, false)]
    #[tokio::test(flavor = "current_thread")]
    async fn overriding_adoption_checks_the_sandbox_reference(
        #[case] installed_generation: u64,
        #[case] adopted: bool,
    ) -> TestResult {
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let mut inputs = PooledInputs::new();
        let policy = NetworkPolicyV1::allow_all();
        inputs.network_policy_override = Some(policy.clone());
        let sandbox = inputs.claim.sandbox_id.to_string();
        let installed = policy_ref(
            EffectiveNetworkPolicyRefScope::Sandbox,
            &sandbox,
            installed_generation,
            &policy,
        );

        let (outcome, request, worker) = adopt(&inputs, true, &policy, &installed).await?;

        assert_eq!(
            request.expected_policy_ref,
            policy_ref(
                EffectiveNetworkPolicyRefScope::Sandbox,
                &sandbox,
                3,
                &policy
            )
        );
        assert!(!request.inherit_template);
        assert_eq!(request.policy_generation, 3);
        assert_eq!(request.template_network_policy, None);
        if adopted {
            assert_adopted(&outcome, &worker);
        } else {
            assert_rolled_back(&outcome, &worker);
        }
        Ok(())
    }

    /// A typed template-policy dependency `Aborted` status maps to HTTP 503
    /// with fixed text, while an unmarked `Aborted` maps to HTTP 500.
    #[rstest::rstest]
    #[case::template_dependency(true, StatusCode::SERVICE_UNAVAILABLE)]
    #[case::unmarked_aborted(false, StatusCode::INTERNAL_SERVER_ERROR)]
    #[tokio::test(flavor = "current_thread")]
    async fn adoption_maps_template_policy_dependency_aborted_to_service_unavailable(
        #[case] template_dependency: bool,
        #[case] expected_status: StatusCode,
    ) -> TestResult {
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let inputs = PooledInputs::new();
        let status = tonic::Status::aborted("template goaway default changed");
        let status = if template_dependency {
            pplx_space_sbx_mgr_client::template_policy_dependency_status(status)
        } else {
            status
        };
        let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
            inputs.accepted(),
            SET_NETWORK_POLICY,
            ScriptedReply::Status(status),
        )))
        .await?;
        let mut substrate = substrate_without_store(worker.port);
        emit_policy_refs(&mut substrate);

        let error = prepare(&substrate, &inputs, false)
            .await
            .expect_err("an aborted SetNetworkPolicy must fail the adoption");

        assert_eq!(error.status(), expected_status, "{error:?}");
        assert!(worker.received(SET_AUTO_LIFECYCLE).is_empty());
        assert!(worker.received(WAKE).is_empty());
        if template_dependency {
            assert!(
                !error.to_string().to_ascii_lowercase().contains("goaway"),
                "fixed-text 503 must not echo template text: {error}"
            );
        }
        Ok(())
    }

    /// When a skipped update reports a newer node override (e.g. g4 allow)
    /// while Postgres has already moved to a still-newer policy (g5 deny),
    /// adoption reloads Postgres and resyncs g5 before Wake.
    #[tokio::test(flavor = "current_thread")]
    async fn adoption_resyncs_when_store_moves_past_a_skipped_newer_override() -> TestResult {
        use pplx_space_net_common::proto::NetworkPolicyApplyDecision::{Apply, Skip};
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let inputs = PooledInputs::new();
        let sandbox = inputs.claim.sandbox_id.to_string();
        let node_g4 = NetworkPolicyV1::allow_all();
        let store_g5 = NetworkPolicyV1::deny_all();
        let g4_ref = policy_ref(
            EffectiveNetworkPolicyRefScope::Sandbox,
            &sandbox,
            4,
            &node_g4,
        );
        let g5_ref = policy_ref(
            EffectiveNetworkPolicyRefScope::Sandbox,
            &sandbox,
            5,
            &store_g5,
        );

        let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
            inputs.accepted(),
            SET_NETWORK_POLICY,
            ScriptedReply::Sequence(
                vec![
                    ScriptedReply::message(&sbx::SetNetworkPolicyResponse {
                        effective_policy: Some((&node_g4).into()),
                        inherited: false,
                        effective_generation: 4,
                        apply_decision: Skip as i32,
                        authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
                        applied_policy_ref: g4_ref,
                        ..Default::default()
                    }),
                    ScriptedReply::message(&sbx::SetNetworkPolicyResponse {
                        effective_policy: Some((&store_g5).into()),
                        inherited: false,
                        effective_generation: 5,
                        apply_decision: Apply as i32,
                        authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
                        applied_policy_ref: g5_ref.clone(),
                        ..Default::default()
                    }),
                ]
                .into(),
            ),
        )))
        .await?;

        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        insert_unplaced_k8s_sandbox(&db.pool, inputs.claim.sandbox_id, "started").await?;
        insert_claimed_pool_execution(&db.pool, &inputs.claim, None).await?;
        sqlx::query(
            "UPDATE sandboxes
             SET network_policy_override_json = $1, network_policy_generation = 5
             WHERE id = $2",
        )
        .bind(serde_json::to_value(&store_g5)?)
        .bind(inputs.claim.sandbox_id)
        .execute(&db.pool)
        .await?;
        let mut substrate = substrate_with_claimed_pod_store(&db.pool, worker.port);
        emit_policy_refs(&mut substrate);

        let outcome = prepare(&substrate, &inputs, false).await;

        assert_adopted(&outcome, &worker);
        let wake = worker.first_call(WAKE).expect("adoption must Wake");
        let policy_positions = worker.call_positions(SET_NETWORK_POLICY);
        assert_eq!(
            policy_positions.len(),
            2,
            "adoption must resync authoritative g5 policy before Wake"
        );
        assert!(
            policy_positions.iter().all(|&pos| pos < wake),
            "every {SET_NETWORK_POLICY} call ({policy_positions:?}) must precede {WAKE} ({wake})"
        );
        let calls = worker.received(SET_NETWORK_POLICY);
        let resync = sbx::SetNetworkPolicyRequest::decode(calls[1].clone())?;
        assert_eq!(resync.policy_generation, 5);
        assert!(!resync.inherit_template);
        assert_eq!(resync.expected_policy_ref, g5_ref);
        assert_eq!(
            resync
                .policy
                .as_ref()
                .map(NetworkPolicyV1::try_from)
                .transpose()?,
            Some(store_g5)
        );
        Ok(())
    }

    /// Invalid stored network policy JSON during authoritative resync returns a
    /// fixed-text 503 and rolls back before Wake.
    #[tokio::test(flavor = "current_thread")]
    async fn adoption_returns_fixed_text_503_on_invalid_stored_policy_json() -> TestResult {
        use pplx_space_net_common::proto::NetworkPolicyApplyDecision::Skip;
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let inputs = PooledInputs::new();
        let sandbox = inputs.claim.sandbox_id.to_string();
        let node_g4 = NetworkPolicyV1::allow_all();
        let g4_ref = policy_ref(
            EffectiveNetworkPolicyRefScope::Sandbox,
            &sandbox,
            4,
            &node_g4,
        );

        let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
            inputs.accepted(),
            SET_NETWORK_POLICY,
            ScriptedReply::message(&sbx::SetNetworkPolicyResponse {
                effective_policy: Some((&node_g4).into()),
                effective_generation: 4,
                apply_decision: Skip as i32,
                authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
                applied_policy_ref: g4_ref,
                ..Default::default()
            }),
        )))
        .await?;

        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        insert_unplaced_k8s_sandbox(&db.pool, inputs.claim.sandbox_id, "started").await?;
        insert_claimed_pool_execution(&db.pool, &inputs.claim, None).await?;
        sqlx::query(
            "UPDATE sandboxes
             SET network_policy_override_json = $1, network_policy_generation = 5
             WHERE id = $2",
        )
        .bind(serde_json::json!({"version": "invalid"}))
        .bind(inputs.claim.sandbox_id)
        .execute(&db.pool)
        .await?;
        let mut substrate = substrate_with_claimed_pod_store(&db.pool, worker.port);
        emit_policy_refs(&mut substrate);

        let outcome = prepare(&substrate, &inputs, false).await;

        assert_rolled_back(&outcome, &worker);
        let err = outcome.unwrap_err();
        assert_eq!(err.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            err.to_string(),
            "pooled sandbox authoritative network policy could not be decoded; rolling back"
        );
        Ok(())
    }

    /// When a skipped update reports a newer node override, adoption verifies
    /// the claim's active execution UID in Postgres and rolls back if it no
    /// longer matches.
    #[tokio::test(flavor = "current_thread")]
    async fn adoption_rolls_back_when_claim_uid_changes_before_skipped_override_check() -> TestResult
    {
        use pplx_space_net_common::proto::NetworkPolicyApplyDecision::Skip;
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let inputs = PooledInputs::new();
        let sandbox = inputs.claim.sandbox_id.to_string();
        let node_g4 = NetworkPolicyV1::allow_all();
        let g4_ref = policy_ref(
            EffectiveNetworkPolicyRefScope::Sandbox,
            &sandbox,
            4,
            &node_g4,
        );

        let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
            inputs.accepted(),
            SET_NETWORK_POLICY,
            ScriptedReply::message(&sbx::SetNetworkPolicyResponse {
                effective_policy: Some((&node_g4).into()),
                inherited: false,
                effective_generation: 4,
                apply_decision: Skip as i32,
                authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
                applied_policy_ref: g4_ref,
                ..Default::default()
            }),
        )))
        .await?;

        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        insert_unplaced_k8s_sandbox(&db.pool, inputs.claim.sandbox_id, "started").await?;
        insert_claimed_pool_execution(&db.pool, &inputs.claim, None).await?;
        sqlx::query(
            "UPDATE sandboxes
             SET network_policy_override_json = $1, network_policy_generation = 4
             WHERE id = $2",
        )
        .bind(serde_json::to_value(&node_g4)?)
        .bind(inputs.claim.sandbox_id)
        .execute(&db.pool)
        .await?;
        sqlx::query(
            "UPDATE sandbox_k8s_executions
             SET pod_uid = 'different-pod-uid'
             WHERE sandbox_id = $1 AND active",
        )
        .bind(inputs.claim.sandbox_id)
        .execute(&db.pool)
        .await?;
        let mut substrate = substrate_with_claimed_pod_store(&db.pool, worker.port);
        emit_policy_refs(&mut substrate);

        let outcome = prepare(&substrate, &inputs, false).await;

        assert_rolled_back(&outcome, &worker);
        Ok(())
    }

    /// When a skipped update reports a newer node override that disagrees with
    /// Postgres at the same generation, adoption rolls back instead of waking.
    #[tokio::test(flavor = "current_thread")]
    async fn adoption_rolls_back_when_store_disagrees_with_skipped_override() -> TestResult {
        use pplx_space_net_common::proto::NetworkPolicyApplyDecision::Skip;
        if !pplx_space_node_api_sim::enter_sim_worker_process() {
            return Ok(());
        }
        let inputs = PooledInputs::new();
        let sandbox = inputs.claim.sandbox_id.to_string();
        let node_g4 = NetworkPolicyV1::allow_all();
        let store_g4 = NetworkPolicyV1::deny_all();
        let g4_ref = policy_ref(
            EffectiveNetworkPolicyRefScope::Sandbox,
            &sandbox,
            4,
            &node_g4,
        );

        let worker = start_scripted_worker(ScriptedWorkerConfig::new(with_reply(
            inputs.accepted(),
            SET_NETWORK_POLICY,
            ScriptedReply::message(&sbx::SetNetworkPolicyResponse {
                effective_policy: Some((&node_g4).into()),
                inherited: false,
                effective_generation: 4,
                apply_decision: Skip as i32,
                authority: pplx_space_net_common::proto::PolicyAuthority::Cluster as i32,
                applied_policy_ref: g4_ref,
                ..Default::default()
            }),
        )))
        .await?;

        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        insert_unplaced_k8s_sandbox(&db.pool, inputs.claim.sandbox_id, "started").await?;
        insert_claimed_pool_execution(&db.pool, &inputs.claim, None).await?;
        sqlx::query(
            "UPDATE sandboxes
             SET network_policy_override_json = $1, network_policy_generation = 4
             WHERE id = $2",
        )
        .bind(serde_json::to_value(&store_g4)?)
        .bind(inputs.claim.sandbox_id)
        .execute(&db.pool)
        .await?;
        let mut substrate = substrate_with_claimed_pod_store(&db.pool, worker.port);
        emit_policy_refs(&mut substrate);

        let outcome = prepare(&substrate, &inputs, false).await;

        assert_rolled_back(&outcome, &worker);
        Ok(())
    }
}
