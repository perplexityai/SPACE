use super::*;
use sqlx::PgPool;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::sync::Notify;

#[cfg(feature = "kubernetes")]
mod kubernetes;

/// The [`pplx_space_sandbox_store::SandboxCreate`] the stored-ingress tests
/// seed: the seed owner, template `seed`, and `policy`.
fn seed_create<'a>(
    id: SandboxId,
    managed_by: &'a str,
    policy: &'a AutoLifecyclePolicy,
) -> pplx_space_sandbox_store::SandboxCreate<'a> {
    static ENV: std::collections::BTreeMap<String, String> = std::collections::BTreeMap::new();
    static METADATA: pplx_space_sandbox_store::SandboxMetadata =
        pplx_space_sandbox_store::SandboxMetadata::new();
    pplx_space_sandbox_store::SandboxCreate {
        id,
        name: None,
        user_id: pplx_space_accounts::UserId::from_uuid(pplx_space_db_test_fixtures::SEED_USER_ID),
        org_id: pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
        managed_by,
        template: "seed",
        content_hash: "hash-seed",
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
        disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
        env: &ENV,
        metadata: &METADATA,
        auto_lifecycle: policy,
        network_policy_override_json: None,
        egress_profiles: &[],
        activating_client_id: None,
    }
}

/// Insert `id` as a warm-pool adoption does, `paused` and `on_node` with
/// `node` as its active and target node, and resume it to `started` when
/// `started` is set.
async fn seed_pooled(
    pool: &PgPool,
    id: SandboxId,
    managed_by: &str,
    node: pplx_space_accounts::NodeId,
    policy: &AutoLifecyclePolicy,
    started: bool,
) -> pplx_space_test_env::TestResult {
    pplx_space_sandbox_store::insert_pooled(
        &mut *pool.acquire().await?,
        &seed_create(id, managed_by, policy),
        Some(node),
    )
    .await?;
    if started
        && !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
            pool,
            id,
            pplx_space_sandbox_store::action_stamp::ActionStamp::Resume,
        )
        .await?
    {
        return Err("the paused row takes the resume stamp".into());
    }
    Ok(())
}

struct Backend {
    state: Mutex<Observation>,
    calls: AtomicUsize,
    reachable: AtomicBool,
    pause_probe: AtomicBool,
    probe_entered: Notify,
    probe_release: Notify,
    entered: Notify,
    release: Notify,
    outcome: AccessOutcome,
    wakes_asked: Mutex<Vec<ExecutionActivityKind>>,
    eligibility: Mutex<started_recovery::Eligibility>,
    recoveries_asked: Mutex<Vec<(SandboxId, ExecutionActivityKind)>>,
    recovery_release: Notify,
}
#[tonic::async_trait]
impl AccessBackend for Backend {
    async fn queue_implicit_wake(
        &self,
        _: SandboxId,
        activity: ExecutionActivityKind,
    ) -> Result<bool, Status> {
        self.wakes_asked.lock().unwrap().push(activity);
        Ok(false)
    }
    async fn started_recovery_eligibility(
        &self,
        _: SandboxId,
    ) -> Result<started_recovery::Eligibility, Status> {
        Ok(*self.eligibility.lock().unwrap())
    }
    async fn recover_started(
        &self,
        id: SandboxId,
        activity: ExecutionActivityKind,
    ) -> Result<crate::metrics::internal_api::StartedRecoveryResult, Status> {
        self.recoveries_asked.lock().unwrap().push((id, activity));
        self.recovery_release.notified().await;
        Ok(crate::metrics::internal_api::StartedRecoveryResult::Recovered)
    }
    async fn observe(&self, _: SandboxId) -> Result<Observation, Status> {
        Ok(*self.state.lock().unwrap())
    }
    async fn reachable(&self, _: SandboxId) -> Result<bool, Status> {
        self.probe_entered.notify_one();
        if self.pause_probe.load(Ordering::SeqCst) {
            self.probe_release.notified().await;
        }
        Ok(
            self.state.lock().unwrap().lifecycle == SandboxLifecycle::Started
                && self.reachable.load(Ordering::SeqCst),
        )
    }
    async fn access(&self, _: SandboxId) -> Result<AccessOutcome, Status> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_one();
        self.release.notified().await;
        Ok(self.outcome)
    }
}
/// The [`ImplicitWakeQueue`] [`StoredAccess`] hands its row to: records the
/// sandbox and activity it is asked for and answers `answer`, or fails with
/// [`WakeRefusal`] when that is `None`.
struct Wakes {
    answer: Option<bool>,
    asked: Mutex<Vec<(SandboxId, ExecutionActivityKind)>>,
}
#[derive(Debug)]
struct WakeRefusal;
#[tonic::async_trait]
impl ImplicitWakeQueue for Wakes {
    async fn queue_implicit_wake(
        &self,
        sandbox: &pplx_space_sandbox_store::direct::sandbox_listing::Sandbox,
        activity: ExecutionActivityKind,
    ) -> Result<bool, pplx_space_sandbox_lifecycle::implicit_wake::ImplicitWakeQueueError> {
        self.asked.lock().unwrap().push((sandbox.id, activity));
        self.answer.ok_or_else(|| {
            pplx_space_sandbox_lifecycle::implicit_wake::ImplicitWakeQueueError::new(WakeRefusal)
        })
    }
}
fn wakes(answer: Option<bool>) -> Arc<Wakes> {
    Arc::new(Wakes {
        answer,
        asked: Mutex::new(Vec::new()),
    })
}
fn fixture(state: Observation, outcome: AccessOutcome) -> (Arc<Backend>, Activator) {
    let backend = Arc::new(Backend {
        state: Mutex::new(state),
        calls: AtomicUsize::new(0),
        reachable: AtomicBool::new(state.lifecycle == SandboxLifecycle::Started),
        pause_probe: AtomicBool::new(false),
        probe_entered: Notify::new(),
        probe_release: Notify::new(),
        entered: Notify::new(),
        release: Notify::new(),
        outcome,
        wakes_asked: Mutex::new(Vec::new()),
        eligibility: Mutex::new(started_recovery::Eligibility::NotStranded),
        recoveries_asked: Mutex::new(Vec::new()),
        recovery_release: Notify::new(),
    });
    let activator = Activator {
        backend: backend.clone(),
        owners: ActivationOwners {
            tasks: TaskTracker::new(),
            slots: Arc::new(Semaphore::new(1)),
            shutdown: CancellationToken::new(),
        },
        started_recovery: None,
    };
    (backend, activator)
}
fn suspended(owned: bool) -> Observation {
    Observation {
        lifecycle: SandboxLifecycle::Suspended,
        access_wake: true,
        restore_owned: owned,
    }
}

#[tokio::test(start_paused = true)]
async fn accepted_activation_outlives_timeout_and_disconnect_and_drains() {
    for (disconnect, lifecycle) in [
        (false, SandboxLifecycle::Suspended),
        (true, SandboxLifecycle::Suspended),
        (false, SandboxLifecycle::Paused),
        (true, SandboxLifecycle::Paused),
        (false, SandboxLifecycle::Started),
        (true, SandboxLifecycle::Started),
    ] {
        let (backend, activator) = fixture(
            Observation {
                lifecycle,
                ..suspended(false)
            },
            AccessOutcome::Ready,
        );
        // Started with an absent pod must retain exactly the same owner as restore.
        backend.reachable.store(false, Ordering::SeqCst);
        let activator = Arc::new(activator);
        let waiter = tokio::spawn({
            let activator = activator.clone();
            async move {
                activator
                    .prepare(SandboxId::new(), Duration::from_secs(15))
                    .await
            }
        });
        backend.entered.notified().await;
        if disconnect {
            waiter.abort();
            waiter.await.unwrap_err();
        } else {
            assert_eq!(
                waiter.await.unwrap().unwrap_err().code(),
                tonic::Code::DeadlineExceeded
            );
        }
        assert_eq!(activator.owners.slots.available_permits(), 0);
        assert_eq!(
            activator
                .prepare(SandboxId::new(), Duration::from_secs(15))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::ResourceExhausted,
        );
        activator.owners.shutdown.cancel();
        assert_eq!(
            activator
                .prepare(SandboxId::new(), Duration::from_secs(15))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unavailable
        );
        activator.owners.tasks.close();
        backend.release.notify_one();
        activator.owners.tasks.wait().await;
        assert_eq!(activator.owners.slots.available_permits(), 1);
        assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn restore_followers_only_observe_completion_or_expiry() {
    for completes in [false, true] {
        let (backend, activator) = fixture(suspended(true), AccessOutcome::Ready);
        let waiter = activator.prepare(SandboxId::new(), Duration::from_secs(15));
        tokio::pin!(waiter);
        tokio::select! { biased; result = &mut waiter => panic!("follower ended early: {result:?}"), _ = tokio::time::sleep(Duration::from_millis(1)) => {} }
        *backend.state.lock().unwrap() = Observation {
            lifecycle: if completes {
                SandboxLifecycle::Started
            } else {
                SandboxLifecycle::Suspended
            },
            restore_owned: false,
            access_wake: true,
        };
        let result = waiter.await;
        if completes {
            result.unwrap();
        } else {
            assert_eq!(result.unwrap_err().code(), tonic::Code::Unavailable);
        }
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn wake_disabled_refuses_dormant_but_allows_running_access() {
    for lifecycle in [
        SandboxLifecycle::Paused,
        SandboxLifecycle::Suspended,
        SandboxLifecycle::Started,
        SandboxLifecycle::Deleting,
    ] {
        let (backend, activator) = fixture(
            Observation {
                lifecycle,
                restore_owned: false,
                access_wake: false,
            },
            AccessOutcome::Ready,
        );
        backend.release.notify_one();
        let result = activator
            .prepare(SandboxId::new(), Duration::from_secs(15))
            .await;
        if lifecycle == SandboxLifecycle::Started {
            result.unwrap();
            assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
        } else {
            assert_eq!(result.unwrap_err().code(), tonic::Code::FailedPrecondition);
            assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn losing_restore_claim_observes_without_retrying_activation() {
    let (backend, activator) = fixture(suspended(false), AccessOutcome::RestoreOwned);
    backend.release.notify_one();
    let waiter = activator.prepare(SandboxId::new(), Duration::from_secs(15));
    tokio::pin!(waiter);
    tokio::select! { biased; result = &mut waiter => panic!("owner race ended early: {result:?}"), _ = backend.entered.notified() => {} }
    *backend.state.lock().unwrap() = suspended(true);
    tokio::select! { biased; result = &mut waiter => panic!("follower ended early: {result:?}"), _ = tokio::time::sleep(Duration::from_secs(1)) => {} }
    backend.state.lock().unwrap().lifecycle = SandboxLifecycle::Started;
    waiter.await.unwrap();
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn healthy_ingress_bypasses_exhausted_activation_capacity() {
    let (backend, mut activator) = fixture(
        Observation {
            lifecycle: SandboxLifecycle::Started,
            access_wake: false,
            restore_owned: false,
        },
        AccessOutcome::Ready,
    );
    activator.owners.slots = Arc::new(Semaphore::new(128));
    let _occupied = activator.owners.slots.acquire_many(128).await.unwrap();
    activator
        .prepare(SandboxId::new(), Duration::from_secs(15))
        .await
        .unwrap();
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
    assert!(activator.owners.tasks.is_empty());
}

#[tokio::test(start_paused = true)]
async fn lifecycle_change_during_probe_enters_the_cancellation_independent_owner() {
    let (backend, activator) = fixture(
        Observation {
            lifecycle: SandboxLifecycle::Started,
            ..suspended(false)
        },
        AccessOutcome::Ready,
    );
    backend.pause_probe.store(true, Ordering::SeqCst);
    let activator = Arc::new(activator);
    let waiter = tokio::spawn({
        let activator = activator.clone();
        async move {
            activator
                .prepare(SandboxId::new(), Duration::from_secs(15))
                .await
        }
    });
    backend.probe_entered.notified().await;
    *backend.state.lock().unwrap() = suspended(false);
    backend.probe_release.notify_one();
    backend.entered.notified().await;
    waiter.abort();
    waiter.await.unwrap_err();
    assert_eq!(activator.owners.slots.available_permits(), 0);
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    activator.owners.tasks.close();
    backend.release.notify_one();
    activator.owners.tasks.wait().await;
    assert_eq!(activator.owners.slots.available_permits(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn stored_ingress_access_resumes_paused_execution_before_reporting_ready()
-> pplx_space_test_env::TestResult {
    use pplx_space_accounts::NodeId;
    use pplx_space_auto_lifecycle::AutoLifecycleWakeSource;
    use pplx_space_db_test_fixtures::try_pg_test_db;
    use pplx_space_direct_store::nodes::NodeDirectWrite;
    use pplx_space_node_api_sim::{SandboxRecord, SimWorkerHarness};
    use pplx_space_node_model::{NodeManagedBy, NodeRole};
    use pplx_space_node_registration_store::direct::registry::RegistryNodeWrite;
    use pplx_space_sandbox_model::{
        ExecutionGeneration, RouteGeneration, SandboxActivationAttemptId, SandboxRouteIdentity,
    };
    use prost::Message;
    use uuid::Uuid;
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node = Uuid::now_v7();
    let worker = SimWorkerHarness::builder(node.to_string())
        .with_internal_api()
        .start()
        .await?;
    pplx_space_node_registration_store::direct::registry::register_node(
        &db.pool,
        NodeId::from_uuid(node),
        &RegistryNodeWrite {
            address: Some("127.0.0.1"),
            role: NodeRole::Worker,
            managed_by: NodeManagedBy::Space,
            state: Some("ready"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    pplx_space_direct_store::nodes::register(
        &db.pool,
        NodeId::from_uuid(node),
        &NodeDirectWrite {
            name: None,
            node_api_endpoint: worker.endpoint(),
            metadata: &serde_json::json!({}),
        },
    )
    .await?;
    let backend = StoredAccess {
        db: Db::from(db.pool.clone()),
        controller: SandboxController::new(Substrate::from_direct(
            crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone()),
        )),
        wakes: wakes(Some(true)),
    };
    for (wake_enabled, pause_after_observation, worker_allows_access) in [
        (true, false, true),
        (false, false, true),
        (true, true, true),
        (false, true, true),
        (true, false, false),
        (true, true, false),
    ] {
        let id = SandboxId::new();
        let attempt = Uuid::now_v7();
        let mut policy = AutoLifecyclePolicy::disabled();
        if wake_enabled {
            policy.wake.on.push(AutoLifecycleWakeSource::Access);
        }
        seed_pooled(
            &db.pool,
            id,
            "space",
            NodeId::from_uuid(node),
            &policy,
            pause_after_observation,
        )
        .await?;
        let route = SandboxRouteIdentity::try_new(
            id,
            RouteGeneration::new(1)?,
            NodeId::from_uuid(node),
            NodeManagedBy::Space,
            ExecutionGeneration::new(1)?,
            SandboxActivationAttemptId::from_uuid(attempt),
            None,
        )?;
        if !pplx_space_direct_store::route_identities::accept_receipt(
            &mut *db.pool.acquire().await?,
            &route,
        )
        .await?
        {
            return Err("a sandbox with no stored route accepts its first".into());
        }
        let mut record = SandboxRecord::new_creating(
            id.to_string(),
            "seed".into(),
            "fc".into(),
            "test".into(),
            None,
            false,
        );
        // The worker regression pins Local authority against cluster replay;
        // this fixture models the resulting effective policy at the RPC boundary.
        record.auto_lifecycle_authority = pplx_space_policy_authority::PolicyAuthority::Local;
        let mut effective_policy = AutoLifecyclePolicy::disabled();
        if worker_allows_access {
            effective_policy
                .wake
                .on
                .push(AutoLifecycleWakeSource::Access);
        }
        record.access_idle_policy =
            crate::controllers::auto_lifecycle::policy_to_proto(&effective_policy).encode_to_vec();
        record.status = "paused".into();
        record.route_generation = Some(1);
        record.execution_generation = Some(1);
        record.activation_attempt_id = Some(attempt.to_string());
        record.route_substrate_kind = Some(NodeManagedBy::Space);
        worker.state().insert_new(record).await?;
        let observed = backend.observe(id).await?;
        if pause_after_observation {
            assert_eq!(observed.lifecycle, SandboxLifecycle::Started);
            if !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
                &db.pool,
                id,
                pplx_space_sandbox_store::action_stamp::ActionStamp::Pause,
            )
            .await?
            {
                return Err("the started row takes the pause stamp".into());
            }
        }
        let outcome = backend.access(id).await;
        if wake_enabled && worker_allows_access {
            assert_eq!(outcome?, AccessOutcome::Ready);
            assert_eq!(
                worker.state().get(&id.to_string()).await?.status,
                "running",
                "fresh ingress preparation must resume the worker before bridge setup"
            );
            let current = fetch_sandbox(&db.pool, id).await?.unwrap();
            assert_eq!(current.lifecycle, "started");
            assert_eq!(current.active_execution_generation, Some(1));
        } else {
            let expected = if wake_enabled {
                tonic::Code::Unavailable
            } else {
                tonic::Code::FailedPrecondition
            };
            assert_eq!(outcome.unwrap_err().code(), expected);
            assert_eq!(worker.state().get(&id.to_string()).await?.status, "paused");
            assert_eq!(
                fetch_sandbox(&db.pool, id).await?.unwrap().lifecycle,
                "paused"
            );
        }
    }
    Ok(())
}

/// The resolver names what the waiting session will do; an activity it does
/// not name is access, the stricter rule.
#[tokio::test]
async fn a_queued_implicit_wake_is_judged_for_the_activity_the_resolver_names() {
    let (backend, activator) = fixture(suspended(false), AccessOutcome::Ready);
    for activity in [
        ImplicitWakeActivity::Command,
        ImplicitWakeActivity::Access,
        ImplicitWakeActivity::Unspecified,
    ] {
        activator
            .queue_implicit_wake(SandboxId::new(), activity, Duration::from_secs(1))
            .await
            .unwrap();
    }
    assert_eq!(
        *backend.wakes_asked.lock().unwrap(),
        vec![
            ExecutionActivityKind::Command,
            ExecutionActivityKind::Access,
            ExecutionActivityKind::Access,
        ]
    );
}

/// The stored backend answers no for a sandbox with no row, without asking
/// the queue; otherwise it hands the row it read and the activity to the
/// queue, answers what the queue answers, and reports a queue failure as
/// unavailable, with the queue's error.
#[tokio::test(flavor = "current_thread")]
async fn stored_implicit_wake_hands_the_sandbox_row_to_the_wake_queue()
-> pplx_space_test_env::TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let stored = |wakes: Arc<Wakes>| StoredAccess {
        db: Db::from(db.pool.clone()),
        controller: SandboxController::new(Substrate::from_direct(
            crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone()),
        )),
        wakes,
    };

    let queue = wakes(Some(true));
    let missing = stored(queue.clone())
        .queue_implicit_wake(SandboxId::new(), ExecutionActivityKind::Command)
        .await?;
    assert!(!missing, "a sandbox with no row is not worth waiting for");
    assert!(
        queue.asked.lock().unwrap().is_empty(),
        "a sandbox with no row asks for no wake"
    );

    let id = SandboxId::new();
    pplx_space_sandbox_store::insert_unplaced(
        &db.pool,
        &seed_create(id, "space", &AutoLifecyclePolicy::disabled()),
        false,
        None,
        0,
    )
    .await?;
    for (answer, activity) in [
        (true, ExecutionActivityKind::Command),
        (false, ExecutionActivityKind::Access),
    ] {
        let queue = wakes(Some(answer));
        let queued = stored(queue.clone())
            .queue_implicit_wake(id, activity)
            .await?;
        assert_eq!(queued, answer, "{activity:?}");
        assert_eq!(*queue.asked.lock().unwrap(), vec![(id, activity)]);
    }

    let queue = wakes(None);
    let error = stored(queue.clone())
        .queue_implicit_wake(id, ExecutionActivityKind::Command)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable);
    assert_eq!(
        error.message(),
        format!("could not queue the command wake: {WakeRefusal:?}")
    );
    assert_eq!(
        *queue.asked.lock().unwrap(),
        vec![(id, ExecutionActivityKind::Command)]
    );
    Ok(())
}

/// Ingress access to a suspended sandbox that may wake on access admits that
/// access wake once, before it reaches for the runtime; one whose policy
/// refuses the wake is refused before that and admits nothing.
#[tokio::test(flavor = "current_thread")]
async fn stored_ingress_access_to_a_suspended_sandbox_admits_its_access_wake()
-> pplx_space_test_env::TestResult {
    use crate::controllers::sandbox::lifecycle::user_admission::{
        UserLifecycleRequest, recorded::admitted,
    };
    use pplx_space_auto_lifecycle::AutoLifecycleWakeSource;
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let backend = StoredAccess {
        db: Db::from(db.pool.clone()),
        controller: SandboxController::new(Substrate::from_direct(
            crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone()),
        )),
        wakes: wakes(Some(true)),
    };
    for (wake_enabled, expected) in [
        (
            true,
            vec![UserLifecycleRequest::Action(
                super::lifecycle::SandboxAction::ImplicitWake(ExecutionActivityKind::Access),
            )],
        ),
        (false, vec![]),
    ] {
        let id = SandboxId::new();
        let mut policy = AutoLifecyclePolicy::disabled();
        if wake_enabled {
            policy.wake.on.push(AutoLifecycleWakeSource::Access);
        }
        // Inserted `creating` and unplaced, as a create does, then suspended
        // by a Direct suspend's stamp.
        pplx_space_sandbox_store::insert_unplaced(
            &db.pool,
            &seed_create(id, "space", &policy),
            false,
            None,
            0,
        )
        .await?;
        if !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
            &db.pool,
            id,
            pplx_space_sandbox_store::action_stamp::ActionStamp::Suspend,
        )
        .await?
        {
            return Err("the creating row takes the suspend stamp".into());
        }

        let outcome = backend.access(id).await;

        assert!(
            outcome.is_err(),
            "{wake_enabled}: no runtime can be reached"
        );
        assert_eq!(admitted(id), expected, "{wake_enabled}");
    }
    Ok(())
}

/// With the switch off, a session route's request for a `started` sandbox
/// with no node is the implicit wake it was. On, one recovery runs per
/// sandbox in this process, as the activity the route names: a second
/// request while it runs joins it rather than starting another, and the
/// next one after it ends starts afresh. A declined request, or one with no
/// slot left, takes the implicit-wake path as before.
#[tokio::test(flavor = "current_thread")]
async fn session_route_started_recovery_runs_once_per_sandbox() {
    use crate::metrics::internal_api::StartedRecoveryDeclineReason;
    let started = Observation {
        lifecycle: SandboxLifecycle::Started,
        access_wake: true,
        restore_owned: false,
    };
    let id = SandboxId::new();

    let (backend, activator) = fixture(started, AccessOutcome::Ready);
    *backend.eligibility.lock().unwrap() = started_recovery::Eligibility::Eligible;
    activator
        .request_started_recovery(id, ImplicitWakeActivity::Command, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(backend.recoveries_asked.lock().unwrap().is_empty());
    assert_eq!(
        *backend.wakes_asked.lock().unwrap(),
        vec![ExecutionActivityKind::Command],
        "off, the request is the implicit wake it was"
    );

    let (backend, mut activator) = fixture(started, AccessOutcome::Ready);
    let tasks = TaskTracker::new();
    activator.started_recovery = Some(started_recovery::StartedRecoveries::with_slots(
        tasks.clone(),
        CancellationToken::new(),
        1,
    ));
    *backend.eligibility.lock().unwrap() = started_recovery::Eligibility::Eligible;
    // An ordinary implicit wake never authorizes started recovery, even on an
    // eligible row while started recovery is enabled.
    assert!(
        !activator
            .queue_implicit_wake(id, ImplicitWakeActivity::Command, Duration::from_secs(1))
            .await
            .unwrap()
    );
    tokio::task::yield_now().await;
    assert!(
        backend.recoveries_asked.lock().unwrap().is_empty(),
        "an ordinary implicit wake must not start started recovery"
    );
    assert_eq!(
        *backend.wakes_asked.lock().unwrap(),
        vec![ExecutionActivityKind::Command]
    );
    backend.wakes_asked.lock().unwrap().clear();

    for _ in 0..3 {
        assert!(
            activator
                .request_started_recovery(id, ImplicitWakeActivity::Command, Duration::from_secs(1))
                .await
                .unwrap()
        );
        tokio::task::yield_now().await;
    }
    assert_eq!(
        *backend.recoveries_asked.lock().unwrap(),
        vec![(id, ExecutionActivityKind::Command)],
        "requests while a recovery runs join it"
    );
    // The one slot is taken: another sandbox's request is declined and
    // takes the implicit-wake path.
    activator
        .request_started_recovery(
            SandboxId::new(),
            ImplicitWakeActivity::Access,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert_eq!(
        *backend.wakes_asked.lock().unwrap(),
        vec![ExecutionActivityKind::Access]
    );
    let recoveries = activator.started_recovery.as_ref().unwrap();
    assert!(recoveries.running(id));
    backend.recovery_release.notify_one();
    tasks.close();
    tasks.wait().await;
    assert!(
        !recoveries.running(id),
        "an ended recovery frees its sandbox"
    );
    tasks.reopen();
    activator
        .request_started_recovery(id, ImplicitWakeActivity::Access, Duration::from_secs(1))
        .await
        .unwrap();
    tokio::task::yield_now().await;
    assert_eq!(backend.recoveries_asked.lock().unwrap().len(), 2);
    // Free the slot so only the settling decline can route the next request
    // to the implicit wake.
    backend.recovery_release.notify_one();
    tasks.close();
    tasks.wait().await;
    tasks.reopen();

    *backend.eligibility.lock().unwrap() =
        started_recovery::Eligibility::Declined(StartedRecoveryDeclineReason::Settling);
    let other = SandboxId::new();
    activator
        .request_started_recovery(other, ImplicitWakeActivity::Access, Duration::from_secs(1))
        .await
        .unwrap();
    tokio::task::yield_now().await;
    assert_eq!(backend.wakes_asked.lock().unwrap().len(), 2);
    assert_eq!(
        backend.recoveries_asked.lock().unwrap().len(),
        2,
        "a settling row starts no recovery"
    );
    assert!(!recoveries.running(other));
}

/// A row whose placement time was never recorded has stood still long
/// enough; one that moved under [`started_recovery::SETTLE_AFTER`] ago is
/// left to the writer that moved it. Substrates that cannot recover an
/// unplaced `started` row decline explicitly, pending activation always
/// declines, and anything but a `started` row with no node is not this
/// path's.
#[test]
fn started_recovery_judges_settled_unplaced_started_rows() {
    use crate::metrics::internal_api::StartedRecoveryDeclineReason;
    use started_recovery::{Eligibility, SETTLE_AFTER, judge};
    let now = time::OffsetDateTime::now_utc();
    let settled = Some(now - SETTLE_AFTER - time::Duration::seconds(1));
    let fresh = Some(now - time::Duration::seconds(5));
    for (lifecycle, placed, substrate_supported, changed, pending, expected) in [
        ("started", false, true, None, false, Eligibility::Eligible),
        (
            "started",
            false,
            true,
            settled,
            false,
            Eligibility::Eligible,
        ),
        (
            "started",
            false,
            false,
            settled,
            false,
            Eligibility::Declined(StartedRecoveryDeclineReason::UnsupportedSubstrate),
        ),
        (
            "started",
            false,
            true,
            fresh,
            false,
            Eligibility::Declined(StartedRecoveryDeclineReason::Settling),
        ),
        (
            "started",
            false,
            true,
            None,
            true,
            Eligibility::Declined(StartedRecoveryDeclineReason::ActivationPending),
        ),
        (
            "started",
            true,
            true,
            settled,
            false,
            Eligibility::NotStranded,
        ),
        (
            "started",
            true,
            false,
            settled,
            false,
            Eligibility::NotStranded,
        ),
        (
            "suspended",
            false,
            false,
            settled,
            false,
            Eligibility::NotStranded,
        ),
    ] {
        assert_eq!(
            judge(
                lifecycle,
                placed,
                substrate_supported,
                changed,
                pending,
                now
            ),
            expected,
            "{lifecycle} placed={placed} supported={substrate_supported} changed={changed:?} pending={pending}"
        );
    }
    // Only a `started` row on a supporting substrate is this path's, whatever
    // else holds.
    for lifecycle in pplx_space_sandbox_store::StoredSandboxLifecycle::all() {
        let lifecycle = lifecycle.as_str();
        assert_eq!(
            judge(lifecycle, false, true, settled, false, now) == Eligibility::Eligible,
            lifecycle == "started",
            "{lifecycle}"
        );
    }
}

/// Direct cannot recover a `started` sandbox without an assigned worker, so
/// eligibility declines it explicitly without spending a recovery slot or
/// invoking Direct's wake path.
#[tokio::test(flavor = "current_thread")]
async fn direct_started_recovery_is_declined_as_unsupported_without_spending_a_slot()
-> pplx_space_test_env::TestResult {
    use crate::metrics::internal_api::StartedRecoveryDeclineReason;
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let id = SandboxId::new();
    pplx_space_sandbox_store::insert_unplaced(
        &db.pool,
        &seed_create(id, "space", &AutoLifecyclePolicy::disabled()),
        false,
        None,
        0,
    )
    .await?;
    if !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
        &db.pool,
        id,
        pplx_space_sandbox_store::action_stamp::ActionStamp::Start(
            pplx_space_sandbox_store::action_stamp::StartSubstrate::LeavesSuspended,
        ),
    )
    .await?
    {
        return Err("the creating row takes the start stamp".into());
    }
    pplx_space_sandbox_test_fixtures::aged::placement_changed_ago(
        &db.pool,
        id,
        Duration::from_secs(3600),
    )
    .await?;

    let queue = wakes(Some(true));
    let backend = Arc::new(StoredAccess {
        db: Db::from(db.pool.clone()),
        controller: SandboxController::new(Substrate::from_direct(
            crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone()),
        )),
        wakes: queue.clone(),
    });
    assert_eq!(
        backend.started_recovery_eligibility(id).await?,
        started_recovery::Eligibility::Declined(StartedRecoveryDeclineReason::UnsupportedSubstrate),
    );

    let tasks = TaskTracker::new();
    let activator = Activator {
        backend,
        owners: ActivationOwners {
            tasks: tasks.clone(),
            slots: Arc::new(Semaphore::new(1)),
            shutdown: CancellationToken::new(),
        },
        started_recovery: Some(started_recovery::StartedRecoveries::with_slots(
            tasks.clone(),
            CancellationToken::new(),
            1,
        )),
    };
    let keep_waiting = activator
        .request_started_recovery(id, ImplicitWakeActivity::Command, Duration::from_secs(5))
        .await?;
    assert!(keep_waiting);
    assert!(
        !activator.started_recovery.as_ref().unwrap().running(id),
        "Direct must not spend a recovery slot"
    );
    assert_eq!(
        *queue.asked.lock().unwrap(),
        vec![(id, ExecutionActivityKind::Command)],
        "a declined Direct request falls back to the ordinary implicit-wake path"
    );
    tasks.close();
    tasks.wait().await;
    Ok(())
}
