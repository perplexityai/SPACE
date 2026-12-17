use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;
use sqlx::PgPool;
use uuid::Uuid;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use pplx_space_db_test_fixtures::try_pg_test_db;

use super::*;

use pplx_space_test_env::TestResult;

#[test]
fn guard_defuse_disarms_and_double_defuse_is_safe() {
    let mut guard = WakeCompletionGuard::unarmed(SandboxId::new(), WakeCompletionAction::Wake);
    assert!(!guard.is_armed(), "fresh guard must be unarmed");
    guard.arm(Box::pin(async {}));
    assert!(guard.is_armed());
    guard.defuse();
    assert!(!guard.is_armed());
    guard.defuse();
    assert!(!guard.is_armed());
    // Dropping a defused guard is a no-op (no metric, no spawn).
    drop(guard);
}

/// Drop must never panic outside a Tokio runtime: an armed guard dropped
/// from non-async teardown sheds (sweeper backstop) instead of crashing.
#[test]
fn dropping_an_armed_guard_without_a_runtime_sheds_instead_of_panicking() {
    let mut guard = WakeCompletionGuard::with_slots(
        SandboxId::new(),
        WakeCompletionAction::Wake,
        Arc::new(Semaphore::new(1)),
    );
    guard.arm(Box::pin(async {}));
    drop(guard);
}

/// The regression the guard exists for: an armed guard whose owner is
/// dropped (the handler future cancelled) must still run the completion.
#[tokio::test(flavor = "current_thread")]
async fn dropping_an_armed_guard_spawns_the_completion() {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut guard = WakeCompletionGuard::with_slots(
        SandboxId::new(),
        WakeCompletionAction::Wake,
        Arc::new(Semaphore::new(1)),
    );
    guard.arm(Box::pin(async move {
        let _ = tx.send(());
    }));
    drop(guard);
    tokio::time::timeout(Duration::from_secs(5), rx)
        .await
        .expect("completion must be spawned when an armed guard drops")
        .expect("completion future must run to completion");
}

/// The cancel-storm brake: with every redrive slot taken, a dropped
/// armed guard must shed (no task spawned) instead of amplifying the
/// storm; once slots free up, the next cancellation redrives again.
#[tokio::test(flavor = "current_thread")]
async fn dropping_an_armed_guard_sheds_when_the_redrive_cap_is_full() {
    // A private two-slot pool: exhausting it cannot starve unrelated
    // tests sharing the process-global semaphore.
    let slots = Arc::new(Semaphore::new(2));
    let all_slots = Arc::clone(&slots)
        .acquire_many_owned(2)
        .await
        .expect("semaphore is never closed");

    let (tx, mut rx) = tokio::sync::oneshot::channel();
    let mut guard = WakeCompletionGuard::with_slots(
        SandboxId::new(),
        WakeCompletionAction::Wake,
        Arc::clone(&slots),
    );
    guard.arm(Box::pin(async move {
        let _ = tx.send(());
    }));
    drop(guard);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        rx.try_recv().is_err(),
        "with the cap full the completion must be shed, not spawned"
    );

    drop(all_slots);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut guard = WakeCompletionGuard::with_slots(
        SandboxId::new(),
        WakeCompletionAction::Wake,
        Arc::clone(&slots),
    );
    guard.arm(Box::pin(async move {
        let _ = tx.send(());
    }));
    drop(guard);
    tokio::time::timeout(Duration::from_secs(5), rx)
        .await
        .expect("with slots free the completion must be spawned again")
        .expect("completion future must run");
}

async fn insert_k8s_sandbox(pool: &PgPool, sandbox_id: SandboxId, lifecycle: &str) -> TestResult {
    insert_sandbox_managed_by(pool, sandbox_id, lifecycle, "k8s", None).await
}

/// Insert `sandbox_id` as a warm-pool adoption does, `paused` and `on_node`
/// with `node_id` (if any) as its active and target node, and move it to
/// `lifecycle`: `started` by a resume, or `restoring` by a suspend and then a
/// restore claim whose lease has already run out, as a cancelled request's
/// claim has once its lease expires.
///
/// On a Kubernetes row the suspend stamp stands in for the Kubernetes
/// suspend's claim and finalize, which need a running execution; it sets
/// only the lifecycle, so the row keeps the node columns it had before the
/// stamp, where the finalize would clear `active_node_id`.
async fn insert_sandbox_managed_by(
    pool: &PgPool,
    sandbox_id: SandboxId,
    lifecycle: &str,
    managed_by: &str,
    node_id: Option<NodeId>,
) -> TestResult {
    use pplx_space_sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};
    pplx_space_sandbox_store::insert_pooled(
        &mut *pool.acquire().await?,
        &pplx_space_sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: pplx_space_accounts::UserId::from_uuid(
                pplx_space_db_test_fixtures::SEED_USER_ID,
            ),
            org_id: pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            managed_by,
            template: "seed",
            content_hash: "hash-seed",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &std::collections::BTreeMap::new(),
            metadata: &pplx_space_sandbox_store::SandboxMetadata::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
            tenant_id: Default::default(),
        },
        node_id,
    )
    .await?;
    let moved = match lifecycle {
        "paused" => true,
        "started" => stamp_action_lifecycle(pool, sandbox_id, ActionStamp::Resume).await?,
        "restoring" => {
            if !stamp_action_lifecycle(pool, sandbox_id, ActionStamp::Suspend).await? {
                return Err("the paused row takes the suspend stamp".into());
            }
            let token = Uuid::now_v7();
            if managed_by == "k8s" {
                pplx_space_sandbox_store::restore_lease::claim_user_restore(
                    pool, sandbox_id, 0, token, 0, None,
                )
                .await?
                .is_some()
            } else {
                pplx_space_sandbox_store::direct::claim_restore_lease(pool, sandbox_id, 0, token)
                    .await?
                    .is_some()
            }
        }
        other => return Err(format!("no seed reaches {other}").into()),
    };
    if !moved {
        return Err(format!("the seeded row moves to {lifecycle}").into());
    }
    Ok(())
}

/// The active execution of `sandbox_id` at generation 1 as a claim records
/// it, `creating`, then its pod's IP as hydration records it, which moves it
/// to `running`.
async fn insert_running_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    pod_ip: &str,
) -> TestResult {
    insert_creating_execution(pool, sandbox_id).await?;
    if !pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
        pool,
        sandbox_id,
        1,
        None,
        Some(pod_ip),
    )
    .await?
    {
        return Err("the creating execution records its pod IP".into());
    }
    Ok(())
}

/// The sandbox's first execution, still `creating` with no pod IP, as a
/// claim records it.
async fn insert_creating_execution(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim(
        pool,
        sandbox_id,
        1,
        &format!("sandbox-{sandbox_id}"),
        "sandboxes",
    )
    .await?
    .ok_or("the sandbox has no execution yet")?;
    Ok(())
}

/// Register a Kubernetes worker node for the sandbox to be placed on: the
/// sandbox-scoped reconcile enqueue resolves its target from
/// `sandboxes.active_node_id`, and the queue rows carry a foreign key to
/// `nodes`.
async fn register_node(pool: &PgPool) -> TestResult<NodeId> {
    use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
    let node_id = NodeId::new();
    let name = format!("node-{node_id}");
    let uid = format!("uid-{node_id}");
    if !register_k8s_node(
        &mut *pool.acquire().await?,
        K8sNodeRegistration {
            node_id,
            name: &name,
            uid: &uid,
            role: pplx_space_node_model::NodeRole::Worker,
            address: Some("10.0.0.1"),
            state: "registered",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?
    {
        return Err(format!("node {node_id} registers").into());
    }
    Ok(node_id)
}

/// Whether `node_id` has a due sandbox desired-state ref queued for
/// `sandbox_id`. Claims the node's refs to read them.
async fn desired_state_ref_queued(
    pool: &PgPool,
    node_id: NodeId,
    sandbox_id: SandboxId,
) -> TestResult<bool> {
    let facet = pplx_space_state_reconciliation::ReconcileFacet::SandboxDesiredState.as_str();
    let element = sandbox_id.to_string();
    Ok(
        pplx_space_cluster_trigger_queue::ref_claims::claim_node_refs(
            pool,
            node_id,
            i64::from(i32::MAX),
            0,
            "wake-completion-test",
        )
        .await?
        .iter()
        .any(|queued| queued.facet == facet && queued.element.as_deref() == Some(element.as_str())),
    )
}

async fn lifecycle_of(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<String> {
    Ok(pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("the sandbox row exists")?
        .lifecycle)
}

/// End-to-end redrive over live Postgres: the execution starts
/// unroutable (the cancelled handler never hydrated it), the stubbed
/// hydration "repairs" it on the second poll, and the fenced CAS then
/// converges the row.
#[tokio::test(flavor = "current_thread")]
async fn redrive_waits_for_routability_then_completes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = SandboxId::new();
    insert_k8s_sandbox(pool, sandbox_id, "restoring").await?;
    insert_creating_execution(pool, sandbox_id).await?;

    let attempts = Arc::new(AtomicUsize::new(0));
    let hydrate = {
        let attempts = Arc::clone(&attempts);
        let pool = pool.clone();
        move || {
            let attempts = Arc::clone(&attempts);
            let pool = pool.clone();
            async move {
                if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    // First poll: the pod is not routable yet.
                    return Ok(false);
                }
                // Second poll: "hydration" lands the pod metadata, the
                // way hydrate_restored_execution would.
                let recorded =
                    pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
                        &pool,
                        sandbox_id,
                        1,
                        None,
                        Some("10.90.0.20"),
                    )
                    .await
                    .map_err(|err| err.to_string())?;
                if !recorded {
                    return Err("the execution takes its pod IP".to_owned());
                }
                Ok(true)
            }
        }
    };

    let outcome = redrive_wake_completion(
        &Db::from(pool.clone()),
        sandbox_id,
        WakeCompletionAction::Wake,
        Duration::from_secs(10),
        Duration::from_millis(20),
        REDRIVE_HYDRATE_BUDGET,
        hydrate,
    )
    .await;
    assert_eq!(outcome, WakeCompletionRedriveOutcome::Completed);
    assert_eq!(lifecycle_of(pool, sandbox_id).await?, "started");
    Ok(())
}

/// The fence: hydration claims routable but the execution was replaced
/// underneath (unroutable at flip time) — the CAS must claim nothing and
/// the redrive must eventually abandon, leaving `restoring` for the
/// sweeper rather than manufacturing started-without-routability. A Direct
/// (`'space'`) row has no Kubernetes execution and no routability contract,
/// so the CAS converges it.
#[tokio::test(flavor = "current_thread")]
async fn redrive_cas_refuses_unroutable_execution_at_flip_time() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for (managed_by, expected_outcome, expected_lifecycle) in [
        ("k8s", WakeCompletionRedriveOutcome::Abandoned, "restoring"),
        ("space", WakeCompletionRedriveOutcome::Completed, "started"),
    ] {
        let sandbox_id = SandboxId::new();
        insert_sandbox_managed_by(pool, sandbox_id, "restoring", managed_by, None).await?;
        if managed_by == "k8s" {
            insert_creating_execution(pool, sandbox_id).await?;
        }

        // A hydration stub that lies (stale answer): claims routable while
        // the DB execution stays creating/no-IP.
        let outcome = redrive_wake_completion(
            &Db::from(pool.clone()),
            sandbox_id,
            WakeCompletionAction::Wake,
            Duration::from_millis(200),
            Duration::from_millis(20),
            REDRIVE_HYDRATE_BUDGET,
            || async { Ok(true) },
        )
        .await;
        assert_eq!(outcome, expected_outcome, "{managed_by}");
        assert_eq!(
            lifecycle_of(pool, sandbox_id).await?,
            expected_lifecycle,
            "{managed_by}: the fenced CAS must never assert started without a routable \
             execution on Kubernetes"
        );
    }
    Ok(())
}

/// The CAS re-checks `restoring` at flip time, not only the loop's read: a
/// row another actor moved to `deleting` while hydration was in flight must
/// keep that lifecycle even though hydration answered routable, and the
/// redrive then observes the move and resolves.
#[tokio::test(flavor = "current_thread")]
async fn redrive_cas_refuses_a_row_that_left_restoring_during_hydration() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = SandboxId::new();
    insert_k8s_sandbox(pool, sandbox_id, "restoring").await?;
    insert_running_execution(pool, sandbox_id, "10.90.0.23").await?;

    let hydrate = {
        let pool = pool.clone();
        move || {
            let pool = pool.clone();
            async move {
                let mut tx = pool.begin().await.map_err(|err| err.to_string())?;
                pplx_space_sandbox_store::delete::mark_deleting(&mut *tx, sandbox_id)
                    .await
                    .map_err(|err| err.to_string())?;
                tx.commit().await.map_err(|err| err.to_string())?;
                if lifecycle_of(&pool, sandbox_id)
                    .await
                    .map_err(|err| err.to_string())?
                    != "deleting"
                {
                    return Err("the row is marked deleting".to_owned());
                }
                Ok(true)
            }
        }
    };

    let outcome = redrive_wake_completion(
        &Db::from(pool.clone()),
        sandbox_id,
        WakeCompletionAction::Wake,
        Duration::from_secs(30),
        Duration::from_millis(20),
        REDRIVE_HYDRATE_BUDGET,
        hydrate,
    )
    .await;
    assert_eq!(outcome, WakeCompletionRedriveOutcome::AlreadyResolved);
    assert_eq!(lifecycle_of(pool, sandbox_id).await?, "deleting");
    Ok(())
}

/// A `restoring` row with no restore lease at all, as a drain evacuation's
/// restore claim leaves it (`restore_lease::claim_evacuation_restore` writes
/// no lease), completes: a wake that took that restore over and was
/// cancelled leaves it to the redrive, and the fenced CAS accepts a NULL
/// lease as well as an expired one.
#[tokio::test(flavor = "current_thread")]
async fn redrive_completes_a_restoring_row_with_no_restore_lease() -> TestResult {
    use pplx_space_sandbox_model::SandboxLifecycle;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = SandboxId::new();
    let node_id = register_node(pool).await?;
    // Adopted onto the node, which a forced v1 drain then evacuates: the
    // evacuation claims and commits the suspend, then claims the restore.
    insert_sandbox_managed_by(pool, sandbox_id, "paused", "k8s", Some(node_id)).await?;
    if !pplx_space_node_registration_store::drain_write::update_drain_columns(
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
    .await?
    {
        return Err("the node takes the forced drain".into());
    }
    if !pplx_space_sandbox_store::drain::claim_evacuation_suspend(
        pool,
        sandbox_id,
        node_id,
        SandboxLifecycle::Paused,
    )
    .await?
    {
        return Err("the evacuation claims the paused row's suspend".into());
    }
    pplx_space_sandbox_store::drain::commit_evacuation_suspend(pool, sandbox_id).await?;
    pplx_space_sandbox_store::restore_lease::claim_evacuation_restore(
        pool,
        sandbox_id,
        60,
        60,
        Some(SandboxLifecycle::Paused),
    )
    .await?
    .ok_or("the evacuation claims the suspended row's restore")?;
    insert_running_execution(pool, sandbox_id, "10.90.0.24").await?;

    let outcome = redrive_wake_completion(
        &Db::from(pool.clone()),
        sandbox_id,
        WakeCompletionAction::Wake,
        Duration::from_secs(5),
        Duration::from_millis(20),
        REDRIVE_HYDRATE_BUDGET,
        || async { Ok(true) },
    )
    .await;
    assert_eq!(outcome, WakeCompletionRedriveOutcome::Completed);
    assert_eq!(lifecycle_of(pool, sandbox_id).await?, "started");
    Ok(())
}

/// Lease parity with the other `restoring -> started` writers: an
/// unexpired restore lease means a restore attempt (most likely a client
/// retry that fired after our caller hung up) is actively driving the
/// row and will finalize it itself. The redrive must not converge under
/// it — same invariant the sweeper's converge CAS and
/// `begin_restore_lifecycle` enforce — and must converge once the lease
/// expires with nothing driving the row.
#[tokio::test(flavor = "current_thread")]
async fn redrive_cas_respects_unexpired_restore_lease() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = SandboxId::new();
    insert_k8s_sandbox(pool, sandbox_id, "restoring").await?;
    insert_running_execution(pool, sandbox_id, "10.90.0.22").await?;
    let lease_token = Uuid::now_v7();
    pplx_space_sandbox_store::restore_lease::claim_markerless_restoring_lease(
        pool,
        sandbox_id,
        60 * 60,
        lease_token,
        0,
    )
    .await?
    .ok_or("the restoring row, its lease run out, takes the lease")?;

    let outcome = redrive_wake_completion(
        &Db::from(pool.clone()),
        sandbox_id,
        WakeCompletionAction::Wake,
        Duration::from_millis(200),
        Duration::from_millis(20),
        REDRIVE_HYDRATE_BUDGET,
        || async { Ok(true) },
    )
    .await;
    assert_eq!(
        outcome,
        WakeCompletionRedriveOutcome::Abandoned,
        "an unexpired lease means another attempt owns the row; the redrive must not converge under it"
    );
    assert_eq!(lifecycle_of(pool, sandbox_id).await?, "restoring");

    // End the lease: nothing is driving the row any more, so the
    // redrive converges.
    pplx_space_sandbox_store::restore_lease::release_user_restore_lease(
        pool,
        sandbox_id,
        lease_token,
    )
    .await?;
    let outcome = redrive_wake_completion(
        &Db::from(pool.clone()),
        sandbox_id,
        WakeCompletionAction::Wake,
        Duration::from_secs(5),
        Duration::from_millis(20),
        REDRIVE_HYDRATE_BUDGET,
        || async { Ok(true) },
    )
    .await;
    assert_eq!(outcome, WakeCompletionRedriveOutcome::Completed);
    assert_eq!(lifecycle_of(pool, sandbox_id).await?, "started");
    Ok(())
}

/// A row another actor already finished (or moved) resolves immediately
/// without any write.
#[tokio::test(flavor = "current_thread")]
async fn redrive_backs_off_when_row_already_resolved() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = SandboxId::new();
    insert_k8s_sandbox(pool, sandbox_id, "started").await?;
    insert_running_execution(pool, sandbox_id, "10.90.0.21").await?;

    let outcome = redrive_wake_completion(
        &Db::from(pool.clone()),
        sandbox_id,
        WakeCompletionAction::Wake,
        Duration::from_secs(5),
        Duration::from_millis(20),
        REDRIVE_HYDRATE_BUDGET,
        || async { panic!("hydration must not run for a non-restoring row") },
    )
    .await;
    assert_eq!(outcome, WakeCompletionRedriveOutcome::AlreadyResolved);
    assert_eq!(lifecycle_of(pool, sandbox_id).await?, "started");
    Ok(())
}

/// The budget must be a hard bound on the whole redrive future, not just
/// a check between awaits: a hydration (or query) that never resolves —
/// a blocked row lock, a wedged apiserver connection — must not hold a
/// redrive slot indefinitely and starve every later cancellation into
/// shedding.
///
/// The hydration grace is scaled down with the budget and the poll
/// interval: what this pins is that the bound exists and is derived from
/// the three timing inputs, not the wall-clock size of production's
/// per-attempt probe budget. The outer `timeout` is the fallback that
/// turns a missing bound into a failure rather than a hung test.
#[tokio::test(flavor = "current_thread")]
async fn redrive_hard_bounds_a_never_resolving_hydration() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = SandboxId::new();
    insert_k8s_sandbox(pool, sandbox_id, "restoring").await?;
    insert_creating_execution(pool, sandbox_id).await?;

    let started = std::time::Instant::now();
    let outcome = tokio::time::timeout(
        Duration::from_secs(30),
        redrive_wake_completion(
            &Db::from(pool.clone()),
            sandbox_id,
            WakeCompletionAction::Wake,
            Duration::from_millis(200),
            Duration::from_millis(20),
            Duration::from_millis(200),
            || async {
                // A hydration that never resolves: the deadline check
                // between awaits can never run.
                std::future::pending::<Result<bool, String>>().await
            },
        ),
    )
    .await
    .expect("the redrive must return within its hard bound, not hang forever");
    assert_eq!(outcome, WakeCompletionRedriveOutcome::Abandoned);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "hard bound must fire near budget + one-await grace (took {:?})",
        started.elapsed()
    );
    Ok(())
}

/// Suspension resets durable open port exposures to `apply_state =
/// pending`; the normal wake completion re-enqueues their reconciliation
/// after the lifecycle CAS. The redrive must do the same when it
/// completes the row itself — otherwise a cancelled restore becomes
/// `started` with its durable ports unapplied.
#[tokio::test(flavor = "current_thread")]
async fn redrive_completion_enqueues_pending_open_port_exposures() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = SandboxId::new();
    let node_id = register_node(pool).await?;
    insert_sandbox_managed_by(pool, sandbox_id, "restoring", "k8s", Some(node_id)).await?;
    insert_running_execution(pool, sandbox_id, "10.90.0.30").await?;
    pplx_space_sandbox_store::port_exposures::upsert_open(
        pool, sandbox_id, "tcp", 8080, "public", "user",
    )
    .await?;

    let outcome = redrive_wake_completion(
        &Db::from(pool.clone()),
        sandbox_id,
        WakeCompletionAction::Wake,
        Duration::from_secs(5),
        Duration::from_millis(20),
        REDRIVE_HYDRATE_BUDGET,
        || async { Ok(true) },
    )
    .await;
    assert_eq!(outcome, WakeCompletionRedriveOutcome::Completed);
    let enqueued = desired_state_ref_queued(pool, node_id, sandbox_id).await?;
    assert!(
        enqueued,
        "a completed redrive must enqueue the sandbox desired-state \
         reconciliation so pending open exposures are re-applied"
    );
    Ok(())
}

/// Same requirement when another actor (published-state convergence, a
/// client retry) lands the started flip and the redrive merely observes
/// it — the devbox-validated path.
#[tokio::test(flavor = "current_thread")]
async fn redrive_observed_started_enqueues_pending_open_port_exposures() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = SandboxId::new();
    let node_id = register_node(pool).await?;
    insert_sandbox_managed_by(pool, sandbox_id, "started", "k8s", Some(node_id)).await?;
    insert_running_execution(pool, sandbox_id, "10.90.0.31").await?;
    pplx_space_sandbox_store::port_exposures::upsert_open(
        pool, sandbox_id, "tcp", 8080, "public", "user",
    )
    .await?;

    let outcome = redrive_wake_completion(
        &Db::from(pool.clone()),
        sandbox_id,
        WakeCompletionAction::Wake,
        Duration::from_secs(5),
        Duration::from_millis(20),
        REDRIVE_HYDRATE_BUDGET,
        || async { panic!("hydration must not run for a non-restoring row") },
    )
    .await;
    assert_eq!(outcome, WakeCompletionRedriveOutcome::AlreadyResolved);
    let enqueued = desired_state_ref_queued(pool, node_id, sandbox_id).await?;
    assert!(
        enqueued,
        "observing a started row must also enqueue exposure reconciliation — \
         the converging actor (e.g. published-state) does not"
    );
    Ok(())
}

/// A deleted sandbox row must terminate the redrive immediately — not
/// hold a redrive slot polling until the budget elapses. A concurrent
/// delete is another actor resolving the row, exactly like a concurrent
/// completion.
#[tokio::test(flavor = "current_thread")]
async fn redrive_terminates_immediately_when_row_is_deleted() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // Never inserted: the row is gone (deleted mid-redrive in prod terms).
    let sandbox_id = SandboxId::new();

    let started = std::time::Instant::now();
    let outcome = redrive_wake_completion(
        &Db::from(pool.clone()),
        sandbox_id,
        WakeCompletionAction::Wake,
        Duration::from_secs(30),
        Duration::from_millis(20),
        REDRIVE_HYDRATE_BUDGET,
        || async { panic!("hydration must not run for a deleted row") },
    )
    .await;
    assert_eq!(
        outcome,
        WakeCompletionRedriveOutcome::AlreadyResolved,
        "a missing row is terminal — nothing left to converge"
    );
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "the redrive must finish immediately on a deleted row, not sit \
         out its budget holding a slot (took {:?})",
        started.elapsed()
    );
    Ok(())
}
