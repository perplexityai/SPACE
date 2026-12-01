//! End-to-end coverage for the PATCH update path: an `UpdateSandboxRequest`
//! through `SandboxController::update`, into the sandbox store's
//! `update_desired_state`, and back out through the api's read path.
//!
//! Scope note: only the `metadata` branch is reachable here. The resources
//! branch calls `control_runtime_client` and drives the guest before it
//! persists, so it needs a live runtime or a substrate mock — its column
//! behaviour is covered at the store verb instead, and its vCPU allocation
//! across a cold restart in the `kubernetes` submodule, against a simulated
//! worker. `auto_lifecycle` and `network_policy` are untouched by this
//! migration and keep their own SQL.

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::{SandboxMetadata, SandboxMetadataValue};
use sqlx::PgPool;

use super::*;
use crate::models::User;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_feature_flags::{FeatureFlagClient, SPACE_API_TIMEOUT_LOCK_BYPASS_FLAG};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;

async fn insert_actor(pool: &PgPool) -> TestResult<User> {
    let org_id = OrgId::new();
    let user_id = UserId::new();
    pplx_space_accounts_store::organizations::create_organization(
        pool,
        pplx_space_accounts_store::NewOrganization {
            id: org_id,
            name: "Sandbox Update Test".to_string(),
            slug: format!("sandbox-update-{org_id}"),
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?;
    Ok(pplx_space_accounts_store::users::create_user(
        pool,
        pplx_space_accounts_store::NewUser {
            id: user_id,
            email: format!("sandbox-update-{user_id}@example.com"),
            password_hash: "unused".to_string(),
            display_name: "Sandbox Update Test".to_string(),
            org_id,
            role: pplx_space_accounts_store::UserRole::Member,
        },
    )
    .await?)
}

/// The update path's sandbox, `update-path` with 2 vCPU and 512 MiB unless
/// `resources` says otherwise, owned by `actor`.
fn update_path_create<'a>(
    id: SandboxId,
    actor: &User,
    managed_by: &'a str,
    resources: (i32, i32),
    policy: &'a AutoLifecyclePolicy,
) -> sandbox_store::SandboxCreate<'a> {
    static ENV: std::collections::BTreeMap<String, String> = std::collections::BTreeMap::new();
    static METADATA: SandboxMetadata = SandboxMetadata::new();
    let (vcpu, memory_mib) = resources;
    sandbox_store::SandboxCreate {
        id,
        name: Some("update-path"),
        user_id: actor.id,
        org_id: actor.org_id,
        managed_by,
        template: "seed",
        content_hash: "hash-seed",
        vcpu: Some(vcpu),
        memory_mib: Some(memory_mib),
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

/// Insert the update path's Kubernetes sandbox as a warm-pool adoption does,
/// `paused` and `on_node` with `node` (if any) as its active and target node,
/// and resume it to `started`.
async fn seed_started(
    pool: &PgPool,
    actor: &User,
    node: Option<pplx_space_accounts::NodeId>,
    resources: (i32, i32),
) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sandbox_store::insert_pooled(
        &mut *pool.acquire().await?,
        &update_path_create(
            id,
            actor,
            "k8s",
            resources,
            &AutoLifecyclePolicy::disabled(),
        ),
        node,
    )
    .await?;
    if !sandbox_store::action_stamp::stamp_action_lifecycle(
        pool,
        id,
        sandbox_store::action_stamp::ActionStamp::Resume,
    )
    .await?
    {
        return Err("the paused row takes the resume stamp".into());
    }
    Ok(id)
}

/// Seed a `started` Kubernetes sandbox whose pod was torn down, so it is
/// unplaced, and return it as the controller sees it.
async fn seed_sandbox(pool: &PgPool, actor: &User) -> TestResult<Sandbox> {
    let id = seed_started(pool, actor, None, (2, 512)).await?;
    if !sandbox_store::pod_tracking::unplace_after_pod_teardown(&mut *pool.acquire().await?, id)
        .await?
    {
        return Err("the started row is unplaced after its pod teardown".into());
    }
    Ok(fetch_sandbox(pool, id)
        .await?
        .expect("seeded sandbox must be readable"))
}

fn metadata_request(metadata: Option<SandboxMetadata>) -> UpdateSandboxRequest {
    UpdateSandboxRequest {
        metadata,
        vcpu: None,
        memory_mib: None,
        pids_max: None,
        auto_lifecycle: None,
        network_policy: None,
    }
}

#[cfg(feature = "kubernetes")]
mod kubernetes;

// Runtime tests seed their Direct route and simulated worker explicitly.
fn direct_sandbox_controller(pool: &PgPool) -> SandboxController {
    SandboxController::new(crate::controllers::substrate::Substrate::from_direct(
        crate::controllers::substrate::direct::DirectSubstrate::new(pool.clone()),
    ))
}

/// Seeds a sandbox in `lifecycle` with `policy` stored. With a worker, the row
/// is a placed Direct sandbox with route identity and execution generation 7,
/// running on that simulated worker. Without one, a Direct row `started`,
/// `paused` or `stopped` is adopted onto a Direct node of its own (no
/// Direct writer leaves those lifecycles with no node: a start or resume
/// places the row, and a stop keeps its node), and any other row is an
/// unplaced row on `managed_by`, inserted `creating` as a create does.
async fn seed_timeout_sandbox(
    pool: &PgPool,
    actor: &User,
    lifecycle: &str,
    policy: &AutoLifecyclePolicy,
    managed_by: pplx_space_node_model::SubstrateKind,
    running_on: Option<(
        pplx_space_accounts::NodeId,
        &pplx_space_node_api_sim::SimWorkerHarness,
    )>,
) -> TestResult<Sandbox> {
    let id = SandboxId::new();
    let create = update_path_create(id, actor, managed_by.as_str(), (2, 512), policy);
    let direct_on_node = managed_by == pplx_space_node_model::SubstrateKind::Space
        && matches!(lifecycle, "started" | "paused" | "stopped");
    let seeded = if let Some((node, _)) = running_on {
        sandbox_store::insert_pooled(&mut *pool.acquire().await?, &create, Some(node)).await?;
        "paused"
    } else if direct_on_node {
        let node = pplx_space_accounts::NodeId::new();
        pplx_space_node_registration_store::direct::registry::register_node(
            pool,
            node,
            &pplx_space_node_registration_store::direct::registry::RegistryNodeWrite {
                address: Some("10.0.0.2"),
                role: pplx_space_node_model::NodeRole::Worker,
                managed_by: pplx_space_node_model::NodeManagedBy::Space,
                state: Some("registered"),
                stamp_heartbeat: false,
            },
        )
        .await?;
        sandbox_store::insert_pooled(&mut *pool.acquire().await?, &create, Some(node)).await?;
        "paused"
    } else {
        sandbox_store::insert_unplaced(pool, &create, false, None, 0).await?;
        "creating"
    };
    use sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};
    let stamp = |stamp| stamp_action_lifecycle(pool, id, stamp);
    let moved = match (seeded, lifecycle) {
        (_, lifecycle) if lifecycle == seeded => true,
        ("creating", "created") => {
            sandbox_store::create::finalize_created(
                pool, id, "created", "unplaced", None, true, None,
            )
            .await?
        }
        ("creating" | "paused", "started") => stamp(ActionStamp::Resume).await?,
        ("paused", "stopped") => stamp(ActionStamp::Stop).await?,
        ("creating", "paused") => stamp(ActionStamp::Pause).await?,
        ("creating", "stopped") => stamp(ActionStamp::Stop).await?,
        ("creating", "suspended") if managed_by == pplx_space_node_model::SubstrateKind::Space => {
            stamp(ActionStamp::Suspend).await?
        }
        ("creating", "deleting") => {
            sandbox_store::delete::mark_deleting(&mut *pool.acquire().await?, id).await?;
            true
        }
        _ => {
            // Values no verb chain reaches on this row (transient values,
            // claims and give-ups whose writers also write leases, markers or
            // executions, and the tombstone) keep one raw lifecycle write.
            sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
                .bind(id)
                .bind(lifecycle)
                .execute(pool)
                .await?;
            true
        }
    };
    if !moved {
        return Err(format!("the seeded {seeded} row moves to {lifecycle}").into());
    }
    let sandbox = fetch_sandbox(pool, id)
        .await?
        .ok_or("seeded sandbox must be readable")?;
    if let Some((node, worker)) = running_on {
        let route = pplx_space_sandbox_model::SandboxRouteIdentity::try_new(
            sandbox.id,
            pplx_space_sandbox_model::RouteGeneration::new(7)?,
            node,
            pplx_space_node_model::NodeManagedBy::Space,
            pplx_space_sandbox_model::ExecutionGeneration::new(7)?,
            pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(uuid::Uuid::now_v7()),
            None,
        )?;
        if !pplx_space_direct_store::route_identities::accept_receipt(
            &mut *pool.acquire().await?,
            &route,
        )
        .await?
        {
            return Err("a sandbox with no stored route accepts its first".into());
        }
        let id = sandbox.id.to_string();
        worker.state().ensure_default_running(&id).await?;
        worker
            .state()
            .set_route_identity_provenance(&id, Some(7), Some(7), None)
            .await?;
        worker
            .state()
            .apply_access_deadline(&id, Some(1_900_000_000), None)
            .await?;
    }
    Ok(sandbox)
}

/// The sandbox's response row. A write to any `sandboxes` column bumps
/// `updated_at` (the `sandboxes_set_updated_at` trigger), except one that
/// changes only the idle-tracking columns it ignores, and the response row
/// carries `updated_at` and each of those.
async fn row_snapshot(pool: &PgPool, id: SandboxId) -> TestResult<serde_json::Value> {
    Ok(serde_json::to_value(
        fetch_sandbox(pool, id)
            .await?
            .ok_or("seeded sandbox missing")?,
    )?)
}

/// Runs one timeout update while another transaction holds the sandbox row
/// lock. Returns the result, whether the call waited on that lock, and the
/// lock decision the call recorded. The lock is held throughout, so a call
/// that finished never waited on it, and the observer stops there.
async fn timeout_update_under_row_lock(
    pool: &PgPool,
    controller: &SandboxController,
    sandbox: &Sandbox,
    timeout_secs: u32,
    expected: &AutoLifecyclePolicy,
    budget: Duration,
) -> TestResult<(
    Result<AccessIdleTimeoutOutcome, ControllerError>,
    bool,
    Vec<String>,
)> {
    let mut holder = pool.begin().await?;
    sqlx::query(sql!("SELECT id FROM sandboxes WHERE id = $1 FOR UPDATE"))
        .bind(sandbox.id)
        .execute(&mut *holder)
        .await?;
    let holder_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *holder)
        .await?;
    let mut observer = pool.acquire().await?;
    let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();
    let deadline = tokio::time::Instant::now() + budget;
    let finished = std::sync::atomic::AtomicBool::new(false);
    let (result, waited) = tokio::join!(
        async {
            let result = controller
                .set_access_idle_timeout(
                    &Db::from(pool.clone()),
                    sandbox,
                    timeout_secs,
                    prost_types::Timestamp {
                        seconds: 1_800_000_000,
                        nanos: 0,
                    },
                    deadline,
                    Some(expected),
                )
                .await;
            finished.store(true, std::sync::atomic::Ordering::Relaxed);
            result
        },
        async {
            while !finished.load(std::sync::atomic::Ordering::Relaxed)
                && tokio::time::Instant::now() < deadline
            {
                let waiting: bool = sqlx::query_scalar(sql!(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                     WHERE wait_event_type = 'Lock'
                       AND $1 = ANY(pg_blocking_pids(pid)))"
                ))
                .bind(holder_pid)
                .fetch_one(&mut *observer)
                .await?;
                if waiting {
                    return TestResult::Ok(true);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok(false)
        },
    );
    let decisions = capture
        .finish()
        .into_iter()
        .filter(|counter| counter.name == "sandbox.api.timeout_update.lock_decision")
        .flat_map(|counter| counter.tags)
        .collect();
    // Keep the lock until after the controller finishes, even on failure.
    holder.rollback().await?;
    Ok((result, waited?, decisions))
}

/// One simulated worker registered as a Direct node, an actor, and the
/// timeout lock-bypass flag in each state the rows below read.
struct TimeoutLockFixture {
    db: pplx_space_db_test_fixtures::TestDb,
    actor: User,
    enabled: FeatureFlagClient,
    disabled: FeatureFlagClient,
    absent: FeatureFlagClient,
    controller: SandboxController,
    policy: AutoLifecyclePolicy,
    node: pplx_space_accounts::NodeId,
    worker: pplx_space_node_api_sim::SimWorkerHarness,
}

async fn timeout_lock_fixture() -> TestResult<TimeoutLockFixture> {
    use pplx_space_node_model::SubstrateKind;
    // The lock holder, the lock-wait observer and the update each need a
    // connection.
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(3).await?;
    let actor = insert_actor(&db.pool).await?;
    let enabled =
        FeatureFlagClient::fixed_bools([(SPACE_API_TIMEOUT_LOCK_BYPASS_FLAG.key(), true)]);
    let disabled =
        FeatureFlagClient::fixed_bools([(SPACE_API_TIMEOUT_LOCK_BYPASS_FLAG.key(), false)]);
    let absent = FeatureFlagClient::disabled();
    let controller = direct_sandbox_controller(&db.pool).with_feature_flags(enabled.clone());
    let policy = crate::e2b::auto_lifecycle_policy(90, true, false);
    let node = pplx_space_accounts::NodeId::new();
    let worker = pplx_space_node_api_sim::SimWorkerHarness::builder(node.to_string())
        .with_internal_api()
        .start()
        .await?;
    pplx_space_node_registration_store::direct::registry::register_node(
        &db.pool,
        node,
        &pplx_space_node_registration_store::direct::registry::RegistryNodeWrite {
            address: Some("127.0.0.1"),
            role: pplx_space_node_model::NodeRole::Worker,
            managed_by: SubstrateKind::Space,
            state: Some("registered"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    pplx_space_direct_store::nodes::register(
        &db.pool,
        node,
        &pplx_space_direct_store::nodes::NodeDirectWrite {
            name: None,
            node_api_endpoint: worker.endpoint(),
            metadata: &serde_json::json!({}),
        },
    )
    .await?;
    Ok(TimeoutLockFixture {
        db,
        actor,
        enabled,
        disabled,
        absent,
        controller,
        policy,
        node,
        worker,
    })
}

#[rstest::rstest]
#[case::created("created", "skipped_absent")]
#[case::paused("paused", "skipped_absent")]
#[case::suspended("suspended", "skipped_absent")]
#[case::started("started", "skipped_present")]
#[tokio::test(flavor = "current_thread")]
async fn unchanged_timeout_does_not_wait_for_an_unrelated_row_lock(
    #[case] lifecycle: &str,
    #[case] decision: &str,
) -> TestResult {
    use pplx_space_node_model::SubstrateKind;
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let TimeoutLockFixture {
        db,
        actor,
        controller,
        policy,
        node,
        worker,
        ..
    } = timeout_lock_fixture().await?;
    let started = lifecycle == "started";
    let sandbox = seed_timeout_sandbox(
        &db.pool,
        &actor,
        lifecycle,
        &policy,
        SubstrateKind::Space,
        started.then_some((node, &worker)),
    )
    .await?;
    let before = row_snapshot(&db.pool, sandbox.id).await?;
    // Runtime requests encode whole seconds; keep their budget above one
    // second while the stored-only lock check uses 500ms.
    let budget = if started {
        Duration::from_secs(2)
    } else {
        Duration::from_millis(500)
    };
    let (result, waited, decisions) =
        timeout_update_under_row_lock(&db.pool, &controller, &sandbox, 90, &policy, budget).await?;
    assert!(
        result.is_ok() && !waited,
        "{lifecycle}: unchanged timeout must not wait for the row lock: {result:?}"
    );
    assert_eq!(decisions, [format!("decision:{decision}")], "{lifecycle}");
    assert_eq!(
        matches!(result?, AccessIdleTimeoutOutcome::Applied),
        started
    );
    let after = row_snapshot(&db.pool, sandbox.id).await?;
    assert_eq!(after, before);
    if started {
        let record = worker.state().get(&sandbox.id.to_string()).await?;
        assert_eq!(
            record.access_extended_until, None,
            "ResetPolicy clears the floor"
        );
    }
    Ok(())
}

/// What an ineligible row carries. `Running` rows carry execution evidence;
/// the others carry none, and Direct proves nothing from missing evidence.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Seed {
    K8s,
    Direct,
    Running,
}

/// What an ineligible request asks, and with the gate in which state.
#[derive(Clone, Copy, Debug)]
enum Call {
    Unchanged,
    FlagOff,
    FlagAbsent,
    Changed,
    Conflicting,
}

/// Ineligible requests retain locking even with unchanged intent. Gate
/// rollback and missing configuration must also restore that behavior.
#[rstest::rstest]
#[case::flag_off("created", Seed::K8s, Call::FlagOff, "locked_flag_off")]
#[case::flag_absent("created", Seed::K8s, Call::FlagAbsent, "locked_flag_off")]
#[case::changed("created", Seed::K8s, Call::Changed, "locked_policy_changed")]
#[case::conflicting("created", Seed::K8s, Call::Conflicting, "locked_expected_mismatch")]
#[case::started_k8s("started", Seed::K8s, Call::Unchanged, "locked_presence_unknown")]
#[case::started_direct("started", Seed::Direct, Call::Unchanged, "locked_presence_unknown")]
#[case::running_changed("started", Seed::Running, Call::Changed, "locked_policy_changed")]
#[case::running_conflicting(
    "started",
    Seed::Running,
    Call::Conflicting,
    "locked_expected_mismatch"
)]
#[case::restoring_running("restoring", Seed::Running, Call::Unchanged, "locked_presence_unknown")]
#[case::creating("creating", Seed::K8s, Call::Unchanged, "locked_presence_unknown")]
#[case::starting("starting", Seed::K8s, Call::Unchanged, "locked_presence_unknown")]
#[case::restoring("restoring", Seed::K8s, Call::Unchanged, "locked_presence_unknown")]
#[case::resuming("resuming", Seed::K8s, Call::Unchanged, "locked_presence_unknown")]
#[case::pausing("pausing", Seed::K8s, Call::Unchanged, "locked_presence_unknown")]
#[case::suspending("suspending", Seed::K8s, Call::Unchanged, "locked_presence_unknown")]
#[case::checkpointing("checkpointing", Seed::K8s, Call::Unchanged, "locked_presence_unknown")]
#[case::stopping("stopping", Seed::K8s, Call::Unchanged, "locked_presence_unknown")]
#[case::stopped("stopped", Seed::K8s, Call::Unchanged, "locked_presence_unknown")]
#[case::deleting("deleting", Seed::K8s, Call::Unchanged, "locked_presence_unknown")]
#[case::quarantined("quarantined", Seed::K8s, Call::Unchanged, "locked_presence_unknown")]
#[case::failed("failed", Seed::K8s, Call::Unchanged, "locked_presence_unknown")]
#[case::deleted("deleted", Seed::K8s, Call::Unchanged, "locked_presence_unknown")]
#[tokio::test(flavor = "current_thread")]
async fn an_ineligible_timeout_update_waits_for_the_row_lock(
    #[case] lifecycle: &str,
    #[case] seed: Seed,
    #[case] call: Call,
    #[case] decision: &str,
) -> TestResult {
    use pplx_space_node_model::SubstrateKind;
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let fixture = timeout_lock_fixture().await?;
    let TimeoutLockFixture {
        db,
        actor,
        policy,
        node,
        worker,
        ..
    } = &fixture;
    let conflicting = crate::e2b::auto_lifecycle_policy(120, true, false);
    let case = format!("{lifecycle} {seed:?} {call:?}");
    let flags = match call {
        Call::FlagOff => &fixture.disabled,
        Call::FlagAbsent => &fixture.absent,
        Call::Unchanged | Call::Changed | Call::Conflicting => &fixture.enabled,
    };
    let (timeout, expected) = match call {
        Call::Changed => (120, policy),
        Call::Conflicting => (90, &conflicting),
        Call::Unchanged | Call::FlagOff | Call::FlagAbsent => (90, policy),
    };
    let controller = fixture.controller.clone().with_feature_flags(flags.clone());
    let sandbox = seed_timeout_sandbox(
        &db.pool,
        actor,
        lifecycle,
        policy,
        if seed == Seed::K8s {
            SubstrateKind::Kubernetes
        } else {
            SubstrateKind::Space
        },
        (seed == Seed::Running).then_some((*node, worker)),
    )
    .await?;
    let ownership = pplx_space_sandbox_store::auto_lifecycle_execution(&db.pool, sandbox.id)
        .await?
        .ok_or("seeded sandbox missing")?;
    assert_eq!(ownership.proves_no_execution(), seed == Seed::K8s, "{case}");
    let (result, waited, decisions) = timeout_update_under_row_lock(
        &db.pool,
        &controller,
        &sandbox,
        timeout,
        expected,
        // Long enough for the observer to see the update block on the row lock
        // when every case of this test starts at once on a loaded runner.
        Duration::from_millis(500),
    )
    .await?;
    let error = match result {
        Ok(outcome) => {
            return Err(format!(
                "{case}: ineligible timeout must still wait for the row lock, got {outcome:?}"
            )
            .into());
        }
        Err(error) => error,
    };
    assert!(waited, "{case}: never waited on the row lock: {error}");
    assert_eq!(error.status().as_u16(), 503, "{case}");
    assert!(
        error
            .to_string()
            .contains("sandbox deadline update expired"),
        "{case}: {error}"
    );
    assert_eq!(decisions, [format!("decision:{decision}")], "{case}");
    if seed == Seed::Running {
        let record = worker.state().get(&sandbox.id.to_string()).await?;
        assert_eq!(
            record.access_extended_until,
            Some(1_900_000_000),
            "{case}: the worker must not be reached"
        );
    }
    Ok(())
}

/// The whole path: request in, row written, and the value visible through
/// the api's own read. Every metadata value variant is exercised, because
/// the document is an untagged enum and this is the layer where a number or
/// boolean would silently become a string.
#[tokio::test(flavor = "current_thread")]
async fn update_persists_metadata_and_reads_it_back() -> TestResult {
    let db = pg_test_db().await?;
    let actor = insert_actor(&db.pool).await?;
    let sandbox = seed_sandbox(&db.pool, &actor).await?;
    let controller = direct_sandbox_controller(&db.pool);

    let metadata: SandboxMetadata = [
        (
            "team".to_string(),
            SandboxMetadataValue::String("core".to_string()),
        ),
        ("retries".to_string(), SandboxMetadataValue::Number(3)),
        ("pinned".to_string(), SandboxMetadataValue::Bool(true)),
    ]
    .into_iter()
    .collect();

    let generation = controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(Some(metadata.clone())),
            None,
        )
        .await?;
    assert!(
        generation.is_none(),
        "a metadata-only patch must not touch the network policy generation"
    );

    let reread = fetch_sandbox(&db.pool, sandbox.id)
        .await?
        .expect("sandbox still present");
    assert_eq!(reread.metadata, metadata);
    // The patch names metadata only; the seeded resources must not move.
    assert_eq!(reread.vcpu, Some(2));
    assert_eq!(reread.memory_mib, Some(512));
    Ok(())
}

/// An empty request writes nothing at all — no branch of `update` runs.
#[tokio::test(flavor = "current_thread")]
async fn update_with_no_fields_leaves_the_row_alone() -> TestResult {
    let db = pg_test_db().await?;
    let actor = insert_actor(&db.pool).await?;
    let sandbox = seed_sandbox(&db.pool, &actor).await?;
    let controller = direct_sandbox_controller(&db.pool);

    let before = fetch_sandbox(&db.pool, sandbox.id).await?.expect("present");
    controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(None),
            None,
        )
        .await?;

    let after = fetch_sandbox(&db.pool, sandbox.id).await?.expect("present");
    assert_eq!(after.metadata, before.metadata);
    assert_eq!(after.vcpu, before.vcpu);
    assert_eq!(after.memory_mib, before.memory_mib);
    assert_eq!(
        after.updated_at, before.updated_at,
        "a request with no fields must not stamp updated_at"
    );
    Ok(())
}

/// The `updated_at` behaviour change, asserted at the layer callers see.
/// The replaced inline SQL wrote `updated_at = NOW()`, which made
/// `sandboxes_set_updated_at` return early and stamp the row even when the
/// document was identical. Leaving the column to the trigger means an
/// idempotent PATCH no longer moves it, while a real edit still does.
#[tokio::test(flavor = "current_thread")]
async fn update_metadata_bumps_updated_at_only_on_a_real_change() -> TestResult {
    let db = pg_test_db().await?;
    let actor = insert_actor(&db.pool).await?;
    let sandbox = seed_sandbox(&db.pool, &actor).await?;
    let controller = direct_sandbox_controller(&db.pool);

    let metadata: SandboxMetadata = [(
        "team".to_string(),
        SandboxMetadataValue::String("core".to_string()),
    )]
    .into_iter()
    .collect();

    controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(Some(metadata.clone())),
            None,
        )
        .await?;
    let first = fetch_sandbox(&db.pool, sandbox.id).await?.expect("present");

    // Same document again.
    controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(Some(metadata)),
            None,
        )
        .await?;
    let repeated = fetch_sandbox(&db.pool, sandbox.id).await?.expect("present");
    assert_eq!(
        repeated.updated_at, first.updated_at,
        "an idempotent PATCH must not bump updated_at"
    );

    // A genuine edit.
    let changed: SandboxMetadata = [(
        "team".to_string(),
        SandboxMetadataValue::String("platform".to_string()),
    )]
    .into_iter()
    .collect();
    controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(Some(changed)),
            None,
        )
        .await?;
    let edited = fetch_sandbox(&db.pool, sandbox.id).await?.expect("present");
    assert!(
        edited.updated_at > first.updated_at,
        "a real change must bump updated_at"
    );
    Ok(())
}

/// Metadata replaces wholesale rather than merging, and an empty document is
/// a value a caller can actually write.
#[tokio::test(flavor = "current_thread")]
async fn update_metadata_replaces_the_whole_document() -> TestResult {
    let db = pg_test_db().await?;
    let actor = insert_actor(&db.pool).await?;
    let sandbox = seed_sandbox(&db.pool, &actor).await?;
    let controller = direct_sandbox_controller(&db.pool);

    let seeded: SandboxMetadata = [
        (
            "team".to_string(),
            SandboxMetadataValue::String("core".to_string()),
        ),
        (
            "env".to_string(),
            SandboxMetadataValue::String("prod".to_string()),
        ),
    ]
    .into_iter()
    .collect();
    controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(Some(seeded)),
            None,
        )
        .await?;

    let replacement: SandboxMetadata = [(
        "team".to_string(),
        SandboxMetadataValue::String("platform".to_string()),
    )]
    .into_iter()
    .collect();
    controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(Some(replacement.clone())),
            None,
        )
        .await?;
    let after = fetch_sandbox(&db.pool, sandbox.id).await?.expect("present");
    assert_eq!(
        after.metadata, replacement,
        "the patch replaces the document; `env` must be gone, not merged"
    );

    controller
        .update(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox.id,
            metadata_request(Some(SandboxMetadata::new())),
            None,
        )
        .await?;
    let cleared = fetch_sandbox(&db.pool, sandbox.id).await?.expect("present");
    assert!(cleared.metadata.is_empty());
    Ok(())
}
