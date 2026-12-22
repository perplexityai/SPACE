//! Creates and a live update through the sandbox controller on the Direct
//! substrate that reach a simulated worker: the shapes each create path boots,
//! the activating client a create records, and the CPU allocation a live
//! update keeps across a cold restart.

use std::time::Duration;

use pplx_space_db_test_fixtures::{SEED_ORG_ID, try_pg_test_db_with_max_connections};
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_node_api_sim::{SandboxRecord, SimState, SimWorkerHarness};
use pplx_space_node_execution_inventory_store::{
    self as execution_inventory, RuntimeGuest, RuntimeInstallation, RuntimeStateFormat,
};

use super::*;
use crate::controllers::substrate::direct::DirectSubstrate;
use crate::controllers::substrate::{
    ActivationClient, ActivationClientAttribution, ActivationOptions, RecoveryCharge,
    RetireExecutionRequest, RetireFence, RetireStopRoute, Substrate, SubstrateAdapter,
};

/// The state format version the worker reports and its builds carry.
const STATE_FORMAT_VERSION: &str = "9.0.0";

/// A ready Direct worker backed by the simulator, which a create through the
/// sandbox controller can place on: registered as the Direct node registry
/// registers one, reporting a Firecracker runtime, and caching the template
/// builds a test publishes on it. The server stops when this is dropped.
struct DirectWorker {
    node_id: NodeId,
    /// The simulator's sandboxes, which the worker's RPCs read and write.
    state: SimState,
    _server: SimWorkerHarness,
}

impl DirectWorker {
    /// Start the simulator and register it as a ready Direct worker with a
    /// healthy status and Firecracker `1.15.1` with `firecracker-snapshot` at
    /// [`STATE_FORMAT_VERSION`]. Callers must have entered
    /// `enter_sim_worker_process` first: the clients that reach the
    /// worker require credentials even in process.
    async fn start(pool: &PgPool) -> TestResult<Self> {
        let node_id = NodeId::new();
        let server = SimWorkerHarness::builder(node_id.to_string())
            .with_internal_api()
            .start()
            .await?;
        pplx_space_direct_coordinator::create_node(
            &Db::from(pool.clone()),
            &pplx_space_direct_coordinator::DirectNodeRegistration {
                node_id,
                name: None,
                address: Some("127.0.0.1"),
                node_api_endpoint: server.endpoint(),
                role: NodeRole::Worker,
                managed_by: SubstrateKind::Space,
                state: None,
                metadata: &serde_json::json!({}),
                stamp_heartbeat: false,
            },
        )
        .await?;
        publish_ready_status(pool, node_id).await?;
        insert_firecracker_runtime(pool, node_id).await?;
        Ok(Self {
            node_id,
            state: server.state().clone(),
            _server: server,
        })
    }

    /// The worker publishes `template`'s Firecracker build at `content_hash`
    /// with a base snapshot, inserting a generic `template` owned by the
    /// seeded organization unless one of that name exists.
    async fn publish_template_build(
        &self,
        pool: &PgPool,
        template: &str,
        content_hash: &str,
    ) -> TestResult {
        pplx_space_template_store::templates::insert_if_absent(
            pool,
            pplx_space_template_store::templates::NewTemplate {
                id: TemplateId::new(),
                name: template,
                description: None,
                org_id: Some(OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID)),
                visibility: TemplateVisibility::Generic,
                network_policy: &NetworkPolicyV1::deny_all(),
                desired_state: TemplateDesiredState::Present,
            },
        )
        .await?;
        let accepted = pplx_space_node_template_inventory_store::upsert_published_templates(
            pool,
            self.node_id,
            &serde_json::json!([{
                "template_name": template,
                "content_hash": content_hash,
                "runtime": "fc",
                "arch": "aarch64",
                "has_base_snapshot": true,
                "vcpu": 1,
                "memory_mib": 512,
                "guest_os": "linux",
                "state_format_name": "firecracker-snapshot",
                "state_format_version": STATE_FORMAT_VERSION,
                "pool_current": 0,
                "execution_metadata": null,
            }]),
        )
        .await?;
        if accepted.len() != 1 {
            return Err(format!("{template} at {content_hash} was not accepted").into());
        }
        Ok(())
    }
}

/// `node_id` publishes a ready, healthy status.
async fn publish_ready_status(pool: &PgPool, node_id: NodeId) -> TestResult {
    pplx_space_node_status_store::upsert_from_publish(
        pool,
        &pplx_space_node_status_store::NodeStatusPublication {
            node_id,
            reported_window_secs: Some(Duration::from_secs(60 * 60).as_secs_f64()),
            scheduling_status: Some("ready"),
            scheduling_reason: None,
            network_slots_ready: None,
            network_pool_min_ready: None,
            network_slots_degraded: None,
            network_slots_quarantined: None,
            network_slots_total: None,
            network_slots_leased: None,
            network_pool_max_slots: None,
            // A node-ctl status is what makes the snapshot healthy.
            node_ctl: Some(&serde_json::json!({})),
            stamps_sandbox_inventory_pruned_at: false,
            local_backup_inventory_reported_at:
                pplx_space_node_status_store::LocalBackupReportedAt::Preserve,
            execution_inventory_status: None,
            execution_policy: None,
            default_window_secs: Duration::from_secs(60 * 60).as_secs_f64(),
            environment_refs: pplx_space_node_status_store::EnvironmentRefsWrite::Clear,
        },
    )
    .await?;
    Ok(())
}

/// `node_id`'s execution inventory: Firecracker `1.15.1` with a Linux aarch64
/// guest and `firecracker-snapshot` at [`STATE_FORMAT_VERSION`].
async fn insert_firecracker_runtime(pool: &PgPool, node_id: NodeId) -> TestResult {
    let installations = [RuntimeInstallation {
        runtime: "fc".to_owned(),
        runtime_version: "1.15.1".to_owned(),
        guests: vec![RuntimeGuest {
            guest_os: "linux".to_owned(),
            guest_arch: "aarch64".to_owned(),
        }],
        state_formats: vec![RuntimeStateFormat {
            state_format_name: "firecracker-snapshot".to_owned(),
            state_format_version: STATE_FORMAT_VERSION.to_owned(),
            can_create: true,
            can_load: true,
        }],
    }];
    let mut tx = pool.begin().await?;
    execution_inventory::insert_runtime_installations(&mut *tx, node_id, &installations).await?;
    execution_inventory::insert_runtime_guests(&mut *tx, node_id, &installations).await?;
    execution_inventory::upsert_runtime_state_formats(&mut *tx, node_id, &installations).await?;
    tx.commit().await?;
    Ok(())
}

/// A Direct controller over one worker that has `seed` cached, so a create
/// the controller lets through reaches the worker.
struct DirectCreateFixture {
    db: TestDb,
    controller: SandboxController,
    actor: User,
    worker: DirectWorker,
}

async fn direct_create_fixture() -> TestResult<Option<DirectCreateFixture>> {
    direct_create_fixture_with(ActivationClientAttribution::Disabled).await
}

async fn direct_create_fixture_with(
    attribution: ActivationClientAttribution,
) -> TestResult<Option<DirectCreateFixture>> {
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(None);
    };
    let worker = DirectWorker::start(&db.pool).await?;
    worker
        .publish_template_build(&db.pool, "seed", "hash-seed")
        .await?;
    let release_id = register_release(&db.pool, "seed", "hash-seed", None, None).await?;
    insert_template_release_tag(&db.pool, release_id, "seed", "latest").await?;
    let actor =
        pplx_space_accounts_store::users::get_user(&db.pool, UserId::from_uuid(SEED_USER_ID))
            .await?
            .ok_or("the baseline seeds its root user")?;
    let controller = SandboxController::new(Substrate::from_direct(
        DirectSubstrate::new(db.pool.clone()).with_activation_client_attribution(attribution),
    ));
    Ok(Some(DirectCreateFixture {
        db,
        controller,
        actor,
        worker,
    }))
}

/// A create that takes Direct's one-shot path: it waits for readiness and
/// boots cold.
fn one_shot_create_request() -> TestResult<crate::models::CreateSandboxRequest> {
    Ok(crate::models::CreateSandboxRequest {
        name: None,
        template: Some("seed:latest".parse()?),
        runtime: Some("fc".to_string()),
        boot_mode: Some("cold".to_string()),
        env: Default::default(),
        metadata: Default::default(),
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
        file_changes: None,
        auto_lifecycle: None,
        wait_until_ready: true,
        command_ready_wait: None,
        network_policy: None,
        guest_config: None,
        node_pool: None,
        gpu_count: None,
        gpu_queue_name: None,
        gpu_priority_class: None,
    })
}

impl DirectCreateFixture {
    async fn create(
        &self,
        request: &crate::models::CreateSandboxRequest,
    ) -> Result<crate::models::SandboxResponse, ControllerError> {
        self.create_as(request, ActivationClient::Native).await
    }

    async fn create_as(
        &self,
        request: &crate::models::CreateSandboxRequest,
        activating_client: ActivationClient,
    ) -> Result<crate::models::SandboxResponse, ControllerError> {
        self.controller
            .create(
                &Db::from(self.db.pool.clone()),
                &self.actor,
                request,
                crate::metrics::sandbox::api::SandboxApiMetricIdentity::native("create"),
                crate::controllers::sandbox::FederatedSandboxCreateContext::new(
                    None,
                    None,
                    pplx_space_tenant::Tenant::Unset,
                ),
                activating_client,
            )
            .await
    }
}

/// A create records its activating client on the row it inserts: an ECW
/// caller's id, or `native` for a native call. The insert is shared by both
/// substrates. With attribution off, nothing is recorded.
#[rstest::rstest]
#[case::on(ActivationClientAttribution::Enabled)]
#[case::off(ActivationClientAttribution::Disabled)]
#[tokio::test(flavor = "current_thread")]
async fn a_create_records_its_activating_client(
    #[case] attribution: ActivationClientAttribution,
) -> TestResult {
    use pplx_space_accounts::ClientId;

    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(fixture) = direct_create_fixture_with(attribution).await? else {
        return Ok(());
    };
    for (activating_client, expected) in [
        (
            ActivationClient::Client(ClientId::parse("creator")?),
            "creator",
        ),
        (ActivationClient::Native, "native"),
    ] {
        let response = fixture
            .create_as(&one_shot_create_request()?, activating_client)
            .await?;

        let record = pplx_space_sandbox_store::attribute_runtime::activating_client(
            &fixture.db.pool,
            response.id,
        )
        .await?
        .expect("created sandbox row");
        assert_eq!(
            record.as_ref().map(ClientId::as_str),
            (attribution == ActivationClientAttribution::Enabled).then_some(expected),
            "{attribution:?}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn one_shot_direct_create_boots_a_default_shape_on_the_worker() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(fixture) = direct_create_fixture().await? else {
        return Ok(());
    };

    let response = fixture.create(&one_shot_create_request()?).await?;

    assert_eq!(response.lifecycle.as_deref(), Some("started"));
    fixture.worker.state.get(&response.id.to_string()).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn ready_direct_create_boots_custom_shapes_on_the_worker() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(fixture) = direct_create_fixture().await? else {
        return Ok(());
    };
    for boot_mode in [None, Some("cold")] {
        for (vcpu, memory_mib) in [(Some(4), None), (None, Some(2048)), (Some(4), Some(2048))] {
            let mut request = one_shot_create_request()?;
            request.boot_mode = boot_mode.map(str::to_owned);
            request.vcpu = vcpu;
            request.memory_mib = memory_mib;

            let response = fixture.create(&request).await?;

            assert_eq!(response.lifecycle.as_deref(), Some("started"));
            assert_eq!(
                fixture
                    .worker
                    .state
                    .get(&response.id.to_string())
                    .await?
                    .status,
                "running"
            );
            let record = sandbox_record(&fixture.db.pool, response.id).await?;
            let stored = (record.vcpu, record.memory_mib);
            assert_eq!(
                stored,
                (vcpu.map(|v| v as i32), memory_mib.map(|v| v as i32))
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn two_call_direct_create_boots_a_custom_shape_on_the_worker() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(fixture) = direct_create_fixture().await? else {
        return Ok(());
    };
    // The shape the native create operation sends (`controller_create_request`):
    // no boot mode and a custom shape, so the create and start are two calls.
    let mut request = one_shot_create_request()?;
    request.boot_mode = None;
    request.vcpu = Some(4);
    request.memory_mib = Some(2048);

    let response = fixture.create(&request).await?;

    fixture.worker.state.get(&response.id.to_string()).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn one_shot_direct_create_accepts_a_custom_disk() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(fixture) = direct_create_fixture().await? else {
        return Ok(());
    };
    // One-shot create forwards disk size (`rootfs_size_mb`).
    let mut request = one_shot_create_request()?;
    request.disk_mib = Some(4096);

    let response = fixture.create(&request).await?;

    fixture.worker.state.get(&response.id.to_string()).await?;
    Ok(())
}

/// Insert `sandbox_id` as a Direct create of the seeded user's `seed` build
/// at `hash-seed` with `vcpu` does, completed on `node_id`: the create
/// records its placement, then finalizes the row `started` and `on_node`.
async fn insert_started_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    vcpu: Option<i32>,
) -> TestResult {
    pplx_space_sandbox_store::create::insert_unplaced(
        pool,
        &pplx_space_sandbox_store::create::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: SubstrateKind::Space.as_str(),
            template: "seed",
            content_hash: "hash-seed",
            vcpu,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: Default::default(),
            env: &std::collections::BTreeMap::new(),
            metadata: &std::collections::BTreeMap::new(),
            auto_lifecycle: &AutoLifecyclePolicy::default(),
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    pplx_space_sandbox_store::create::record_created_placement(pool, sandbox_id, node_id).await?;
    if !pplx_space_sandbox_store::create::finalize_created(
        pool,
        sandbox_id,
        "started",
        "on_node",
        Some(node_id),
        true,
        None,
    )
    .await?
    {
        return Err(format!("create of {sandbox_id} was not finalized").into());
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn connect_resume_reports_applied_receipt() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let worker = DirectWorker::start(&db.pool).await?;
    let id = SandboxId::new();
    insert_started_sandbox(&db.pool, id, worker.node_id, Some(8)).await?;
    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, id)
        .await?
        .unwrap();
    let mut record = SandboxRecord::new_creating(
        id.to_string(),
        "seed".into(),
        "fc".into(),
        "root".into(),
        None,
        false,
    );
    record.status = "paused".into();
    record.execution_generation = sandbox.active_execution_generation;
    worker.state.insert_new(record).await?;
    let controller = SandboxController::new(Substrate::from_direct(DirectSubstrate::new(
        db.pool.clone(),
    )));
    let (_guard, events) = capture_applied_receipt(&worker.state, "resume_completed");
    controller
        .connect_wake(
            &Db::from(db.pool.clone()),
            &sandbox,
            SandboxApiMetricIdentity::native("connect"),
            Some(pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Paused),
            ActivationClient::Native,
            std::time::Instant::now(),
        )
        .await?;
    assert_applied_receipt(events);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_restore_reports_applied_receipt_not_snapshot_topology() -> TestResult {
    use pplx_space_sandbox_store::ingest::{SuspendedFinalizationCandidate, finalize_suspended};
    use pplx_space_snapshot_model::{SnapshotId, SnapshotKind, SnapshotState};

    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let source = DirectWorker::start(pool).await?;
    let worker = DirectWorker::start(pool).await?;
    let id = SandboxId::new();
    insert_started_sandbox(pool, id, source.node_id, Some(8)).await?;
    finalize_suspended(
        &mut *pool.acquire().await?,
        &[SuspendedFinalizationCandidate {
            sandbox_id: id,
            clear_marker: false,
            published_artifact: None,
            published_execution_identity: None,
        }],
    )
    .await?;
    let snapshot_id = SnapshotId::new();
    let snapshot = pplx_space_snapshot_store::NewSnapshot::new(
        snapshot_id,
        id,
        SnapshotKind::Full,
        SnapshotState::Creating,
        OrgId::from_uuid(SEED_ORG_ID),
        pplx_space_artifact_model::ExactStorageUri::parse(
            "s3://bucket/snapshots/restore?region=us-east-1",
        )?,
    )
    .with_source_node_id(Some(source.node_id))
    .with_resources(Some(8), Some(4096))
    .with_execution_metadata(serde_json::from_value(serde_json::json!({
        "runtime": {"kind":"fc", "version":"1.15.1"},
        "guest": {"os":"linux","architecture":"aarch64"},
        "state_format": {"format":"firecracker-snapshot","version":STATE_FORMAT_VERSION},
        "components": [],
    }))?);
    crate::test_support::insert_snapshot(pool, &snapshot).await?;
    pplx_space_snapshot_store::upload::finalize_attempt(
        pool,
        snapshot_id,
        SnapshotState::Ready,
        None,
        None,
    )
    .await?;
    let controller =
        SandboxController::new(Substrate::from_direct(DirectSubstrate::new(pool.clone())));
    let sandbox = crate::controllers::sandbox::fetch_sandbox(pool, id)
        .await?
        .unwrap();
    let (_guard, events) = capture_applied_receipt(&worker.state, "restore_completed");
    controller
        .action(
            &Db::from(pool.clone()),
            id,
            Some(&sandbox),
            SandboxApiMetricIdentity::native("restore"),
            crate::controllers::sandbox::lifecycle::SandboxAction::Restore,
            None,
            ActivationClient::Native,
        )
        .await?;
    assert_applied_receipt(events);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn live_cpu_update_preserves_allocation_across_cold_restart() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox_id = SandboxId::new();
    let worker = DirectWorker::start(pool).await?;
    let mut record = SandboxRecord::new_creating(
        sandbox_id.to_string(),
        "seed".to_string(),
        "fc".to_string(),
        "root".to_string(),
        Some("hash-seed".to_string()),
        false,
    );
    record.status = "running".to_string();
    worker.state.insert_new(record).await?;
    insert_started_sandbox(pool, sandbox_id, worker.node_id, Some(8)).await?;
    let substrate = DirectSubstrate::new(pool.clone());
    let controller =
        SandboxController::new(Substrate::from_direct(DirectSubstrate::new(pool.clone())));
    for quota in [2, 8] {
        let sandbox = crate::controllers::sandbox::fetch_sandbox(pool, sandbox_id)
            .await?
            .expect("sandbox row");
        controller
            .update(
                &Db::from(pool.clone()),
                &sandbox,
                sandbox_id,
                crate::models::UpdateSandboxRequest {
                    metadata: None,
                    vcpu: Some(quota),
                    memory_mib: None,
                    pids_max: None,
                    auto_lifecycle: None,
                    network_policy: None,
                    guest_config: None,
                },
                None,
            )
            .await?;
        // The simulator supplies RPC completion; this test owns persistence,
        // not real cgroup enforcement, which the supervisor tests cover. This
        // test owns that a live update through the controller keeps the row's
        // allocation. That activation boots with that allocation is asserted
        // beside the adapter, in
        // `activation_cpu_is_the_stored_allocation_after_a_live_cpu_update`
        // (`crates/l40_api/substrate/direct/src/tests.rs`).
        assert_eq!(sandbox_record(pool, sandbox_id).await?.vcpu, Some(8));
        if quota == 2 {
            substrate
                .retire_execution(RetireExecutionRequest {
                    sandbox_id,
                    fence: RetireFence::Unobserved,
                    stop_route: RetireStopRoute::Execution,
                })
                .await?;
            substrate
                .start_execution(
                    crate::metrics::sandbox::api::SandboxApiMetricIdentity::native("start"),
                    sandbox_id,
                    ActivationOptions {
                        blocking: true,
                        ready_timeout: Duration::from_secs(5),
                    },
                    RecoveryCharge::exempt_for_tests(),
                )
                .await?;
        }
    }
    Ok(())
}
