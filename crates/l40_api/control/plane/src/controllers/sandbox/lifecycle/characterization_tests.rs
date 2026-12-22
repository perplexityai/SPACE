//! Characterization of the lifecycle controller's refusal outcomes: which
//! prior lifecycles the lifecycle writers in this module and in
//! `wake_completion` refuse, what `action` and `untracked_action` return when
//! they refuse, and what the `sandboxes` row looks like afterwards. The
//! completion CAS itself (`complete_wake_lifecycle`) is swept in
//! `wake_completion_postgres_tests`.
//!
//! Every case here runs against the direct substrate. The cases whose path
//! differs by substrate also run against the Kubernetes substrate in the
//! `kubernetes` submodule, whose doc names the three twins it renames; each
//! twin's doc says whether its outcome differs. That module also covers the
//! drain path's `reachable_runtime_client == None` refusal of stop and kill,
//! which only Kubernetes reaches.

use crate::metrics::sandbox::api::{SandboxApiMetricIdentity, WakeCompletionAction};
use axum::http::StatusCode;
use pplx_space_accounts::{NodeId, UserId};
use pplx_space_db_test_fixtures::pg_test_db_with_max_connections;
use pplx_space_node_api_sim::{SandboxRecord, SimState, SimWorkerHarness};
use pplx_space_node_model::{NodeDrainMode, NodeManagedBy, NodeRole};
use pplx_space_node_registration_store::direct::registry;
use pplx_space_node_registration_store::drain_write::{DrainColumnsUpdate, update_drain_columns};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::StoredSandboxLifecycle;
use pplx_space_sandbox_store::action_stamp::{ActionStamp, StartSubstrate};
use pplx_space_sandbox_store::test_support::{known_defects, stored_lifecycle_matrix};
use pplx_space_sandbox_teardown::direct::observed_publication::{
    DegradedObservedState, write_degraded_observed_states,
};
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::*;
use crate::controllers::sandbox::wake_completion::wake_completion_redrive;
use crate::public_sandbox_operations::ImplicitWakeActivity;
use crate::test_support::direct_substrate;

#[cfg(feature = "kubernetes")]
mod kubernetes;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Row {
    lifecycle: String,
    placement: String,
}

impl Row {
    fn new(lifecycle: &str, placement: &str) -> Self {
        Self {
            lifecycle: lifecycle.to_owned(),
            placement: placement.to_owned(),
        }
    }
}

/// Where a seeded row is placed.
#[derive(Debug, Clone, Copy)]
enum Placed {
    /// `unplaced` with no node: the row a create inserts.
    Nowhere,
    /// `unplaced` with the node as its active node: the row a create leaves
    /// between its substrate call and its finalize
    /// (`create::record_created_placement`).
    Recorded(NodeId),
    /// `on_node` on the node: the row a warm-pool adoption inserts
    /// (`create::insert_pooled`).
    OnNode(NodeId),
}

/// Seed `sandbox_id` in `lifecycle`, placed as `placed`, as the store's
/// writers leave such a row: a create inserts it `creating` (a warm-pool
/// adoption `paused` and `on_node`), the create's finalize writes `created`,
/// `delete::mark_deleting` writes `deleting`, and the post-action stamp that
/// ends in `started`, `paused`, `stopped` or `suspended` writes that. A
/// placed row carries the E2B auto-lifecycle policy. Any other lifecycle is a
/// sweep over the stored vocabulary, which [`write_swept_lifecycle`] writes
/// over the inserted row.
///
/// On a Kubernetes row the suspend stamp stands in for the Kubernetes
/// suspend's claim and finalize, which need a running execution; it sets
/// only the lifecycle, so the row keeps the node columns it had before the
/// stamp, where the finalize would clear `active_node_id`.
async fn seed_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    managed_by: &str,
    lifecycle: &str,
    placed: Placed,
) -> TestResult {
    let auto_lifecycle = match placed {
        Placed::Nowhere => pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
        Placed::Recorded(_) | Placed::OnNode(_) => {
            crate::e2b::auto_lifecycle_policy(60, true, true)
        }
    };
    let network_policy = serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
    let input = pplx_space_sandbox_store::SandboxCreate {
        id: sandbox_id,
        name: None,
        user_id: UserId::from_uuid(pplx_space_db_test_fixtures::SEED_USER_ID),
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
        auto_lifecycle: &auto_lifecycle,
        network_policy_override_json: Some(&network_policy),
        egress_profiles: &[],
        activating_client_id: None,
    };
    let inserted = match placed {
        Placed::OnNode(node_id) if lifecycle != "created" => {
            pplx_space_sandbox_store::create::insert_pooled(
                &mut *pool.acquire().await?,
                &input,
                Some(node_id),
            )
            .await?;
            "paused"
        }
        Placed::Nowhere | Placed::Recorded(_) | Placed::OnNode(_) => {
            pplx_space_sandbox_store::create::insert_unplaced(pool, &input, false, None, 0).await?;
            if let Placed::Recorded(node_id) = placed {
                pplx_space_sandbox_store::create::record_created_placement(
                    pool, sandbox_id, node_id,
                )
                .await?;
            }
            "creating"
        }
    };
    match lifecycle {
        _ if lifecycle == inserted => {}
        "created" => {
            let (placement, node_id) = match placed {
                Placed::Nowhere => ("unplaced", None),
                Placed::Recorded(node_id) => ("unplaced", Some(node_id)),
                Placed::OnNode(node_id) => ("on_node", Some(node_id)),
            };
            if !pplx_space_sandbox_store::create::finalize_created(
                pool, sandbox_id, "created", placement, node_id, true, None,
            )
            .await?
            {
                return Err(
                    format!("the creating row {sandbox_id} takes the create's finalize").into(),
                );
            }
        }
        "deleting" => {
            pplx_space_sandbox_store::delete::mark_deleting(
                &mut *pool.acquire().await?,
                sandbox_id,
            )
            .await?;
        }
        "started" | "paused" | "stopped" | "suspended" => {
            let stamp = match lifecycle {
                "started" => ActionStamp::Resume,
                "paused" => ActionStamp::Pause,
                "stopped" => ActionStamp::Stop,
                _ => ActionStamp::Suspend,
            };
            if !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
                pool, sandbox_id, stamp,
            )
            .await?
            {
                return Err(format!("the {inserted} row {sandbox_id} takes {stamp:?}").into());
            }
        }
        _ => write_swept_lifecycle(pool, sandbox_id, lifecycle).await?,
    }
    Ok(())
}

/// `sandbox_id`'s stored lifecycle; an error when it has no row.
async fn lifecycle_of(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<String> {
    Ok(pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("sandbox row exists")?
        .lifecycle)
}

/// Write a swept stored lifecycle over the inserted row. Sweeps only; a named
/// lifecycle goes through [`seed_sandbox`]'s verbs. A sweep seeds every value
/// the column can hold on otherwise identical rows: the transient values
/// (`starting`, `pausing`, `resuming`, `checkpointing`, `stopping`) and the
/// tombstone (on Direct the census prune writes it, but it also clears the
/// node columns and needs the node row these sweeps don't have), the values outside the
/// vocabulary, and the claims (`restoring`, `suspending`) and give-ups
/// (`failed`, `quarantined`) whose writers also write leases, markers,
/// executions or node state that would change what the sweep pins.
async fn write_swept_lifecycle(
    pool: &PgPool,
    sandbox_id: SandboxId,
    lifecycle: &str,
) -> TestResult {
    pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle(pool, sandbox_id, lifecycle).await?;
    Ok(())
}

/// Land `lifecycle` on the row while an action is in flight, as the writer
/// that leaves it there would: a node's report that the sandbox stopped
/// (`ingest::converge_published_stopped`), a delete's intent
/// (`delete::mark_deleting`), a node's quarantine hold
/// (`ingest::mark_published_quarantined`), on Kubernetes a node's report that
/// the runtime failed (`ingest::mark_published_failed`) and a suspend's claim
/// on the active running execution (`suspend::claim`), and on Direct a
/// suspend's stamp over a `started` or `paused` row. `node_id` is the row's active node, which the node reports
/// (`converge_published_stopped`, `mark_published_quarantined`,
/// `mark_published_failed`) re-check. A `stopped` row already reads
/// `stopped`, so nothing lands on it. Any other lifecycle is written by
/// [`write_landed_lifecycle`].
async fn land_lifecycle(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    lifecycle: &str,
) -> TestResult {
    use pplx_space_node_model::SubstrateKind;
    let record = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("sandbox row exists")?;
    let id = sandbox_id.as_uuid();
    let suspendable = matches!(record.lifecycle.as_str(), "started" | "paused");
    let landed = match lifecycle {
        "stopped" if record.lifecycle == "stopped" => true,
        "stopped" => {
            pplx_space_sandbox_store::ingest::converge_published_stopped(
                pool,
                node_id,
                serde_json::json!([{ "sandbox_id": id, "published_lifecycle": "stopped" }]),
            )
            .await?;
            true
        }
        "deleting" => {
            pplx_space_sandbox_store::delete::mark_deleting(
                &mut *pool.acquire().await?,
                sandbox_id,
            )
            .await?;
            true
        }
        "quarantined" => {
            pplx_space_sandbox_store::ingest::mark_published_quarantined(
                pool,
                node_id,
                serde_json::json!([{ "sandbox_id": id, "from_lifecycle": record.lifecycle }]),
            )
            .await?;
            true
        }
        "failed" if record.managed_by == SubstrateKind::Kubernetes => {
            pplx_space_sandbox_store::ingest::mark_published_failed(
                pool,
                node_id,
                serde_json::json!([{ "sandbox_id": id, "published_lifecycle": "failed" }]),
            )
            .await?;
            true
        }
        "suspended" if record.managed_by == SubstrateKind::Space && suspendable => {
            pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
                pool,
                sandbox_id,
                ActionStamp::Suspend,
            )
            .await?
        }
        "suspending" if record.managed_by == SubstrateKind::Kubernetes && suspendable => {
            let execution = pplx_space_sandbox_store::debug_reads::executions(pool, sandbox_id)
                .await?
                .into_iter()
                .find(|execution| execution.active && execution.state == "running")
                .ok_or("the suspend claims the active running execution")?;
            pplx_space_sandbox_store::suspend::claim(
                pool,
                sandbox_id,
                pplx_space_sandbox_model::ExecutionGeneration::new(execution.generation)?,
                execution
                    .pod_uid
                    .as_ref()
                    .ok_or("the running execution tracks its pod")?,
                record.lifecycle.parse()?,
            )
            .await?
        }
        _ => {
            write_landed_lifecycle(pool, sandbox_id, lifecycle).await?;
            true
        }
    };
    if !landed || lifecycle_of(pool, sandbox_id).await? != lifecycle {
        return Err(format!("{lifecycle} did not land on sandbox {sandbox_id}").into());
    }
    Ok(())
}

/// Write a lifecycle a concurrent writer lands while an action is in flight
/// where that writer's own verb can't run here:
///
/// * `failed` on Direct over a row that isn't transient: the
///   transient-lifecycle sweeper's command-ready reap fails a `started` row
///   only while its `command_ready_pending` marker is set, which these rows
///   don't carry, and nothing fails a Direct `paused`, `suspended` or
///   `stopped` row. The landing stays because the stamps' in-flight guard
///   and the wake's completion CAS handle a `failed` row;
/// * `restoring` over rows its writers' guards refuse (a restore claim takes
///   only a `suspended` row);
/// * `suspended` over `stopped`, which the suspend stamp refuses; on
///   Kubernetes a suspend's finalize writes `suspended`, and it needs a
///   claimed running execution these landings don't have. No Direct writer
///   moves a `stopped` row to `suspended`; the landing stays because the
///   start's stamp handles a `suspended` row;
/// * `stopping`, which only older releases wrote;
/// * the tombstone: on Direct the census prune writes it, but it also clears
///   the row's node columns, and an action that then re-reads the row finds
///   no worker and fails where the landing test expects it to report
///   success; on Kubernetes nothing writes it.
async fn write_landed_lifecycle(
    pool: &PgPool,
    sandbox_id: SandboxId,
    lifecycle: &str,
) -> TestResult {
    pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle(pool, sandbox_id, lifecycle).await?;
    Ok(())
}

async fn row(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Option<Row>> {
    Ok(pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .map(|record| Row {
            lifecycle: record.lifecycle,
            placement: record.placement,
        }))
}

async fn tracked(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Sandbox> {
    Ok(crate::controllers::sandbox::fetch_sandbox(pool, sandbox_id)
        .await?
        .expect("sandbox row exists"))
}

fn direct_controller(pool: &PgPool) -> SandboxController {
    SandboxController::new(direct_substrate(pool))
}

/// Cluster admission enabled over an empty direct inventory: every charged
/// activation is refused with a 429, so a refusal that is *not* a 429 proves
/// the refusing check ran before admission.
fn controller_with_empty_cluster_admission(pool: &PgPool) -> SandboxController {
    let admission = crate::cluster_admission::ClusterSandboxAdmission::with_config(
        direct_substrate(pool),
        crate::test_support::enabled_config(),
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    );
    SandboxController::with_cluster_admission(direct_substrate(pool), admission)
}

fn identity(action: SandboxAction) -> SandboxApiMetricIdentity {
    SandboxApiMetricIdentity::native(action.as_str())
}

async fn run_action(
    controller: &SandboxController,
    pool: &PgPool,
    sandbox_id: SandboxId,
    sandbox: Option<&Sandbox>,
    action: SandboxAction,
    activation: Option<SandboxActivationRequest>,
) -> Result<serde_json::Value, ControllerError> {
    controller
        .action(
            &Db::from(pool.clone()),
            sandbox_id,
            sandbox,
            identity(action),
            action,
            activation,
            crate::controllers::substrate::ActivationClient::Native,
        )
        .await
}

/// A registered direct worker backed by the in-process simulator. Callers
/// must have entered `enter_sim_worker_process` first.
async fn start_sim_worker(pool: &PgPool) -> TestResult<(SimWorkerHarness, NodeId)> {
    let node_id = NodeId::new();
    let harness = SimWorkerHarness::builder(node_id.to_string())
        .with_internal_api()
        .start()
        .await?;
    register_direct_worker(pool, node_id, harness.endpoint()).await?;
    Ok((harness, node_id))
}

async fn register_direct_worker(pool: &PgPool, node_id: NodeId, endpoint: &str) -> TestResult {
    register_worker_node(pool, node_id, "127.0.0.1", "ready").await?;
    pplx_space_direct_store::nodes::register(
        pool,
        node_id,
        &pplx_space_direct_store::nodes::NodeDirectWrite {
            name: None,
            node_api_endpoint: endpoint,
            metadata: &serde_json::json!({}),
        },
    )
    .await?;
    Ok(())
}

async fn register_worker_node(
    pool: &PgPool,
    node_id: NodeId,
    address: &str,
    state: &str,
) -> TestResult {
    registry::register_node(
        pool,
        node_id,
        &registry::RegistryNodeWrite {
            address: Some(address),
            role: NodeRole::Worker,
            managed_by: NodeManagedBy::Space,
            state: Some(state),
            stamp_heartbeat: false,
        },
    )
    .await?;
    Ok(())
}

async fn insert_resident(state: &SimState, sandbox_id: SandboxId, status: &str) -> TestResult {
    let mut record = SandboxRecord::new_creating(
        sandbox_id.to_string(),
        "seed".to_owned(),
        "fc".to_owned(),
        "root".to_owned(),
        Some("hash-seed".to_owned()),
        false,
    )
    .with_route_identity_provenance(1, 1, Some(NodeManagedBy::Space));
    record.status = status.to_owned();
    state.insert_new(record).await?;
    Ok(())
}

async fn set_drain_phase(pool: &PgPool, node_id: NodeId, phase: &'static str) -> TestResult {
    let written = update_drain_columns(
        pool,
        node_id,
        DrainColumnsUpdate {
            phase: Some(phase),
            set_started_at: false,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: Some(NodeDrainMode::Forced),
        },
    )
    .await?;
    if !written {
        return Err(format!("node {node_id} has no row to drain").into());
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// `action` refusal arms that return before any substrate call.
// ---------------------------------------------------------------------------

/// Wake (explicit or implicit) of a teardown or terminal lifecycle is a 409
/// naming the lifecycle. It is refused before cluster admission, so it is
/// never a 429 even with an exhausted limiter, and it writes nothing. Every
/// other stored lifecycle passes the entry guard and is refused later (by the
/// empty cluster's admission, or by the substrate for a restore-shaped wake)
/// with something other than a 409.
///
/// The entry guard is deliberately narrower than the completion CAS
/// (`complete_wake_lifecycle`): `suspending` passes here and the CAS defers
/// to it (as it does to `suspended` on Kubernetes); on direct, `suspended` is
/// the restore baseline the CAS advances from.
#[tokio::test(flavor = "current_thread")]
async fn wake_refuses_teardown_and_terminal_lifecycles_before_admission() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let pool = &db.pool;
    let controller = controller_with_empty_cluster_admission(pool);

    let stored = StoredSandboxLifecycle::all().iter().map(|stored| {
        let refused = match stored {
            StoredSandboxLifecycle::Live(
                SandboxLifecycle::Stopping
                | SandboxLifecycle::Stopped
                | SandboxLifecycle::Deleting
                | SandboxLifecycle::Quarantined
                | SandboxLifecycle::Failed,
            )
            | StoredSandboxLifecycle::Deleted => true,
            StoredSandboxLifecycle::Live(
                SandboxLifecycle::Created
                | SandboxLifecycle::Creating
                | SandboxLifecycle::Starting
                | SandboxLifecycle::Started
                | SandboxLifecycle::Restoring
                | SandboxLifecycle::Pausing
                | SandboxLifecycle::Paused
                | SandboxLifecycle::Resuming
                | SandboxLifecycle::Checkpointing
                | SandboxLifecycle::Suspending
                | SandboxLifecycle::Suspended,
            ) => false,
        };
        (stored.as_str(), refused)
    });
    for (lifecycle, refused) in stored {
        for action in [
            SandboxAction::Wake,
            SandboxAction::ImplicitWake(ExecutionActivityKind::Access),
        ] {
            let sandbox_id = SandboxId::new();
            seed_sandbox(pool, sandbox_id, "space", lifecycle, Placed::Nowhere).await?;
            let sandbox = tracked(pool, sandbox_id).await?;

            let error = run_action(&controller, pool, sandbox_id, Some(&sandbox), action, None)
                .await
                .expect_err("the empty cluster admits no wake");

            if refused {
                assert_eq!(
                    error.status(),
                    StatusCode::CONFLICT,
                    "{action:?} on {lifecycle}"
                );
                assert_eq!(
                    error.to_string(),
                    format!("sandbox cannot be woken while lifecycle is {lifecycle}"),
                );
                assert_eq!(
                    row(pool, sandbox_id).await?,
                    Some(Row::new(lifecycle, "unplaced"))
                );
            } else {
                assert_ne!(
                    error.status(),
                    StatusCode::CONFLICT,
                    "{action:?} on {lifecycle} passes the entry guard: {error}"
                );
            }
        }
    }
    Ok(())
}

/// The internal access-path labels are not lifecycle verbs: `action` answers
/// 400 for them, and `untracked_action` additionally refuses the DB-only
/// snapshot-policy verbs, which need a tracked row to update.
#[tokio::test(flavor = "current_thread")]
async fn non_lifecycle_actions_are_bad_requests_and_write_nothing() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    // Direct is only a placeholder here: this test never reaches the substrate.
    let controller = direct_controller(pool);
    let internal_labels = [
        SandboxAction::Stats,
        SandboxAction::OpenPort,
        SandboxAction::Rollback,
        SandboxAction::Spaced,
        SandboxAction::Update,
    ];

    for action in internal_labels {
        // No lifecycle action writes `created` (an activation rollback does,
        // `quarantine::converge_activation_rollback`), so any write by the
        // action under test is visible.
        let sandbox_id = SandboxId::new();
        seed_sandbox(pool, sandbox_id, "space", "created", Placed::Nowhere).await?;
        let sandbox = tracked(pool, sandbox_id).await?;

        let error = run_action(&controller, pool, sandbox_id, Some(&sandbox), action, None)
            .await
            .expect_err("internal labels are not lifecycle actions");

        assert_eq!(error.status(), StatusCode::BAD_REQUEST, "{action:?}");
        assert_eq!(error.to_string(), format!("Unknown action: {action}"));
        assert_eq!(
            row(pool, sandbox_id).await?,
            Some(Row::new("created", "unplaced")),
            "{action:?}"
        );
    }

    for action in internal_labels.into_iter().chain([
        SandboxAction::EnableSnapshots,
        SandboxAction::DisableSnapshots,
    ]) {
        let sandbox_id = SandboxId::new();

        let error = run_action(&controller, pool, sandbox_id, None, action, None)
            .await
            .expect_err("untracked sandboxes accept only runtime actions");

        assert_eq!(error.status(), StatusCode::BAD_REQUEST, "{action:?}");
        assert_eq!(error.to_string(), format!("Unknown action: {action}"));
    }
    Ok(())
}

/// Placement-affecting actions and the in-place `pause` / `checkpoint` are
/// refused with a 409 while the resolved node drains, before any substrate
/// call, and leave the row as it was.
#[tokio::test(flavor = "current_thread")]
async fn drain_gated_actions_conflict_and_leave_the_row() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let pool = &db.pool;
    // Direct is only a placeholder here: this test never reaches the substrate.
    let controller = direct_controller(pool);
    let node_id = NodeId::new();
    register_worker_node(pool, node_id, "10.0.0.1", "registered").await?;
    set_drain_phase(pool, node_id, "draining").await?;

    for (action, lifecycle) in [
        (SandboxAction::Start, "stopped"),
        (SandboxAction::Wake, "paused"),
        (
            SandboxAction::ImplicitWake(ExecutionActivityKind::Access),
            "paused",
        ),
        (SandboxAction::Resume, "paused"),
        (SandboxAction::Restore, "suspended"),
        (SandboxAction::Pause, "started"),
        (SandboxAction::Checkpoint, "started"),
    ] {
        let sandbox_id = SandboxId::new();
        seed_sandbox(
            pool,
            sandbox_id,
            "space",
            lifecycle,
            Placed::OnNode(node_id),
        )
        .await?;
        let sandbox = tracked(pool, sandbox_id).await?;

        let error = run_action(&controller, pool, sandbox_id, Some(&sandbox), action, None)
            .await
            .expect_err("a draining node refuses placement and in-place snapshot work");

        assert_eq!(error.status(), StatusCode::CONFLICT, "{action:?}");
        assert!(
            error.to_string().contains("draining"),
            "{action:?}: {error}"
        );
        assert_eq!(
            row(pool, sandbox_id).await?,
            Some(Row::new(lifecycle, "on_node")),
            "{action:?}"
        );
    }
    Ok(())
}

/// When the substrate cannot reach a worker, every runtime action fails as
/// unavailable and none of them writes the lifecycle it would have reached.
#[tokio::test(flavor = "current_thread")]
async fn unreachable_runtime_fails_actions_without_writing_lifecycle() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let pool = &db.pool;
    let controller = direct_controller(pool);

    for (action, lifecycle) in [
        (SandboxAction::Start, "stopped"),
        (SandboxAction::Wake, "paused"),
        (SandboxAction::Suspend, "started"),
        (SandboxAction::Stop, "started"),
        (SandboxAction::Kill, "started"),
        (SandboxAction::Pause, "started"),
        (SandboxAction::Resume, "paused"),
        (SandboxAction::Checkpoint, "started"),
    ] {
        let sandbox_id = SandboxId::new();
        seed_sandbox(pool, sandbox_id, "space", lifecycle, Placed::Nowhere).await?;
        let sandbox = tracked(pool, sandbox_id).await?;

        let error = run_action(&controller, pool, sandbox_id, Some(&sandbox), action, None)
            .await
            .expect_err("no worker is assigned");

        assert_eq!(
            error.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{action:?}: {error}"
        );
        assert_eq!(
            row(pool, sandbox_id).await?,
            Some(Row::new(lifecycle, "unplaced")),
            "{action:?}"
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// `action` completion writes, against a simulated direct worker.
// ---------------------------------------------------------------------------

/// The wake handler maps the completion CAS to its response. The row is
/// moved after the handler read it, which is the race the CAS exists for:
/// a teardown or terminal lifecycle is a 500 that keeps that lifecycle. A
/// Direct suspend writes no `suspending` claim, so a newer claim's silent
/// success is the Kubernetes test's.
///
/// A wake from `suspended` is a worker-local restore that reserves a Direct
/// route generation before calling the node (refusing a landed `deleting` row
/// with a 409) and otherwise leaves the row `suspended` for the CAS to advance.
#[rstest::rstest]
#[tokio::test(flavor = "current_thread")]
async fn wake_completion_outcome_maps_to_the_wake_response(
    #[values("paused", "suspended")] prior: &str,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;

    for moved_to in [
        None,
        Some("stopping"),
        Some("stopped"),
        Some("deleting"),
        Some("quarantined"),
        Some("failed"),
    ] {
        let sandbox_id = SandboxId::new();
        seed_sandbox(pool, sandbox_id, "space", prior, Placed::OnNode(node_id)).await?;
        if prior == "suspended" {
            insert_resident(worker.state(), sandbox_id, "running").await?;
            worker
                .state()
                .suspend_to_shared_dir(&sandbox_id.to_string())
                .await?;
        } else {
            insert_resident(worker.state(), sandbox_id, prior).await?;
        }
        let sandbox = tracked(pool, sandbox_id).await?;
        if let Some(lifecycle) = moved_to {
            land_lifecycle(pool, sandbox_id, node_id, lifecycle).await?;
        }

        let result = run_action(
            &controller,
            pool,
            sandbox_id,
            Some(&sandbox),
            SandboxAction::Wake,
            None,
        )
        .await;

        let ok_body = serde_json::json!({
            "ok": true,
            "action": "wake",
            "sandbox_id": sandbox_id.to_string(),
        });
        match (prior, moved_to) {
            (_, None) => {
                assert_eq!(result?, ok_body, "woken from {prior}");
                assert_eq!(
                    row(pool, sandbox_id).await?,
                    Some(Row::new("started", "on_node")),
                    "woken from {prior}"
                );
            }
            ("suspended", Some("deleting")) => {
                let st = result.expect_err("restore refuses deleting").status();
                let ws = worker.state().get(&sandbox_id.to_string()).await?.status;
                assert_eq!((st, ws.as_str()), (StatusCode::CONFLICT, prior));
                assert_eq!(
                    row(pool, sandbox_id).await?,
                    Some(Row::new("deleting", "on_node"))
                );
            }
            (_, Some(lifecycle)) => {
                let error = result.expect_err("a lost completion CAS fails the wake");
                assert_eq!(
                    error.status(),
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "woken from {prior}, moved to {lifecycle}"
                );
                assert!(
                    error
                        .to_string()
                        .starts_with("sandbox wake lost the lifecycle CAS"),
                    "woken from {prior}, moved to {lifecycle}: {error}"
                );
                assert_eq!(
                    row(pool, sandbox_id).await?,
                    Some(Row::new(lifecycle, "on_node")),
                    "woken from {prior}, moved to {lifecycle}"
                );
            }
        }
    }
    Ok(())
}

/// Every runtime action that reports a resulting lifecycle (start, resume,
/// pause, stop, kill, suspend) writes it through its in-flight guard: a
/// terminal lifecycle, or a delete, stop or suspend's, that landed while the
/// runtime call was in flight is kept, together with the placement, while the
/// action itself still reports success. Suspend's own stamp writes over a
/// landed `suspended`, which leaves the same row. A Direct start writes
/// `started` over a landed `suspended` too: its node cold-boots a suspended
/// sandbox as part of the start, and a Direct suspend writes no `suspending`
/// claim, so the stamp cannot tell a concurrent suspend's `suspended` from
/// one the start began on. Overwriting is wrong only if a suspend finishes
/// between the start's node call and its stamp, and the node's `suspended`
/// report does not project that back; refusing would leave a running sandbox
/// reading `suspended` whenever a suspend finishes before the node call (the
/// `action_stamp` module docs in `pplx-space-sandbox-store`). A landed
/// `stopped`, a stop or kill that completed mid-flight, is kept by resume,
/// pause and suspend, which cannot begin from it. A start begins from it and
/// a stop or kill stamps it itself, so each of those writes its own result
/// over it. A landed `restoring`, a restore lease or evacuation restore
/// claim, is kept by resume, pause and suspend, which on direct neither claim
/// nor drive a restore, so its owner's completion still matches; start, stop
/// and kill write over it. Direct start reserves a route generation before
/// calling the node and refuses a landed `deleting` row with a 409. Only start
/// also writes the placement (`on_node`), so the row is seeded `unplaced` with
/// its active node still assigned.
#[rstest::rstest]
#[case::start(SandboxAction::Start, "stopped", "stopped", "started")]
#[case::resume(SandboxAction::Resume, "paused", "paused", "started")]
#[case::pause(SandboxAction::Pause, "started", "running", "paused")]
#[case::stop(SandboxAction::Stop, "started", "running", "stopped")]
#[case::kill(SandboxAction::Kill, "started", "running", "stopped")]
#[case::suspend(SandboxAction::Suspend, "started", "running", "suspended")]
#[tokio::test(flavor = "current_thread")]
async fn completed_actions_keep_a_terminal_lifecycle_that_landed_mid_flight(
    #[case] action: SandboxAction,
    #[case] prior: &str,
    #[case] resident: &str,
    #[case] completed: &str,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;

    let completed_placement = if action == SandboxAction::Start {
        "on_node"
    } else {
        "unplaced"
    };
    let landings = ["failed", "quarantined"]
        .into_iter()
        .chain(StoredSandboxLifecycle::tombstones_as_str())
        .chain(["deleting", "stopping", "stopped", "suspended", "restoring"])
        .map(Some);
    for landed in [None].into_iter().chain(landings) {
        let sandbox_id = SandboxId::new();
        seed_sandbox(pool, sandbox_id, "space", prior, Placed::Recorded(node_id)).await?;
        insert_resident(worker.state(), sandbox_id, resident).await?;
        let sandbox = tracked(pool, sandbox_id).await?;
        if let Some(lifecycle) = landed {
            land_lifecycle(pool, sandbox_id, node_id, lifecycle).await?;
        }

        let result = run_action(&controller, pool, sandbox_id, Some(&sandbox), action, None).await;
        if (action, landed) == (SandboxAction::Start, Some("deleting")) {
            let status = result.expect_err("start refuses deleting").status();
            let rt_status = worker.state().get(&sandbox_id.to_string()).await?.status;
            assert_eq!(
                (status, rt_status.as_str()),
                (StatusCode::CONFLICT, resident)
            );
        } else {
            let ok = serde_json::json!({ "ok": true, "action": action.as_str(), "sandbox_id": sandbox_id.to_string() });
            assert_eq!(result?, ok);
        }
        let expected = match landed {
            None => Row::new(completed, completed_placement),
            Some("suspended") if action == SandboxAction::Start => {
                Row::new(completed, completed_placement)
            }
            Some("stopped" | "restoring")
                if matches!(
                    action,
                    SandboxAction::Start | SandboxAction::Stop | SandboxAction::Kill
                ) =>
            {
                Row::new(completed, completed_placement)
            }
            Some(lifecycle) => Row::new(lifecycle, "unplaced"),
        };
        assert_eq!(
            row(pool, sandbox_id).await?,
            Some(expected),
            "{action:?} with {landed:?}"
        );
    }
    Ok(())
}

/// A start makes at most one post-result write: a synthetic rewrite that
/// lands right after its stamp, standing in for another writer between two
/// start writes, is kept rather than overwritten by a second, lifecycle-only
/// write. The start runs as in
/// [`completed_actions_keep_a_terminal_lifecycle_that_landed_mid_flight`].
#[tokio::test(flavor = "current_thread")]
async fn a_start_keeps_a_rewrite_that_landed_after_its_stamp() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;

    // A synthetic rewrite after the start's stamp: the trigger writes
    // `stopped`/`unplaced` on the stamp's `unplaced` -> `on_node` move, as
    // another writer landing between two start writes would, and counts its
    // firings.
    sqlx::query(sql!(
        "CREATE TABLE test_start_compensations (sandbox_id UUID PRIMARY KEY, firings INT NOT NULL)"
    ))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "CREATE FUNCTION test_compensate_after_start_stamp() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             UPDATE test_start_compensations c
                SET firings = c.firings + 1
              WHERE c.sandbox_id = NEW.id;
             IF FOUND THEN
                 UPDATE sandboxes SET lifecycle = 'stopped', placement = 'unplaced'
                  WHERE id = NEW.id;
             END IF;
             RETURN NEW;
         END $$"
    ))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER test_compensate_after_start_stamp
         AFTER UPDATE ON sandboxes
         FOR EACH ROW
         WHEN (OLD.placement = 'unplaced' AND NEW.placement = 'on_node'
               AND NEW.lifecycle = 'started')
         EXECUTE FUNCTION test_compensate_after_start_stamp()"
    ))
    .execute(pool)
    .await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(
        pool,
        sandbox_id,
        "space",
        "stopped",
        Placed::Recorded(node_id),
    )
    .await?;
    insert_resident(worker.state(), sandbox_id, "stopped").await?;
    sqlx::query(sql!(
        "INSERT INTO test_start_compensations (sandbox_id, firings) VALUES ($1, 0)"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    let sandbox = tracked(pool, sandbox_id).await?;

    let body = run_action(
        &controller,
        pool,
        sandbox_id,
        Some(&sandbox),
        SandboxAction::Start,
        None,
    )
    .await?;

    assert_eq!(body["ok"], true, "{body}");
    let firings: i32 = sqlx::query_scalar(sql!(
        "SELECT firings FROM test_start_compensations WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?;
    assert_eq!(firings, 1, "the compensation never landed");
    assert_eq!(
        row(pool, sandbox_id).await?,
        Some(Row::new("stopped", "unplaced")),
        "a second start write moved the compensated row"
    );
    Ok(())
}

/// The two post-action stamps and the pooled post-wake update share one
/// guard: they write only from the lifecycles an action can find the row in
/// with no other intent owning it, and refuse `failed`, `quarantined`, the
/// tombstones, the cross-intent lifecycles (`deleting`, `stopping`,
/// `suspending`, `suspended`, however spelled) and any value outside the
/// stored vocabulary. A pause also refuses `stopped`, which it does not
/// begin from, and `restoring`, a restore its non-recovering runtime client
/// never joins. Start's stamp writes over both: a start begins from
/// `stopped`, and on Kubernetes a start of a `suspended` row claims
/// `restoring`. The post-wake update takes a resume's decision: the pooled
/// claim inserts the row `paused` and joins no restore, so it refuses
/// `stopped`, a stop that completed while the wake was in flight, and
/// `restoring`, another owner's restore claim. Swept here over
/// every stored value, so a change to that guard fails this table. Columns: `stamp` is `maybe_update_sandbox_lifecycle`
/// with the pause stamp `paused`; `state_stamp` is start's
/// `maybe_mark_started_after_start`, which writes `started`/`on_node`, for a
/// start on a substrate that claims `restoring` (Kubernetes); `post_wake` is
/// `update_and_fetch_post_wake_sandbox`. The store's `action_stamp` tests
/// cover each stamp's own states, and the stamps that keep `suspended`.
/// Whether a row is written is read from `xmin`, so a stamp that rewrites the
/// value the row already holds still counts as applied. The post-wake
/// update's returned row must show the row as it wrote it.
#[tokio::test(flavor = "current_thread")]
async fn post_action_stamps_write_only_over_an_in_flight_lifecycle() -> TestResult {
    const EXPECTED: &[&str] = &[
        //              stamp  state_stamp  post_wake
        "created           A        A           A",
        "creating          A        A           A",
        "starting          A        A           A",
        "started           A        A           A",
        "restoring         .        A           .",
        "pausing           A        A           A",
        "paused            A        A           A",
        "resuming          A        A           A",
        "suspending        .        .           .",
        "suspended         .        .           .",
        "stopping          .        .           .",
        "stopped           .        A           .",
        "deleting          .        .           .",
        "checkpointing     A        A           A",
        "quarantined       .        .           .",
        "failed            .        .           .",
        "deleted           .        .           .",
        "bogus             .        .           .",
        "_Suspended_       .        .           .",
    ];
    const KNOWN_DEFECTS: usize = 0;

    async fn written_row(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<(String, Row)> {
        let (xmin, lifecycle, placement): (String, String, String) = sqlx::query_as(sql!(
            "SELECT xmin::text, lifecycle, placement FROM sandboxes WHERE id = $1"
        ))
        .bind(sandbox_id)
        .fetch_one(pool)
        .await?;
        Ok((xmin, Row::new(&lifecycle, &placement)))
    }

    #[derive(Debug, Clone, Copy)]
    enum Writer {
        Stamp,
        StateStamp,
        PostWake,
    }

    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    let writers = [Writer::Stamp, Writer::StateStamp, Writer::PostWake];
    let matrix = stored_lifecycle_matrix(writers, EXPECTED);
    assert_eq!(known_defects(&matrix), KNOWN_DEFECTS);

    let mut mismatches = Vec::new();
    for (stored, cells) in matrix {
        for (writer, expect) in cells {
            let sandbox_id = SandboxId::new();
            seed_sandbox(pool, sandbox_id, "space", stored, Placed::Nowhere).await?;
            let (xmin_before, before) = written_row(pool, sandbox_id).await?;

            // The stamps are best-effort and report nothing; the post-wake
            // update reports a refusal as an error.
            let mut responded = None;
            let (moved_to, reported) = match writer {
                Writer::Stamp => {
                    maybe_update_sandbox_lifecycle(
                        &Db::from(pool.clone()),
                        sandbox_id,
                        ActionStamp::Pause,
                    )
                    .await;
                    (Row::new("paused", "unplaced"), None)
                }
                Writer::StateStamp => {
                    maybe_mark_started_after_start(
                        &Db::from(pool.clone()),
                        sandbox_id,
                        StartSubstrate::ClaimsRestoring,
                    )
                    .await;
                    (Row::new("started", "on_node"), None)
                }
                Writer::PostWake => {
                    let updated = update_and_fetch_post_wake_sandbox(
                        &Db::from(pool.clone()),
                        sandbox_id,
                        Some(NodeId::new()),
                    )
                    .await;
                    responded = updated
                        .as_ref()
                        .ok()
                        .map(|sandbox| Row::new(&sandbox.lifecycle, &sandbox.placement));
                    (Row::new("started", "on_node"), Some(updated.is_ok()))
                }
            };

            let (xmin_after, after) = written_row(pool, sandbox_id).await?;
            let written = xmin_after != xmin_before;
            let expected = if expect.applies() { moved_to } else { before };
            if written != expect.applies()
                || reported.is_some_and(|updated| updated != expect.applies())
                || responded.as_ref().is_some_and(|row| *row != after)
                || after != expected
            {
                mismatches.push(format!(
                    "{writer:?} from {stored:?} ({expect:?}): written {written}, row now \
                     {after:?}, returned {responded:?}"
                ));
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// A native start operation whose post-result write finds a `stopped` written
/// while its runtime call was in flight writes `started` over it
/// (`maybe_mark_started_after_start`, start's only post-result lifecycle
/// write). The lifecycle operation executor reports
/// success, without a retry, with the sandbox running. This pins today's
/// start write, which has no CAS on the lifecycle it read (only its in-flight
/// guard, pinned by `completed_actions_keep_a_terminal_lifecycle_that_landed_mid_flight`,
/// which admits `stopped` because a start may begin from it), not an
/// invariant: the wake path makes the opposite choice for the same
/// race, and its completion CAS refuses `started` over a mid-flight `stopped`
/// (`wake_completion_outcome_maps_to_the_wake_response`). Unifying the two is
/// a decision, not a refactor. What the overwrite relies on is node
/// publication: it converges a row the node reports stopped back to
/// `stopped`, and a node report of `started` never moves a `stopped` row
/// (`node_publication_converges_only_from_its_source_lifecycles` in the
/// internal API). So outside the Kubernetes activation-receipt path, a
/// refused write over a running sandbox would stay wrong; that is the cost of
/// wake's opposite choice. On that path, an activation-completion receipt
/// whose attempt fence still matches sets the receipt's target lifecycle over
/// any row its excluded list omits, `stopped` included
/// (`consume_activation_completion_receipts` in the internal API).
///
/// This drives `SandboxLifecycleOperationExecutor::execute` directly. The
/// `stopped` is written by a trigger on the start's route-identity receipt,
/// which the direct substrate persists after the node start returns and
/// before the lifecycle write; it changes only the database row and fires for
/// this test's sandbox only. The trigger counts its firings so the test can
/// prove the injected `stopped` landed; it does not count node starts.
#[tokio::test(flavor = "current_thread")]
async fn native_start_overwrites_a_stopped_written_mid_flight_without_a_retry() -> TestResult {
    use crate::public_operations::{ApiProduct, ClaimedPublicOperation};
    use crate::public_sandbox_operations::{
        SandboxLifecycleOperationExecutor, SandboxLifecycleOperationPayload,
    };
    use pplx_space_public_api::{
        OperationId, OperationKind, OperationState, PublicOperationResult, PublicSandboxId,
        SandboxLifecycleAction, SandboxLifecycleState,
    };

    if !crate::test_support::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(
        pool,
        sandbox_id,
        "space",
        "created",
        Placed::Recorded(node_id),
    )
    .await?;
    insert_resident(worker.state(), sandbox_id, "creating").await?;
    sqlx::query(sql!(
        "CREATE TABLE test_route_receipts (sandbox_id UUID PRIMARY KEY, receipts INT NOT NULL)"
    ))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO test_route_receipts (sandbox_id, receipts) VALUES ($1, 0)"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "CREATE FUNCTION test_stop_after_first_route_receipt() RETURNS trigger
         LANGUAGE plpgsql AS $$
         DECLARE receipts INT;
         BEGIN
             UPDATE test_route_receipts r
                SET receipts = r.receipts + 1
              WHERE r.sandbox_id = NEW.sandbox_id
             RETURNING r.receipts INTO receipts;
             IF receipts = 1 THEN
                 UPDATE sandboxes SET lifecycle = 'stopped' WHERE id = NEW.sandbox_id;
             END IF;
             RETURN NEW;
         END $$"
    ))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER test_stop_after_first_route_receipt
         AFTER INSERT OR UPDATE ON sandbox_direct_route_identities
         FOR EACH ROW EXECUTE FUNCTION test_stop_after_first_route_receipt()"
    ))
    .execute(pool)
    .await?;

    let operation = ClaimedPublicOperation {
        id: OperationId::new(),
        org_id: "00000000-0000-0000-0000-000000000001".parse()?,
        actor_user_id: Some("00000000-0000-0000-0000-000000000010".parse()?),
        api_product: ApiProduct::Native,
        kind: OperationKind::StartSandbox,
        target_type: None,
        target_id: Some(PublicSandboxId::from(sandbox_id).to_string()),
        payload: SandboxLifecycleOperationPayload {
            sandbox_id: PublicSandboxId::from(sandbox_id),
            action: SandboxLifecycleAction::Start,
            rollback: None,
            wake_activity: None,
            delete_if_idle: None,
        }
        .into_json(),
        attempts: 1,
        claim_generation: 1,
        traceparent: None,
        age_at_first_claim_secs: None,
    };
    let executor = SandboxLifecycleOperationExecutor::new(pool.clone(), direct_controller(pool));

    let result = executor.execute(&operation).await;

    let receipts: i32 = sqlx::query_scalar(sql!(
        "SELECT receipts FROM test_route_receipts WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?;
    assert!(receipts >= 1, "the mid-flight stopped was never written");
    assert_eq!(result.state, OperationState::Succeeded, "{result:?}");
    assert!(result.retry_after.is_none(), "{result:?}");
    let reported = result
        .result_json
        .clone()
        .ok_or("a succeeded operation reports a result")?;
    let PublicOperationResult::Sandbox(reported) = serde_json::from_value(reported)? else {
        return Err(format!("not a sandbox operation result: {result:?}").into());
    };
    assert_eq!(reported.state, SandboxLifecycleState::Running);
    assert_eq!(
        row(pool, sandbox_id).await?,
        Some(Row::new("started", "on_node"))
    );
    Ok(())
}

/// A completed action does not wait behind the `FOR KEY SHARE` lock every
/// foreign-key insert into a child table takes on the sandbox row; a node
/// publication transaction can hold one for its whole duration. The open
/// transaction stands in for that insert and holds its lock across the whole
/// action. Start is seeded unplaced so its lifecycle-and-placement write is
/// pinned under the lock as well.
///
/// Direct suspend is the exception: it persists its suspend artifact under
/// `SELECT ... FOR UPDATE` on the sandbox row
/// (`persist_optional_current_local_artifact`, through sandbox-store's
/// `row_locks::lock_id`), which conflicts with
/// `FOR KEY SHARE`. It waits on that lock while the child insert is open and
/// completes once the insert ends.
///
/// This holds on direct only: on Kubernetes, start and wake wait too
/// (`kubernetes::activations_and_suspend_wait_for_a_key_share_lock`).
#[tokio::test(flavor = "current_thread")]
async fn completed_actions_do_not_wait_for_a_key_share_lock() -> TestResult {
    use std::time::Duration;

    if !crate::test_support::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    // The open child-insert transaction holds one connection, and the
    // lock-wait probe below takes another while suspend waits on its own.
    let db = pg_test_db_with_max_connections(5).await?;
    let pool = &db.pool;
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let seed = async |sandbox_id: SandboxId, prior: &str, placement: &str, resident: &str| {
        let placed = if placement == "unplaced" {
            Placed::Recorded(node_id)
        } else {
            Placed::OnNode(node_id)
        };
        seed_sandbox(pool, sandbox_id, "space", prior, placed).await?;
        insert_resident(worker.state(), sandbox_id, resident).await?;
        tracked(pool, sandbox_id).await
    };
    let hold_key_share = async |sandbox_id: SandboxId| -> TestResult<_> {
        let mut child_insert = pool.begin().await?;
        sqlx::query(sql!("SELECT 1 FROM sandboxes WHERE id = $1 FOR KEY SHARE"))
            .bind(sandbox_id)
            .execute(&mut *child_insert)
            .await?;
        let holder: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
            .fetch_one(&mut *child_insert)
            .await?;
        Ok((child_insert, holder))
    };

    for (action, prior, resident, completed) in [
        (SandboxAction::Start, "stopped", "stopped", "started"),
        (SandboxAction::Wake, "paused", "paused", "started"),
        (SandboxAction::Resume, "paused", "paused", "started"),
        (SandboxAction::Pause, "started", "running", "paused"),
        (SandboxAction::Stop, "started", "running", "stopped"),
        (SandboxAction::Kill, "started", "running", "stopped"),
    ] {
        let placement = if action == SandboxAction::Start {
            "unplaced"
        } else {
            "on_node"
        };
        let sandbox_id = SandboxId::new();
        let sandbox = seed(sandbox_id, prior, placement, resident).await?;
        let (child_insert, _) = hold_key_share(sandbox_id).await?;

        // The timeout only bounds the failure: an action that waits on the
        // lock cannot finish while the transaction holds it.
        let body = tokio::time::timeout(
            Duration::from_secs(10),
            run_action(&controller, pool, sandbox_id, Some(&sandbox), action, None),
        )
        .await
        .map_err(|_| format!("{action:?} waited behind a FOR KEY SHARE lock"))??;
        child_insert.rollback().await?;

        assert_eq!(body["ok"], true, "{action:?}");
        assert_eq!(
            row(pool, sandbox_id).await?,
            Some(Row::new(completed, "on_node")),
            "{action:?}"
        );
    }

    let sandbox_id = SandboxId::new();
    let sandbox = seed(sandbox_id, "started", "on_node", "running").await?;
    let (child_insert, holder) = hold_key_share(sandbox_id).await?;
    let suspend = run_action(
        &controller,
        pool,
        sandbox_id,
        Some(&sandbox),
        SandboxAction::Suspend,
        None,
    );
    tokio::pin!(suspend);
    // Only `row_locks::lock_id`'s statement, located by its `sql!` module
    // and text, and only while this test's child insert is what blocks it.
    // Other callers share that statement, so the locator does not single
    // out the artifact lock among them; that the suspend waits in the
    // artifact lock is an inference from the code.
    let artifact_lock_wait = async {
        loop {
            let waiting: bool = sqlx::query_scalar(sql!(
                r"SELECT EXISTS (
                     SELECT 1
                       FROM pg_stat_activity
                      WHERE datname = current_database()
                        AND wait_event_type = 'Lock'
                        AND $1 = ANY(pg_blocking_pids(pid))
                        AND query ~ '^/\*pplx_space_sandbox_store::row_locks:[0-9]+\*/ SELECT id FROM sandboxes WHERE id = \$1 FOR UPDATE$'
                 )"
            ))
            .bind(holder)
            .fetch_one(pool)
            .await?;
            if waiting {
                return Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    // Both arms are bounded: suspend must neither finish under the lock nor
    // fail to reach it.
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            result = &mut suspend => {
                Err(format!("suspend finished under a FOR KEY SHARE lock: {result:?}"))
            }
            waited = artifact_lock_wait => waited.map_err(|error| error.to_string()),
        }
    })
    .await
    .map_err(|_| "suspend never waited on its artifact lock")??;
    child_insert.rollback().await?;
    let body = tokio::time::timeout(Duration::from_secs(10), suspend)
        .await
        .map_err(|_| "suspend did not complete after the lock was released")??;
    assert_eq!(body["ok"], true);
    assert_eq!(
        row(pool, sandbox_id).await?,
        Some(Row::new("suspended", "on_node"))
    );
    Ok(())
}

/// Stop and kill are not drain-gated: on a draining node they still reach
/// the worker and mark the sandbox stopped.
#[tokio::test(flavor = "current_thread")]
async fn stop_and_kill_on_a_draining_node_still_reach_the_worker() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    set_drain_phase(pool, node_id, "draining").await?;

    for action in [SandboxAction::Stop, SandboxAction::Kill] {
        let sandbox_id = SandboxId::new();
        seed_sandbox(
            pool,
            sandbox_id,
            "space",
            "started",
            Placed::OnNode(node_id),
        )
        .await?;
        insert_resident(worker.state(), sandbox_id, "running").await?;
        let sandbox = tracked(pool, sandbox_id).await?;

        run_action(&controller, pool, sandbox_id, Some(&sandbox), action, None).await?;

        assert_eq!(
            worker.state().get(&sandbox_id.to_string()).await?.status,
            "stopped",
            "{action:?}"
        );
        assert_eq!(
            row(pool, sandbox_id).await?,
            Some(Row::new("stopped", "on_node")),
            "{action:?}"
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// `untracked_action`: no Postgres row was supplied by the caller.
// ---------------------------------------------------------------------------

/// Without lifecycle context, untracked start and restore validate their
/// activation options first and then charge cluster admission
/// conservatively (cold / restore).
#[tokio::test(flavor = "current_thread")]
async fn untracked_start_and_restore_validate_then_charge_admission() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let pool = &db.pool;
    // Direct is only a placeholder capacity source: it reports zero eligible nodes,
    // as a synced, empty Kubernetes node cache would.
    let controller = controller_with_empty_cluster_admission(pool);

    for action in [SandboxAction::Start, SandboxAction::Restore] {
        let invalid = SandboxActivationRequest {
            blocking: None,
            ready_timeout_secs: Some(0),
        };
        let error = run_action(
            &controller,
            pool,
            SandboxId::new(),
            None,
            action,
            Some(invalid),
        )
        .await
        .expect_err("invalid activation options are rejected");
        assert_eq!(error.status(), StatusCode::BAD_REQUEST, "{action:?}");

        let error = run_action(&controller, pool, SandboxId::new(), None, action, None)
            .await
            .expect_err("an empty cluster refuses the activation");
        assert_eq!(error.status(), StatusCode::TOO_MANY_REQUESTS, "{action:?}");
    }
    Ok(())
}

/// The direct substrate resolves a worker only through a placed `sandboxes`
/// row, so an untracked runtime action for an unknown id is unavailable.
#[tokio::test(flavor = "current_thread")]
async fn untracked_runtime_actions_without_placement_are_unavailable() -> TestResult {
    let db = pg_test_db_with_max_connections(3).await?;
    let pool = &db.pool;
    let controller = direct_controller(pool);

    for action in [
        SandboxAction::Start,
        SandboxAction::Wake,
        SandboxAction::ImplicitWake(ExecutionActivityKind::Access),
        SandboxAction::Suspend,
        SandboxAction::Stop,
        SandboxAction::Pause,
        SandboxAction::Resume,
        SandboxAction::Kill,
        SandboxAction::Checkpoint,
    ] {
        let sandbox_id = SandboxId::new();
        let error = run_action(&controller, pool, sandbox_id, None, action, None)
            .await
            .expect_err("no worker can be resolved");
        assert_eq!(
            error.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{action:?}: {error}"
        );
    }
    Ok(())
}

/// The caller of [`a_system_wake_operation_runs_only_while_the_policy_allows_its_activity`]'s
/// `:wake` cases.
fn system_wake_caller() -> UserId {
    "00000000-0000-0000-0000-000000000010"
        .parse()
        .expect("a valid user id")
}

/// The wake a session queues (a native wake with no actor) runs through the
/// lifecycle executor like a `:wake`, but only while the sandbox's wake
/// policy, read when it executes, still lets the session's activity wake it:
/// allowed, it wakes the paused resident; not allowed, it fails as a conflict
/// and leaves the sandbox paused. A wake recording access, as for a
/// reattach to a running process, needs `access`. One recording no activity,
/// as an older API or one with the record switched off queues every wake, is
/// judged as a command, as an older executor judges it. A caller's `:wake`
/// is not policy-gated.
// (the caller is the actor, wake.on if not the access policy placing it
// sets, recorded activity, wakes)
#[rstest::rstest]
#[case::sessions_wake_under_the_default_policy(false, None, None, true)]
#[case::an_empty_policy_refuses_a_session(false, Some(&[][..]), None, false)]
#[case::a_caller_wake_is_not_policy_gated(true, Some(&[][..]), None, true)]
#[case::a_caller_wake_recording_access_is_not_policy_gated(
    true,
    Some(&["command"][..]),
    Some(ImplicitWakeActivity::Access),
    true
)]
#[case::access_wakes_under_the_default_policy(
    false,
    None,
    Some(ImplicitWakeActivity::Access),
    true
)]
#[case::command_wakes_under_a_command_policy(
    false,
    Some(&["command"][..]),
    Some(ImplicitWakeActivity::Command),
    true
)]
#[case::access_is_refused_by_a_command_policy(
    false,
    Some(&["command"][..]),
    Some(ImplicitWakeActivity::Access),
    false
)]
// Recording none: queued by an older API, or with the record off.
#[case::no_recorded_activity_is_judged_as_a_command(false, Some(&["command"][..]), None, true)]
#[tokio::test(flavor = "current_thread")]
async fn a_system_wake_operation_runs_only_while_the_policy_allows_its_activity(
    #[case] actor: bool,
    #[case] wake_on: Option<&[&str]>,
    #[case] recorded: Option<ImplicitWakeActivity>,
    #[case] wakes: bool,
) -> TestResult {
    use crate::public_operations::{ApiProduct, ClaimedPublicOperation};
    use crate::public_sandbox_operations::{
        SandboxLifecycleOperationExecutor, SandboxLifecycleOperationPayload,
    };
    use pplx_space_public_api::{
        OperationId, OperationKind, OperationState, PublicErrorCode, PublicSandboxId,
        SandboxLifecycleAction,
    };

    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (worker, node_id) = start_sim_worker(pool).await?;
    let executor = SandboxLifecycleOperationExecutor::new(pool.clone(), direct_controller(pool));

    let org_id = "00000000-0000-0000-0000-000000000001".parse()?;
    let sandbox_id = SandboxId::new();
    // Places it with an access-wake policy.
    seed_sandbox(pool, sandbox_id, "space", "paused", Placed::OnNode(node_id)).await?;
    insert_resident(worker.state(), sandbox_id, "paused").await?;
    if let Some(wake_on) = wake_on {
        let policy = serde_json::from_value(serde_json::json!({ "wake": { "on": wake_on } }))?;
        if !pplx_space_sandbox_store::set_auto_lifecycle_policy(pool, sandbox_id, &policy).await? {
            return Err(format!("sandbox {sandbox_id} takes the policy").into());
        }
    }
    let payload = SandboxLifecycleOperationPayload {
        sandbox_id: PublicSandboxId::from(sandbox_id),
        action: SandboxLifecycleAction::Wake,
        rollback: None,
        wake_activity: recorded,
        delete_if_idle: None,
    }
    .into_json();
    let case = format!("{actor:?} {wake_on:?} {recorded:?}");
    let operation = ClaimedPublicOperation {
        id: OperationId::new(),
        org_id,
        actor_user_id: actor.then(system_wake_caller),
        api_product: ApiProduct::Native,
        kind: OperationKind::WakeSandbox,
        target_type: None,
        target_id: Some(PublicSandboxId::from(sandbox_id).to_string()),
        payload,
        attempts: 1,
        claim_generation: 1,
        traceparent: None,
        age_at_first_claim_secs: None,
    };

    let result = executor.execute(&operation).await;

    let resident = worker.state().get(&sandbox_id.to_string()).await?.status;
    if wakes {
        assert_eq!(
            result.state,
            OperationState::Succeeded,
            "{case}: {result:?}"
        );
        assert_eq!(resident, "running");
        assert_eq!(
            row(pool, sandbox_id).await?,
            Some(Row::new("started", "on_node"))
        );
    } else {
        assert_eq!(result.state, OperationState::Failed, "{case}: {result:?}");
        assert_eq!(result.terminal_error_code, Some(PublicErrorCode::Conflict));
        // Refused by the executor before any node call: a sandbox with no
        // node to ask (a suspended Kubernetes one) has no other check.
        assert_eq!(
            result.progress_message, "sandbox wake policy no longer allows this wake",
            "{result:?}"
        );
        assert_eq!(resident, "paused");
        assert_eq!(
            row(pool, sandbox_id).await?,
            Some(Row::new("paused", "on_node"))
        );
    }
    Ok(())
}

/// Untracked actions report the status they reached in the body and never
/// write `sandboxes.lifecycle`, even when a row for the id exists (the
/// caller passed no tracked sandbox, so the controller does not own it).
#[tokio::test(flavor = "current_thread")]
async fn untracked_actions_report_status_and_leave_the_row() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;

    for (action, resident, status, resident_after) in [
        (SandboxAction::Start, "stopped", "started", "running"),
        (SandboxAction::Wake, "paused", "started", "running"),
        (SandboxAction::Stop, "running", "stopped", "stopped"),
        (SandboxAction::Kill, "running", "stopped", "stopped"),
        (SandboxAction::Pause, "running", "paused", "paused"),
        (SandboxAction::Resume, "paused", "started", "running"),
        (SandboxAction::Suspend, "running", "suspended", "suspended"),
    ] {
        let sandbox_id = SandboxId::new();
        seed_sandbox(
            pool,
            sandbox_id,
            "space",
            "created",
            Placed::OnNode(node_id),
        )
        .await?;
        insert_resident(worker.state(), sandbox_id, resident).await?;

        let body = run_action(&controller, pool, sandbox_id, None, action, None).await?;

        assert_eq!(
            body,
            serde_json::json!({
                "ok": true,
                "action": action.as_str(),
                "sandbox_id": sandbox_id.to_string(),
                "status": status,
            }),
        );
        assert_eq!(
            worker.state().get(&sandbox_id.to_string()).await?.status,
            resident_after,
            "{action:?}"
        );
        assert_eq!(
            row(pool, sandbox_id).await?,
            Some(Row::new("created", "on_node")),
            "{action:?}"
        );
    }
    Ok(())
}

/// Records every Wake and the bearer it arrived with. It serves only the
/// internal worker service, so a call that reached any other one fails.
#[derive(Clone, Default)]
struct RecordingInternalWorker {
    wakes: std::sync::Arc<std::sync::Mutex<Vec<RecordedWake>>>,
}

type RecordedWake = (
    WakeRequest,
    Option<tonic::metadata::MetadataValue<tonic::metadata::Ascii>>,
);

#[tonic::async_trait]
impl pplx_space_node_api_client::proto::worker_api_internal_server::WorkerApiInternal
    for RecordingInternalWorker
{
    async fn drain_node(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::DrainNodeRequest>,
    ) -> Result<tonic::Response<pplx_space_sbx_mgr_client::proto::DrainNodeResponse>, tonic::Status>
    {
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn preview_drain_node(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::PreviewDrainNodeRequest>,
    ) -> Result<
        tonic::Response<pplx_space_sbx_mgr_client::proto::PreviewDrainNodeResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn abandon_runtime_upgrade(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::AbandonRuntimeUpgradeRequest>,
    ) -> Result<
        tonic::Response<pplx_space_sbx_mgr_client::proto::AbandonRuntimeUpgradeResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn get_runtime_upgrade(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::GetRuntimeUpgradeRequest>,
    ) -> Result<
        tonic::Response<pplx_space_sbx_mgr_client::proto::GetRuntimeUpgradeResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn adopt_pool_sandbox(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::AdoptPoolSandboxRequest>,
    ) -> Result<
        tonic::Response<pplx_space_sbx_mgr_client::proto::AdoptPoolSandboxResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn wake_sandbox(
        &self,
        request: tonic::Request<WakeRequest>,
    ) -> Result<tonic::Response<pplx_space_sbx_mgr_client::proto::WakeResponse>, tonic::Status>
    {
        let bearer = request.metadata().get("authorization").cloned();
        let request = request.into_inner();
        self.wakes.lock().unwrap().push((request.clone(), bearer));
        Ok(tonic::Response::new(
            pplx_space_sbx_mgr_client::proto::WakeResponse {
                sandbox_id: request.sandbox_id,
                transition: pplx_space_sbx_mgr_client::proto::WakeTransition::Resume as i32,
                route_identity: None,
                effective_shape: None,
            },
        ))
    }
}

/// With no row to build a start context from, an untracked wake sends the
/// worker's internal Wake a bare request under the control-plane bearer,
/// the call a tracked wake makes with its context.
#[tokio::test(flavor = "current_thread")]
async fn untracked_wake_uses_the_internal_worker_wake() -> TestResult {
    use pplx_space_bearer_token::{SpaceBearerToken, space_bearer_metadata};
    use pplx_space_node_api_client::proto::worker_api_internal_server::WorkerApiInternalServer;

    if !crate::test_support::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pg_test_db_with_max_connections(3).await?;
    let pool = &db.pool;
    let controller = direct_controller(pool);
    let worker = RecordingInternalWorker::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = listener.local_addr()?.to_string();
    let shutdown = tokio_util::sync::CancellationToken::new();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(WorkerApiInternalServer::new(worker.clone()))
            .serve_with_incoming_shutdown(
                tonic::transport::server::TcpIncoming::from(listener),
                shutdown.clone().cancelled_owned(),
            ),
    );
    let node_id = NodeId::new();
    register_direct_worker(pool, node_id, &endpoint).await?;

    let explicit = SandboxId::new();
    let implicit = SandboxId::new();
    let activity = ExecutionActivityKind::Command;
    for (sandbox_id, action) in [
        (explicit, SandboxAction::Wake),
        (implicit, SandboxAction::ImplicitWake(activity)),
    ] {
        seed_sandbox(
            pool,
            sandbox_id,
            "space",
            "created",
            Placed::OnNode(node_id),
        )
        .await?;
        let body = Box::pin(run_action(
            &controller,
            pool,
            sandbox_id,
            None,
            action,
            None,
        ))
        .await?;
        assert_eq!(body["status"], "started", "{action:?}");
    }
    shutdown.cancel();
    server.await??;

    let control_bearer = space_bearer_metadata(SpaceBearerToken::NodeApiInternal)?;
    let wakes = worker.wakes.lock().unwrap().clone();
    assert_eq!(
        wakes,
        [
            (
                WakeRequest {
                    sandbox_id: explicit.to_string(),
                    blocking: true,
                    ..Default::default()
                },
                Some(control_bearer.clone()),
            ),
            (
                WakeRequest {
                    sandbox_id: implicit.to_string(),
                    blocking: true,
                    implicit_wake_source: activity.wake_source(),
                    ..Default::default()
                },
                Some(control_bearer),
            ),
        ]
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// `delete` of an observed-only sandbox (`delete_observed_sandbox`).
// ---------------------------------------------------------------------------

async fn insert_observed_state(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    let written = write_degraded_observed_states(
        pool,
        node_id,
        &[DegradedObservedState {
            sandbox_id,
            status: Some("running".to_owned()),
        }],
    )
    .await?;
    if written != [sandbox_id] {
        return Err(format!("node {node_id} records its observation of {sandbox_id}").into());
    }
    Ok(())
}

/// With no tracked row, `delete` targets the node that last observed the
/// sandbox. An id no node observed is a 404.
#[tokio::test(flavor = "current_thread")]
async fn observed_only_delete_without_an_observation_is_not_found() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;
    // Direct is only a placeholder here: this test never reaches the substrate.
    let controller = direct_controller(pool);

    let error = controller
        .delete(&Db::from(pool.clone()), SandboxId::new(), None)
        .await
        .expect_err("nothing observed the sandbox");

    assert_eq!(error.status(), StatusCode::NOT_FOUND);
    Ok(())
}

/// The worker on the node that observed the sandbox deletes it, and only it.
#[tokio::test(flavor = "current_thread")]
async fn observed_only_delete_removes_the_resident_on_the_observing_node() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db_with_max_connections(3).await?;
    let pool = &db.pool;
    let controller = direct_controller(pool);
    let (worker, node_id) = start_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    let bystander = SandboxId::new();
    insert_resident(worker.state(), sandbox_id, "running").await?;
    insert_resident(worker.state(), bystander, "running").await?;
    insert_observed_state(pool, sandbox_id, node_id).await?;

    controller
        .delete(&Db::from(pool.clone()), sandbox_id, None)
        .await?;

    assert!(
        worker.state().get(&sandbox_id.to_string()).await.is_err(),
        "the observed resident is deleted on its node"
    );
    assert_eq!(
        worker.state().get(&bystander.to_string()).await?.status,
        "running"
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// `wake_completion_redrive`: the cancelled-wake completion on the direct
// substrate, whose hydration probe always answers routable.
// ---------------------------------------------------------------------------

async fn redrive(pool: &PgPool, sandbox_id: SandboxId) {
    // A zero budget makes exactly one attempt: read, probe, fenced CAS.
    wake_completion_redrive(
        Db::from(pool.clone()),
        direct_substrate(pool),
        sandbox_id,
        WakeCompletionAction::Wake,
        std::time::Duration::ZERO,
    )
    .await;
}

/// The redrive claims only a `restoring` row; any other prior lifecycle
/// (including the non-variant values) is left exactly as found.
#[tokio::test(flavor = "current_thread")]
async fn redrive_completes_only_a_restoring_row() -> TestResult {
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;

    for lifecycle in StoredSandboxLifecycle::all_as_str() {
        let sandbox_id = SandboxId::new();
        seed_sandbox(pool, sandbox_id, "space", lifecycle, Placed::Nowhere).await?;

        redrive(pool, sandbox_id).await;

        let expected = if lifecycle == SandboxLifecycle::Restoring.as_str() {
            Row::new("started", "on_node")
        } else {
            Row::new(lifecycle, "unplaced")
        };
        assert_eq!(row(pool, sandbox_id).await?, Some(expected), "{lifecycle}");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Delete-intent compensations.
// ---------------------------------------------------------------------------

/// Persisting the delete intent and the two compensations that undo it.
///
/// The intent write moves every live row to `deleting` and refuses a
/// tombstone, or any value that is not exactly a live one, with a 500: its
/// lifecycle read cannot parse them. Restoring the
/// pre-delete lifecycle, after a failed delete or a failed finalize, is a CAS
/// on `deleting`: if anything moved the row meanwhile it refuses with a 500
/// and leaves the row alone. Columns are the intent write and the
/// failed-delete and failed-finalize compensations; `A`: the writer moves the
/// row; `.`: it refuses. The finalize compensation's missing-row success is
/// pinned by `finalize_failure_accepts_an_already_deleted_row`.
#[tokio::test(flavor = "current_thread")]
async fn delete_intent_and_its_compensations_over_every_stored_lifecycle() -> TestResult {
    const EXPECTED: &[&str] = &[
        //              intent  delete  finalize
        "created           A       .       .",
        "creating          A       .       .",
        "starting          A       .       .",
        "started           A       .       .",
        "restoring         A       .       .",
        "pausing           A       .       .",
        "paused            A       .       .",
        "resuming          A       .       .",
        "suspending        A       .       .",
        "suspended         A       .       .",
        "stopping          A       .       .",
        "stopped           A       .       .",
        "deleting          A       A       A",
        "checkpointing     A       .       .",
        "quarantined       A       .       .",
        "failed            A       .       .",
        "deleted           .       .       .",
        "bogus             .       .       .",
        "_Suspended_       .       .       .",
    ];
    let db = pg_test_db_with_max_connections(2).await?;
    let pool = &db.pool;

    #[derive(Debug, Clone, Copy)]
    enum Writer {
        Intent,
        FailedDelete,
        FailedFinalize,
    }

    let writers = [Writer::Intent, Writer::FailedDelete, Writer::FailedFinalize];
    for (current, cells) in stored_lifecycle_matrix(writers, EXPECTED) {
        // A restoration target that differs from the current lifecycle, so a
        // write that slipped past the CAS would be visible.
        let target = if current == SandboxLifecycle::Paused.as_str() {
            SandboxLifecycle::Started
        } else {
            SandboxLifecycle::Paused
        };
        for (writer, applies) in cells {
            let applies = applies.applies();
            let sandbox_id = SandboxId::new();
            seed_sandbox(pool, sandbox_id, "space", current, Placed::Nowhere).await?;

            let (result, moved_to) = match writer {
                Writer::Intent => (
                    begin_delete_against_active_fork(&Db::from(pool.clone()), sandbox_id, None)
                        .await
                        .map(|_| ()),
                    SandboxLifecycle::Deleting,
                ),
                Writer::FailedDelete => (
                    restore_lifecycle_after_failed_delete(
                        &Db::from(pool.clone()),
                        sandbox_id,
                        PreDelete {
                            lifecycle: target,
                            mark: None,
                        },
                    )
                    .await,
                    target,
                ),
                Writer::FailedFinalize => (
                    restore_lifecycle_after_failed_finalize_delete(
                        &Db::from(pool.clone()),
                        sandbox_id,
                        Some(PreDelete {
                            lifecycle: target,
                            mark: None,
                        }),
                    )
                    .await,
                    target,
                ),
            };

            let case = format!("{writer:?} from {current:?}");
            if applies {
                assert!(result.is_ok(), "{case}: {result:?}");
                assert_eq!(
                    row(pool, sandbox_id).await?,
                    Some(Row::new(moved_to.as_str(), "unplaced")),
                    "{case}"
                );
            } else {
                let Err(error) = result else {
                    panic!("{case}: moved the row, expected a refusal");
                };
                assert_eq!(error.status(), StatusCode::INTERNAL_SERVER_ERROR, "{case}");
                assert_eq!(
                    row(pool, sandbox_id).await?,
                    Some(Row::new(current, "unplaced")),
                    "{case}"
                );
            }
        }
    }
    Ok(())
}
