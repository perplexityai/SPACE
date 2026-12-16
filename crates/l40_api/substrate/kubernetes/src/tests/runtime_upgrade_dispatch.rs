//! A user restore's or a stopped start's pod boots the runtime upgrade the
//! policy and catalog decide, only while the decision is enabled, and its
//! Wake never carries one; a stranded sandbox is refused before any pod or
//! Wake.

use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::http::{Method, StatusCode};
use k8s_openapi::api::core::v1::{Pod, PodIP, PodStatus};
use pplx_space_sandbox_model::SandboxActivationAttemptId;

use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::test_fixtures::{kube_status, pod_reply, scripted_kube_client};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sql_locator::sql;

use super::runtime_upgrade_fixture::{
    Cluster, NodeEvent, Report, backup_enqueued, seed_sandbox_on_e0,
};
use super::*;
use pplx_space_sandbox_pod::{
    RUNTIME_UPGRADE_CHECKPOINT, SANDBOX_CHECKPOINT_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_AUTHORIZATION_ID_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_CHECKPOINT_LOCAL_ARTIFACT_ID_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_MEMORY_LOSS_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_TARGET_ENVIRONMENT_ANNOTATION,
    SANDBOX_SUSPEND_RESTORE_SOURCE_NODE_ANNOTATION,
};
use pplx_space_substrate::runtime_upgrade::RuntimeUpgradeAtActivation;
use pplx_space_substrate::{ActivationOptions, RecoveryCharge, SubstrateAdapter};

mod api_faults;
mod pod_environment;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

pub(super) const E0: &str =
    "sha256:0000000000000000000000000000000000000000000000000000000000000000";
pub(super) const E1: &str =
    "sha256:1111111111111111111111111111111111111111111111111111111111111111";

/// The worker node the subjects place their sandbox on, which holds the
/// checkpoint and certifies the catalog.
fn worker_node_id() -> pplx_space_accounts::NodeId {
    pplx_space_k8s_node_id::space_k8s_node_id("node-a", "worker")
}

/// The cluster default is E1; E0, which the sandbox's checkpoint was produced
/// by, is blocked. `e0_upgrade_edges` are E0's certified upgrade edges, as
/// the worker's build certifies them.
pub(super) async fn block_e0_for_e1(
    pool: &sqlx::PgPool,
    e0_upgrade_edges: &[&str],
) -> Result<(), BoxError> {
    use pplx_space_runtime_environment_catalog_store::{
        CatalogIdentity, CertificationOutcome, CertifiedEnvironment, record_node_certifications,
    };
    use pplx_space_runtime_environment_policy_store::{
        PolicyChange, PolicyChangeReason, RuntimeEnvironmentState, set_default,
        set_environment_state,
    };
    let change = PolicyChange {
        actor: None,
        reason: PolicyChangeReason::new("test policy")?,
    };
    let mut tx = pool.begin().await?;
    set_default(&mut *tx, E1.parse()?, &change).await?;
    set_environment_state(
        &mut *tx,
        E0.parse()?,
        RuntimeEnvironmentState::Blocked,
        &change,
    )
    .await?;
    tx.commit().await?;
    let mut certified = Vec::new();
    for (reference, version, format, edges) in [
        (E0, "1.15.1", "9.0.0", e0_upgrade_edges.to_vec()),
        (E1, "1.17.0", "12.0.0", Vec::new()),
    ] {
        certified.push(CertifiedEnvironment {
            reference: reference.parse()?,
            identity: Some(CatalogIdentity {
                runtime: "firecracker".to_string(),
                runtime_version: version.to_string(),
                kernel_version: "6.1.155".to_string(),
                state_format_name: "firecracker-snapshot".to_string(),
                state_format_version: format.to_string(),
            }),
            version_sort_key: None,
            upgrade_edges: edges
                .iter()
                .map(|edge| edge.parse())
                .collect::<Result<_, _>>()?,
            memory_edges: std::collections::BTreeSet::new(),
        });
    }
    let mut tx = pool.begin().await?;
    let outcome = record_node_certifications(&mut *tx, worker_node_id(), &certified).await?;
    tx.commit().await?;
    if outcome != CertificationOutcome::Recorded {
        return Err(format!("the catalog wasn't recorded: {outcome:?}").into());
    }
    Ok(())
}

/// Where every subject's checkpoint is stored.
const CHECKPOINT_URI: &str = "s3://space-test/suspend-snapshots/paused?region=us-east-1";
const POD_NAME: &str = "space-sbx-paused-g1";

/// How a subject's sandbox came to be suspended.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Suspended {
    /// By its user: a user restore wakes it.
    ByUser,
    /// By a forced drain's evacuation of the `paused` sandbox, whose marker
    /// an evacuation restore claims. The node is undrained afterwards, so it
    /// is as ready as the user subject's.
    ByEvacuation,
}

/// A suspended sandbox on the worker whose checkpoint, which E0 produced, is
/// the full snapshot at [`CHECKPOINT_URI`], naming its local artifact or
/// not, with a current local artifact pinned either way (one no checkpoint
/// records when the checkpoint names none), the live execution that ran it
/// there, and a substrate whose apiserver serves that execution's running pod.
async fn suspended_subject(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    suspended: Suspended,
    local_artifact: bool,
) -> Result<
    (
        KubernetesSubstrate,
        kubernetes_tests::SequencedWakeWorkerHandle,
    ),
    BoxError,
> {
    use pplx_space_snapshot_model::{
        ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
    };
    let node_id = worker_node_id();
    let initial_lifecycle = match suspended {
        Suspended::ByUser => "suspended",
        Suspended::ByEvacuation => "paused",
    };
    insert_unplaced_k8s_sandbox(pool, sandbox_id, initial_lifecycle).await?;
    // The worker the execution names, registered as node sync registers it.
    let mut node_tx = pool.begin().await?;
    let registered = pplx_space_node_registration_store::register_k8s_node(
        &mut *node_tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id,
            name: "node-a",
            uid: "node-a-uid",
            role: pplx_space_node_model::NodeRole::Worker,
            address: Some("127.0.0.1"),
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
    node_tx.commit().await?;
    pplx_space_sandbox_store::create::record_created_placement(pool, sandbox_id, node_id).await?;
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::k8s_executions::pool_claim::insert_first_generation(
        &mut *tx,
        sandbox_id,
        &pplx_space_cluster_pool::ClaimedSlotBindSource {
            pod_name: POD_NAME.to_string(),
            pod_namespace: "space".to_string(),
            pod_uid: Some(format!("{POD_NAME}-uid")),
            pod_ip: Some("127.0.0.1".to_string()),
            k8s_node_name: Some("node-a".to_string()),
        },
        SandboxActivationAttemptId::new().as_uuid(),
    )
    .await?;
    tx.commit().await?;
    if suspended == Suspended::ByEvacuation {
        evacuate_paused(pool, sandbox_id, node_id).await?;
    }
    if suspended == Suspended::ByUser {
        // A user restore claims only once the old execution has gone quiet:
        // an hour passing, which no verb can stand in for.
        pplx_space_sandbox_test_fixtures::aged::executions_idle_for_an_hour(pool, sandbox_id)
            .await?;
    }
    // The suspend registers its checkpoint after the row entered `suspended`,
    // and pins it as the sandbox's current local artifact, which a restore
    // without a storage URI loads.
    let artifact = local_artifact.then(LocalArtifactId::new);
    let mut snapshot = pplx_space_snapshot_store::NewSnapshot::new(
        SnapshotId::new(),
        sandbox_id,
        SnapshotKind::Full,
        SnapshotState::Ready,
        pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
        pplx_space_artifact_model::ExactStorageUri::parse(CHECKPOINT_URI)?,
    );
    if let Some(artifact) = artifact {
        snapshot = snapshot.with_artifact(pplx_space_snapshot_store::SnapshotArtifact::new(
            Some(artifact),
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
            None,
        )?);
    }
    let snapshot = snapshot.with_execution_metadata(
        pplx_space_execution_spec::SnapshotExecutionMetadata::new(
            super::environment_placement::execution(Some(E0))?,
        )?,
    );
    let mut tx = pool.begin().await?;
    let (_, outcome) = pplx_space_snapshot_store::insert(&mut *tx, &snapshot).await?;
    if outcome != pplx_space_snapshot_store::InsertOutcome::Created {
        return Err("the checkpoint was already registered".into());
    }
    // The suspend pins a current local artifact either way. When the
    // checkpoint names none, the pin names an artifact no checkpoint
    // records, so a decision that fell back to the pin would still upgrade.
    let pinned = artifact.unwrap_or_else(LocalArtifactId::new);
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut *tx,
        sandbox_id,
        Some((pinned, ArtifactKind::Full)),
        ArtifactOrigin::Suspend,
    )
    .await?;
    tx.commit().await?;

    let pod = Pod {
        metadata: kube::api::ObjectMeta {
            name: Some(POD_NAME.to_string()),
            namespace: Some("space".to_string()),
            uid: Some(format!("{POD_NAME}-uid")),
            ..Default::default()
        },
        status: Some(PodStatus {
            phase: Some("Running".to_string()),
            pod_ip: Some("127.0.0.1".to_string()),
            pod_ips: Some(vec![PodIP {
                ip: "127.0.0.1".to_string(),
            }]),
            ..Default::default()
        }),
        ..Default::default()
    };
    let served = pod.clone();
    let (client, _log) = scripted_kube_client(move |request| {
        if request.method == Method::GET && request.path.ends_with(POD_NAME) {
            pod_reply(&served)
        } else {
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
        }
    });
    let worker = start_sequenced_wake_worker(
        std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        Some(1),
        true,
    )
    .await?;
    let substrate = substrate_with_store_client_proxy_port_and_pod(
        pool.clone(),
        client,
        worker.port,
        Some(pod),
    );
    Ok((substrate, worker))
}

/// What the node publishes for a stopped sandbox: the environment it last
/// ran under.
pub(super) async fn publish_environment(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: pplx_space_accounts::NodeId,
    environment: &str,
) -> Result<(), BoxError> {
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status, execution_metadata)
         VALUES ($1, $2, 'stopped', jsonb_build_object('environment', $3::text))
         ON CONFLICT (sandbox_id) DO UPDATE
            SET status = EXCLUDED.status,
                execution_metadata = EXCLUDED.execution_metadata,
                updated_at = NOW()"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .bind(environment)
    .execute(pool)
    .await?;
    Ok(())
}

/// A forced drain of `node_id` evacuates the `paused` sandbox: its claim
/// marks the sandbox for an evacuation restore and its suspend commits. An
/// operator then undrains the node.
async fn evacuate_paused(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    node_id: pplx_space_accounts::NodeId,
) -> Result<(), BoxError> {
    use pplx_space_node_registration_store::drain_write::{
        DrainColumnsUpdate, update_drain_columns,
    };
    let drain = |phase, set_started_at, drain_mode| DrainColumnsUpdate {
        phase,
        set_started_at,
        clear_started_at: !set_started_at,
        terminate_decrement_capacity: None,
        drain_mode,
    };
    if !update_drain_columns(
        pool,
        node_id,
        drain(
            Some("draining"),
            true,
            Some(pplx_space_node_model::NodeDrainMode::Forced),
        ),
    )
    .await?
    {
        return Err("no node to drain".into());
    }
    if !pplx_space_sandbox_store::drain::claim_evacuation_suspend(
        pool,
        sandbox_id,
        node_id,
        SandboxLifecycle::Paused,
    )
    .await?
    {
        return Err("the drain didn't claim the sandbox".into());
    }
    pplx_space_sandbox_store::drain::commit_evacuation_suspend(pool, sandbox_id).await?;
    if !update_drain_columns(pool, node_id, drain(None, false, None)).await? {
        return Err("no node to undrain".into());
    }
    Ok(())
}

/// A suspended sandbox whose checkpoint E0 produced, restored by a user
/// rather than evacuated, on a scripted node that reports every pod's
/// upgrade done.
async fn user_restore_subject(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> Result<(KubernetesSubstrate, Cluster), BoxError> {
    restore_subject(pool, sandbox_id, false).await
}

/// [`user_restore_subject`], or with `evacuation` the same sandbox a drain is
/// evacuating.
async fn restore_subject(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    evacuation: bool,
) -> Result<(KubernetesSubstrate, Cluster), BoxError> {
    // Only the rows: the scripted cluster below replaces its substrate and
    // node.
    let suspended = if evacuation {
        Suspended::ByEvacuation
    } else {
        Suspended::ByUser
    };
    let _ = suspended_subject(pool, sandbox_id, suspended, true).await?;
    let cluster = Cluster::start(pool, worker_node_id(), backup_enqueued()).await?;
    let substrate = cluster.substrate(pool);
    Ok((substrate, cluster))
}

/// Every Wake `cluster`'s node received.
fn wakes(cluster: &Cluster) -> Vec<pplx_space_sbx_mgr_client::proto::WakeRequest> {
    cluster.node.wakes.lock().unwrap().clone()
}

async fn restore(
    substrate: &KubernetesSubstrate,
    sandbox_id: SandboxId,
) -> Result<pplx_space_substrate::ActivationCompletion, SubstrateError> {
    restore_within(substrate, sandbox_id, Duration::from_secs(2)).await
}

/// A restore under `ready_timeout`; one the test expects to run to its
/// deadline takes a short one.
async fn restore_within(
    substrate: &KubernetesSubstrate,
    sandbox_id: SandboxId,
    ready_timeout: Duration,
) -> Result<pplx_space_substrate::ActivationCompletion, SubstrateError> {
    substrate
        .restore_execution(
            SandboxApiMetricIdentity::native("restore"),
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout,
            },
            RecoveryCharge::exempt_for_tests(),
        )
        .await
}

#[tokio::test(flavor = "current_thread")]
async fn restore_pair_cold_boots_a_deprecated_checkpoint_on_the_default() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&db.pool, sandbox_id).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    deprecate_e0(&db.pool).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::RestoreOnly {
        from: E0.parse()?,
        to: E1.parse()?,
    };
    let result = restore(&substrate, sandbox_id).await;
    let annotations = |key| cluster.pods.created_annotations(key);
    let checkpoints = annotations(SANDBOX_CHECKPOINT_ANNOTATION);
    assert!(!checkpoints.is_empty(), "no pod: {result:?}");
    assert!(
        checkpoints
            .iter()
            .all(|v| v.as_deref() == Some("suspend-cold-boot"))
    );
    for (key, value) in [
        ("space.pplx.net/restore-target-environment", E1),
        (SANDBOX_SUSPEND_RESTORE_SOURCE_NODE_ANNOTATION, "node-a"),
    ] {
        assert!(
            annotations(key).iter().all(|v| v.as_deref() == Some(value)),
            "{key}"
        );
    }
    assert_no_upgrade(&cluster, &db.pool, sandbox_id).await
}

#[tokio::test(flavor = "current_thread")]
async fn restore_pair_leaves_a_deprecated_stopped_start_alone() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, mut substrate, cluster) = start_subject("stopped", true).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::RestoreOnly {
        from: E0.parse()?,
        to: E1.parse()?,
    };
    let result = start(&substrate, sandbox_id).await;
    let checkpoints = cluster
        .pods
        .created_annotations(SANDBOX_CHECKPOINT_ANNOTATION);
    assert!(
        !checkpoints.is_empty(),
        "no start pod: {:?}",
        result.as_ref().err()
    );
    assert!(checkpoints.iter().all(|v| !matches!(
        v.as_deref(),
        Some("suspend-cold-boot" | RUNTIME_UPGRADE_CHECKPOINT)
    )));
    assert!(
        cluster
            .pods
            .created_annotations("space.pplx.net/restore-target-environment")
            .iter()
            .all(Option::is_none)
    );
    assert_no_upgrade(&cluster, &db.pool, sandbox_id).await
}

async fn assert_no_upgrade(
    cluster: &Cluster,
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> Result<(), BoxError> {
    let received = wakes(cluster);
    assert!(!received.is_empty(), "ordinary wake was never sent");
    assert!(received.iter().all(|wake| wake.runtime_upgrade.is_none()));
    assert!(
        cluster
            .worker
            .first_call(super::runtime_upgrade_fixture::GET_RUNTIME_UPGRADE)
            .is_none()
    );
    assert!(
        cluster
            .pods
            .created_annotations(SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION)
            .iter()
            .all(Option::is_none)
    );
    assert!(
        pplx_space_sandbox_store::runtime_upgrade_dispatches::get(pool, sandbox_id)
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_user_restore_off_a_blocked_environment_boots_its_pod_by_the_upgrade()
-> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&db.pool, sandbox_id).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;

    let result = restore(&substrate, sandbox_id).await;

    let checkpoints = cluster
        .pods
        .created_annotations(SANDBOX_CHECKPOINT_ANNOTATION);
    assert!(!checkpoints.is_empty(), "no pod: {result:?}");
    assert!(
        checkpoints
            .iter()
            .all(|checkpoint| checkpoint.as_deref() == Some(RUNTIME_UPGRADE_CHECKPOINT)),
        "{checkpoints:?}"
    );
    let annotation = |key| cluster.pods.created_annotations(key)[0].clone();
    assert_eq!(
        annotation(SANDBOX_RUNTIME_UPGRADE_TARGET_ENVIRONMENT_ANNOTATION).as_deref(),
        Some(E1)
    );
    assert_eq!(
        annotation(SANDBOX_RUNTIME_UPGRADE_MEMORY_LOSS_ANNOTATION).as_deref(),
        Some("true")
    );
    assert!(
        annotation(SANDBOX_RUNTIME_UPGRADE_AUTHORIZATION_ID_ANNOTATION)
            .is_some_and(|authorization| authorization.contains(E0))
    );
    // The node boots only the checkpoint the decision read.
    let pinned = pplx_space_sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .ok_or("no sandbox row")?
        .current_local_artifact_id
        .map(|artifact| artifact.as_uuid());
    assert_eq!(
        annotation(SANDBOX_RUNTIME_UPGRADE_CHECKPOINT_LOCAL_ARTIFACT_ID_ANNOTATION),
        Some(pinned.expect("the subject pins its checkpoint").to_string())
    );
    // The restore keeps its placement: the node holding the checkpoint.
    assert_eq!(
        annotation(SANDBOX_SUSPEND_RESTORE_SOURCE_NODE_ANNOTATION).as_deref(),
        Some("node-a")
    );
    // Every pod of this restore names the same upgrade, and the node was
    // asked for it.
    let operations = cluster
        .pods
        .created_annotations(SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION);
    assert!(
        operations
            .iter()
            .all(|operation| *operation == operations[0]),
        "{operations:?}"
    );
    assert!(
        cluster
            .worker
            .first_call(super::runtime_upgrade_fixture::GET_RUNTIME_UPGRADE)
            .is_some()
    );
    // The Wake acknowledges the route and carries no upgrade, which the node
    // refuses on a Kubernetes Wake.
    let received = wakes(&cluster);
    assert!(!received.is_empty(), "no Wake: {result:?}");
    assert!(
        received.iter().all(|wake| wake.runtime_upgrade.is_none()),
        "{received:?}"
    );
    Ok(())
}

/// With the restore dispatch fence on, a user restore whose pod boots a
/// runtime upgrade takes its fence and holds it while the upgrade settles,
/// then sends its Wake, which clears the fence, as a restore without an
/// upgrade does.
#[tokio::test(flavor = "current_thread")]
async fn a_fenced_restore_booting_an_upgrade_clears_its_fence_as_it_wakes() -> Result<(), BoxError>
{
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&db.pool, sandbox_id).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    substrate.store = substrate
        .store
        .clone()
        .with_restore_dispatch_fence(RestoreDispatchFence::Enabled);
    // Records every fence the restore takes, which its Wake later clears.
    sqlx::raw_sql(sql!(
        "CREATE TABLE fences_taken (token UUID NOT NULL);
         CREATE FUNCTION record_fence() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO fences_taken VALUES (NEW.restore_dispatch_fence_token);
             RETURN NEW;
         END $$;"
    ))
    .execute(&db.pool)
    .await?;
    // A row trigger needs the table, which a schema variant may have renamed
    // out from under a compatibility view.
    let create_trigger = format!(
        "CREATE TRIGGER record_fence
             AFTER UPDATE OF restore_dispatch_fence_token ON {}
             FOR EACH ROW WHEN (NEW.restore_dispatch_fence_token IS NOT NULL)
             EXECUTE FUNCTION record_fence()",
        pplx_space_db_test_fixtures::physical_table("sandbox_k8s_executions")?
    );
    sqlx::query(sqlx::AssertSqlSafe(sql!(create_trigger.as_str())))
        .execute(&db.pool)
        .await?;

    let result = restore(&substrate, sandbox_id).await;

    assert!(result.is_ok(), "{result:?}");
    let taken: i64 = sqlx::query_scalar(sql!("SELECT COUNT(*) FROM fences_taken"))
        .fetch_one(&db.pool)
        .await?;
    assert!(taken > 0, "the restore never took its fence");
    let operations = cluster
        .pods
        .created_annotations(SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION);
    assert!(
        !operations.is_empty() && operations.iter().all(Option::is_some),
        "the restore's pod didn't boot the upgrade: {operations:?}"
    );
    let received = wakes(&cluster);
    assert_eq!(received.len(), 1, "{received:?}");
    assert!(received[0].runtime_upgrade.is_none(), "{received:?}");
    let fenced: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND restore_dispatch_fence_token IS NOT NULL"
    ))
    .bind(sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(fenced, 0, "the Wake's dispatch clears the fence");
    Ok(())
}

/// A user restore's Wake waits for its pod's upgrade to settle: while the
/// node reports the upgrade in progress no Wake reaches it, and once the
/// node reports it done the Wake follows, carrying no upgrade.
#[tokio::test(flavor = "current_thread")]
async fn a_user_restore_wakes_only_once_its_upgrade_settles() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&db.pool, sandbox_id).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.node.report(Report::InProgress);
    let node = std::sync::Arc::clone(&cluster.node);
    let settle = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(3), async {
            while node.asked_pod_uids.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the restore never read the upgrade's outcome");
        let woken_while_unsettled = node.wakes.lock().unwrap().len();
        node.report(Report::Upgraded { publish: true });
        woken_while_unsettled
    });

    let result = restore_within(&substrate, sandbox_id, Duration::from_secs(5)).await;
    let woken_while_unsettled = settle.await?;

    assert_eq!(
        woken_while_unsettled, 0,
        "a Wake preceded the upgrade's outcome"
    );
    let received = wakes(&cluster);
    assert!(
        !received.is_empty(),
        "no Wake after the upgrade settled: {result:?}"
    );
    assert!(
        received.iter().all(|wake| wake.runtime_upgrade.is_none()),
        "{received:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_user_restore_wakes_as_recorded_while_the_decision_is_disabled() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (substrate, cluster) = user_restore_subject(&db.pool, sandbox_id).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    assert!(!substrate.k8s.runtime_upgrade_at_activation.is_enabled());

    let result = restore(&substrate, sandbox_id).await;

    let checkpoints = cluster
        .pods
        .created_annotations(SANDBOX_CHECKPOINT_ANNOTATION);
    assert!(!checkpoints.is_empty(), "no pod: {result:?}");
    assert!(
        checkpoints
            .iter()
            .all(|checkpoint| checkpoint.as_deref() != Some(RUNTIME_UPGRADE_CHECKPOINT)),
        "{checkpoints:?}"
    );
    let received = wakes(&cluster);
    assert!(!received.is_empty(), "{result:?}");
    assert!(
        received.iter().all(|wake| wake.runtime_upgrade.is_none()),
        "{received:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_stranded_sandbox_is_refused_before_any_wake_and_its_restore_released()
-> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&db.pool, sandbox_id).await?;
    // Blocked, with no edge to the default.
    block_e0_for_e1(&db.pool, &[]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;

    let error = restore(&substrate, sandbox_id)
        .await
        .expect_err("a stranded sandbox is refused");

    let SubstrateError::FailedPrecondition { message } = &error else {
        panic!("{error:?}");
    };
    assert!(message.contains(E0) && message.contains(E1), "{message}");
    assert!(wakes(&cluster).is_empty());
    assert!(cluster.pods.created.lock().unwrap().is_empty());
    // The refusal reverts the restore claim, so the sandbox stays restorable
    // once an operator acts.
    let lifecycle = pplx_space_sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .ok_or("no sandbox row")?
        .lifecycle;
    assert_eq!(lifecycle, SandboxLifecycle::Suspended.as_str());
    Ok(())
}

async fn deprecate_e0(pool: &sqlx::PgPool) -> Result<(), BoxError> {
    use pplx_space_runtime_environment_policy_store::{
        PolicyChange, PolicyChangeReason, RuntimeEnvironmentState, set_environment_state,
    };
    let mut tx = pool.begin().await?;
    set_environment_state(
        &mut *tx,
        E0.parse()?,
        RuntimeEnvironmentState::Deprecated,
        &PolicyChange {
            actor: None,
            reason: PolicyChangeReason::new("test deprecation")?,
        },
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

/// A sandbox in `lifecycle` whose last execution E0 ran on `node-a`, with E0
/// blocked (or, with `deprecated`, deprecated) in favor of E1, on a
/// scripted node, with the decision at activation enabled.
async fn start_subject(
    lifecycle: &str,
    deprecated: bool,
) -> Result<
    (
        pplx_space_db_test_fixtures::TestDb,
        SandboxId,
        KubernetesSubstrate,
        Cluster,
    ),
    BoxError,
> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    // The stopped disk's node is the one its start is placed on.
    let (sandbox_id, node_id) = seed_sandbox_on_e0(&pool, lifecycle).await?;
    if deprecated {
        deprecate_e0(&pool).await?;
    }
    let cluster = Cluster::start(&pool, node_id, backup_enqueued()).await?;
    // The start's upgrade boots the sandbox; nothing publishes it stopped.
    cluster.node.report(Report::Upgraded { publish: false });
    let mut substrate = cluster.substrate(&pool);
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    Ok((db, sandbox_id, substrate, cluster))
}

async fn start(
    substrate: &KubernetesSubstrate,
    sandbox_id: SandboxId,
) -> Result<pplx_space_substrate::ExecutionActivation, SubstrateError> {
    start_within(substrate, sandbox_id, Duration::from_secs(2)).await
}

/// A start under `ready_timeout`; one the test expects to run to its deadline
/// takes a short one.
async fn start_within(
    substrate: &KubernetesSubstrate,
    sandbox_id: SandboxId,
    ready_timeout: Duration,
) -> Result<pplx_space_substrate::ExecutionActivation, SubstrateError> {
    substrate
        .start_execution(
            SandboxApiMetricIdentity::native("start"),
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout,
            },
            RecoveryCharge::exempt_for_tests(),
        )
        .await
}

/// Only a stopped sandbox's start moves its runtime; a start that recovers a
/// live lifecycle keeps the environment its execution runs under.
/// A deprecated environment still executes, but a stopped sandbox loses
/// nothing by moving, so it moves too. The upgrade boots in the start's pod,
/// targeting `started`; its Wake only acknowledges the route.
#[rstest::rstest]
#[case::stopped("stopped", false, true)]
#[case::stopped_on_deprecated("stopped", true, true)]
#[case::started("started", false, false)]
#[tokio::test(flavor = "current_thread")]
async fn a_stopped_start_off_a_blocked_environment_boots_its_pod_by_the_upgrade(
    #[case] lifecycle: &str,
    #[case] deprecated: bool,
    #[case] upgrades: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (_db, sandbox_id, substrate, cluster) = start_subject(lifecycle, deprecated).await?;

    let result = start(&substrate, sandbox_id).await;

    let received = wakes(&cluster);
    assert!(!received.is_empty(), "no Wake: {:?}", result.as_ref().err());
    assert!(
        received.iter().all(|wake| wake.runtime_upgrade.is_none()),
        "{received:?}"
    );
    let checkpoints = cluster
        .pods
        .created_annotations(SANDBOX_CHECKPOINT_ANNOTATION);
    assert!(!checkpoints.is_empty(), "no pod");
    assert!(
        checkpoints.iter().all(|checkpoint| (checkpoint.as_deref()
            == Some(RUNTIME_UPGRADE_CHECKPOINT))
            == upgrades),
        "{checkpoints:?}"
    );
    if upgrades {
        cluster.pods.assert_every_create_upgrades(
            cluster
                .pods
                .created_annotations(SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION)[0]
                .as_deref()
                .unwrap(),
            "started",
        );
        let annotation = |key| cluster.pods.created_annotations(key)[0].clone();
        assert_eq!(
            annotation(SANDBOX_RUNTIME_UPGRADE_TARGET_ENVIRONMENT_ANNOTATION).as_deref(),
            Some(E1)
        );
        // A stopped sandbox has no memory to lose.
        assert_eq!(
            annotation(SANDBOX_RUNTIME_UPGRADE_MEMORY_LOSS_ANNOTATION).as_deref(),
            Some("false")
        );
    }
    Ok(())
}

/// A start whose pod doesn't run the sandbox on the target is refused before
/// its Wake: a rollback or a call refused before it began settled it on the
/// old environment, and an upgrade the node hasn't settled is left to a
/// retry. The node's report is the upgrade's outcome, not the pod's: one it
/// upgraded, or found on the target, whose pod's create it refused (as it
/// refuses a retried operation's new pod once the sandbox left the execution
/// the old pod ran) answers a retryable refusal at once rather than a
/// timeout.
#[rstest::rstest]
#[case::rolled_back(Report::RolledBack, false, Some("rolled back"))]
#[case::not_started(Report::Absent, true, Some("refused before it began"))]
#[case::unsettled(Report::InProgress, false, None)]
#[case::upgraded_pod_refused(
    Report::Upgraded { publish: false },
    true,
    Some("create was refused, so the pod doesn't run it")
)]
#[case::on_target_pod_refused(
    Report::AlreadyOnTarget,
    true,
    Some("create was refused, so the pod doesn't run it; the operation already claimed its start")
)]
#[tokio::test(flavor = "current_thread")]
async fn a_start_whose_pod_doesnt_run_the_upgraded_sandbox_never_wakes(
    #[case] report: Report,
    #[case] container_ends: bool,
    #[case] refusal: Option<&str>,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (_db, sandbox_id, substrate, cluster) = start_subject("stopped", false).await?;
    cluster.node.report(report);
    if container_ends {
        cluster.pods.end_container();
    }

    // An unsettled upgrade runs to the start's deadline.
    let ready_timeout = match refusal {
        Some(_) => Duration::from_secs(2),
        None => Duration::from_millis(800),
    };
    let Err(error) = start_within(&substrate, sandbox_id, ready_timeout).await else {
        panic!("the start was not refused");
    };

    match refusal {
        Some(reason) => {
            let SubstrateError::Unavailable { message } = &error else {
                panic!("{error:?}");
            };
            assert!(message.contains(reason), "{message}");
            // Only an operation the node says claimed its start says so.
            assert_eq!(
                message.contains("claimed"),
                reason.contains("claimed"),
                "{message}"
            );
        }
        None => assert!(matches!(error, SubstrateError::Timeout { .. }), "{error:?}"),
    }
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    Ok(())
}

/// A start whose decided upgrade didn't take effect never reports it as
/// done: the sandbox runs on its old environment and the upgrade stays
/// visibly not done. The node rolls the start's pod back and keeps the
/// sandbox published on E0, so the start is refused and its retry boots the
/// same upgrade again rather than starting the sandbox plainly. Only once an
/// operator allows E0 does a start fall back to a plain start, which runs the
/// sandbox on E0; nothing it records names E1, so the next decision, once E0
/// is blocked again, still moves the sandbox.
#[tokio::test(flavor = "current_thread")]
async fn a_start_whose_upgrade_rolled_back_never_reports_it_done() -> Result<(), BoxError> {
    use pplx_space_runtime_environment_policy_store::{
        PolicyChange, PolicyChangeReason, RuntimeEnvironmentState, set_environment_state,
    };
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, substrate, cluster) = start_subject("stopped", false).await?;
    let set_e0 = |state| {
        let pool = db.pool.clone();
        async move {
            let mut tx = pool.begin().await?;
            set_environment_state(
                &mut *tx,
                E0.parse()?,
                state,
                &PolicyChange {
                    actor: None,
                    reason: PolicyChangeReason::new("test policy")?,
                },
            )
            .await?;
            tx.commit().await?;
            Ok::<_, BoxError>(())
        }
    };
    for attempt in ["first", "retry"] {
        // Each attempt's pod rolls back on its own: the node reports the
        // retry's new pod's outcome, not the first pod's.
        cluster.node.report(Report::RolledBack);
        let Err(SubstrateError::Unavailable { message }) = start(&substrate, sandbox_id).await
        else {
            panic!("the {attempt} start wasn't refused retryably");
        };
        assert!(message.contains("rolled back"), "{attempt}: {message}");
    }
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    let operation = cluster
        .pods
        .created_annotations(SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION)[0]
        .clone()
        .unwrap();
    cluster
        .pods
        .assert_every_create_upgrades(&operation, "started");
    assert_eq!(cluster.pods.created_uids().len(), 2);

    // An operator allows E0: the decision keeps the sandbox there, and a
    // fresh substrate reads the policy uncached.
    set_e0(RuntimeEnvironmentState::Allowed).await?;
    cluster.pods.run_containers();
    let substrate = cluster.substrate(&db.pool);
    start(&substrate, sandbox_id).await?;
    assert_eq!(wakes(&cluster).len(), 1);
    let checkpoints = cluster
        .pods
        .created_annotations(SANDBOX_CHECKPOINT_ANNOTATION);
    assert_ne!(
        checkpoints.last().unwrap().as_deref(),
        Some(RUNTIME_UPGRADE_CHECKPOINT),
        "{checkpoints:?}"
    );

    set_e0(RuntimeEnvironmentState::Blocked).await?;
    let substrate = cluster.substrate(&db.pool);
    let decided = substrate
        .decide_runtime_upgrade(
            sandbox_id,
            pplx_space_substrate::runtime_upgrade::UpgradeActivation::Start,
            None,
        )
        .await?
        .expect("the upgrade is still due");
    assert_eq!(decided.movement.from.to_string(), E0);
    assert_eq!(decided.movement.to.to_string(), E1);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_evacuation_restore_keeps_the_sandboxs_environment() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = restore_subject(&db.pool, sandbox_id, true).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;

    // A drain moves the sandbox as it is, even into the started lifecycle.
    let result = substrate
        .restore_evacuated_execution(
            SandboxApiMetricIdentity::ecw("evacuation"),
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(2),
            },
            None,
            SandboxLifecycle::Started,
        )
        .await;

    // Its pod boots no upgrade, and nothing waits on one.
    assert!(
        !cluster.pods.created.lock().unwrap().is_empty(),
        "the evacuation placed no pod: {result:?}"
    );
    assert!(
        cluster
            .pods
            .created_annotations(SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION)
            .iter()
            .all(Option::is_none),
        "the evacuation's pod renders an upgrade"
    );
    assert!(
        cluster
            .pods
            .created_annotations(SANDBOX_CHECKPOINT_ANNOTATION)
            .iter()
            .all(|checkpoint| checkpoint.as_deref() != Some(RUNTIME_UPGRADE_CHECKPOINT)),
        "the evacuation's pod boots through the runtime-upgrade checkpoint"
    );
    assert!(
        cluster.node.asked_pod_uids.lock().unwrap().is_empty(),
        "the evacuation waited on an upgrade's outcome"
    );
    let received = wakes(&cluster);
    assert!(!received.is_empty(), "{result:?}");
    assert!(
        received.iter().all(|wake| wake.runtime_upgrade.is_none()),
        "{received:?}"
    );
    Ok(())
}

/// The policy cache may lag a policy change by its TTL, which is fine for
/// what only moves a stopped disk, but a resume discards memory only on the
/// policy as it is now.
#[tokio::test(flavor = "current_thread")]
async fn a_resume_discards_memory_only_under_the_current_policy() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, _worker) = user_restore_subject(&db.pool, sandbox_id).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    let decide = || {
        substrate.activation_runtime_upgrade(
            sandbox_id,
            pplx_space_substrate::runtime_upgrade::UpgradeActivation::Restore,
            None,
            None,
        )
    };
    // Blocked: the decision upgrades, and the policy is now cached.
    assert!(decide().await?.is_some());

    // An operator allows E0 again within the cache's TTL.
    {
        use pplx_space_runtime_environment_policy_store::{
            PolicyChange, PolicyChangeReason, RuntimeEnvironmentState, set_environment_state,
        };
        let mut tx = db.pool.begin().await?;
        set_environment_state(
            &mut *tx,
            E0.parse()?,
            RuntimeEnvironmentState::Allowed,
            &PolicyChange {
                actor: None,
                reason: PolicyChangeReason::new("test unblock")?,
            },
        )
        .await?;
        tx.commit().await?;
    }
    assert!(
        decide().await?.is_none(),
        "the resume must restore as recorded, keeping its memory"
    );
    Ok(())
}

/// A checkpoint from before execution metadata, on a cluster that permits
/// legacy unbound work: node-manager restores it as a historical contract
/// whatever E0's state, so the control plane neither strands it nor moves
/// it, even with E0 blocked.
#[tokio::test(flavor = "current_thread")]
async fn a_pre_metadata_checkpoint_restores_as_recorded_while_legacy_work_is_permitted()
-> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    // The shared subject's checkpoint, at `CHECKPOINT_URI`, records no
    // execution metadata.
    let (mut substrate, _wake_attempts, _pod_gets, _worker) =
        paused_restore_test_subject(&db.pool, sandbox_id, Some(1), true).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;

    let upgrade = substrate
        .activation_runtime_upgrade(
            sandbox_id,
            pplx_space_substrate::runtime_upgrade::UpgradeActivation::Restore,
            Some(CHECKPOINT_URI),
            None,
        )
        .await?;
    assert_eq!(upgrade, None);
    Ok(())
}

/// A resume's upgrade must name the checkpoint the node may boot, by its
/// local artifact. A checkpoint without that identity is left to the node's
/// own restore rather than upgraded on a copy nothing can vouch for.
#[tokio::test(flavor = "current_thread")]
async fn a_resume_upgrades_only_a_checkpoint_with_a_local_artifact_identity() -> Result<(), BoxError>
{
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    assert!(
        resume_decision(true).await?.is_some(),
        "the identified checkpoint upgrades"
    );
    assert_eq!(resume_decision(false).await?, None);
    Ok(())
}

/// The upgrade a resume of a user-suspended sandbox off blocked E0 decides
/// for its checkpoint at [`CHECKPOINT_URI`], registered with its local
/// artifact or without it.
async fn resume_decision(
    local_artifact: bool,
) -> Result<Option<super::super::pod_runtime_upgrade::PodUpgrade>, BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, _worker) =
        suspended_subject(&db.pool, sandbox_id, Suspended::ByUser, local_artifact).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    Ok(substrate
        .activation_runtime_upgrade(
            sandbox_id,
            pplx_space_substrate::runtime_upgrade::UpgradeActivation::Restore,
            Some(CHECKPOINT_URI),
            None,
        )
        .await?)
}

/// Only a start's or resume's restore pod renders an upgrade. A cold create's
/// context can't carry one, so a materialization handed an upgrade creates
/// its pod without it, and nothing boots the upgrade there.
#[tokio::test(flavor = "current_thread")]
async fn an_upgrade_is_never_rendered_on_a_cold_create_pod() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    // A created sandbox with no prior state materializes on a cold create pod.
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "created").await?;
    let node_id = pplx_space_k8s_node_id::space_k8s_node_id("node-a", "worker");
    let cluster = Cluster::start(&db.pool, node_id, backup_enqueued()).await?;
    let substrate = cluster.substrate(&db.pool);
    let sandbox = substrate.store.require_sandbox(sandbox_id).await?;
    let upgrade = super::super::pod_runtime_upgrade::PodUpgrade {
        operation_id: uuid::Uuid::now_v7(),
        target: E1.parse()?,
        authorization_id: format!("runtime-environment-blocked:{E0}"),
        authorization_reason: "test".to_string(),
        memory_loss: false,
        target_state: pplx_space_sandbox_pod::PodRuntimeUpgradeTargetState::Started,
        checkpoint_local_artifact_id: None,
    };

    substrate
        .ensure_pod_exists(
            &sandbox,
            None,
            None,
            None,
            super::super::PodMaterializationOwnership::new(None, None, None)
                .upgrading_runtime(Some(upgrade)),
        )
        .await
        .map_err(|error| error.into_error())?;

    let checkpoints = cluster
        .pods
        .created_annotations(SANDBOX_CHECKPOINT_ANNOTATION);
    assert_eq!(checkpoints.len(), 1, "{checkpoints:?}");
    assert_ne!(
        checkpoints[0].as_deref(),
        Some(RUNTIME_UPGRADE_CHECKPOINT),
        "a cold create pod booted the upgrade"
    );
    assert_eq!(
        cluster
            .pods
            .created_annotations(SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION),
        vec![None]
    );
    Ok(())
}

/// A resume whose pod doesn't run the sandbox on the target is refused
/// before its Wake, with a retryable refusal. A rollback left the sandbox on
/// its checkpoint, so it goes back to `suspended`, restorable. An upgrade
/// that reached the target before the pod failed booted the sandbox and
/// retired the checkpoint this restore read, which may exist nowhere else:
/// the restore stays `restoring`, placed on the node, never reverted, and
/// the node's publication of the sandbox stopped converges it there.
#[rstest::rstest]
#[case::rolled_back(Report::RolledBack, false, "rolled back", SandboxLifecycle::Suspended)]
#[case::pod_failed_after_the_target(
    Report::Upgraded { publish: false },
    true,
    "create was refused",
    SandboxLifecycle::Restoring
)]
#[case::create_refused_after_the_target(
    Report::PodRefused { already_on_target: false },
    false,
    "but its pod's create was refused",
    SandboxLifecycle::Restoring
)]
#[case::create_refusal_kept_after_the_row_went(
    Report::KeptPodRefused,
    false,
    "but its pod's create was refused",
    SandboxLifecycle::Restoring
)]
#[tokio::test(flavor = "current_thread")]
async fn a_resume_whose_pod_doesnt_run_the_upgraded_sandbox_never_wakes(
    #[case] report: Report,
    #[case] container_ends: bool,
    #[case] reason: &str,
    #[case] left: SandboxLifecycle,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&db.pool, sandbox_id).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.node.report(report);
    if container_ends {
        cluster.pods.end_container();
    }

    let error = restore(&substrate, sandbox_id).await.unwrap_err();

    let SubstrateError::Unavailable { message } = &error else {
        panic!("{error:?}");
    };
    assert!(message.contains(reason), "{message}");
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    let (lifecycle, active_node_id): (String, Option<pplx_space_accounts::NodeId>) =
        sqlx::query_as(sql!(
            "SELECT lifecycle, active_node_id FROM sandboxes WHERE id = $1"
        ))
        .bind(sandbox_id)
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(lifecycle, left.as_str());
    if left == SandboxLifecycle::Restoring {
        assert!(
            active_node_id.is_some(),
            "the restore left the upgraded sandbox on no node"
        );
    }
    Ok(())
}

/// A resume whose upgrade the node rolled back reverts to `suspended`, and
/// with abandoned-restore retirement on that revert retires the execution
/// the restore created. The revert retires only an execution that still
/// carries the restore's activation attempt, so the attempt is given up after
/// the revert, not before it: given up first, the revert would keep the
/// execution active and point its retry at it.
#[tokio::test(flavor = "current_thread")]
async fn a_rolled_back_resume_retires_its_execution_when_retirement_is_on() -> Result<(), BoxError>
{
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&db.pool, sandbox_id).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    substrate.k8s.abandoned_restore_retirement =
        pplx_space_substrate::AbandonedRestoreRetirement::Enabled;
    cluster.node.report(Report::RolledBack);
    // The suspend retired the old execution, so the restore creates its own;
    // a revert never retires an execution a claim reused.
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    // The checkpoint predates the restore's claim, which is what proves it
    // the revert's source, so the revert may retire the execution.
    sqlx::query(sql!(
        "UPDATE snapshots SET timestamp = NOW() - INTERVAL '1 hour' WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;

    let error = restore(&substrate, sandbox_id).await.unwrap_err();

    assert!(
        matches!(&error, SubstrateError::Unavailable { message } if message.contains("rolled back")),
        "{error:?}"
    );
    let lifecycle: String =
        sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(sandbox_id)
            .fetch_one(&db.pool)
            .await?;
    assert_eq!(lifecycle, SandboxLifecycle::Suspended.as_str());
    let active: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(active, 0, "the revert left the restore's execution active");
    Ok(())
}

/// A restore or a start that joins another attempt's claim on the execution,
/// one still inside its lease targeting `started`, reads the pod that
/// attempt places. While that attempt hasn't sent the pod's create, no pod
/// at the execution's name settles nothing: the owner's pod may still boot
/// the upgrade. So the joiner waits to its deadline and answers its
/// retryable timeout, which its cleanup treats as node work that may still
/// run: a restore keeps the sandbox `restoring` rather than reverting it to
/// `suspended`, and the owner's claim and execution stay as they were.
#[rstest::rstest]
#[case::restore(true)]
#[case::start(false)]
#[tokio::test(flavor = "current_thread")]
async fn a_joiner_doesnt_settle_on_a_pod_its_owner_hasnt_created(
    #[case] restores: bool,
) -> Result<(), BoxError> {
    use std::sync::atomic::Ordering;
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (_db, pool, sandbox_id, mut substrate, cluster) = if restores {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let sandbox_id = SandboxId::new();
        let (substrate, cluster) = user_restore_subject(&pool, sandbox_id).await?;
        block_e0_for_e1(&pool, &[E1]).await?;
        (db, pool, sandbox_id, substrate, cluster)
    } else {
        let (db, sandbox_id, substrate, cluster) = start_subject("stopped", false).await?;
        let pool = db.pool.clone();
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET active = TRUE WHERE sandbox_id = $1"
        ))
        .bind(sandbox_id)
        .execute(&pool)
        .await?;
        (db, pool, sandbox_id, substrate, cluster)
    };
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    // The owner claimed the execution and hasn't created its pod: nothing
    // recorded a pod UID or an address. A start's execution names no node
    // either, so without the pod the wait would read the operation as never
    // begun. A restore's keeps the node holding its checkpoint, which the
    // restore needs as its source, so without the pod the wait would read
    // the node's report as the pod's create refused.
    let owner: uuid::Uuid = sqlx::query_scalar(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = attempt.id,
                activation_attempt_target_state = 'started',
                activation_attempt_expires_at = NOW() + INTERVAL '5 minutes',
                state = 'creating', pod_uid = NULL, pod_ip = NULL,
                k8s_node_name = CASE WHEN $2 THEN k8s_node_name END
           FROM (SELECT gen_random_uuid() AS id) attempt
          WHERE sandbox_id = $1 AND active
      RETURNING activation_attempt_id"
    ))
    .bind(sandbox_id)
    .bind(restores)
    .fetch_one(&pool)
    .await?;
    *cluster.pods.pod.lock().unwrap() = None;

    let error = if restores {
        restore_within(&substrate, sandbox_id, Duration::from_millis(800))
            .await
            .map(drop)
    } else {
        start_within(&substrate, sandbox_id, Duration::from_millis(800))
            .await
            .map(drop)
    }
    .expect_err("the joiner settled");

    assert!(matches!(error, SubstrateError::Timeout { .. }), "{error:?}");
    assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 0);
    assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 0);
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    let (lifecycle, attempt, active): (String, Option<uuid::Uuid>, Option<bool>) =
        sqlx::query_as(sql!(
            "SELECT s.lifecycle, e.activation_attempt_id, e.active
               FROM sandboxes s
               LEFT JOIN sandbox_k8s_executions e
                      ON e.sandbox_id = s.id AND e.activation_attempt_id IS NOT NULL
              WHERE s.id = $1"
        ))
        .bind(sandbox_id)
        .fetch_one(&pool)
        .await?;
    if restores {
        assert_eq!(lifecycle, SandboxLifecycle::Restoring.as_str());
    }
    assert_eq!((attempt, active), (Some(owner), Some(true)));
    Ok(())
}

/// A joiner that saw its owner's pod, the one the execution records, reads it
/// as gone once it's no longer there, not as one still to be created: the
/// owner creates a pod only after a materialization clears the recorded pod,
/// so nothing runs for the upgrade. The joiner settles on the node's report
/// for that pod (here a rollback) instead of waiting out its deadline. A
/// start joins here: a second restore meets the owner's restore lease first.
#[tokio::test(flavor = "current_thread")]
async fn a_joiner_settles_once_its_owners_recorded_pod_is_gone() -> Result<(), BoxError> {
    use std::sync::atomic::Ordering;
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (_db, sandbox_id, mut substrate, cluster) = start_subject("stopped", false).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    let activate = async |substrate: &KubernetesSubstrate, within: Duration| {
        start_within(substrate, sandbox_id, within).await.map(drop)
    };
    // The owner places its pod and runs out its wait while the node is still
    // booting the upgrade, keeping its pod and its claim's lease.
    cluster.pods.keep_creating();
    cluster.node.report(Report::InProgress);
    let owner = activate(&substrate, Duration::from_millis(800))
        .await
        .expect_err("the owner settled");
    assert!(matches!(owner, SubstrateError::Timeout { .. }), "{owner:?}");
    assert!(cluster.pods.exists(), "the owner's pod is gone");

    // The joiner sees that pod; then the node rolls the upgrade back for it
    // and the pod goes. The rollback waits for the joiner's read of the
    // node for the owner's pod, so the joiner has seen it first.
    let node = std::sync::Arc::clone(&cluster.node);
    let pods = std::sync::Arc::clone(&cluster.pods);
    let owner_pod = cluster.pods.current_uid();
    let asked_before = cluster.node.asked_pod_uids.lock().unwrap().len();
    let rollback = tokio::spawn(async move {
        let joiner_saw_the_pod =
            || node.asked_pod_uids.lock().unwrap()[asked_before..].contains(&owner_pod);
        tokio::time::timeout(Duration::from_secs(3), async {
            while !joiner_saw_the_pod() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the joiner never read the node for its owner's pod");
        *pods.pod.lock().unwrap() = None;
        node.report(Report::RolledBack);
    });
    let error = activate(&substrate, Duration::from_secs(3))
        .await
        .expect_err("the joiner reported the rollback as a success");
    rollback.await?;

    assert!(
        matches!(&error, SubstrateError::Unavailable { message } if message.contains("rolled back")),
        "{error:?}"
    );
    assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 1);
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    Ok(())
}

/// The materialization fails after it created the pod carrying the upgrade:
/// the pod's node is gone from the API by the time its placement is
/// recorded, or the pod's metadata can't be persisted. The pod's shim may be
/// running the upgrade, so the failure isn't a clean one and the pod isn't
/// deleted: a restore keeps `restoring` and its pod instead of reverting to
/// `suspended`, and a start keeps its attempt's claim on the execution until
/// its lease ends, as for an upgrade that hasn't settled.
#[rstest::rstest]
#[case::restore_node_gone(true, false)]
#[case::start_node_gone(false, false)]
#[case::restore_metadata_unpersisted(true, true)]
#[case::start_metadata_unpersisted(false, true)]
#[tokio::test(flavor = "current_thread")]
async fn a_materialization_failing_after_its_upgrade_pod_was_created_isnt_clean(
    #[case] restores: bool,
    #[case] metadata_unpersisted: bool,
) -> Result<(), BoxError> {
    use std::sync::atomic::Ordering;
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (_db, pool, sandbox_id, cluster) = if restores {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let sandbox_id = SandboxId::new();
        let (_, cluster) = user_restore_subject(&pool, sandbox_id).await?;
        block_e0_for_e1(&pool, &[E1]).await?;
        (db, pool, sandbox_id, cluster)
    } else {
        let (db, sandbox_id, _, cluster) = start_subject("stopped", false).await?;
        let pool = db.pool.clone();
        (db, pool, sandbox_id, cluster)
    };
    let mut substrate = if metadata_unpersisted {
        // The store refuses to record the created pod's UID.
        sqlx::raw_sql(sql!(
            "CREATE FUNCTION refuse_pod_uid() RETURNS trigger AS $$
             BEGIN RAISE EXCEPTION 'pod metadata refused'; END $$ LANGUAGE plpgsql;
             CREATE TRIGGER refuse_pod_uid
                 BEFORE UPDATE OF pod_uid ON sandbox_k8s_executions
                 FOR EACH ROW WHEN (NEW.pod_uid IS NOT NULL)
                 EXECUTE FUNCTION refuse_pod_uid();"
        ))
        .execute(&pool)
        .await?;
        cluster.substrate(&pool)
    } else {
        // Placement reads the Node from the API, which no longer has it.
        cluster.pods.node_gone.store(true, Ordering::SeqCst);
        cluster.substrate_with_nodes(&pool, Vec::new())
    };
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;

    let error = if restores {
        restore(&substrate, sandbox_id).await.map(drop)
    } else {
        start(&substrate, sandbox_id).await.map(drop)
    }
    .expect_err("the materialization failed");

    // Retryable either way (503).
    assert!(
        matches!(
            error,
            SubstrateError::Unavailable { .. } | SubstrateError::RestoreInFlight { .. }
        ),
        "{error:?}"
    );
    assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 1);
    assert!(cluster.pods.exists(), "the upgrade's pod was deleted");
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    let (lifecycle, attempt_live): (String, bool) = sqlx::query_as(sql!(
        "SELECT s.lifecycle,
                COALESCE(e.activation_attempt_id IS NOT NULL
                         AND e.activation_attempt_expires_at > NOW(), FALSE)
           FROM sandboxes s
           LEFT JOIN sandbox_k8s_executions e ON e.sandbox_id = s.id AND e.active
          WHERE s.id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&pool)
    .await?;
    if restores {
        assert_eq!(lifecycle, SandboxLifecycle::Restoring.as_str());
    } else {
        assert!(attempt_live, "the start gave its claim up");
    }
    Ok(())
}

/// How a cross-node re-drive fails once it sent the create of a successor
/// that renders a runtime upgrade.
#[derive(Clone, Copy, Debug)]
enum RedriveFailure {
    /// The store refuses to record the successor's UID.
    MetadataUnpersisted,
    /// Kubernetes commits the successor but its answer is lost.
    CreateAnswerLost,
    /// The request is dropped while the create is in flight.
    Cancelled,
}

/// An upgrade-enabled restore whose source-pinned pod came back
/// unschedulable re-drives it cross-node, and the successor's shim runs the
/// upgrade at container create. A failure once that create was sent (the
/// successor's metadata can't be persisted, or Kubernetes committed it and
/// its answer was lost), or the request being dropped there, leaves the
/// successor and its `creating` claim for the operation's retry, which
/// hydrates the pod and reads the outcome. The failure answers retryably.
#[rstest::rstest]
#[case::metadata_unpersisted(RedriveFailure::MetadataUnpersisted)]
#[case::create_answer_lost(RedriveFailure::CreateAnswerLost)]
#[case::cancelled(RedriveFailure::Cancelled)]
#[tokio::test(flavor = "current_thread")]
async fn a_redrive_failing_after_its_upgrade_successor_was_sent_keeps_it(
    #[case] failure: RedriveFailure,
) -> Result<(), BoxError> {
    use std::sync::atomic::Ordering;

    use crate::pod_runtime_upgrade::PodUpgrade;
    use pplx_space_sandbox_pod::PodRuntimeUpgradeTargetState;
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (substrate, cluster) = user_restore_subject(&db.pool, sandbox_id).await?;
    // An earlier attempt of the restore created the source-pinned pod and
    // persisted its UID, and the scheduler then found the source full.
    sqlx::raw_sql(sql!(
        "UPDATE sandbox_k8s_executions SET state = 'created', pod_ip = NULL;
         UPDATE sandboxes SET lifecycle = 'restoring';"
    ))
    .execute(&db.pool)
    .await?;
    let claim = substrate
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?;
    *cluster.pods.pod.lock().unwrap() = Some(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": claim.row.pod_name,
            "namespace": "space",
            "uid": format!("{}-uid", claim.row.pod_name),
            "resourceVersion": "7",
        },
        "spec": {
            "affinity": { "nodeAffinity": { "requiredDuringSchedulingIgnoredDuringExecution": {
                "nodeSelectorTerms": [{ "matchFields": [{
                    "key": "metadata.name", "operator": "In", "values": ["node-a"],
                }] }],
            } } },
            "containers": [{ "name": "sandbox", "image": "sandbox" }],
        },
        "status": {
            "phase": "Pending",
            "conditions": [{
                "type": "PodScheduled", "status": "False", "reason": "Unschedulable",
                "message": "0/1 nodes are available",
            }],
        },
    }));
    match failure {
        RedriveFailure::MetadataUnpersisted => {
            // Under SPACE_TEST_POSTGRES_SCHEMA_VARIANT=execution-record-views,
            // sandbox_k8s_executions is a compatibility view and PostgreSQL
            // rejects row-level BEFORE triggers on views.
            let table = pplx_space_db_test_fixtures::physical_table("sandbox_k8s_executions")?;
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql!(format!(
                "CREATE FUNCTION refuse_pod_uid() RETURNS trigger AS $$
                 BEGIN RAISE EXCEPTION 'pod metadata refused'; END $$ LANGUAGE plpgsql;
                 CREATE TRIGGER refuse_pod_uid
                     BEFORE UPDATE OF pod_uid ON {table}
                     FOR EACH ROW WHEN (NEW.pod_uid IS NOT NULL)
                     EXECUTE FUNCTION refuse_pod_uid();"
            ))))
            .execute(&db.pool)
            .await?;
        }
        RedriveFailure::CreateAnswerLost => cluster
            .pods
            .creates_fail_after_commit
            .store(true, Ordering::SeqCst),
        RedriveFailure::Cancelled => cluster
            .pods
            .creates_hang_after_commit
            .store(true, Ordering::SeqCst),
    }
    let sandbox = substrate.store.require_sandbox(sandbox_id).await?;
    let upgrade = PodUpgrade {
        operation_id: uuid::Uuid::now_v7(),
        target: E1.parse()?,
        authorization_id: "test-authorization".to_string(),
        authorization_reason: "test".to_string(),
        memory_loss: true,
        target_state: PodRuntimeUpgradeTargetState::Started,
        checkpoint_local_artifact_id: None,
    };

    let redrive = substrate.redrive_unschedulable_restore_cross_node_recorded(
        crate::metrics::sandbox::restore::RedrivePath::Retry,
        &sandbox,
        &claim,
        SandboxLifecycle::Restoring,
        Some("node-a"),
        None,
        None,
        None,
        Some(&upgrade),
    );
    if matches!(failure, RedriveFailure::Cancelled) {
        // Cancelled once the API has committed the successor, whose create
        // then hangs. The re-drive disarms its claim guard before it sends
        // an upgrade successor's create, so the drop spawns no cleanup.
        let pods = std::sync::Arc::clone(&cluster.pods);
        let committed = async move {
            while pods.creates.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            outcome = redrive => panic!(
                "the re-drive finished while its create hung: {}",
                outcome.is_ok()
            ),
            committed = tokio::time::timeout(Duration::from_secs(5), committed) => {
                committed.expect("the successor's create never committed");
            }
        }
        // Drain any background cleanup the dropped re-drive spawned before
        // checking the pod and claim, so removing the pre-POST disarm fails
        // here rather than racing the detached task.
        substrate.task_tracker.close();
        substrate.task_tracker.wait().await;
    } else {
        let error = match redrive.await {
            Err(error) => error,
            Ok(outcome) => panic!(
                "the re-drive ended {}",
                match outcome {
                    super::super::pod_ops::RedriveOutcome::Redriven(_) => "redriven",
                    super::super::pod_ops::RedriveOutcome::PodRetained { .. } =>
                        "with the pod retained",
                    super::super::pod_ops::RedriveOutcome::OwnershipLost => "with ownership lost",
                }
            ),
        };
        assert!(
            matches!(error, SubstrateError::RestoreInFlight { .. }),
            "{error:?}"
        );
    }

    assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 1);
    // Only the unschedulable pinned pod was deleted.
    assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 1);
    assert!(cluster.pods.exists(), "the upgrade's successor was deleted");
    // The pod kept is the successor, not the pinned pod it replaced.
    assert_ne!(
        cluster.pods.current_uid(),
        Some(format!("{}-uid", claim.row.pod_name)),
        "the pinned predecessor is the pod kept"
    );
    let claim_row: Option<(String, bool)> = sqlx::query_as(sql!(
        "SELECT state, active FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(sandbox_id)
    .bind(claim.row.generation)
    .fetch_optional(&db.pool)
    .await?;
    assert_eq!(claim_row, Some(("creating".to_string(), true)));
    Ok(())
}

/// The live activation claim on the sandbox's executions, if any: its
/// attempt, and whether its lease still runs.
async fn live_claim(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> Result<Option<(uuid::Uuid, bool)>, BoxError> {
    Ok(sqlx::query_as(sql!(
        "SELECT activation_attempt_id, activation_attempt_expires_at > NOW()
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND active AND activation_attempt_id IS NOT NULL"
    ))
    .bind(sandbox_id)
    .fetch_optional(pool)
    .await?)
}

/// A start's or a restore's pod whose upgrade the node rolled back, or
/// refused before it began, for that pod, or a start's pod whose create the
/// node refused after it upgraded the sandbox or found it on the target (a
/// restore's is never reverted; see
/// `a_resume_whose_pod_doesnt_run_the_upgraded_sandbox_never_wakes`): the pod stays
/// pending in its create, as a failed sandbox create leaves it, and the
/// report naming it settles the activation anyway. The activation deletes that pod and gives
/// up its attempt, so the retry isn't held off by its lease and places a new
/// pod with a new UID, which the node takes as a new attempt, here one that
/// boots and Wakes. A refusal the node recorded is one it classed as no retry
/// changing, so it answers `FailedPrecondition` (412), not a retryable 503
/// that would invite a loop of pods; the rest are retryable.
#[rstest::rstest]
#[case::start_rolled_back(false, Report::RolledBack, true, "rolled back")]
#[case::start_refused(false, Report::Refused, false, "was refused before it began")]
#[case::restore_rolled_back(true, Report::RolledBack, true, "rolled back")]
#[case::restore_refused(true, Report::Refused, false, "was refused before it began")]
#[case::start_upgraded_pod_refused(
    false,
    Report::PodRefused { already_on_target: false },
    true,
    "but its pod's create was refused, so the pod doesn't run it (the sandbox runs another"
)]
#[case::start_on_target_pod_refused(
    false,
    Report::PodRefused { already_on_target: true },
    true,
    "where it already was, but its pod's create was refused"
)]
// The sandbox's row, and the report with it, went after the node refused
// the pod's create; the refusal it kept for the pod still settles it.
#[case::start_kept_pod_refusal(
    false,
    Report::KeptPodRefused,
    true,
    "but its pod's create was refused, so the pod doesn't run it (the sandbox runs another"
)]
#[tokio::test(flavor = "current_thread")]
async fn a_settled_refusal_deletes_its_pod_and_the_retry_gets_a_new_one(
    #[case] restores: bool,
    #[case] report: Report,
    #[case] retryable: bool,
    #[case] reason: &str,
) -> Result<(), BoxError> {
    use std::sync::atomic::Ordering;
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (_db, pool, sandbox_id, mut substrate, cluster) = if restores {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let sandbox_id = SandboxId::new();
        let (substrate, cluster) = user_restore_subject(&pool, sandbox_id).await?;
        block_e0_for_e1(&pool, &[E1]).await?;
        (db, pool, sandbox_id, substrate, cluster)
    } else {
        let (db, sandbox_id, substrate, cluster) = start_subject("stopped", false).await?;
        let pool = db.pool.clone();
        (db, pool, sandbox_id, substrate, cluster)
    };
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.node.report(report);
    let activate = async |substrate: &KubernetesSubstrate| {
        if restores {
            restore(substrate, sandbox_id).await.map(drop)
        } else {
            start(substrate, sandbox_id).await.map(drop)
        }
    };

    let error = activate(&substrate)
        .await
        .expect_err("the activation settled");

    let message = match &error {
        SubstrateError::Unavailable { message } if retryable => message,
        SubstrateError::FailedPrecondition { message } if !retryable => message,
        _ => panic!("{error:?}"),
    };
    assert!(message.contains(reason), "{message}");
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    assert!(!cluster.pods.exists(), "the settled pod is still there");
    assert_eq!(live_claim(&pool, sandbox_id).await?, None);

    cluster.pods.run_containers();
    cluster.node.report(Report::Upgraded { publish: false });
    if restores {
        // A user restore claims only once the old execution has gone quiet.
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET updated_at = NOW() - INTERVAL '1 hour'
              WHERE sandbox_id = $1"
        ))
        .bind(sandbox_id)
        .execute(&pool)
        .await?;
    }
    // The retry's own outcome doesn't matter: only the pod it reads.
    let _ = activate(&substrate).await;

    assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 2);
    let uids = cluster.pods.created_uids();
    assert_ne!(uids[0], uids[1], "the retry reused the settled pod");
    assert!(!wakes(&cluster).is_empty(), "the retry never woke its pod");
    Ok(())
}

/// A rollback the node reports for another pod (an earlier attempt's) or
/// for no pod (a node that predates the pod field) is no proof the
/// activation's pod is done: the activation waits to its deadline, keeps its
/// pod, which it never deletes, and keeps its claim's lease, as for any
/// outcome it can't confirm. That holds even once the pod's container ended.
/// The same goes for a create the node refused for an earlier pod after it
/// upgraded the sandbox.
#[rstest::rstest]
#[case::start_earlier_pod(false, Report::EarlierRollback, false)]
#[case::start_old_node(false, Report::UnnamedRollback, false)]
#[case::start_old_node_ended(false, Report::UnnamedRollback, true)]
#[case::restore_earlier_pod(true, Report::EarlierRollback, false)]
#[case::restore_old_node_ended(true, Report::UnnamedRollback, true)]
#[case::start_earlier_pod_refused(false, Report::EarlierPodRefused, false)]
#[case::restore_earlier_pod_refused(true, Report::EarlierPodRefused, false)]
#[tokio::test(flavor = "current_thread")]
async fn a_rollback_naming_no_pod_or_another_never_settles_or_deletes(
    #[case] restores: bool,
    #[case] report: Report,
    #[case] container_ends: bool,
) -> Result<(), BoxError> {
    use std::sync::atomic::Ordering;
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (_db, pool, sandbox_id, mut substrate, cluster) = if restores {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let sandbox_id = SandboxId::new();
        let (substrate, cluster) = user_restore_subject(&pool, sandbox_id).await?;
        block_e0_for_e1(&pool, &[E1]).await?;
        (db, pool, sandbox_id, substrate, cluster)
    } else {
        let (db, sandbox_id, substrate, cluster) = start_subject("stopped", false).await?;
        let pool = db.pool.clone();
        (db, pool, sandbox_id, substrate, cluster)
    };
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.pods.keep_creating();
    cluster.node.report(report);
    if container_ends {
        cluster.pods.end_container();
    }

    let error = if restores {
        restore_within(&substrate, sandbox_id, Duration::from_millis(800))
            .await
            .map(drop)
    } else {
        start_within(&substrate, sandbox_id, Duration::from_millis(800))
            .await
            .map(drop)
    }
    .expect_err("the activation settled");

    assert!(matches!(error, SubstrateError::Timeout { .. }), "{error:?}");
    assert!(cluster.pods.exists(), "the pod was deleted");
    assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 0);
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    assert!(
        live_claim(&pool, sandbox_id)
            .await?
            .is_some_and(|(_, live)| live),
        "the activation let its claim go"
    );
    Ok(())
}

#[derive(Clone, Copy)]
enum AccessJoinCase {
    Upgraded,
    RolledBack,
    TerminalNotStarted,
}

/// A request path meeting an in-flight upgrading `start` on a `stopped`
/// sandbox neither fast-dials the running upgrade pod nor wakes it in
/// `ensure_execution_ready_for_access` before the owner's upgrade settles:
/// client lookups skip the unsettled pod, a terminal carrier pod is kept for
/// settlement and replaced on the next start, and an access join settles the
/// carried upgrade first (even on a replica with the flag off) before waking.
#[rstest::rstest]
#[case::upgraded(AccessJoinCase::Upgraded)]
#[case::rolled_back(AccessJoinCase::RolledBack)]
#[case::terminal_not_started(AccessJoinCase::TerminalNotStarted)]
#[tokio::test(flavor = "current_thread")]
async fn an_access_join_settles_its_owners_upgrade(
    #[case] case: AccessJoinCase,
) -> Result<(), BoxError> {
    use pplx_space_auto_lifecycle::{
        AutoLifecyclePolicy, AutoLifecycleWakePolicy, AutoLifecycleWakeSource,
    };
    use pplx_space_sbx_mgr_client::proto::RuntimeUpgradeStatus;
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, mut substrate, cluster) = start_subject("stopped", false).await?;
    let pool = db.pool.clone();
    pplx_space_sandbox_store::set_auto_lifecycle_policy(
        &pool,
        sandbox_id,
        &AutoLifecyclePolicy {
            wake: AutoLifecycleWakePolicy {
                on: vec![AutoLifecycleWakeSource::Command],
            },
            ..AutoLifecyclePolicy::default()
        },
    )
    .await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.node.report(Report::InProgress);
    let owner = start_within(&substrate, sandbox_id, Duration::from_millis(800))
        .await
        .expect_err("the owner settled while the upgrade was in progress");
    assert!(matches!(owner, SubstrateError::Timeout { .. }), "{owner:?}");
    assert!(cluster.pods.exists(), "the owner's running pod is gone");
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    let owner_pod_uid = cluster.pods.current_uid().expect("owner pod has a UID");

    let mut joiner = cluster.substrate_caching_the_pod(&pool);
    joiner.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Disabled;
    let sandbox = joiner.store.require_sandbox(sandbox_id).await?;
    assert!(
        joiner.reachable_runtime_client(sandbox_id).await?.is_none(),
        "reachable_runtime_client dialed an unsettled stopped upgrade pod"
    );
    assert!(
        joiner.probe_runtime_client(sandbox_id).await?.is_none(),
        "probe_runtime_client dialed an unsettled stopped upgrade pod"
    );
    assert!(
        joiner
            .runtime_client(sandbox_id, RecoveryCharge::exempt_for_tests())
            .await
            .is_err(),
        "runtime_client fast-dialed an unsettled stopped upgrade pod"
    );
    assert!(
        joiner
            .access_runtime_client(
                SandboxApiMetricIdentity::native("command"),
                &sandbox,
                ExecutionActivityKind::Command,
                Duration::from_secs(3),
                RecoveryCharge::exempt_for_tests(),
            )
            .await
            .is_err(),
        "access_runtime_client fast-dialed an unsettled stopped upgrade pod"
    );

    match case {
        AccessJoinCase::Upgraded => {
            cluster.node.events.lock().unwrap().clear();
            let node = std::sync::Arc::clone(&cluster.node);
            let expected_uid = owner_pod_uid.clone();
            let settle = tokio::spawn(async move {
                tokio::time::timeout(Duration::from_secs(2), async {
                    loop {
                        let polled = node.events.lock().unwrap().iter().any(|event| {
                            *event
                                == NodeEvent::UpgradeObserved {
                                    attempt_id: Some(expected_uid.clone()),
                                    status: RuntimeUpgradeStatus::InProgress,
                                }
                        });
                        if polled {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("the access joiner never polled the owner's runtime upgrade");
                node.report(Report::Upgraded { publish: false });
            });
            let access = joiner
                .ensure_execution_ready_for_access(
                    &sandbox,
                    SandboxApiMetricIdentity::native("command"),
                    Duration::from_secs(3),
                    RecoveryCharge::exempt_for_tests(),
                )
                .await;
            settle.await?;
            assert!(access.is_ok(), "{access:?}");
            assert_eq!(wakes(&cluster).len(), 1);
            let events = cluster.node.events.lock().unwrap().clone();
            let wake_index = events
                .iter()
                .position(|event| *event == NodeEvent::Wake)
                .expect("the access joiner never sent Wake");
            let before_wake = &events[..wake_index];
            assert!(
                before_wake.contains(&NodeEvent::UpgradeObserved {
                    attempt_id: Some(owner_pod_uid.clone()),
                    status: RuntimeUpgradeStatus::InProgress,
                }),
                "missing InProgress poll before Wake: {events:?}"
            );
            assert!(
                before_wake.contains(&NodeEvent::UpgradeObserved {
                    attempt_id: Some(owner_pod_uid),
                    status: RuntimeUpgradeStatus::Upgraded,
                }),
                "Wake arrived before the access joiner received Upgraded: {events:?}"
            );
        }
        AccessJoinCase::RolledBack => {
            cluster.node.report(Report::RolledBack);
            let error = joiner
                .ensure_execution_ready_for_access(
                    &sandbox,
                    SandboxApiMetricIdentity::native("command"),
                    Duration::from_secs(3),
                    RecoveryCharge::exempt_for_tests(),
                )
                .await
                .expect_err("the access joiner woke a rolled-back upgrade pod");
            assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error:?}");
            assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
            assert!(!cluster.pods.exists(), "the rolled-back pod was kept");
        }
        AccessJoinCase::TerminalNotStarted => {
            cluster.node.report(Report::Absent);
            cluster.pods.fail_pod();
            let mut terminal_joiner = cluster.substrate_caching_the_pod(&pool);
            terminal_joiner.k8s.runtime_upgrade_at_activation =
                RuntimeUpgradeAtActivation::Disabled;
            assert!(
                terminal_joiner
                    .reachable_runtime_client(sandbox_id)
                    .await?
                    .is_none()
            );
            terminal_joiner
                .runtime_client(sandbox_id, RecoveryCharge::exempt_for_tests())
                .await
                .expect_err("runtime_client succeeded on a failed upgrade carrier pod");
            terminal_joiner
                .access_runtime_client(
                    SandboxApiMetricIdentity::native("command"),
                    &sandbox,
                    ExecutionActivityKind::Command,
                    Duration::from_secs(3),
                    RecoveryCharge::exempt_for_tests(),
                )
                .await
                .expect_err("access_runtime_client succeeded on a failed upgrade carrier pod");
            assert!(
                cluster.pods.exists(),
                "resolve_pod_instance deleted the terminal upgrade carrier pod"
            );
            assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 0);

            let error = terminal_joiner
                .ensure_execution_ready_for_access(
                    &sandbox,
                    SandboxApiMetricIdentity::native("command"),
                    Duration::from_secs(3),
                    RecoveryCharge::exempt_for_tests(),
                )
                .await
                .expect_err("the access joiner woke a failed upgrade carrier pod");
            assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error:?}");
            assert!(
                error.to_string().contains("refused before it began"),
                "resolver wiped the terminal carrier pod before settlement: {error:?}"
            );
            assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
            assert!(cluster.pods.exists());
            assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 0);

            sqlx::query(sql!(
                "UPDATE sandbox_k8s_executions
                    SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
                  WHERE sandbox_id = $1"
            ))
            .bind(sandbox_id)
            .execute(&pool)
            .await?;
            let mut next_start = cluster.substrate_caching_the_pod(&pool);
            next_start.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
            cluster.pods.run_containers();
            cluster.node.report(Report::Upgraded { publish: true });
            next_start
                .ensure_execution_ready_for_access(
                    &sandbox,
                    SandboxApiMetricIdentity::native("command"),
                    Duration::from_secs(3),
                    RecoveryCharge::exempt_for_tests(),
                )
                .await?;
            assert!(cluster.pods.deletes.load(Ordering::SeqCst) >= 1);
            assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 2);
            assert_ne!(
                cluster.pods.current_uid().as_deref(),
                Some(owner_pod_uid.as_str())
            );
            assert_eq!(wakes(&cluster).len(), 1);
        }
    }
    Ok(())
}
