//! A user restore's Wake carries the runtime upgrade the policy and catalog
//! decide, only while the decision is enabled, and a stranded sandbox is
//! refused before any Wake.

use std::time::Duration;

use axum::http::{Method, StatusCode};
use k8s_openapi::api::core::v1::{Pod, PodIP, PodStatus};
use pplx_space_sandbox_model::SandboxActivationAttemptId;

use crate::controllers::substrate::kubernetes::test_fixtures::{
    kube_status, pod_reply, scripted_kube_client,
};
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};

use super::*;
use crate::controllers::substrate::runtime_upgrade::RuntimeUpgradeAtActivation;
use crate::controllers::substrate::{ActivationOptions, RecoveryCharge, SubstrateAdapter};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

const E0: &str = "sha256:0000000000000000000000000000000000000000000000000000000000000000";
const E1: &str = "sha256:1111111111111111111111111111111111111111111111111111111111111111";

/// The worker node the subjects place their sandbox on, which holds the
/// checkpoint and certifies the catalog.
fn worker_node_id() -> pplx_space_accounts::NodeId {
    pplx_space_k8s_node_id::space_k8s_node_id("node-a", "worker")
}

/// The cluster default is E1; E0, which the sandbox's checkpoint was produced
/// by, is blocked. `e0_upgrade_edges` are E0's certified upgrade edges, as
/// the worker's build certifies them.
async fn block_e0_for_e1(pool: &sqlx::PgPool, e0_upgrade_edges: &[&str]) -> Result<(), BoxError> {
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

/// A sandbox its user suspended, whose checkpoint E0 produced.
async fn user_restore_subject(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> Result<
    (
        KubernetesSubstrate,
        kubernetes_tests::SequencedWakeWorkerHandle,
    ),
    BoxError,
> {
    suspended_subject(pool, sandbox_id, Suspended::ByUser, true).await
}

async fn restore(
    substrate: &KubernetesSubstrate,
    sandbox_id: SandboxId,
) -> Result<crate::controllers::substrate::ActivationCompletion, SubstrateError> {
    substrate
        .restore_execution(
            SandboxApiMetricIdentity::native("restore"),
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(2),
            },
            RecoveryCharge::exempt_for_tests(),
        )
        .await
}

#[tokio::test(flavor = "current_thread")]
async fn a_user_restore_off_a_blocked_environment_wakes_by_the_upgrade() -> Result<(), BoxError> {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, worker) = user_restore_subject(&db.pool, sandbox_id).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;

    let result = restore(&substrate, sandbox_id).await;

    let received = worker.received.lock().unwrap().clone();
    let wake = received
        .first()
        .unwrap_or_else(|| panic!("no Wake: {result:?}"));
    let upgrade = wake
        .runtime_upgrade
        .as_ref()
        .unwrap_or_else(|| panic!("the Wake carries no upgrade: {wake:?}"));
    assert_eq!(upgrade.target_environment, E1);
    let authorization = upgrade.authorization.as_ref().unwrap();
    assert!(authorization.memory_loss, "{authorization:?}");
    // The node boots only the checkpoint the decision read.
    let pinned = pplx_space_sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .ok_or("no sandbox row")?
        .current_local_artifact_id
        .map(|artifact| artifact.as_uuid());
    assert_eq!(
        upgrade.checkpoint_local_artifact_id,
        Some(pinned.expect("the subject pins its checkpoint").to_string())
    );
    assert!(authorization.authorization_id.contains(E0));
    // The restore keeps its placement: the node holding the checkpoint.
    assert_eq!(
        wake.start_context
            .as_ref()
            .and_then(|context| context.suspend_restore_source_node.as_deref()),
        Some("node-a"),
        "{wake:?}"
    );
    // Every attempt of this restore names the same upgrade.
    assert!(
        received
            .iter()
            .all(|wake| wake.runtime_upgrade.as_ref() == Some(upgrade)),
        "{received:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_user_restore_wakes_as_recorded_while_the_decision_is_disabled() -> Result<(), BoxError> {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (substrate, worker) = user_restore_subject(&db.pool, sandbox_id).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    assert!(!substrate.k8s.runtime_upgrade_at_activation.is_enabled());

    let result = restore(&substrate, sandbox_id).await;

    let received = worker.received.lock().unwrap().clone();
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
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, worker) = user_restore_subject(&db.pool, sandbox_id).await?;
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
    assert!(worker.received.lock().unwrap().is_empty());
    // The refusal reverts the restore claim, so the sandbox stays restorable
    // once an operator acts.
    let lifecycle = pplx_space_sandbox_store::get(&db.pool, sandbox_id)
        .await?
        .ok_or("no sandbox row")?
        .lifecycle;
    assert_eq!(lifecycle, SandboxLifecycle::Suspended.as_str());
    Ok(())
}

/// Generation 1 of `sandbox_id`, its pod `pod_name` created on `node-a` and
/// then retired.
async fn retired_execution_on_node_a(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    pod_name: &str,
) -> Result<(), BoxError> {
    use pplx_space_sandbox_store::k8s_executions::{claim, materialize, retire};
    claim::insert_creating_claim(pool, sandbox_id, 1, pod_name, "space")
        .await?
        .ok_or("the execution claim conflicted")?;
    if !materialize::record_pod_metadata(pool, sandbox_id, 1, Some("uid-stopped"), None).await? {
        return Err("no execution to record the pod on".into());
    }
    if !materialize::record_node_name(pool, sandbox_id, "node-a").await? {
        return Err("no execution to record the node on".into());
    }
    if !retire::finish_generation(pool, sandbox_id, 1, "replaced").await? {
        return Err("no execution to retire".into());
    }
    Ok(())
}

/// `node_id`'s publication of `sandbox_id` as stopped, running `execution`.
async fn publish_stopped(
    pool: &sqlx::PgPool,
    node_id: pplx_space_accounts::NodeId,
    sandbox_id: SandboxId,
    execution: &serde_json::Value,
) -> Result<(), BoxError> {
    use pplx_space_sandbox_teardown::direct::observed_publication::{
        PublishedObservedState, write_published_observed_states,
    };
    let accepted = write_published_observed_states(
        pool,
        node_id,
        &[PublishedObservedState {
            sandbox_id,
            status: Some("stopped"),
            state_changed_at: None,
            template: None,
            runtime: None,
            spaced_version: None,
            runtime_version: None,
            guest_os: None,
            guest_arch: None,
            state_format_name: None,
            state_format_version: None,
            execution_metadata: Some(execution),
            pid: None,
            namespace: None,
            uptime: None,
            sandbox_owner: None,
            sandbox_user: None,
            image_hash: None,
            snapshots_enabled: false,
            pool_template: None,
            failure_reason: None,
            observed_created_at: None,
            network_tx_bytes: None,
            network_rx_bytes: None,
            disk_usage_bytes: None,
            auto_lifecycle_authority: None,
        }],
    )
    .await?;
    if !matches!(accepted.as_slice(), [row] if row.inserted) {
        return Err("the node's publication wasn't recorded".into());
    }
    Ok(())
}

/// Only a stopped sandbox's start moves its runtime; a start that recovers a
/// live lifecycle keeps the environment its execution runs under.
/// A deprecated environment still executes, but a stopped sandbox loses
/// nothing by moving, so it moves too.
#[rstest::rstest]
#[case::stopped("stopped", false, true)]
#[case::stopped_on_deprecated("stopped", true, true)]
#[case::started("started", false, false)]
#[tokio::test(flavor = "current_thread")]
async fn a_stopped_start_off_a_blocked_environment_wakes_by_the_upgrade(
    #[case] lifecycle: &str,
    #[case] deprecated: bool,
    #[case] upgrades: bool,
) -> Result<(), BoxError> {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, lifecycle).await?;
    // `node-a`, registered as node sync registers it: its id is
    // `worker_node_id()`, the id derived from the Node name the retired
    // execution below records.
    let node_id = pplx_space_node_test_fixtures::register_k8s_node_fixture(
        &pool,
        crate::controllers::substrate::kubernetes::test_fixtures::WORKER_NODE,
        pplx_space_node_model::NodeRole::Worker,
        crate::controllers::substrate::kubernetes::test_fixtures::POD_IP,
    )
    .await?;
    pplx_space_sandbox_store::create::record_created_placement(&pool, sandbox_id, node_id).await?;
    // The stopped disk's node, which its start is placed on: the node the
    // sandbox's retired execution ran on.
    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    retired_execution_on_node_a(&pool, sandbox_id, &pod_name).await?;
    let published = serde_json::to_value(super::environment_placement::execution(Some(E0))?)?;
    publish_stopped(&pool, node_id, sandbox_id, &published).await?;
    block_e0_for_e1(&pool, &[E1]).await?;
    if deprecated {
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
    }
    let worker = start_sequenced_wake_worker(
        std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        Some(1),
        true,
    )
    .await?;
    let mut substrate = substrate_with_store_client_proxy_port_and_pod(
        pool.clone(),
        running_pod_kubernetes_client(std::sync::Arc::default(), "127.0.0.1"),
        worker.port,
        None,
    );
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;

    let result = substrate
        .start_execution(
            SandboxApiMetricIdentity::native("start"),
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(2),
            },
            RecoveryCharge::exempt_for_tests(),
        )
        .await;

    let received = worker.received.lock().unwrap().clone();
    let wake = received
        .first()
        .unwrap_or_else(|| panic!("no Wake: {:?}", result.as_ref().err()));
    assert!(
        received
            .iter()
            .all(|wake| wake.runtime_upgrade.is_some() == upgrades),
        "{received:?}"
    );
    if upgrades {
        let upgrade = wake.runtime_upgrade.as_ref().unwrap();
        assert_eq!(upgrade.target_environment, E1);
        // A stopped sandbox has no memory to lose.
        assert!(!upgrade.authorization.as_ref().unwrap().memory_loss);
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_evacuation_restore_keeps_the_sandboxs_environment() -> Result<(), BoxError> {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, worker) =
        suspended_subject(&db.pool, sandbox_id, Suspended::ByEvacuation, true).await?;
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

    let received = worker.received.lock().unwrap().clone();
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
    if !crate::test_support::enter_sim_worker_process() {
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
            crate::controllers::substrate::runtime_upgrade::UpgradeActivation::Restore,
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
    if !crate::test_support::enter_sim_worker_process() {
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
            crate::controllers::substrate::runtime_upgrade::UpgradeActivation::Restore,
            Some(CHECKPOINT_URI),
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
    if !crate::test_support::enter_sim_worker_process() {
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
) -> Result<Option<pplx_space_sbx_mgr_client::proto::WakeRuntimeUpgrade>, BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, _worker) =
        suspended_subject(&db.pool, sandbox_id, Suspended::ByUser, local_artifact).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    Ok(substrate
        .activation_runtime_upgrade(
            sandbox_id,
            crate::controllers::substrate::runtime_upgrade::UpgradeActivation::Restore,
            Some(CHECKPOINT_URI),
        )
        .await?)
}
