//! The environment a runtime upgrade's pod records and, while the
//! environment placement gate is on, requires a node label for: the
//! upgrade's target, which the pod boots, never the environment the sandbox
//! last ran under, which the upgrade moves off.

use super::super::environment_placement::created_pod_environment;
use super::super::runtime_upgrade_fixture::worker_node;
use super::*;
use pplx_space_node_registration_store::{
    drain_v2,
    drain_write::{DrainColumnsUpdate, update_drain_columns},
};
use pplx_space_sandbox_pod::{ENVIRONMENT_USABLE_LABEL_VALUE, environment_label_key};
use pplx_space_substrate_placement::environment_placement::EnvironmentPlacementGate;

#[derive(Clone, Copy, Debug)]
enum Activation {
    /// A user resumes a suspended sandbox whose checkpoint E0 produced.
    Resume,
    /// [`Self::Resume`] of a checkpoint with no durable copy, so the restore
    /// loads the node's local copy and its pod is pre-bound to that node.
    ResumeFromLocalCopy,
    /// A user starts a stopped sandbox that last ran under E0.
    Start,
    /// [`Self::Start`] with E0 deprecated rather than blocked.
    StartDeprecated,
    /// [`Self::Resume`] with E0's catalog row certifying a memory edge to E1,
    /// which restores the checkpoint under E1 rather than upgrading it.
    ResumeByMemoryEdge,
}

/// The node the fixture places every pod on, publishing `environments`.
fn worker_node_publishing(environments: &[&str]) -> k8s_openapi::api::core::v1::Node {
    let mut node = worker_node();
    let labels = node.metadata.labels.get_or_insert_with(Default::default);
    for environment in environments {
        labels.insert(
            environment_label_key(&environment.parse().unwrap()),
            ENVIRONMENT_USABLE_LABEL_VALUE.to_string(),
        );
    }
    node
}

/// What [`activate`] left: its answer, the database it ran against and
/// the checkpoint annotation and environment of every pod it created.
struct Activated {
    result: Result<(), SubstrateError>,
    db: pplx_space_db_test_fixtures::TestDb,
    sandbox_id: SandboxId,
    checkpoints: Vec<Option<String>>,
    environments: Vec<(Option<String>, bool)>,
}

/// Run `activation` off E0 (blocked, or deprecated for `*Deprecated`) to E1
/// under `gate`, with the node publishing `node_publishes`.
async fn activate(
    activation: Activation,
    gate: EnvironmentPlacementGate,
    node_publishes: &[&str],
    source_in_v2_drain: bool,
) -> Result<Activated, BoxError> {
    let (db, sandbox_id, cluster) = match activation {
        Activation::Resume | Activation::ResumeFromLocalCopy | Activation::ResumeByMemoryEdge => {
            let db = pplx_space_db_test_fixtures::pg_test_db().await?;
            let sandbox_id = SandboxId::new();
            let (_, cluster) = user_restore_subject(&db.pool, sandbox_id).await?;
            block_e0_for_e1(&db.pool, &[E1]).await?;
            if matches!(activation, Activation::ResumeFromLocalCopy) {
                sqlx::query(sql!(
                    "DELETE FROM snapshot_storage_locations
                      WHERE snapshot_id IN (SELECT id FROM snapshots WHERE sandbox_id = $1)"
                ))
                .bind(sandbox_id)
                .execute(&db.pool)
                .await?;
            }
            if matches!(activation, Activation::ResumeByMemoryEdge) {
                sqlx::query(sql!(
                    "UPDATE runtime_environments SET memory_edges = ARRAY[$2::text]
                      WHERE environment_ref = $1"
                ))
                .bind(E0)
                .bind(E1)
                .execute(&db.pool)
                .await?;
            }
            (db, sandbox_id, cluster)
        }
        Activation::Start | Activation::StartDeprecated => {
            let deprecated = matches!(activation, Activation::StartDeprecated);
            let (db, sandbox_id, _, cluster) = start_subject("stopped", deprecated).await?;
            (db, sandbox_id, cluster)
        }
    };
    if source_in_v2_drain {
        let node_id: pplx_space_accounts::NodeId =
            sqlx::query_scalar(sql!("SELECT active_node_id FROM sandboxes WHERE id = $1"))
                .bind(sandbox_id)
                .fetch_one(&db.pool)
                .await?;
        let mut tx = db.pool.begin().await?;
        let drain = DrainColumnsUpdate {
            phase: Some("draining"),
            set_started_at: true,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: None,
        };
        assert!(update_drain_columns(&mut *tx, node_id, drain).await?);
        drain_v2::start_v2_drain(&mut *tx, node_id, 0).await?;
        tx.commit().await?;
    }
    // The subjects' own substrates cache a node that publishes nothing.
    let mut substrate =
        cluster.substrate_with_nodes(&db.pool, vec![worker_node_publishing(node_publishes)]);
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    substrate.k8s.environment_placement = gate;
    let result = match activation {
        Activation::Resume | Activation::ResumeFromLocalCopy | Activation::ResumeByMemoryEdge => {
            restore(&substrate, sandbox_id).await.map(drop)
        }
        Activation::Start | Activation::StartDeprecated => {
            start(&substrate, sandbox_id).await.map(drop)
        }
    };
    let environments = cluster
        .pods
        .created
        .lock()
        .unwrap()
        .iter()
        .map(created_pod_environment)
        .collect();
    Ok(Activated {
        result,
        db,
        sandbox_id,
        checkpoints: cluster
            .pods
            .created_annotations(SANDBOX_CHECKPOINT_ANNOTATION),
        environments,
    })
}

/// The pod renders the upgrade's target, E1, both where shadow records it
/// and where on requires it. A node that publishes only the target takes the
/// pod: the environment the sandbox moves off needn't be usable there.
#[rstest::rstest]
#[case::resume_shadow(Activation::Resume, EnvironmentPlacementGate::Shadow)]
#[case::resume_on(Activation::Resume, EnvironmentPlacementGate::On)]
#[case::start_shadow(Activation::Start, EnvironmentPlacementGate::Shadow)]
#[case::start_on(Activation::Start, EnvironmentPlacementGate::On)]
#[tokio::test(flavor = "current_thread")]
async fn an_upgrade_pod_renders_the_upgrades_target_environment(
    #[case] activation: Activation,
    #[case] gate: EnvironmentPlacementGate,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let activated = activate(activation, gate, &[E1], false).await?;

    let result = &activated.result;
    assert!(result.is_ok(), "{activation:?} under {gate}: {result:?}");
    assert!(!activated.checkpoints.is_empty(), "no pod: {result:?}");
    assert!(
        activated
            .checkpoints
            .iter()
            .all(|checkpoint| checkpoint.as_deref() == Some(RUNTIME_UPGRADE_CHECKPOINT)),
        "{activation:?} should boot by the upgrade: {:?}",
        activated.checkpoints
    );
    assert!(
        activated
            .environments
            .iter()
            .all(|environment| *environment == (Some(E1.to_string()), gate.refuses())),
        "{activation:?} under {gate}: {:?}",
        activated.environments
    );
    Ok(())
}

/// A pod pinned to the node that holds the sandbox's disk or checkpoint skips
/// kube-scheduler, so with the gate on the API checks that node's labels for
/// the upgrade's target before any pod exists: a node that publishes only the
/// environment the sandbox moves off can't boot the upgrade. A start or a
/// resume is refused as a conflict when its upgrade is decided, before it
/// claims the execution, so the sandbox is back where it was — unless that
/// source node is in a v2 drain, which answers the drain's retryable
/// `NodeSealed` (503) instead so the caller retries once the drain uploads or
/// evacuates the sandbox.
#[rstest::rstest]
#[case::resume(Activation::ResumeFromLocalCopy, false)]
#[case::resume_under_v2_drain(Activation::ResumeFromLocalCopy, true)]
#[case::start(Activation::Start, false)]
#[case::start_under_v2_drain(Activation::Start, true)]
#[tokio::test(flavor = "current_thread")]
async fn a_pinned_upgrade_is_refused_before_its_pod_where_the_node_lacks_the_target(
    #[case] activation: Activation,
    #[case] source_in_v2_drain: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let activated = activate(
        activation,
        EnvironmentPlacementGate::On,
        &[E0],
        source_in_v2_drain,
    )
    .await?;

    let error = activated
        .result
        .as_ref()
        .expect_err("the node doesn't publish the upgrade's target");
    match activation {
        Activation::ResumeFromLocalCopy | Activation::Start if source_in_v2_drain => {
            assert!(
                matches!(error, SubstrateError::NodeSealed { .. }),
                "{error:?}"
            );
        }
        Activation::ResumeFromLocalCopy | Activation::Start => {
            assert!(
                matches!(error, SubstrateError::Conflict { message } if message.contains(E1)),
                "{error:?}"
            );
        }
        Activation::Resume | Activation::StartDeprecated | Activation::ResumeByMemoryEdge => {
            unreachable!("not a case of this test")
        }
    }
    assert_released(&activated, activation).await?;
    assert!(
        activated.checkpoints.is_empty(),
        "{:?}",
        activated.checkpoints
    );
    Ok(())
}

/// The sandbox `activated` refused before its execution claim is back in the
/// lifecycle `activation` found it in, on the execution it had, with no
/// upgrade recorded, no activation claim, and (for a resume) no restore lease.
async fn assert_released(activated: &Activated, activation: Activation) -> Result<(), BoxError> {
    let pool = &activated.db.pool;
    let (lifecycle, lease_cleared): (String, bool) = sqlx::query_as(sql!(
        "SELECT lifecycle,
                restore_lease_token IS NULL AND restore_lease_expires_at IS NULL
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(activated.sandbox_id)
    .fetch_one(pool)
    .await?;
    let (expected, resumes) = match activation {
        Activation::Resume | Activation::ResumeFromLocalCopy | Activation::ResumeByMemoryEdge => {
            (SandboxLifecycle::Suspended, true)
        }
        Activation::Start | Activation::StartDeprecated => (SandboxLifecycle::Stopped, false),
    };
    assert_eq!(lifecycle, expected.as_str(), "{activation:?}");
    if resumes {
        assert!(lease_cleared, "{activation:?} left a restore lease");
    }
    let (active, recorded, claims): (i64, i64, i64) = sqlx::query_as(sql!(
        "SELECT COUNT(*) FILTER (WHERE active),
                COUNT(*) FILTER (WHERE runtime_upgrade_operation_id IS NOT NULL),
                COUNT(*) FILTER (WHERE activation_attempt_id IS NOT NULL)
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1"
    ))
    .bind(activated.sandbox_id)
    .fetch_one(pool)
    .await?;
    assert!(
        active <= 1,
        "{activation:?} left {active} active executions"
    );
    assert_eq!(recorded, 0, "{activation:?} recorded an upgrade");
    assert_eq!(claims, 0, "{activation:?} left an activation claim");
    Ok(())
}

/// A deprecated environment still executes, so with the gate on a user's
/// start of a sandbox whose disk node doesn't publish the default starts
/// under the deprecated environment, as recorded, rather than being refused
/// for the upgrade it needn't make. A node that publishes the default still
/// takes the upgrade, and so does any node under `shadow`, which only records
/// the target.
#[rstest::rstest]
#[case::node_lacks_the_default(EnvironmentPlacementGate::On, &[E0], false)]
#[case::node_publishes_the_default(EnvironmentPlacementGate::On, &[E0, E1], true)]
#[case::shadow(EnvironmentPlacementGate::Shadow, &[E0], true)]
#[tokio::test(flavor = "current_thread")]
async fn a_deprecated_start_boots_as_recorded_where_its_node_lacks_the_default(
    #[case] gate: EnvironmentPlacementGate,
    #[case] node_publishes: &[&str],
    #[case] upgrades: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let activated = activate(Activation::StartDeprecated, gate, node_publishes, false).await?;

    let result = &activated.result;
    assert!(result.is_ok(), "{gate}: {result:?}");
    assert!(!activated.checkpoints.is_empty(), "no pod: {result:?}");
    assert!(
        activated
            .checkpoints
            .iter()
            .all(
                |checkpoint| (checkpoint.as_deref() == Some(RUNTIME_UPGRADE_CHECKPOINT))
                    == upgrades
            ),
        "{:?}",
        activated.checkpoints
    );
    let environment = if upgrades { E1 } else { E0 };
    assert!(
        activated
            .environments
            .iter()
            .all(|recorded| *recorded == (Some(environment.to_string()), gate.refuses())),
        "{:?}",
        activated.environments
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_deprecated_start_under_the_gate_reads_its_disk_node_once() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, _, cluster) = start_subject("stopped", true).await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&db.database_url)
        .await?;
    sqlx::raw_sql(sql!(
        "CREATE TEMP SEQUENCE node_k8s_reads;
         CREATE TEMP VIEW pg_temp.node_k8s AS
         WITH counted AS MATERIALIZED (SELECT nextval('pg_temp.node_k8s_reads'))
         SELECT n.* FROM public.node_k8s n CROSS JOIN counted"
    ))
    .execute(&pool)
    .await?;
    let mut substrate =
        cluster.substrate_with_nodes(&pool, vec![worker_node_publishing(&[E0, E1])]);
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    substrate.k8s.environment_placement = EnvironmentPlacementGate::On;
    let upgrade = substrate
        .activation_runtime_upgrade(
            sandbox_id,
            pplx_space_substrate::runtime_upgrade::UpgradeActivation::Start,
            None,
            None,
            0,
        )
        .await?;
    assert!(upgrade.is_some());
    let reads: i64 = sqlx::query_scalar(sql!("SELECT last_value FROM pg_temp.node_k8s_reads"))
        .fetch_one(&pool)
        .await?;
    assert_eq!(reads, 1);
    Ok(())
}

/// A resume through a memory edge loads its checkpoint under the default,
/// while its pod records the checkpoint's producer. While the gate evaluates
/// it would place and count the pod as an environment it doesn't boot, so
/// the API refuses it before any pod, releasing the resume. With the gate
/// off the resume restores as before.
#[rstest::rstest]
#[case::off(EnvironmentPlacementGate::Off)]
#[case::shadow(EnvironmentPlacementGate::Shadow)]
#[case::on(EnvironmentPlacementGate::On)]
#[tokio::test(flavor = "current_thread")]
async fn a_memory_edge_resume_is_refused_while_the_gate_evaluates(
    #[case] gate: EnvironmentPlacementGate,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let activated = activate(Activation::ResumeByMemoryEdge, gate, &[E0, E1], false).await?;

    if gate.evaluates() {
        let error = activated
            .result
            .as_ref()
            .expect_err("refused under the gate");
        assert!(
            matches!(error, SubstrateError::Unsupported { message }
                if message.contains(E0) && message.contains(E1)),
            "{error:?}"
        );
        assert!(
            activated.checkpoints.is_empty(),
            "{:?}",
            activated.checkpoints
        );
        assert_released(&activated, Activation::ResumeByMemoryEdge).await?;
    } else {
        let result = &activated.result;
        assert!(result.is_ok(), "{result:?}");
        assert!(!activated.checkpoints.is_empty(), "no pod: {result:?}");
        assert!(
            activated
                .checkpoints
                .iter()
                .all(|checkpoint| checkpoint.as_deref() != Some(RUNTIME_UPGRADE_CHECKPOINT)),
            "{:?}",
            activated.checkpoints
        );
    }
    Ok(())
}
