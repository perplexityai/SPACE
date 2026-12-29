//! The environment a runtime upgrade's pod records and, while the
//! environment placement gate is on, requires a node label for: the
//! upgrade's target, which the pod boots, never the environment the sandbox
//! last ran under, which the upgrade moves off.

use super::super::egress_forward_rules_placement::{
    created_pod_requires_forward_rules, forward_rules_policy,
};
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
    /// Whether each created pod requires the forward-rules node label.
    forward_rules: Vec<bool>,
}

/// Run `activation` off E0 (blocked, or deprecated for `*Deprecated`) to E1
/// under `gate`, with the node publishing `node_publishes`.
async fn activate(
    activation: Activation,
    gate: EnvironmentPlacementGate,
    node_publishes: &[&str],
    source_in_v2_drain: bool,
) -> Result<Activated, BoxError> {
    let node = worker_node_publishing(node_publishes);
    activate_on(activation, gate, vec![node], source_in_v2_drain, false).await
}

/// [`activate`] with `nodes` in the Node cache, the first the sandbox's, with
/// a policy that has egress forward rules when `forward_rules`.
async fn activate_on(
    activation: Activation,
    gate: EnvironmentPlacementGate,
    nodes: Vec<k8s_openapi::api::core::v1::Node>,
    source_in_v2_drain: bool,
    forward_rules: bool,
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
    if forward_rules {
        set_forward_rules_policy(&db.pool, sandbox_id).await?;
        if !matches!(activation, Activation::Start | Activation::StartDeprecated) {
            retire_suspended_execution(&db.pool, sandbox_id).await?;
        }
    }
    // The subjects' own substrates cache a node that publishes nothing.
    let mut substrate = cluster.substrate_with_nodes(&db.pool, nodes);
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
    let (environments, forward_rules) = {
        let created = cluster.pods.created.lock().unwrap();
        (
            created.iter().map(created_pod_environment).collect(),
            created
                .iter()
                .map(created_pod_requires_forward_rules)
                .collect(),
        )
    };
    Ok(Activated {
        result,
        db,
        sandbox_id,
        checkpoints: cluster
            .pods
            .created_annotations(SANDBOX_CHECKPOINT_ANNOTATION),
        environments,
        forward_rules,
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
/// lifecycle `activation` found it in, with no upgrade recorded, no activation
/// claim, no active execution after a start, and (for a resume) no restore
/// lease.
async fn assert_released(activated: &Activated, activation: Activation) -> Result<(), BoxError> {
    let pool = &activated.db.pool;
    let (expected, resumes) = match activation {
        Activation::Resume | Activation::ResumeFromLocalCopy | Activation::ResumeByMemoryEdge => {
            (SandboxLifecycle::Suspended, true)
        }
        Activation::Start | Activation::StartDeprecated => (SandboxLifecycle::Stopped, false),
    };
    // A refused start leaves no active execution; a refused resume may keep
    // the one it had.
    let max_active = i64::from(resumes);
    let ((lifecycle, lease_cleared), (active, recorded, claims)) = read_until_settled(
        || async {
            let sandbox: (String, bool) = sqlx::query_as(sql!(
                "SELECT lifecycle,
                        restore_lease_token IS NULL AND restore_lease_expires_at IS NULL
                   FROM sandboxes
                  WHERE id = $1"
            ))
            .bind(activated.sandbox_id)
            .fetch_one(pool)
            .await?;
            let executions: (i64, i64, i64) = sqlx::query_as(sql!(
                "SELECT COUNT(*) FILTER (WHERE active),
                        COUNT(*) FILTER (WHERE runtime_upgrade_operation_id IS NOT NULL),
                        COUNT(*) FILTER (WHERE activation_attempt_id IS NOT NULL)
                   FROM sandbox_k8s_executions
                  WHERE sandbox_id = $1"
            ))
            .bind(activated.sandbox_id)
            .fetch_one(pool)
            .await?;
            Ok((sandbox, executions))
        },
        |((lifecycle, lease_cleared), (active, recorded, claims)): &(
            (String, bool),
            (i64, i64, i64),
        )| {
            // Only a refused resume releases on a detached task; a refused
            // start releases inline, so its first read is the one asserted.
            !resumes
                || (lifecycle == expected.as_str()
                    && *lease_cleared
                    && *active <= max_active
                    && *recorded == 0
                    && *claims == 0)
        },
    )
    .await?;
    assert_eq!(lifecycle, expected.as_str(), "{activation:?}");
    if resumes {
        assert!(lease_cleared, "{activation:?} left a restore lease");
    }
    assert!(
        active <= max_active,
        "{activation:?} left {active} active executions"
    );
    assert_eq!(recorded, 0, "{activation:?} recorded an upgrade");
    assert_eq!(claims, 0, "{activation:?} left an activation claim");
    Ok(())
}

/// The sandbox `activated` refused after its execution claim is back in the
/// lifecycle `activation` found it in, with no active execution and (for a
/// resume) no restore lease.
async fn assert_execution_retired(
    activated: &Activated,
    activation: Activation,
) -> Result<(), BoxError> {
    let expected = match activation {
        Activation::Resume | Activation::ResumeFromLocalCopy | Activation::ResumeByMemoryEdge => {
            SandboxLifecycle::Suspended
        }
        Activation::Start | Activation::StartDeprecated => SandboxLifecycle::Stopped,
    };
    let state = read_until_settled(
        || restore_state(&activated.db.pool, activated.sandbox_id),
        |state| state.lifecycle == expected.as_str() && state.lease_seconds.is_none(),
    )
    .await?;
    assert_eq!(state.lifecycle, expected.as_str(), "{activation:?}");
    assert_eq!(state.lease_seconds, None, "{activation:?}: {state:?}");
    assert_eq!(state.active_executions, 0, "{activation:?}: {state:?}");
    Ok(())
}

/// A sandbox's lifecycle, the time its restore lease has left when one is
/// held, and its active executions.
#[derive(Debug, sqlx::FromRow)]
struct RestoreState {
    lifecycle: String,
    lease_seconds: Option<f64>,
    active_executions: i64,
}

async fn restore_state(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> Result<RestoreState, BoxError> {
    Ok(sqlx::query_as(sql!(
        "SELECT lifecycle,
                CASE WHEN restore_lease_token IS NOT NULL AND restore_lease_expires_at > NOW()
                     THEN EXTRACT(EPOCH FROM restore_lease_expires_at - NOW())::FLOAT8
                END AS lease_seconds,
                (SELECT COUNT(*) FROM sandbox_k8s_executions e
                  WHERE e.sandbox_id = s.id AND e.active) AS active_executions
           FROM sandboxes s
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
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

/// [`worker_node_publishing`] the upgrade's target, E1, and the forward-rules
/// node label when `forward_rules_label`.
fn worker_node_for_forward_rules(forward_rules_label: bool) -> k8s_openapi::api::core::v1::Node {
    let mut node = worker_node_publishing(&[E1]);
    if forward_rules_label {
        node.metadata
            .labels
            .get_or_insert_with(Default::default)
            .insert(
                pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL.to_string(),
                pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL_VALUE.to_string(),
            );
    }
    node
}

/// A resume or start whose Pod renders a runtime upgrade, for a sandbox
/// whose policy has egress forward rules, on a node that doesn't publish the
/// forward-rules label: unpinned (a resume from a durable checkpoint), and
/// pinned to the node holding the local checkpoint or the stopped disk. The
/// check refuses it with the retryable `Unavailable` before any Pod is
/// created, and the sandbox is back where it was: `suspended` with no
/// restore lease, or `stopped`, with no active execution.
#[rstest::rstest]
#[case::resume(Activation::Resume)]
#[case::resume_pinned(Activation::ResumeFromLocalCopy)]
#[case::start_pinned(Activation::Start)]
#[tokio::test(flavor = "current_thread")]
async fn an_upgrade_with_forward_rules_and_no_labeled_node_is_released(
    #[case] activation: Activation,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let activated = activate_on(
        activation,
        EnvironmentPlacementGate::Shadow,
        vec![worker_node_for_forward_rules(false)],
        false,
        true,
    )
    .await?;

    let error = activated
        .result
        .as_ref()
        .expect_err("no node publishes the forward-rules label");
    assert!(
        matches!(error, SubstrateError::Unavailable { message }
            if message.contains(pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL)),
        "{activation:?}: {error:?}"
    );
    assert!(
        activated.checkpoints.is_empty(),
        "{activation:?}: {:?}",
        activated.checkpoints
    );
    assert_execution_retired(&activated, activation).await?;
    Ok(())
}

/// The same activations on a node that publishes the label boot by the
/// upgrade, on a Pod that requires the label.
#[rstest::rstest]
#[case::resume(Activation::Resume)]
#[case::resume_pinned(Activation::ResumeFromLocalCopy)]
#[case::start_pinned(Activation::Start)]
#[tokio::test(flavor = "current_thread")]
async fn an_upgrade_with_forward_rules_boots_on_a_labeled_node(
    #[case] activation: Activation,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let activated = activate_on(
        activation,
        EnvironmentPlacementGate::Shadow,
        vec![worker_node_for_forward_rules(true)],
        false,
        true,
    )
    .await?;

    let result = &activated.result;
    assert!(result.is_ok(), "{activation:?}: {result:?}");
    assert!(!activated.checkpoints.is_empty(), "no pod: {result:?}");
    assert!(
        activated
            .checkpoints
            .iter()
            .all(|checkpoint| checkpoint.as_deref() == Some(RUNTIME_UPGRADE_CHECKPOINT)),
        "{activation:?}: {:?}",
        activated.checkpoints
    );
    assert!(
        activated.forward_rules.iter().all(|required| *required),
        "{activation:?}: {:?}",
        activated.forward_rules
    );
    Ok(())
}

/// A plain start, with no runtime upgrade, of a sandbox whose policy has
/// egress forward rules: E0 is deprecated and the disk node publishes only
/// E0, so with the gate on the start boots as recorded on that node. Without
/// the forward-rules label there, the check before its Pod is built refuses
/// it with the retryable `Unavailable`, and the sandbox is `stopped` again
/// with no active execution and no Pod. With the label it boots as recorded
/// on a Pod that requires the label.
#[rstest::rstest]
#[case::unlabeled(false)]
#[case::labeled(true)]
#[tokio::test(flavor = "current_thread")]
async fn a_plain_start_with_forward_rules_needs_its_node_to_publish_the_label(
    #[case] labeled: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let mut node = worker_node_publishing(&[E0]);
    if labeled {
        node.metadata
            .labels
            .get_or_insert_with(Default::default)
            .insert(
                pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL.to_string(),
                pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL_VALUE.to_string(),
            );
    }
    let activated = activate_on(
        Activation::StartDeprecated,
        EnvironmentPlacementGate::On,
        vec![node],
        false,
        true,
    )
    .await?;

    if !labeled {
        let error = activated
            .result
            .as_ref()
            .expect_err("the disk node doesn't publish the forward-rules label");
        assert!(
            matches!(error, SubstrateError::Unavailable { message }
                if message.contains(pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL)),
            "{error:?}"
        );
        assert!(
            activated.checkpoints.is_empty(),
            "{:?}",
            activated.checkpoints
        );
        assert_eq!(
            sandbox_lifecycle(&activated.db.pool, activated.sandbox_id).await?,
            "stopped"
        );
        let active = execution_rows(&activated.db.pool, activated.sandbox_id)
            .await?
            .iter()
            .filter(|execution| execution.active)
            .count();
        assert_eq!(active, 0, "the refused start left an active execution");
        return Ok(());
    }
    let result = &activated.result;
    assert!(result.is_ok(), "{result:?}");
    assert!(!activated.checkpoints.is_empty(), "no pod: {result:?}");
    assert!(
        activated
            .checkpoints
            .iter()
            .all(|checkpoint| checkpoint.as_deref() != Some(RUNTIME_UPGRADE_CHECKPOINT)),
        "a plain start boots as recorded: {:?}",
        activated.checkpoints
    );
    assert!(
        activated.forward_rules.iter().all(|required| *required),
        "{:?}",
        activated.forward_rules
    );
    Ok(())
}

/// A start that renders a runtime upgrade is pinned to its disk's node. With
/// that node unlabeled and another node labeled, the check refuses it on the
/// disk's node, as `Unavailable` naming that node, and leaves no active
/// execution.
#[tokio::test(flavor = "current_thread")]
async fn an_upgrade_start_is_checked_on_its_disk_node() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let labels = worker_node_for_forward_rules(true)
        .metadata
        .labels
        .unwrap_or_default();
    let elsewhere =
        (*node_with_network_slots("labeled-elsewhere", labels, Some(8), None, true, false)).clone();
    let activated = activate_on(
        Activation::Start,
        EnvironmentPlacementGate::Shadow,
        vec![worker_node_for_forward_rules(false), elsewhere],
        false,
        true,
    )
    .await?;

    let error = activated
        .result
        .as_ref()
        .expect_err("the disk's node doesn't publish the forward-rules label");
    assert!(
        matches!(error, SubstrateError::Unavailable { message }
            if message.contains(&format!("node {WORKER_NODE}"))),
        "{error:?}"
    );
    assert!(
        activated.checkpoints.is_empty(),
        "{:?}",
        activated.checkpoints
    );
    assert_execution_retired(&activated, Activation::Start).await?;
    Ok(())
}

/// A sandbox whose policy has egress forward rules and whose resume placed its
/// upgrade's Pod on a labeled node and ran out its wait with the Pod still
/// creating. Its restore lease and activation attempt have since lapsed, and
/// its execution is an hour old in `state`.
async fn resume_left_on_its_upgrade_pod(
    pool: &sqlx::PgPool,
    state: &str,
) -> Result<(SandboxId, Cluster), BoxError> {
    let sandbox_id = SandboxId::new();
    let (_, cluster) = user_restore_subject(pool, sandbox_id).await?;
    block_e0_for_e1(pool, &[E1]).await?;
    set_forward_rules_policy(pool, sandbox_id).await?;
    let substrate = upgrading_substrate(&cluster, pool, false, true);
    cluster.pods.keep_creating();
    cluster.node.report(Report::InProgress);
    let earlier = restore_within(&substrate, sandbox_id, Duration::from_millis(800))
        .await
        .expect_err("the earlier resume settled");
    assert!(
        matches!(
            earlier,
            SubstrateError::Timeout { .. } | SubstrateError::RestoreInFlight { .. }
        ),
        "{earlier:?}"
    );
    assert!(cluster.pods.exists());
    lapse_restore(pool, sandbox_id).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET state = $2
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .bind(state)
    .execute(pool)
    .await?;
    Ok((sandbox_id, cluster))
}

/// The execution `sandbox_id`'s suspend left active is retired, as the reaper
/// retires it, so the next resume claims a new one.
async fn retire_suspended_execution(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> Result<(), BoxError> {
    let (generation, pod_name, pod_uid): (i64, String, Option<String>) = sqlx::query_as(sql!(
        "SELECT generation, pod_name, pod_uid
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?;
    let retired =
        pplx_space_sandbox_store::k8s_executions::suspended_reaper::retire_stale_execution(
            pool,
            sandbox_id,
            generation,
            &pod_name,
            pod_uid.as_deref(),
        )
        .await?;
    assert!(retired, "the suspended execution was not retired");
    Ok(())
}

async fn set_forward_rules_policy(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
) -> Result<(), BoxError> {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET network_policy_override_json = $1,
                network_policy_generation = 4
          WHERE id = $2"
    ))
    .bind(serde_json::to_value(forward_rules_policy()?)?)
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// The restore lease and activation attempt of `sandbox_id` ended a second
/// ago, and its active execution was last written an hour ago: a resume
/// takes an execution over only once both have aged.
async fn lapse_restore(pool: &sqlx::PgPool, sandbox_id: SandboxId) -> Result<(), BoxError> {
    pplx_space_sandbox_test_fixtures::aged::restore_lease_lapsed(pool, sandbox_id).await?;
    pplx_space_sandbox_test_fixtures::aged::activation_attempt_lapsed_a_second_ago(
        pool, sandbox_id,
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET updated_at = NOW() - INTERVAL '1 hour'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// `cluster`'s substrate with runtime upgrades on, its Pod in the Pod cache
/// when `cached`, and its one node publishing the forward-rules label when
/// `labeled`.
fn upgrading_substrate(
    cluster: &Cluster,
    pool: &sqlx::PgPool,
    cached: bool,
    labeled: bool,
) -> KubernetesSubstrate {
    let pods = cluster.pods.current().filter(|_| cached);
    let mut substrate = cluster.substrate_caching(
        pool,
        pods.into_iter().collect(),
        vec![worker_node_for_forward_rules(labeled)],
    );
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    substrate
}

fn pod_creates(cluster: &Cluster) -> usize {
    cluster
        .pods
        .create_requests
        .load(std::sync::atomic::Ordering::SeqCst)
}

fn is_placement_refusal(error: &SubstrateError) -> bool {
    matches!(error, SubstrateError::Unavailable { message }
        if message.contains(pplx_space_sandbox_pod::EGRESS_FORWARD_RULES_NODE_LABEL))
}

/// The substrate's background work, a release of a claim included, finished.
async fn background_work_finished(substrate: &KubernetesSubstrate) {
    substrate.task_tracker.close();
    tokio::time::timeout(Duration::from_secs(10), substrate.task_tracker.wait())
        .await
        .expect("the substrate's background tasks finished");
    substrate.task_tracker.reopen();
}

/// A resume whose policy has egress forward rules places its upgrade's Pod
/// on a labeled node and runs out its wait. Its node then stops publishing
/// the label, and no other node publishes it. A later resume that renders the
/// same upgrade finds the execution and settles on the Pod it already has:
/// the refusal the node recorded for it answers the resume and the Pod is
/// deleted. The forward-rules check doesn't stop it, and nothing new is
/// placed. The Pod is found the same way when the Pod cache doesn't hold it.
#[rstest::rstest]
#[case::cached(true)]
#[case::only_in_the_api(false)]
#[tokio::test(flavor = "current_thread")]
async fn a_resume_settles_on_its_upgrade_pod_after_the_node_drops_the_label(
    #[case] cached: bool,
    #[values("creating", "created")] state: &str,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let (sandbox_id, cluster) = resume_left_on_its_upgrade_pod(&db.pool, state).await?;
    cluster.node.report(Report::Refused);
    let substrate = upgrading_substrate(&cluster, &db.pool, cached, false);

    let error = restore(&substrate, sandbox_id)
        .await
        .expect_err("the resume woke a pod that never runs");

    assert!(
        matches!(&error, SubstrateError::FailedPrecondition { message } if message.contains("was refused before it began")),
        "{error:?}"
    );
    assert!(!cluster.pods.exists(), "the refused pod is still there");
    assert_eq!(pod_creates(&cluster), 1);
    Ok(())
}

/// What stands at the execution's Pod name when a later resume, refused for
/// want of a labeled node, reads it.
#[derive(Clone, Copy, Debug)]
enum PodAtTheName {
    /// The upgrade's Pod, being deleted.
    Deleting,
    /// A Pod that doesn't carry the upgrade.
    WithoutTheUpgrade,
    /// None: the only Pod is at the name of another generation.
    OfAnotherGeneration,
}

/// A later resume renders the upgrade an earlier one left a Pod for, with no
/// labeled node. A Pod that is being deleted, one that doesn't carry the
/// upgrade, and one at another generation's name don't stand in for the
/// resume's own: the resume is refused as `Unavailable`, and creates and
/// deletes no Pod.
#[rstest::rstest]
#[tokio::test(flavor = "current_thread")]
async fn a_refused_resume_takes_only_a_live_pod_of_its_execution_and_upgrade(
    #[values(
        PodAtTheName::Deleting,
        PodAtTheName::WithoutTheUpgrade,
        PodAtTheName::OfAnotherGeneration
    )]
    found: PodAtTheName,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let (sandbox_id, cluster) = resume_left_on_its_upgrade_pod(&db.pool, "created").await?;
    {
        let mut pod = cluster.pods.pod.lock().unwrap();
        let metadata = &mut pod.as_mut().ok_or("the pod exists")?["metadata"];
        match found {
            PodAtTheName::Deleting => {
                metadata["deletionTimestamp"] = serde_json::json!("2026-01-01T00:00:00Z");
            }
            PodAtTheName::WithoutTheUpgrade => {
                metadata["annotations"] = serde_json::json!({});
            }
            PodAtTheName::OfAnotherGeneration => {
                let name = metadata["name"].as_str().ok_or("the pod has a name")?;
                metadata["name"] = serde_json::json!(format!("{name}0"));
            }
        }
    }
    let substrate = upgrading_substrate(&cluster, &db.pool, false, false);

    let error = restore_within(&substrate, sandbox_id, Duration::from_millis(800))
        .await
        .expect_err("no node publishes the label");

    assert!(is_placement_refusal(&error), "{found:?}: {error:?}");
    assert_eq!(pod_creates(&cluster), 1, "{found:?}: the earlier resume's");
    assert!(cluster.pods.exists(), "{found:?}: the pod was deleted");
    Ok(())
}

/// A resume that finds an earlier one's execution, but no Pod for it, and no
/// labeled node is refused. The earlier create may still land, so the sandbox
/// stays `restoring` with its lease and its execution. Once the lease ends, a
/// retry with a labeled node takes the same execution over and creates its
/// Pod.
#[tokio::test(flavor = "current_thread")]
async fn a_refused_resume_of_a_left_execution_is_retried_once_its_lease_ends()
-> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let (sandbox_id, cluster) = resume_left_on_its_upgrade_pod(&db.pool, "created").await?;
    *cluster.pods.pod.lock().unwrap() = None;
    let substrate = upgrading_substrate(&cluster, &db.pool, false, false);

    let error = restore_within(&substrate, sandbox_id, Duration::from_millis(800))
        .await
        .expect_err("no node publishes the label");

    assert!(is_placement_refusal(&error), "{error:?}");
    background_work_finished(&substrate).await;
    let state = restore_state(&db.pool, sandbox_id).await?;
    assert_eq!(state.lifecycle, "restoring", "{state:?}");
    assert_eq!(state.active_executions, 1, "{state:?}");
    let lease = state.lease_seconds.ok_or("the lease was given back")?;
    let ttl = crate::RESTORE_EXECUTION_OWNERSHIP_TTL_SECS as f64;
    assert!(lease <= ttl, "{lease} s left of {ttl} s");
    assert_eq!(pod_creates(&cluster), 1, "the earlier resume's");

    lapse_restore(&db.pool, sandbox_id).await?;
    cluster.pods.run_containers();
    cluster.node.report(Report::Upgraded { publish: true });
    let substrate = upgrading_substrate(&cluster, &db.pool, false, true);
    let retried = restore(&substrate, sandbox_id).await;
    assert!(retried.is_ok(), "{retried:?}");
    assert_eq!(pod_creates(&cluster), 2, "the retry creates its pod");
    Ok(())
}

/// A resume that would boot an upgrade under a fresh claim, with no labeled
/// node, is refused, and its claim is retired in the same call. A retry with
/// a labeled node claims at once and creates its Pod, whether or not
/// abandoned-restore retirement is on.
#[rstest::rstest]
#[case::retirement_on(pplx_space_substrate::AbandonedRestoreRetirement::Enabled)]
#[case::retirement_off(pplx_space_substrate::AbandonedRestoreRetirement::Disabled)]
#[tokio::test(flavor = "current_thread")]
async fn a_refused_upgrade_resume_retires_its_claim_and_can_be_retried_at_once(
    #[case] retirement: pplx_space_substrate::AbandonedRestoreRetirement,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (_, cluster) = user_restore_subject(&db.pool, sandbox_id).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    set_forward_rules_policy(&db.pool, sandbox_id).await?;
    retire_suspended_execution(&db.pool, sandbox_id).await?;
    let mut substrate = upgrading_substrate(&cluster, &db.pool, false, false);
    substrate.k8s.abandoned_restore_retirement = retirement;

    let error = restore(&substrate, sandbox_id)
        .await
        .expect_err("no node publishes the label");

    assert!(is_placement_refusal(&error), "{error:?}");
    let active = restore_state(&db.pool, sandbox_id).await?.active_executions;
    assert_eq!(active, 0, "the claim outlived the call");
    background_work_finished(&substrate).await;
    let state = restore_state(&db.pool, sandbox_id).await?;
    assert_eq!(state.lifecycle, "suspended", "{state:?}");
    assert_eq!(state.lease_seconds, None, "{state:?}");
    assert_eq!(pod_creates(&cluster), 0);

    let mut substrate = upgrading_substrate(&cluster, &db.pool, false, true);
    substrate.k8s.abandoned_restore_retirement = retirement;
    let retried = restore(&substrate, sandbox_id).await;
    assert!(retried.is_ok(), "{retried:?}");
    assert_eq!(pod_creates(&cluster), 1);
    Ok(())
}

/// A resume whose policy has egress forward rules leaves its upgrade's Pod
/// running out its wait. A later resume renders the same upgrade with no
/// labeled node, and the API refuses its read of that Pod. The Pod may still
/// boot the upgrade, so the resume keeps the sandbox `restoring` with its
/// restore lease and places nothing.
#[tokio::test(flavor = "current_thread")]
async fn a_resume_whose_upgrade_pod_read_fails_keeps_its_lease() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let (sandbox_id, cluster) = resume_left_on_its_upgrade_pod(&db.pool, "created").await?;
    // The API fails the read the refused placement check makes, the fourth of
    // the resume.
    cluster
        .pods
        .pod_reads_before_failing
        .store(3, std::sync::atomic::Ordering::SeqCst);
    cluster
        .pods
        .pod_reads_fail
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let substrate = upgrading_substrate(&cluster, &db.pool, false, false);

    let error = restore_within(&substrate, sandbox_id, Duration::from_millis(800))
        .await
        .expect_err("the API refuses the pod read");

    assert!(
        format!("{error:?}").contains("failed to read the execution's pod"),
        "{error:?}"
    );
    background_work_finished(&substrate).await;
    let state = restore_state(&db.pool, sandbox_id).await?;
    assert_eq!(state.lifecycle, "restoring", "{state:?}");
    assert!(state.lease_seconds.is_some(), "the lease was given back");
    assert_eq!(pod_creates(&cluster), 1);
    Ok(())
}

/// A resume that boots an upgrade fails when its network policy can't be
/// read, before any Pod is created, and goes back to `suspended` with its
/// lease given back. An immediate retry, once the policy reads, creates the
/// Pod. The policy has no forward rules.
#[tokio::test(flavor = "current_thread")]
async fn a_resume_whose_policy_read_fails_can_be_retried_at_once() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&pool, sandbox_id).await?;
    block_e0_for_e1(&pool, &[E1]).await?;
    retire_suspended_execution(&pool, sandbox_id).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    pplx_space_template_store::templates::insert_if_absent(
        &pool,
        pplx_space_template_store::templates::NewTemplate {
            id: pplx_space_template_model::TemplateId::new(),
            name: "unreadable",
            description: None,
            org_id: None,
            visibility: pplx_space_template_model::TemplateVisibility::Generic,
            network_policy: &pplx_space_net_common::NetworkPolicyV1::deny_all(),
            desired_state: pplx_space_template_model::TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or("the template already exists")?;
    // The sandbox's row reads its template too; only the read of the policy
    // a Pod is built with names this column.
    let rename_templates = |from: &'static str, to: &'static str| {
        let statement = format!("ALTER TABLE {from} RENAME TO {to}");
        let pool = pool.clone();
        async move {
            sqlx::query(sqlx::AssertSqlSafe(sql!(statement.as_str())))
                .execute(&pool)
                .await
        }
    };
    rename_templates("templates", "stored_templates").await?;
    sqlx::query(sql!(
        "CREATE VIEW templates AS
         SELECT * FROM stored_templates
          WHERE 1 / (position('template_network_policy_json' IN current_query()) = 0)::INT = 1"
    ))
    .execute(&pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET template_id = 'unreadable' WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;

    let error = restore(&substrate, sandbox_id)
        .await
        .expect_err("the policy read fails");

    assert!(
        format!("{error:?}").contains("division by zero"),
        "{error:?}"
    );
    assert!(!cluster.pods.exists());
    let (lifecycle, lease_held) = read_until_settled(
        || async {
            Ok(sqlx::query_as::<_, (String, bool)>(sql!(
                "SELECT lifecycle, COALESCE(restore_lease_expires_at > NOW(), FALSE)
                   FROM sandboxes WHERE id = $1"
            ))
            .bind(sandbox_id)
            .fetch_one(&pool)
            .await?)
        },
        |(lifecycle, held)| lifecycle == "suspended" && !held,
    )
    .await?;
    assert_eq!((lifecycle.as_str(), lease_held), ("suspended", false));

    sqlx::query(sql!("DROP VIEW templates"))
        .execute(&pool)
        .await?;
    rename_templates("stored_templates", "templates").await?;
    let retried = restore(&substrate, sandbox_id).await;
    assert!(retried.is_ok(), "{retried:?}");
    Ok(())
}
