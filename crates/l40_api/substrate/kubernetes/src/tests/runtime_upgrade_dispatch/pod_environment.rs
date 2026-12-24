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
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET network_policy_override_json = $1,
                    network_policy_generation = 4
              WHERE id = $2"
        ))
        .bind(serde_json::to_value(forward_rules_policy()?)?)
        .bind(sandbox_id)
        .execute(&db.pool)
        .await?;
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
/// restore lease, or `stopped`, with no upgrade recorded and no activation
/// claim.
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
    assert_released(&activated, activation).await?;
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
/// that node unlabeled and another node labeled, the check before the claim
/// refuses it on the disk's node, as `Unavailable` naming that node, and
/// leaves no claim behind.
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
    assert_released(&activated, Activation::Start).await?;
    Ok(())
}

/// A resume whose policy has egress forward rules places its upgrade's Pod
/// on a labeled node and runs out its wait. Its node then stops publishing
/// the label, and no other node publishes it. A later resume that renders the
/// same upgrade finds the execution and settles on the Pod it already has:
/// the refusal the node recorded for it answers the resume and the Pod is
/// deleted. The forward-rules check doesn't stop it, and nothing new is
/// placed.
#[tokio::test(flavor = "current_thread")]
async fn a_resume_settles_on_its_upgrade_pod_after_the_node_drops_the_label() -> Result<(), BoxError>
{
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    let (_, cluster) = user_restore_subject(&pool, sandbox_id).await?;
    block_e0_for_e1(&pool, &[E1]).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET network_policy_override_json = $1,
                network_policy_generation = 4
          WHERE id = $2"
    ))
    .bind(serde_json::to_value(forward_rules_policy()?)?)
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    let mut substrate =
        cluster.substrate_with_nodes(&pool, vec![worker_node_for_forward_rules(true)]);
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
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
    sqlx::query(sql!(
        "UPDATE sandboxes SET restore_lease_expires_at = NOW() - INTERVAL '1 second'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second',
                updated_at = NOW() - INTERVAL '1 hour'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    cluster.node.report(Report::Refused);
    let mut substrate = cluster.substrate_caching(
        &pool,
        cluster.pods.current().into_iter().collect(),
        vec![worker_node_for_forward_rules(false)],
    );
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;

    let error = restore(&substrate, sandbox_id)
        .await
        .expect_err("the resume woke a pod that never runs");

    assert!(
        matches!(&error, SubstrateError::FailedPrecondition { message } if message.contains("was refused before it began")),
        "{error:?}"
    );
    assert!(!cluster.pods.exists(), "the refused pod is still there");
    assert_eq!(
        cluster
            .pods
            .creates
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    Ok(())
}

/// A resume whose policy has egress forward rules leaves its upgrade's Pod
/// running out its wait. A later resume renders the same upgrade, and the
/// API refuses its read of that Pod before the claim. The Pod
/// may still boot the upgrade, so the resume keeps the sandbox `restoring`
/// with its restore lease and places nothing.
#[tokio::test(flavor = "current_thread")]
async fn a_resume_whose_upgrade_pod_read_fails_keeps_its_lease() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    let (_, cluster) = user_restore_subject(&pool, sandbox_id).await?;
    block_e0_for_e1(&pool, &[E1]).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET network_policy_override_json = $1,
                network_policy_generation = 4
          WHERE id = $2"
    ))
    .bind(serde_json::to_value(forward_rules_policy()?)?)
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    let mut substrate =
        cluster.substrate_with_nodes(&pool, vec![worker_node_for_forward_rules(true)]);
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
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
    sqlx::query(sql!(
        "UPDATE sandboxes SET restore_lease_expires_at = NOW() - INTERVAL '1 second'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second',
                updated_at = NOW() - INTERVAL '1 hour'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    // The resume reads the Pod for its restore plan and to find what upgrade
    // it carries before it decides; the API fails the read after those, the
    // one the forward-rules check makes before the claim.
    cluster
        .pods
        .pod_reads_before_failing
        .store(2, std::sync::atomic::Ordering::SeqCst);
    cluster
        .pods
        .pod_reads_fail
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut substrate =
        cluster.substrate_caching(&pool, Vec::new(), vec![worker_node_for_forward_rules(true)]);
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;

    let error = restore_within(&substrate, sandbox_id, Duration::from_millis(800))
        .await
        .expect_err("the API answered the Pod read with an error");

    assert!(
        format!("{error:?}").contains("failed to read a kept upgrade's pod"),
        "{error:?}"
    );
    // A cleanup that reverts or releases the claim runs on the substrate's
    // task tracker; once the tracker drains, the stored state is final.
    substrate.task_tracker.close();
    tokio::time::timeout(Duration::from_secs(10), substrate.task_tracker.wait())
        .await
        .expect("the substrate's background tasks finished");
    let (lifecycle, lease_held): (String, bool) = sqlx::query_as(sql!(
        "SELECT lifecycle, restore_lease_expires_at > NOW()
           FROM sandboxes
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(lifecycle, "restoring");
    assert!(lease_held, "the restore lease was given back");
    assert_eq!(
        cluster
            .pods
            .creates
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    Ok(())
}
