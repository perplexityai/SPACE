//! A start's runtime upgrade pod against faults of the Kubernetes API and of
//! the execution's record: a pod delete the API refuses, a pod read it never
//! answers, a create whose answer it loses, and a settled pod a later
//! attempt's joiner must not take for its owner's.

use std::sync::atomic::Ordering;
use std::time::Duration;

use super::*;
use crate::pod_ops::UpgradePod;
use crate::tests::runtime_upgrade_fixture::EARLIER_POD_UID;

/// The node keeps reporting a settled pod's rollback or refusal after the
/// activation deleted the pod, until a new pod's shim reaches it, and the
/// execution still records the settled pod's UID once the activation gives
/// itself up. A later attempt claims the execution and creates its own pod at
/// the same name only after its materialization clears that record, so a
/// start joining that attempt before the create finds the settled pod
/// recorded and no pod there. It never saw that pod, so it doesn't read it as
/// its owner's pod gone and settle on the earlier attempt's outcome while its
/// owner is about to boot the upgrade: it waits to its deadline.
#[rstest::rstest]
#[case::rolled_back(Report::RolledBack)]
#[case::refused(Report::Refused)]
#[tokio::test(flavor = "current_thread")]
async fn a_settled_pod_is_never_a_later_attempts_owner_pod(
    #[case] report: Report,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, mut substrate, cluster) = start_subject("stopped", false).await?;
    let pool = db.pool.clone();
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.node.report(report);

    let error = start(&substrate, sandbox_id)
        .await
        .expect_err("the activation settled");
    assert!(
        matches!(
            error,
            SubstrateError::Unavailable { .. } | SubstrateError::FailedPrecondition { .. }
        ),
        "{error:?}"
    );
    assert!(!cluster.pods.exists(), "the settled pod is still there");
    let settled_uid = cluster.pods.created_uids()[0].clone();
    let recorded: Option<String> = sqlx::query_scalar(sql!(
        "SELECT pod_uid FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(recorded.as_deref(), Some(settled_uid.as_str()));

    // A later attempt claims the execution and hasn't created its pod yet.
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = gen_random_uuid(),
                activation_attempt_target_state = 'started',
                activation_attempt_expires_at = NOW() + INTERVAL '5 minutes'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    let error = start_within(&substrate, sandbox_id, Duration::from_millis(800))
        .await
        .expect_err("the joiner settled");

    assert!(
        matches!(error, SubstrateError::Timeout { .. }),
        "the joiner settled on settled pod {settled_uid}'s outcome: {error:?}"
    );
    assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 1);
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    Ok(())
}

/// A rollback the node recorded for the start's pod settles only once that
/// pod is deleted under its UID, since kubelet would otherwise retry its
/// create forever. A delete the API refuses for its UID precondition says
/// another pod holds the name, which may be booting the upgrade, so nothing
/// settles and the start runs to its deadline with the pod kept. A delete
/// that fails outright settles only once a read shows the pod still holds
/// the name: the start leaves it for its retry, whose wait settles on the
/// same report and deletes it then. One that fails after another pod took
/// the name settles nothing. One whose answer was lost after it removed the
/// pod settles nothing either: the next look decides, here on the gone
/// pod's own rollback.
#[rstest::rstest]
#[case::another_pod_holds_the_name(false, true, false, false, false)]
#[case::the_delete_fails(false, false, true, false, true)]
#[case::the_delete_fails_after_another_pod_took_the_name(false, true, true, false, false)]
#[case::the_delete_answer_is_lost_after_it_commits(false, false, true, true, true)]
#[case::not_started_the_delete_fails_after_another_pod_took_the_name(
    true, true, true, false, false
)]
#[case::not_started_the_delete_answer_is_lost_after_it_commits(true, false, true, true, true)]
#[tokio::test(flavor = "current_thread")]
async fn a_settled_pod_settles_only_on_its_own_delete(
    #[case] not_started_restore: bool,
    #[case] replaced: bool,
    #[case] delete_fails: bool,
    #[case] delete_commits: bool,
    #[case] settles: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, mut substrate, cluster) = if not_started_restore {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let sandbox_id = SandboxId::new();
        let (substrate, cluster) = user_restore_subject(&db.pool, sandbox_id).await?;
        block_e0_for_e1(&db.pool, &[E1]).await?;
        cluster.pods.end_container();
        cluster.node.report(Report::Absent);
        (db, sandbox_id, substrate, cluster)
    } else {
        let (db, sandbox_id, substrate, cluster) = start_subject("stopped", false).await?;
        cluster.node.report(Report::RolledBack);
        (db, sandbox_id, substrate, cluster)
    };
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    // Another pod takes the name just before each delete, so only the
    // delete's UID precondition, or the read after a failed delete, keeps it.
    cluster
        .pods
        .replace_before_deletes
        .store(replaced, Ordering::SeqCst);
    if delete_fails {
        cluster
            .pods
            .failing_deletes
            .store(usize::MAX, Ordering::SeqCst);
    }
    cluster
        .pods
        .failing_deletes_commit
        .store(delete_commits, Ordering::SeqCst);

    let error = if not_started_restore {
        restore_within(&substrate, sandbox_id, Duration::from_millis(800))
            .await
            .unwrap_err()
    } else {
        start_within(&substrate, sandbox_id, Duration::from_millis(800))
            .await
            .unwrap_err()
    };

    let expected = if not_started_restore {
        "was refused before it began"
    } else {
        "rolled back"
    };
    if settles {
        assert!(
            matches!(&error, SubstrateError::Unavailable { message } if message.contains(expected)),
            "{error:?}"
        );
        assert!(!matches!(
            live_claim(&db.pool, sandbox_id).await?,
            Some((_, true))
        ));
    } else {
        assert!(matches!(error, SubstrateError::Timeout { .. }), "{error:?}");
    }
    assert_eq!(
        cluster.pods.exists(),
        !delete_commits,
        "the API kept or deleted the pod against the case"
    );
    if delete_commits {
        // The settle came from a second look at the node, not the delete.
        let asks = cluster.node.asked_pod_uids.lock().unwrap().len();
        assert!(asks >= 2, "{asks} node reads");
    }
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    Ok(())
}

/// Each look at the upgrade's outcome bounds its reads by the wait's
/// deadline, with a floor of `NODE_READ_FLOOR`, so an API server that takes
/// the pod read and never answers holds the start at most that floor past
/// its deadline, plus one poll, and the start answers its retryable timeout.
#[tokio::test(flavor = "current_thread")]
async fn a_pod_read_that_never_answers_holds_the_wait_at_most_the_floor() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (_db, sandbox_id, mut substrate, cluster) = start_subject("stopped", false).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.pods.keep_creating();
    cluster.node.report(Report::InProgress);
    cluster.pods.pod_reads_hang.store(true, Ordering::SeqCst);
    let ready_timeout = Duration::from_millis(800);

    let started = std::time::Instant::now();
    let error = start_within(&substrate, sandbox_id, ready_timeout)
        .await
        .expect_err("the start settled");
    let took = started.elapsed();

    assert!(matches!(error, SubstrateError::Timeout { .. }), "{error:?}");
    let bound =
        ready_timeout + crate::pod_runtime_upgrade::NODE_READ_FLOOR + Duration::from_millis(700);
    assert!(took < bound, "the start took {took:?}, past {bound:?}");
    assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 1);
    Ok(())
}

/// A create carrying the upgrade whose answer the API lost, with no pod at
/// the name on the confirming read, isn't a clean failure: the API server may
/// still commit it, and its shim would then boot the upgrade. So the start
/// answers retryably and keeps its attempt's claim on the execution until the
/// lease ends, rather than giving it up for another activation to take.
#[tokio::test(flavor = "current_thread")]
async fn a_lost_upgrade_create_keeps_its_claim() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, mut substrate, cluster) = start_subject("stopped", false).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster
        .pods
        .creates_fail_uncommitted
        .store(true, Ordering::SeqCst);

    let error = start(&substrate, sandbox_id)
        .await
        .expect_err("the start succeeded without a pod");

    assert!(
        matches!(&error, SubstrateError::Unavailable { message } if message.contains("may still land")),
        "{error:?}"
    );
    assert!(!cluster.pods.exists());
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    assert!(
        matches!(live_claim(&db.pool, sandbox_id).await?, Some((_, true))),
        "the start gave its claim up"
    );
    Ok(())
}

/// A create carrying the upgrade that the API server refused, as a quota or
/// an admission webhook does, can't land later, so no pod can boot the
/// upgrade. The start fails cleanly, as it does without an upgrade: it gives
/// its attempt's claim up rather than holding the execution until the lease
/// ends.
#[tokio::test(flavor = "current_thread")]
async fn a_refused_upgrade_create_fails_clean() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, mut substrate, cluster) = start_subject("stopped", false).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.pods.creates_refused.store(true, Ordering::SeqCst);

    let error = start(&substrate, sandbox_id)
        .await
        .expect_err("the start succeeded without a pod");

    assert!(
        !matches!(&error, SubstrateError::Unavailable { message } if message.contains("may still land")),
        "a refused create was kept as one that may still land: {error:?}"
    );
    // The create reached the API, which refused it and committed none.
    assert_eq!(cluster.pods.refused_creates.load(Ordering::SeqCst), 1);
    assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 0);
    assert!(!cluster.pods.exists());
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    assert!(
        !matches!(live_claim(&db.pool, sandbox_id).await?, Some((_, true))),
        "the start kept its claim after a refused create"
    );
    Ok(())
}

/// A resume whose materialization loses its ownership between its pod's
/// create and the pod's persist (a delete moved the sandbox out of
/// `restoring`) deletes the pod it created, which carried the upgrade. No pod
/// at the name runs that upgrade any more, so the resume answers retryably at
/// once rather than waiting on the pod's outcome until its readiness deadline.
#[tokio::test(flavor = "current_thread")]
async fn a_revoked_upgrade_materialization_answers_without_waiting() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&db.pool, sandbox_id).await?;
    block_e0_for_e1(&db.pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    *cluster.pods.on_create_sql.lock().unwrap() = Some((
        db.pool.clone(),
        format!("UPDATE sandboxes SET lifecycle = 'deleting' WHERE id = '{sandbox_id}'"),
    ));

    let ready_timeout = Duration::from_secs(10);
    let started = std::time::Instant::now();
    let error = restore_within(&substrate, sandbox_id, ready_timeout)
        .await
        .expect_err("the resume succeeded after losing its materialization");
    let elapsed = started.elapsed();

    assert!(
        matches!(&error, SubstrateError::Unavailable { message } if message.contains("ownership was revoked")),
        "{error:?}"
    );
    assert!(
        elapsed < ready_timeout / 2,
        "the resume waited {elapsed:?} on a pod it had deleted"
    );
    assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 1);
    assert!(
        !cluster.pods.exists(),
        "the revoked materialization's pod was kept"
    );
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    Ok(())
}

/// Where `ensure_pod_exists` fails for [`materialization_reports_its_upgrade_pod`].
#[derive(Clone, Copy, Debug)]
enum MaterializeFailure {
    /// The sandbox is suspending, refused before the execution claim.
    BeforeTheClaim,
    /// The live cap refuses the pod's create, after the call minted a fresh
    /// execution claim and before it sent anything.
    LiveCapRefused,
    /// The API server refuses the pod's create with a 403.
    CreateRefused,
    /// The API server answers the create with a 500 before it commits, and
    /// the confirming read finds no pod.
    CreateAnswerLost,
    /// The API server answers the create with a 500, and the confirming read
    /// finds a stale pod without the upgrade at the name, which the call
    /// deletes: nothing shows whether its create still commits.
    CreateFailsBehindAStalePod,
    /// The create conflicts with a stale pod without the upgrade at the
    /// name, which the call deletes: its own create committed nothing.
    CreateConflictsWithAStalePod,
    /// A restore create conflicts with an upgrade pod carrying another
    /// operation, keeps it on a `restoring` sandbox, and then fails to persist
    /// materialization metadata: the kept pod's upgrade may still run.
    CreateConflictsWithAnotherUpgradePod,
}

/// A materialization rendering an upgrade reports, with its error, whether a
/// pod carrying it may run, and fails closed: only a proof clears it. One
/// that failed before taking the execution claim, or whose create was
/// refused, has no pod; one whose create's answer was lost may still land.
/// A kept upgrade's pod exists whatever the call does.
#[rstest::rstest]
#[case::before_the_claim(MaterializeFailure::BeforeTheClaim, false, UpgradePod::Absent)]
#[case::kept_before_the_claim(MaterializeFailure::BeforeTheClaim, true, UpgradePod::MayRun)]
#[case::live_cap_refused(MaterializeFailure::LiveCapRefused, false, UpgradePod::Absent)]
#[case::create_refused(MaterializeFailure::CreateRefused, false, UpgradePod::Absent)]
#[case::create_answer_lost(MaterializeFailure::CreateAnswerLost, false, UpgradePod::MayRun)]
#[case::create_conflicts_with_a_stale_pod(
    MaterializeFailure::CreateConflictsWithAStalePod,
    false,
    UpgradePod::Absent
)]
#[case::create_fails_behind_a_stale_pod(
    MaterializeFailure::CreateFailsBehindAStalePod,
    false,
    UpgradePod::MayRun
)]
#[case::create_conflicts_with_another_upgrade_pod(
    MaterializeFailure::CreateConflictsWithAnotherUpgradePod,
    false,
    UpgradePod::MayRun
)]
#[tokio::test(flavor = "current_thread")]
async fn materialization_reports_its_upgrade_pod(
    #[case] failure: MaterializeFailure,
    #[case] kept: bool,
    #[case] expected: UpgradePod,
) -> Result<(), BoxError> {
    use crate::pod_ops::PodMaterializationOwnership;
    use crate::pod_runtime_upgrade::PodUpgrade;
    use pplx_space_sandbox_pod::PodRuntimeUpgradeTargetState;
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, substrate, cluster) = start_subject("stopped", false).await?;
    match failure {
        MaterializeFailure::BeforeTheClaim => {
            sqlx::query(sql!(
                "UPDATE sandboxes SET lifecycle = 'suspending' WHERE id = $1"
            ))
            .bind(sandbox_id)
            .execute(&db.pool)
            .await?;
        }
        MaterializeFailure::CreateRefused => {
            cluster.pods.creates_refused.store(true, Ordering::SeqCst);
        }
        MaterializeFailure::LiveCapRefused => {}
        MaterializeFailure::CreateConflictsWithAStalePod => {
            cluster
                .pods
                .creates_conflict_with_a_stale_pod
                .store(true, Ordering::SeqCst);
        }
        MaterializeFailure::CreateFailsBehindAStalePod => {
            cluster
                .pods
                .creates_fail_behind_a_stale_pod
                .store(true, Ordering::SeqCst);
        }
        MaterializeFailure::CreateAnswerLost => {
            cluster
                .pods
                .creates_fail_uncommitted
                .store(true, Ordering::SeqCst);
        }
        MaterializeFailure::CreateConflictsWithAnotherUpgradePod => {
            let pod_name = format!("space-sbx-{}-g2", sandbox_id.as_uuid().simple());
            sqlx::query(sql!(
                "UPDATE sandboxes SET lifecycle = 'restoring' WHERE id = $1"
            ))
            .bind(sandbox_id)
            .execute(&db.pool)
            .await?;
            let create_trigger = format!(
                "CREATE FUNCTION fail_pod_metadata_persist() RETURNS trigger AS $$
                 BEGIN
                     RAISE EXCEPTION 'simulated pod metadata persistence failure';
                 END;
                 $$ LANGUAGE plpgsql;
                 CREATE TRIGGER fail_pod_metadata_persist
                 BEFORE UPDATE OF pod_uid ON {}
                 FOR EACH ROW WHEN (NEW.pod_uid IS NOT NULL)
                 EXECUTE FUNCTION fail_pod_metadata_persist();",
                pplx_space_db_test_fixtures::physical_table("sandbox_k8s_executions")?
            );
            sqlx::raw_sql(sqlx::AssertSqlSafe(sql!(create_trigger.as_str())))
                .execute(&db.pool)
                .await?;
            *cluster.pods.pod.lock().unwrap() = Some(serde_json::json!({
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {
                    "name": pod_name,
                    "namespace": "space",
                    "uid": format!("{pod_name}-kept-upgrade-uid"),
                    "annotations": {
                        pplx_space_sandbox_pod::SANDBOX_ID_ANNOTATION: sandbox_id.to_string(),
                        pplx_space_sandbox_pod::SANDBOX_EXECUTION_GENERATION_ANNOTATION: "2",
                        pplx_space_sandbox_pod::SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION: CHECKPOINT_URI,
                        pplx_space_sandbox_pod::SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION: uuid::Uuid::now_v7().to_string(),
                        pplx_space_sandbox_pod::SANDBOX_RUNTIME_UPGRADE_TARGET_ENVIRONMENT_ANNOTATION: E1,
                        pplx_space_sandbox_pod::SANDBOX_RUNTIME_UPGRADE_AUTHORIZATION_ID_ANNOTATION: "earlier-authorization",
                        pplx_space_sandbox_pod::SANDBOX_RUNTIME_UPGRADE_TARGET_STATE_ANNOTATION: "started",
                    },
                },
                "spec": {
                    "nodeName": pplx_space_node_api_sim::WORKER_NODE,
                    "containers": [{ "name": "sandbox", "image": "sandbox" }],
                },
                "status": {
                    "phase": "Running",
                    "podIP": "127.0.0.1",
                    "podIPs": [{ "ip": "127.0.0.1" }],
                },
            }));
        }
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
        checkpoint_id: None,
        pinned_worker_node_name: None,
        fence_epoch: 0,
    };

    let admission = std::sync::Arc::new(super::super::activating_client::AtLiveCap::default());
    let charge = pplx_space_substrate::RecoveryCharge::exempt(
        matches!(failure, MaterializeFailure::LiveCapRefused).then_some(&admission),
        pplx_space_substrate::CapPolicy::Check,
        pplx_space_substrate::ActivationAttribution::client(pplx_space_accounts::ClientId::parse(
            "capped-client",
        )?),
    );
    let restore_storage_uri = matches!(
        failure,
        MaterializeFailure::CreateConflictsWithAnotherUpgradePod
    )
    .then_some(CHECKPOINT_URI);

    let error = substrate
        .ensure_pod_exists(
            &sandbox,
            None,
            Some("node-a"),
            restore_storage_uri,
            PodMaterializationOwnership::new(None, None, None)
                .upgrading_runtime(Some(upgrade))
                .keeping_runtime_upgrade(kept)
                .with_charge(&charge),
        )
        .await
        .expect_err("the materialization succeeded");

    assert_eq!(error.upgrade_pod, expected, "{:?}", error.error);
    if matches!(
        failure,
        MaterializeFailure::CreateConflictsWithAnotherUpgradePod
    ) {
        assert!(
            matches!(
                &error.error,
                SubstrateError::RestoreInFlight { message, .. }
                    if message.contains("materialization metadata was not persisted")
            ),
            "{:?}",
            error.error
        );
        let expected_kept_uid = format!(
            "space-sbx-{}-g2-kept-upgrade-uid",
            sandbox_id.as_uuid().simple()
        );
        assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 0);
        assert_eq!(
            cluster.pods.current_uid().as_deref(),
            Some(expected_kept_uid.as_str()),
            "the kept upgrade pod was replaced or deleted"
        );
    }
    if matches!(failure, MaterializeFailure::CreateRefused) {
        assert_eq!(cluster.pods.refused_creates.load(Ordering::SeqCst), 1);
    }
    if matches!(failure, MaterializeFailure::CreateConflictsWithAStalePod) {
        assert!(
            matches!(&error.error, SubstrateError::Unavailable { message } if message.contains("ownership was revoked")),
            "{:?}",
            error.error
        );
    }
    if matches!(failure, MaterializeFailure::LiveCapRefused) {
        assert!(
            matches!(
                error.error,
                SubstrateError::AdmissionRejected { live_cap: true, .. }
            ),
            "{:?}",
            error.error
        );
        assert!(cluster.pods.created.lock().unwrap().is_empty());
    }
    Ok(())
}

/// A start on a replica with the decision off that joins an attempt whose
/// replica rendered an upgrade settles the upgrade that attempt's pod carries
/// before it wakes anything: a rollback the node reports for the pod ends the
/// joiner retryably with no Wake, as it ends the owner.
#[tokio::test(flavor = "current_thread")]
async fn a_joiner_with_the_decision_off_settles_its_owners_upgrade() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, mut owner, cluster) = start_subject("stopped", false).await?;
    owner.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.pods.keep_creating();
    cluster.node.report(Report::InProgress);
    let error = start_within(&owner, sandbox_id, Duration::from_millis(800))
        .await
        .expect_err("the owner settled");
    assert!(matches!(error, SubstrateError::Timeout { .. }), "{error:?}");
    let joiner = cluster.substrate(&db.pool);
    assert!(!joiner.k8s.runtime_upgrade_at_activation.is_enabled());
    cluster.node.report(Report::RolledBack);

    let error = start_within(&joiner, sandbox_id, Duration::from_secs(3))
        .await
        .expect_err("the joiner started the sandbox");

    assert!(
        matches!(&error, SubstrateError::Unavailable { message } if message.contains("rolled back")),
        "{error:?}"
    );
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    Ok(())
}

/// A joiner reads its owner's pod from the API until it has seen it, and then
/// from the cache: once the API stops answering pod reads, the joiner's next
/// look still reaches the node and settles on its report for the pod it saw,
/// rather than waiting out its deadline on a read that doesn't return.
#[tokio::test(flavor = "current_thread")]
async fn a_joiner_reads_the_pod_it_saw_from_the_cache() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, mut owner, cluster) = start_subject("stopped", false).await?;
    owner.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.pods.run_containers();
    cluster.node.report(Report::InProgress);
    let error = start_within(&owner, sandbox_id, Duration::from_millis(800))
        .await
        .expect_err("the owner settled");
    assert!(matches!(error, SubstrateError::Timeout { .. }), "{error:?}");
    let mut joiner = cluster.substrate_caching_the_pod(&db.pool);
    joiner.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    let asked = |node: &super::super::runtime_upgrade_fixture::Node| {
        node.asked_pod_uids.lock().unwrap().len()
    };
    let asked_before = asked(&cluster.node);
    let node = std::sync::Arc::clone(&cluster.node);
    let pods = std::sync::Arc::clone(&cluster.pods);
    // After the joiner's first look, pod reads hang and the node reports the
    // upgrade done. Once a second look has reached the node, reads answer
    // again, so only the wait's own reads were held.
    let flip = tokio::spawn(async move {
        let until = |want: usize| {
            let node = std::sync::Arc::clone(&node);
            async move {
                while asked(&node) < want {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        };
        if tokio::time::timeout(Duration::from_secs(2), until(asked_before + 1))
            .await
            .is_err()
        {
            return Err("the joiner's first look never reached the node");
        }
        pods.pod_reads_hang.store(true, Ordering::SeqCst);
        node.report(Report::Upgraded { publish: true });
        let second = tokio::time::timeout(Duration::from_secs(2), until(asked_before + 2)).await;
        pods.pod_reads_hang.store(false, Ordering::SeqCst);
        second.map_err(|_elapsed| "the joiner's second look waited on the API")
    });

    let result = start_within(&joiner, sandbox_id, Duration::from_secs(2)).await;
    let looks = flip.await?;

    assert_eq!(looks, Ok(()), "{result:?}");
    assert!(
        !matches!(&result, Err(SubstrateError::Timeout { message, .. }) if message.contains("hasn't settled")),
        "the joiner's wait never settled: {result:?}"
    );
    Ok(())
}

/// A legacy resident execution, one that predates route identities, is
/// adopted only while it records a pod UID: an assignment refuses a
/// route-less row that records none. So a settled pod's UID stays on such a
/// row, and the next start adopts it again rather than finding the execution
/// unclaimable.
#[tokio::test(flavor = "current_thread")]
async fn a_settled_pod_on_a_legacy_execution_keeps_it_claimable() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, mut substrate, cluster) = start_subject("stopped", false).await?;
    let pool = db.pool.clone();
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET active = TRUE, state = 'created', route_activation_id = NULL
          WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.node.report(Report::RolledBack);

    let error = start(&substrate, sandbox_id)
        .await
        .expect_err("the start settled as a success");
    assert!(
        matches!(&error, SubstrateError::Unavailable { message } if message.contains("rolled back")),
        "{error:?}"
    );
    assert!(!cluster.pods.exists(), "the settled pod is still there");

    cluster.pods.run_containers();
    cluster.node.report(Report::Upgraded { publish: false });
    let retry = start(&substrate, sandbox_id).await.map(drop);

    assert!(
        !matches!(&retry, Err(SubstrateError::Unavailable { message }) if message.contains("route-less")),
        "the settled pod left the execution unclaimable: {retry:?}"
    );
    assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 2);
    Ok(())
}

/// A retry's create that conflicts with a pod at the name carrying the
/// upgrade, one an earlier attempt left and that's now stale (failed), isn't
/// a clean failure when the stale pod can't be deleted: the pod's create call
/// may still be on its way to the node. So the start keeps its attempt's
/// claim until the lease ends rather than giving it up for another
/// activation to take.
#[tokio::test(flavor = "current_thread")]
async fn a_stale_upgrade_pod_that_cant_be_deleted_keeps_the_claim() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, mut substrate, cluster) = start_subject("stopped", false).await?;
    let pool = db.pool.clone();
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    // An earlier attempt placed the upgrade's pod and ran out its wait.
    cluster.pods.keep_creating();
    cluster.node.report(Report::InProgress);
    let earlier = start_within(&substrate, sandbox_id, Duration::from_millis(800))
        .await
        .expect_err("the earlier attempt settled");
    assert!(
        matches!(earlier, SubstrateError::Timeout { .. }),
        "{earlier:?}"
    );
    // Its pod has failed since, its lease has ended, and the API refuses to
    // delete the pod.
    if let Some(pod) = cluster.pods.pod.lock().unwrap().as_mut() {
        pod["status"]["phase"] = serde_json::json!("Failed");
    }
    cluster.pods.end_container();
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    cluster
        .pods
        .failing_deletes
        .store(usize::MAX, Ordering::SeqCst);

    let error = start(&substrate, sandbox_id)
        .await
        .expect_err("the retry succeeded");

    assert!(cluster.pods.exists(), "the stale pod was deleted after all");
    let refused = usize::MAX - cluster.pods.failing_deletes.load(Ordering::SeqCst);
    assert!(refused >= 1, "the retry never tried the delete: {error:?}");
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    assert!(
        matches!(live_claim(&pool, sandbox_id).await?, Some((_, true))),
        "the retry gave its claim up: {error:?}"
    );
    Ok(())
}

/// The same stale upgrade pod, found in the pod reflector's cache rather than
/// on a conflicting create: the retry confirms it with the API, finds it
/// stale and can't delete it. It may still be running the upgrade, so the
/// retry keeps its attempt's claim.
#[tokio::test(flavor = "current_thread")]
async fn a_cached_stale_upgrade_pod_that_cant_be_deleted_keeps_the_claim() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, mut substrate, cluster) = start_subject("stopped", false).await?;
    let pool = db.pool.clone();
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.pods.keep_creating();
    cluster.node.report(Report::InProgress);
    let earlier = start_within(&substrate, sandbox_id, Duration::from_millis(800))
        .await
        .expect_err("the earlier attempt settled");
    assert!(
        matches!(earlier, SubstrateError::Timeout { .. }),
        "{earlier:?}"
    );
    if let Some(pod) = cluster.pods.pod.lock().unwrap().as_mut() {
        pod["status"]["phase"] = serde_json::json!("Failed");
    }
    cluster.pods.end_container();
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    cluster
        .pods
        .failing_deletes
        .store(usize::MAX, Ordering::SeqCst);
    let mut retrying = cluster.substrate_caching_the_pod(&pool);
    retrying.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;

    let error = start(&retrying, sandbox_id)
        .await
        .expect_err("the retry succeeded");

    assert!(cluster.pods.exists(), "the stale pod was deleted after all");
    let refused = usize::MAX - cluster.pods.failing_deletes.load(Ordering::SeqCst);
    assert!(refused >= 1, "the retry never tried the delete: {error:?}");
    // The retry read the cached pod rather than posting a create.
    assert_eq!(
        cluster.pods.create_requests.load(Ordering::SeqCst),
        1,
        "{error:?}"
    );
    assert!(
        matches!(live_claim(&pool, sandbox_id).await?, Some((_, true))),
        "the retry gave its claim up: {error:?}"
    );
    Ok(())
}

/// A resume whose pod carries an earlier resume's upgrade, one it no longer
/// renders (here the decision is off now), keeps that pod, since the upgrade
/// may have retired the checkpoint it read. So that upgrade's outcome decides
/// the resume: a refusal the node recorded for the pod settles it, the pod is
/// deleted so a retry places a new one, and no Wake goes to a pod that will
/// never run, rather than every resume waiting on it.
#[tokio::test(flavor = "current_thread")]
async fn a_kept_restore_pod_settles_on_the_upgrade_it_carries() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&pool, sandbox_id).await?;
    block_e0_for_e1(&pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    // The earlier resume placed the upgrade's pod and ran out its wait.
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
    // Its leases have ended, the node has refused the upgrade for that pod,
    // and the decision no longer renders an upgrade.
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
    // The pod reflector has held the kept pod since the earlier resume.
    let mut substrate = cluster.substrate_caching_the_pod(&pool);
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Disabled;

    let error = restore(&substrate, sandbox_id)
        .await
        .expect_err("the resume woke a pod that never runs");

    assert!(
        matches!(&error, SubstrateError::FailedPrecondition { message } if message.contains("was refused before it began")),
        "{error:?}"
    );
    assert!(!cluster.pods.exists(), "the refused pod is still there");
    assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 1);
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    Ok(())
}

/// A resume whose pod carries an earlier resume's upgrade settles on it even
/// when its own decision now refuses: here the catalog has since lost the
/// edge, so the sandbox is stranded. Refusing first would leave the kept pod
/// unread, its recorded refusal never settled and the pod never deleted.
///
/// The same holds for a pod the earlier resume created but failed to
/// persist, which it keeps since its shim may be booting the upgrade: the
/// execution is still `creating` with no pod recorded. The node doesn't read
/// the control plane's policy, so that pod would otherwise boot the upgrade
/// on kubelet's next retry while every resume answered the stranding, read
/// from the cache or, on a miss, from the API, as materialization would
/// hydrate it. An unpersisted pod the cache still holds but the API no
/// longer has isn't recorded: the resume adopts, deletes and places nothing,
/// and answers retryably.
#[rstest::rstest]
#[case::recorded_pod(PodRecord::Persisted)]
#[case::unpersisted_cached_pod(PodRecord::UnpersistedCached)]
#[case::unpersisted_uncached_pod(PodRecord::UnpersistedUncached)]
#[case::unpersisted_pod_gone_from_the_api(PodRecord::UnpersistedCachedGoneFromTheApi)]
#[tokio::test(flavor = "current_thread")]
async fn a_kept_restore_pod_settles_even_once_the_sandbox_is_stranded(
    #[case] record: PodRecord,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&pool, sandbox_id).await?;
    block_e0_for_e1(&pool, &[E1]).await?;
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
    if record != PodRecord::Persisted {
        // The earlier resume's persist failed after its create.
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET pod_uid = NULL, pod_ip = NULL, state = 'creating'
              WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .execute(&pool)
        .await?;
    }
    // E0 has lost its certified edge, so a fresh decision strands it.
    sqlx::query(sql!(
        "UPDATE runtime_environments SET upgrade_edges = '{}' WHERE environment_ref = $1"
    ))
    .bind(E0)
    .execute(&pool)
    .await?;
    cluster.node.report(Report::Refused);
    if record == PodRecord::UnpersistedCachedGoneFromTheApi {
        // The pod names a checkpoint backed up to storage, so the resume's
        // plan is portable and its materialization reads the pod as a
        // re-drive's unrecorded successor.
        let storage_uri: String = sqlx::query_scalar(sql!(
            "SELECT ssl.storage_connection_string
               FROM snapshot_storage_locations ssl
               JOIN snapshots sn ON sn.id = ssl.snapshot_id
              WHERE sn.sandbox_id = $1"
        ))
        .bind(sandbox_id)
        .fetch_one(&pool)
        .await?;
        let mut pod = cluster.pods.pod.lock().unwrap();
        pod.as_mut().expect("the earlier resume's pod")["metadata"]["annotations"]
            [pplx_space_sandbox_pod::SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION] =
            serde_json::json!(storage_uri);
    }
    let mut substrate = match record {
        PodRecord::UnpersistedUncached => cluster.substrate(&pool),
        PodRecord::Persisted
        | PodRecord::UnpersistedCached
        | PodRecord::UnpersistedCachedGoneFromTheApi => cluster.substrate_caching_the_pod(&pool),
    };
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    if record == PodRecord::UnpersistedCachedGoneFromTheApi {
        *cluster.pods.pod.lock().unwrap() = None;
    }

    let error = restore(&substrate, sandbox_id)
        .await
        .expect_err("the resume woke a pod that never runs");

    if record == PodRecord::UnpersistedCachedGoneFromTheApi {
        assert!(
            matches!(&error, SubstrateError::RestoreInFlight { message, .. } if message.contains("isn't the one the API has at the name")),
            "{error:?}"
        );
        let recorded: Option<String> = sqlx::query_scalar(sql!(
            "SELECT pod_uid FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .fetch_one(&pool)
        .await?;
        assert_eq!(
            recorded, None,
            "the resume recorded a pod the API doesn't have"
        );
        assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 1);
        assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 0);
        assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
        return Ok(());
    }

    assert!(
        matches!(&error, SubstrateError::FailedPrecondition { message } if message.contains("was refused before it began")),
        "{error:?}"
    );
    assert!(!cluster.pods.exists(), "the refused pod is still there");
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    Ok(())
}

/// A resume taking over a restore settles the upgrade its kept pod carries
/// before anything its own decision renders, here a decision that now
/// strands the sandbox or, with the flag off, renders no upgrade. A kept pod
/// that has failed or is being deleted would be stale to any other
/// materialization, but replacing it would either render the old upgrade on
/// a new pod, which the node takes as a new attempt, or restore from a
/// checkpoint the upgrade may have retired. So the pod is kept, and nothing
/// is created, whatever the node reports.
#[rstest::rstest]
#[case::failed_rolled_back(KeptPodState::Failed, Report::RolledBack, Decision::Strands)]
#[case::failed_not_started(KeptPodState::Failed, Report::Absent, Decision::Strands)]
#[case::deleting_rolled_back(KeptPodState::Deleting, Report::RolledBack, Decision::Strands)]
#[case::failed_in_progress(KeptPodState::Failed, Report::InProgress, Decision::Strands)]
#[case::deleting_in_progress(KeptPodState::Deleting, Report::InProgress, Decision::Strands)]
#[case::gone_from_the_api(KeptPodState::GoneFromTheApi, Report::InProgress, Decision::Strands)]
#[case::unschedulable(KeptPodState::Unschedulable, Report::Absent, Decision::Strands)]
#[case::failed_rolled_back_flag_off(KeptPodState::Failed, Report::RolledBack, Decision::Off)]
#[case::failed_not_started_flag_off(KeptPodState::Failed, Report::Absent, Decision::Off)]
#[case::failed_in_progress_flag_off(KeptPodState::Failed, Report::InProgress, Decision::Off)]
#[case::deleting_in_progress_flag_off(KeptPodState::Deleting, Report::InProgress, Decision::Off)]
#[case::failed_not_cached_flag_off(
    KeptPodState::FailedNotCached,
    Report::InProgress,
    Decision::Off
)]
#[case::failed_not_cached_strands(
    KeptPodState::FailedNotCached,
    Report::InProgress,
    Decision::Strands
)]
#[case::deleting_then_gone_rolled_back(
    KeptPodState::DeletingThenGone,
    Report::RolledBack,
    Decision::Strands
)]
#[case::replaced_by_a_plain_pod(
    KeptPodState::ReplacedByAPlainPod,
    Report::InProgress,
    Decision::Strands
)]
#[case::replaced_by_a_plain_pod_flag_off(
    KeptPodState::ReplacedByAPlainPod,
    Report::InProgress,
    Decision::Off
)]
#[case::deleting_unrecorded_strands(
    KeptPodState::DeletingUnrecorded,
    Report::InProgress,
    Decision::Strands
)]
#[case::deleting_unrecorded_flag_off(
    KeptPodState::DeletingUnrecorded,
    Report::InProgress,
    Decision::Off
)]
#[case::deleting_unrecorded_then_gone_strands(
    KeptPodState::DeletingUnrecordedThenGone,
    Report::InProgress,
    Decision::Strands
)]
#[case::deleting_unrecorded_then_gone_flag_off(
    KeptPodState::DeletingUnrecordedThenGone,
    Report::InProgress,
    Decision::Off
)]
#[case::deleting_unrecorded_gone_before_wait_strands(
    KeptPodState::DeletingUnrecordedGoneBeforeWait,
    Report::InProgress,
    Decision::Strands
)]
#[case::deleting_unrecorded_gone_before_wait_flag_off(
    KeptPodState::DeletingUnrecordedGoneBeforeWait,
    Report::InProgress,
    Decision::Off
)]
#[case::unrecorded_gone_before_wait_cached_predecessor_strands(
    KeptPodState::UnrecordedGoneBeforeWaitCachedPredecessor,
    Report::EarlierRollback,
    Decision::Strands
)]
#[case::unrecorded_gone_before_wait_cached_predecessor_flag_off(
    KeptPodState::UnrecordedGoneBeforeWaitCachedPredecessor,
    Report::EarlierRollback,
    Decision::Off
)]
#[tokio::test(flavor = "current_thread")]
async fn a_takeover_never_places_a_new_pod_for_its_kept_upgrade(
    #[case] state: KeptPodState,
    #[case] report: Report,
    #[case] decision: Decision,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&pool, sandbox_id).await?;
    block_e0_for_e1(&pool, &[E1]).await?;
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
    assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 1);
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
    if decision == Decision::Strands {
        // E0 has lost its certified edge, so a fresh decision strands it.
        sqlx::query(sql!(
            "UPDATE runtime_environments SET upgrade_edges = '{}' WHERE environment_ref = $1"
        ))
        .bind(E0)
        .execute(&pool)
        .await?;
    }
    // A checkpoint backed up to storage, so an unschedulable pod could be
    // re-driven to another node.
    let storage_uri: String = sqlx::query_scalar(sql!(
        "SELECT ssl.storage_connection_string
           FROM snapshot_storage_locations ssl
           JOIN snapshots sn ON sn.id = ssl.snapshot_id
          WHERE sn.sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&pool)
    .await?;
    {
        let mut pod = cluster.pods.pod.lock().unwrap();
        let pod = pod.as_mut().expect("the earlier resume's pod");
        match state {
            KeptPodState::Failed | KeptPodState::FailedNotCached => {
                pod["status"]["phase"] = serde_json::json!("Failed");
            }
            KeptPodState::Deleting
            | KeptPodState::DeletingThenGone
            | KeptPodState::DeletingUnrecorded
            | KeptPodState::DeletingUnrecordedThenGone
            | KeptPodState::DeletingUnrecordedGoneBeforeWait => {
                pod["metadata"]["deletionTimestamp"] = serde_json::json!("2026-01-01T00:00:00Z");
            }
            KeptPodState::GoneFromTheApi
            | KeptPodState::ReplacedByAPlainPod
            | KeptPodState::UnrecordedGoneBeforeWaitCachedPredecessor => {}
            KeptPodState::Unschedulable => {
                // Pinned to its source node, unbound with a resourceVersion and
                // no pod IP so a cross-node re-drive would replace it without
                // `!runtime_upgrade_kept`.
                pod["metadata"]["resourceVersion"] = serde_json::json!("1");
                pod["spec"]["affinity"] = serde_json::json!({
                    "nodeAffinity": {
                        "requiredDuringSchedulingIgnoredDuringExecution": {
                            "nodeSelectorTerms": [{
                                "matchFields": [{
                                    "key": "metadata.name",
                                    "operator": "In",
                                    "values": [pplx_space_node_api_sim::WORKER_NODE],
                                }],
                            }],
                        },
                    },
                });
                pod["spec"]["nodeName"] = serde_json::Value::Null;
                pod["status"]["phase"] = serde_json::json!("Pending");
                pod["status"]["podIP"] = serde_json::Value::Null;
                pod["status"]["podIPs"] = serde_json::Value::Null;
                pod["metadata"]["annotations"]
                    [pplx_space_sandbox_pod::SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION] =
                    serde_json::json!(storage_uri);
                pod["status"]["conditions"] = serde_json::json!([{
                    "type": "PodScheduled",
                    "status": "False",
                    "reason": "Unschedulable",
                }]);
            }
        }
    }
    if matches!(state, KeptPodState::Failed | KeptPodState::FailedNotCached) {
        cluster.pods.end_container();
    }
    cluster.node.report(report);
    let kept_pod_uid = cluster
        .pods
        .current_uid()
        .expect("the earlier resume's pod");
    cluster.node.asked_pod_uids.lock().unwrap().clear();
    // The reflector still holds the kept pod, though the API may not, or,
    // for a replica that hasn't seen it, doesn't.
    let cached = match state {
        KeptPodState::FailedNotCached
        | KeptPodState::DeletingThenGone
        | KeptPodState::DeletingUnrecordedThenGone
        | KeptPodState::DeletingUnrecordedGoneBeforeWait => Vec::new(),
        KeptPodState::DeletingUnrecorded => {
            let mut stale = cluster.pods.snapshot().expect("the earlier resume's pod");
            stale.metadata.uid = Some("earlier-generation-pod".to_string());
            if let Some(annotations) = stale.metadata.annotations.as_mut() {
                annotations.insert(
                    pplx_space_sandbox_pod::SANDBOX_EXECUTION_GENERATION_ANNOTATION.to_string(),
                    "0".to_string(),
                );
            }
            vec![stale]
        }
        KeptPodState::UnrecordedGoneBeforeWaitCachedPredecessor => {
            let mut stale = cluster.pods.snapshot().expect("the earlier resume's pod");
            stale.metadata.uid = Some(EARLIER_POD_UID.to_string());
            stale.spec.get_or_insert_with(Default::default).affinity =
                Some(serde_json::from_value(serde_json::json!({
                    "nodeAffinity": {
                        "requiredDuringSchedulingIgnoredDuringExecution": {
                            "nodeSelectorTerms": [{
                                "matchFields": [{
                                    "key": "metadata.name",
                                    "operator": "In",
                                    "values": [pplx_space_node_api_sim::WORKER_NODE],
                                }],
                            }],
                        },
                    },
                }))?);
            vec![stale]
        }
        _ => cluster.pods.snapshot().into_iter().collect(),
    };
    if state == KeptPodState::Unschedulable {
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET state = 'created', pod_ip = NULL, k8s_node_name = NULL
              WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .execute(&pool)
        .await?;
    }
    if state == KeptPodState::DeletingUnrecorded {
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET state = 'creating',
                    pod_uid = NULL,
                    pod_ip = NULL
              WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .execute(&pool)
        .await?;
    }
    if state == KeptPodState::GoneFromTheApi {
        *cluster.pods.pod.lock().unwrap() = None;
    }
    if state == KeptPodState::ReplacedByAPlainPod {
        let mut pod = cluster.pods.pod.lock().unwrap();
        let pod = pod.as_mut().expect("the kept pod");
        pod["metadata"]["uid"] = serde_json::json!("plain-successor");
        pod["metadata"]["annotations"]
            .as_object_mut()
            .expect("the kept pod's annotations")
            .retain(|key, _| !key.starts_with("space.pplx.net/runtime-upgrade-"));
    }
    if state == KeptPodState::DeletingThenGone {
        // Nothing records where the pod ran, so only the node a look saw it
        // bound to can answer for it once the API drops it. The API answers
        // a few reads first, enough for the takeover's own and at least one
        // look of its wait.
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET k8s_node_name = NULL
              WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .execute(&pool)
        .await?;
        cluster.pods.pod_gone_after_reads.store(6, Ordering::SeqCst);
    }
    if matches!(
        state,
        KeptPodState::DeletingUnrecordedThenGone
            | KeptPodState::DeletingUnrecordedGoneBeforeWait
            | KeptPodState::UnrecordedGoneBeforeWaitCachedPredecessor
    ) {
        // Keep the execution unrecorded (`pod_uid = NULL`, `k8s_node_name =
        // NULL`) into the wait: `DeletingUnrecordedThenGone` sees one deleting
        // look before the API drops the pod, while `DeletingUnrecordedGoneBeforeWait`
        // and `UnrecordedGoneBeforeWaitCachedPredecessor` drop the pod before
        // the wait's first poll.
        let create_trigger = format!(
            "CREATE FUNCTION keep_execution_unrecorded() RETURNS trigger AS $$
             BEGIN
                 NEW.state := 'creating';
                 NEW.pod_uid := NULL;
                 NEW.pod_ip := NULL;
                 NEW.k8s_node_name := NULL;
                 RETURN NEW;
             END;
             $$ LANGUAGE plpgsql;
             CREATE TRIGGER keep_execution_unrecorded
             BEFORE UPDATE ON {}
             FOR EACH ROW EXECUTE FUNCTION keep_execution_unrecorded();",
            pplx_space_db_test_fixtures::physical_table("sandbox_k8s_executions")?
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql!(create_trigger.as_str())))
            .execute(&pool)
            .await?;
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET updated_at = updated_at
              WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .execute(&pool)
        .await?;
        let reads_before_gone = match (state, decision) {
            (KeptPodState::DeletingUnrecordedThenGone, _) => 5,
            (
                KeptPodState::DeletingUnrecordedGoneBeforeWait
                | KeptPodState::UnrecordedGoneBeforeWaitCachedPredecessor,
                Decision::Strands,
            ) => 3,
            (
                KeptPodState::DeletingUnrecordedGoneBeforeWait
                | KeptPodState::UnrecordedGoneBeforeWaitCachedPredecessor,
                Decision::Off,
            ) => 4,
            _ => unreachable!(),
        };
        cluster
            .pods
            .pod_gone_after_reads
            .store(reads_before_gone, Ordering::SeqCst);
    }
    let mut substrate = cluster.substrate_caching_pods(&pool, cached);
    substrate.k8s.runtime_upgrade_at_activation = match decision {
        Decision::Strands => RuntimeUpgradeAtActivation::Enabled,
        Decision::Off => RuntimeUpgradeAtActivation::Disabled,
    };
    if matches!(state, KeptPodState::Failed | KeptPodState::FailedNotCached) {
        assert!(
            substrate
                .reachable_runtime_client(sandbox_id)
                .await?
                .is_none()
        );
        assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 0);
        assert!(cluster.pods.exists());
    }

    let error = restore_within(
        &substrate,
        sandbox_id,
        if state == KeptPodState::DeletingThenGone {
            Duration::from_secs(4)
        } else {
            Duration::from_millis(800)
        },
    )
    .await
    .expect_err("the takeover succeeded on a kept pod that never runs");

    assert_eq!(
        cluster.pods.creates.load(Ordering::SeqCst),
        1,
        "the takeover placed a new pod for its kept upgrade: {error:?}"
    );
    let refused_to_replace = matches!(
        &error,
        SubstrateError::RestoreInFlight { message, .. } if message.contains("no new pod is placed")
    );
    if state == KeptPodState::GoneFromTheApi {
        assert!(refused_to_replace, "{error:?}");
    } else {
        // The kept pod is read as it is, never deleted to make way for a
        // replacement; only a settled outcome deletes it.
        assert!(
            !refused_to_replace,
            "the kept pod was replaced away: {error:?}"
        );
        let settled_kept_pod = matches!(report, Report::RolledBack)
            || (matches!(report, Report::Absent) && state == KeptPodState::Failed);
        if !settled_kept_pod
            && !matches!(
                state,
                KeptPodState::DeletingUnrecordedThenGone
                    | KeptPodState::DeletingUnrecordedGoneBeforeWait
                    | KeptPodState::UnrecordedGoneBeforeWaitCachedPredecessor
            )
        {
            assert!(
                cluster.pods.exists(),
                "the unsettled kept pod was deleted: {error:?}"
            );
        }
        if state == KeptPodState::Unschedulable {
            assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 0, "{error:?}");
        }
        // A pod at the name without the kept upgrade isn't the kept pod, and
        // a takeover that places nothing leaves it.
        if state == KeptPodState::ReplacedByAPlainPod {
            assert!(
                matches!(&error, SubstrateError::RestoreInFlight { message, .. } if message.contains("doesn't carry its kept runtime upgrade")),
                "{error:?}"
            );
            assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 0, "{error:?}");
            // The takeover doesn't adopt the plain pod as its execution's.
            let recorded: Option<String> = sqlx::query_scalar(sql!(
                "SELECT pod_uid FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
            ))
            .bind(sandbox_id)
            .fetch_one(&pool)
            .await?;
            assert_ne!(recorded.as_deref(), Some("plain-successor"));
        }
        // A rollback the node recorded for a failed kept pod settles the
        // takeover on that rollback and deletes the pod under its UID. A pod
        // being deleted settles nothing.
        // A kept pod the API dropped while it was being deleted still
        // settles on the rollback its node recorded for it: the wait kept
        // the node it saw the pod bound to.
        if state == KeptPodState::DeletingThenGone {
            assert!(
                matches!(&error, SubstrateError::Unavailable { message } if message.contains("rolled back")),
                "the takeover didn't settle the dropped pod's rollback: {error:?}"
            );
            assert!(!cluster.pods.exists());
        }
        if matches!(report, Report::RolledBack | Report::Absent)
            && matches!(state, KeptPodState::Failed)
        {
            let expected = if matches!(report, Report::RolledBack) {
                "rolled back"
            } else {
                "was refused before it began"
            };
            assert!(
                matches!(&error, SubstrateError::Unavailable { message } if message.contains(expected)),
                "the takeover didn't settle the kept pod ({expected}): {error:?}"
            );
            assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 1);
            assert!(
                !cluster.pods.exists(),
                "the settled kept pod is still there"
            );
            if matches!(report, Report::Absent) {
                assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
                sqlx::query(sql!(
                    "UPDATE sandbox_k8s_executions SET updated_at = NOW() - INTERVAL '1 hour'
                      WHERE sandbox_id = $1 AND active"
                ))
                .bind(sandbox_id)
                .execute(&pool)
                .await?;
                cluster.pods.run_containers();
                let mut next = cluster.substrate(&pool);
                next.k8s.runtime_upgrade_at_activation =
                    substrate.k8s.runtime_upgrade_at_activation;
                match decision {
                    Decision::Strands => {
                        let stranded = restore(&next, sandbox_id).await.unwrap_err();
                        assert!(matches!(
                            stranded,
                            SubstrateError::FailedPrecondition { .. }
                        ));
                        assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 1);
                    }
                    Decision::Off => {
                        restore(&next, sandbox_id).await?;
                        assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 2);
                        assert_eq!(wakes(&cluster).len(), 1);
                    }
                }
                return Ok(());
            }
        }
        if matches!(
            state,
            KeptPodState::DeletingUnrecorded
                | KeptPodState::DeletingUnrecordedThenGone
                | KeptPodState::DeletingUnrecordedGoneBeforeWait
        ) {
            if matches!(
                state,
                KeptPodState::DeletingUnrecordedThenGone
                    | KeptPodState::DeletingUnrecordedGoneBeforeWait
            ) {
                assert!(!cluster.pods.exists());
                assert!(
                    matches!(
                        &error,
                        SubstrateError::Timeout { message, .. }
                            if message.contains("no node it may have run its create on is recorded")
                    ),
                    "the takeover didn't observe the unrecorded pod gone: {error:?}"
                );
            }
            assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 0);
            assert!(
                matches!(&error, SubstrateError::Timeout { .. }),
                "the takeover didn't wait on the unrecorded deleting pod: {error:?}"
            );
            let lifecycle: String =
                sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
                    .bind(sandbox_id)
                    .fetch_one(&pool)
                    .await?;
            assert_eq!(lifecycle, "restoring");
        }
        if state == KeptPodState::UnrecordedGoneBeforeWaitCachedPredecessor {
            assert!(!cluster.pods.exists());
            assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 0);
            assert!(
                matches!(
                    &error,
                    SubstrateError::Timeout { message, .. }
                        if message.contains(EARLIER_POD_UID)
                ),
                "the takeover adopted the cached predecessor over the kept carrier: {error:?}"
            );
            let asked = cluster.node.asked_pod_uids.lock().unwrap().clone();
            assert!(!asked.is_empty(), "the wait never read the node");
            assert!(
                asked
                    .iter()
                    .all(|uid| uid.as_deref() == Some(kept_pod_uid.as_str())),
                "{asked:?} != {kept_pod_uid}"
            );
            let lifecycle: String =
                sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
                    .bind(sandbox_id)
                    .fetch_one(&pool)
                    .await?;
            assert_eq!(lifecycle, "restoring");
        }
    }
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    Ok(())
}

/// What the takeover's own decision does in
/// [`a_takeover_never_places_a_new_pod_for_its_kept_upgrade`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Decision {
    /// The sandbox is stranded: the decision refuses.
    Strands,
    /// The flag is off: the decision renders no upgrade.
    Off,
}

/// The kept pod's state in
/// [`a_takeover_never_places_a_new_pod_for_its_kept_upgrade`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeptPodState {
    Failed,
    Deleting,
    /// The API no longer has the pod, though the reflector does.
    GoneFromTheApi,
    /// Pinned to a source node that can't schedule it.
    Unschedulable,
    /// Failed, on a replica whose reflector hasn't seen it.
    FailedNotCached,
    /// Being deleted, then dropped by the API, on a replica whose reflector
    /// hasn't seen it and with no node recorded for its execution.
    DeletingThenGone,
    /// The reflector still holds the kept pod, while the API has a pod
    /// without a runtime upgrade at the name under a new UID.
    ReplacedByAPlainPod,
    /// Being deleted before its UID was persisted (`state = 'creating'`,
    /// `pod_uid = NULL`), while the reflector still holds a prior generation's
    /// pod at the name.
    DeletingUnrecorded,
    /// Being deleted before its UID or node was persisted, then dropped by the
    /// API during the wait.
    DeletingUnrecordedThenGone,
    /// Being deleted before its UID or node was persisted, then dropped by the
    /// API before the wait's first poll.
    DeletingUnrecordedGoneBeforeWait,
    /// Unpersisted on the execution and dropped by the API before the wait's
    /// first poll while the reflector still holds a source-pinned predecessor
    /// carrying the same operation at the name.
    UnrecordedGoneBeforeWaitCachedPredecessor,
}

/// The wait asks the node for the pod it reads, by `GetRuntimeUpgradeRequest`'s
/// `pod_uid`, so a node that knows the field answers that pod's own outcome
/// and never another pod's.
#[tokio::test(flavor = "current_thread")]
async fn the_wait_asks_the_node_for_the_pod_it_reads() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&pool, sandbox_id).await?;
    block_e0_for_e1(&pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.pods.keep_creating();
    cluster.node.report(Report::InProgress);

    let error = restore_within(&substrate, sandbox_id, Duration::from_millis(800))
        .await
        .expect_err("the resume settled on an upgrade still in progress");

    assert!(
        matches!(
            error,
            SubstrateError::Timeout { .. } | SubstrateError::RestoreInFlight { .. }
        ),
        "{error:?}"
    );
    let pod_uid = cluster.pods.current_uid().expect("the upgrade's pod");
    let asked = cluster.node.asked_pod_uids.lock().unwrap().clone();
    assert!(!asked.is_empty(), "the wait never read the node");
    assert!(
        asked
            .iter()
            .all(|asked| asked.as_deref() == Some(pod_uid.as_str())),
        "{asked:?} != {pod_uid}"
    );
    Ok(())
}

/// An interrupted re-drive replaces a source-pinned upgrade pod with a
/// successor at the same name, carrying the same operation, and ends before
/// it records the successor, so the execution is `creating` with no pod. A
/// reflector that still holds the deleted pinned pod must not lend it its
/// UID: the resume that takes the restore over records the pod the API
/// holds, and waits on that pod's outcome.
#[tokio::test(flavor = "current_thread")]
async fn a_resume_hydrates_the_successor_not_a_cached_predecessor() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&pool, sandbox_id).await?;
    block_e0_for_e1(&pool, &[E1]).await?;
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
    // The reflector saw the earlier pod, pinned to its source node.
    let mut predecessor = cluster.pods.snapshot().expect("the earlier resume's pod");
    let predecessor_uid = predecessor.metadata.uid.clone().expect("a pod UID");
    predecessor
        .spec
        .get_or_insert_with(Default::default)
        .affinity = Some(serde_json::from_value(serde_json::json!({
        "nodeAffinity": {
            "requiredDuringSchedulingIgnoredDuringExecution": {
                "nodeSelectorTerms": [{
                    "matchFields": [{
                        "key": "metadata.name",
                        "operator": "In",
                        "values": [pplx_space_node_api_sim::WORKER_NODE],
                    }],
                }],
            },
        },
    }))?);
    // The API now holds the re-drive's successor at the same name, and the
    // execution records no pod.
    let successor_uid = "successor-pod-uid";
    {
        let mut pod = cluster.pods.pod.lock().unwrap();
        pod.as_mut().expect("the earlier resume's pod")["metadata"]["uid"] =
            serde_json::json!(successor_uid);
    }
    assert_ne!(predecessor_uid, successor_uid);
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
                updated_at = NOW() - INTERVAL '1 hour',
                pod_uid = NULL, pod_ip = NULL, state = 'creating'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    let mut substrate = cluster.substrate_caching_pods(&pool, vec![predecessor]);
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    let asked_before = cluster.node.asked_pod_uids.lock().unwrap().len();

    let _ = restore_within(&substrate, sandbox_id, Duration::from_millis(800)).await;

    // The wait asked the node for the successor's outcome, though the cache
    // still held the predecessor.
    let asked = cluster.node.asked_pod_uids.lock().unwrap()[asked_before..].to_vec();
    assert!(
        !asked.is_empty()
            && asked
                .iter()
                .all(|asked| asked.as_deref() == Some(successor_uid)),
        "{asked:?}"
    );

    let recorded: Option<String> = sqlx::query_scalar(sql!(
        "SELECT pod_uid FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_one(&pool)
    .await?;
    assert_eq!(recorded.as_deref(), Some(successor_uid));
    assert_eq!(cluster.pods.creates.load(Ordering::SeqCst), 1);
    Ok(())
}

/// A pod at the execution's name that the execution records no UID for is
/// taken for the one its activation failed to persist only while it's that
/// execution's: the execution is still `creating` and the API's pod at the
/// name carries annotations naming its generation (even if the reflector cache
/// still holds an earlier matching pod). A `recovering` execution with no UID
/// is started recovery's, whose pod materialization cleared. Any other pod
/// there isn't this execution's upgrade, so the stranded resume answers its
/// own refusal and leaves the pod alone.
#[rstest::rstest]
#[case::another_generation(ForeignPod::AnotherGeneration)]
#[case::another_generation_over_matching_cache(ForeignPod::AnotherGenerationOverMatchingCache)]
#[case::recovering_execution(ForeignPod::RecoveringExecution)]
#[tokio::test(flavor = "current_thread")]
async fn a_stranded_resume_never_settles_on_a_pod_its_execution_doesnt_own(
    #[case] foreign: ForeignPod,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&pool, sandbox_id).await?;
    block_e0_for_e1(&pool, &[E1]).await?;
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
                updated_at = NOW() - INTERVAL '1 hour',
                pod_uid = NULL, pod_ip = NULL, state = $2
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .bind(match foreign {
        ForeignPod::RecoveringExecution => "recovering",
        ForeignPod::AnotherGeneration | ForeignPod::AnotherGenerationOverMatchingCache => {
            "creating"
        }
    })
    .execute(&pool)
    .await?;
    let matching_cached: Vec<_> = cluster.pods.snapshot().into_iter().collect();
    {
        let mut pod = cluster.pods.pod.lock().unwrap();
        let pod = pod.as_mut().expect("the earlier resume's pod");
        match foreign {
            ForeignPod::AnotherGeneration | ForeignPod::AnotherGenerationOverMatchingCache => {
                let annotation = &mut pod["metadata"]["annotations"]
                    [pplx_space_sandbox_pod::SANDBOX_EXECUTION_GENERATION_ANNOTATION];
                let generation: i64 = annotation.as_str().unwrap().parse()?;
                *annotation = serde_json::json!((generation + 1).to_string());
            }
            ForeignPod::RecoveringExecution => {}
        }
    }
    sqlx::query(sql!(
        "UPDATE runtime_environments SET upgrade_edges = '{}' WHERE environment_ref = $1"
    ))
    .bind(E0)
    .execute(&pool)
    .await?;
    cluster.node.report(Report::Refused);
    let mut substrate = match foreign {
        ForeignPod::AnotherGenerationOverMatchingCache => {
            cluster.substrate_caching_pods(&pool, matching_cached)
        }
        ForeignPod::AnotherGeneration | ForeignPod::RecoveringExecution => {
            cluster.substrate_caching_the_pod(&pool)
        }
    };
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;

    let error = restore(&substrate, sandbox_id)
        .await
        .expect_err("a stranded resume succeeded");

    assert!(
        matches!(&error, SubstrateError::FailedPrecondition { message } if !message.contains("was refused before it began")),
        "{error:?}"
    );
    assert!(
        cluster.pods.exists(),
        "the resume deleted a pod it doesn't own"
    );
    assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 0);
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    Ok(())
}

/// A pod at the execution's name that isn't the execution's.
#[derive(Debug, Clone, Copy)]
enum ForeignPod {
    AnotherGeneration,
    AnotherGenerationOverMatchingCache,
    RecoveringExecution,
}

/// What the execution records of the kept pod, and whether the reflector has
/// seen it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PodRecord {
    Persisted,
    UnpersistedCached,
    UnpersistedUncached,
    /// Unpersisted, and held by the cache after the API removed it.
    UnpersistedCachedGoneFromTheApi,
}

/// A start that joins another attempt's claim reads its owner's pod from the
/// API, not a cache. Here a cache still holds an earlier attempt's pod, under
/// the UID the execution still records, though the API has deleted it, and
/// the node still reports that pod's rollback. Taken for the owner's pod, it
/// would settle the joiner on the earlier attempt's outcome, deleting a pod
/// that's gone; read from the API, there's no pod yet, and the joiner waits
/// to its deadline for its owner's.
#[tokio::test(flavor = "current_thread")]
async fn a_joiner_never_takes_a_cached_earlier_pod_for_its_owners() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, mut substrate, cluster) = start_subject("stopped", false).await?;
    let pool = db.pool.clone();
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    // An earlier attempt placed the upgrade's pod and ran out its wait.
    cluster.pods.keep_creating();
    cluster.node.report(Report::InProgress);
    let earlier = start_within(&substrate, sandbox_id, Duration::from_millis(800))
        .await
        .expect_err("the earlier attempt settled");
    assert!(
        matches!(earlier, SubstrateError::Timeout { .. }),
        "{earlier:?}"
    );
    // A cache still holds that pod; the API has deleted it, the node reports
    // its rollback, and a new owner has claimed the execution and not yet
    // created its own pod.
    let mut joiner = cluster.substrate_caching_the_pod(&pool);
    joiner.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    *cluster.pods.pod.lock().unwrap() = None;
    cluster.node.report(Report::RolledBack);
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = gen_random_uuid(),
                activation_attempt_target_state = 'started',
                activation_attempt_expires_at = NOW() + INTERVAL '5 minutes'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    let deletes = cluster.pods.deletes.load(Ordering::SeqCst);

    let error = start_within(&joiner, sandbox_id, Duration::from_millis(800))
        .await
        .expect_err("the joiner settled");

    assert!(matches!(error, SubstrateError::Timeout { .. }), "{error:?}");
    assert_eq!(
        cluster.pods.deletes.load(Ordering::SeqCst),
        deletes,
        "the joiner acted on the cached earlier pod"
    );
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    Ok(())
}

/// An unpersisted `creating` pod without the upgrade annotation — left by an
/// earlier plain start that ended between its POST and its persist — is
/// replaced when an upgrading start takes the expired claim even before the
/// pod reflector caches it, rather than answering create-in-flight and waiting
/// on the plain pod.
#[tokio::test(flavor = "current_thread")]
async fn an_uncached_unpersisted_plain_pod_is_replaced_for_an_upgrade() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, mut substrate, cluster) = start_subject("stopped", false).await?;
    let pool = db.pool.clone();
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Disabled;
    cluster.pods.keep_creating();
    // Place a plain pod, then leave the execution unpersisted (`creating`, no
    // `pod_uid`) with an expired attempt lease while the reflector stays empty.
    let _ = start_within(&substrate, sandbox_id, Duration::from_millis(200)).await;
    let plain_uid = cluster.pods.current_uid().expect("the plain pod");
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET state = 'creating',
                pod_uid = NULL,
                activation_attempt_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    cluster.pods.run_containers();
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.node.report(Report::Upgraded { publish: false });

    start(&substrate, sandbox_id).await?;

    assert_ne!(
        cluster.pods.current_uid().as_deref(),
        Some(plain_uid.as_str()),
        "the plain pod was kept instead of replaced"
    );
    assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 1);
    Ok(())
}

/// A resume with the restore dispatch fence on that takes over an unpersisted
/// `creating` execution left by a plain restore replaces the uncached plain pod
/// in-request and boots the upgrade on a successor generation, rather than
/// falling through to a 409 conflict on the old generation's pod name.
#[tokio::test(flavor = "current_thread")]
async fn a_dispatch_fenced_resume_replaces_an_uncached_unpersisted_plain_pod()
-> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    let (mut substrate, cluster) = user_restore_subject(&pool, sandbox_id).await?;
    substrate.k8s.restore_dispatch_fence = RestoreDispatchFence::Enabled;
    substrate.store = substrate
        .store
        .clone()
        .with_restore_dispatch_fence(RestoreDispatchFence::Enabled);
    cluster
        .pods
        .creates_hang_after_commit
        .store(true, Ordering::SeqCst);
    tokio::time::timeout(
        Duration::from_millis(800),
        restore_within(&substrate, sandbox_id, Duration::from_secs(5)),
    )
    .await
    .expect_err("the plain restore returned past its hung pod POST");
    cluster
        .pods
        .creates_hang_after_commit
        .store(false, Ordering::SeqCst);
    let plain_uid = cluster.pods.current_uid().expect("the plain restore pod");
    block_e0_for_e1(&pool, &[E1]).await?;
    substrate.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    sqlx::query(sql!(
        "UPDATE sandboxes SET restore_lease_expires_at = NOW() - INTERVAL '1 second'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET restore_dispatch_fence_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .execute(&pool)
    .await?;
    cluster.pods.run_containers();
    cluster.node.report(Report::Upgraded { publish: true });

    restore_within(&substrate, sandbox_id, Duration::from_secs(5)).await?;

    assert_ne!(
        cluster.pods.current_uid().as_deref(),
        Some(plain_uid.as_str()),
        "the plain restore pod was kept instead of replaced"
    );
    assert_eq!(cluster.pods.deletes.load(Ordering::SeqCst), 1);
    let checkpoints = cluster
        .pods
        .created_annotations(SANDBOX_CHECKPOINT_ANNOTATION);
    assert_eq!(checkpoints.len(), 2);
    assert_ne!(checkpoints[0].as_deref(), Some(RUNTIME_UPGRADE_CHECKPOINT));
    assert_eq!(checkpoints[1].as_deref(), Some(RUNTIME_UPGRADE_CHECKPOINT));
    Ok(())
}

/// A joined `stopped` start or access wake refuses an unreplaced predecessor pod
/// (whether `lifecycle_changed_at` predates the generation or not, and whether
/// the joiner's flag is on), then settles the owner's upgrade pod — including
/// after a takeover attempt retains it.
#[rstest::rstest]
#[case::joiner_decision_off(false)]
#[case::joiner_decision_on(true)]
#[tokio::test(flavor = "current_thread")]
async fn a_joined_start_refuses_a_predecessor_pod_its_owner_may_replace(
    #[case] joiner_on: bool,
) -> Result<(), BoxError> {
    use pplx_space_substrate::RecoveryCharge;
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (db, sandbox_id, _initial, cluster) = start_subject("stopped", false).await?;
    let pool = db.pool.clone();
    cluster.pods.run_containers();
    let mut plain = cluster.substrate(&pool);
    plain.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Disabled;
    start(&plain, sandbox_id).await?;
    let resident_uid = cluster.pods.current_uid().expect("resident pod");
    let run = |q| sqlx::query(q).bind(sandbox_id).execute(&pool);
    run(sql!(
        "UPDATE sandboxes SET lifecycle = 'stopped' WHERE id = $1"
    ))
    .await?;
    run(sql!(
        "UPDATE sandbox_k8s_executions SET created_at = NOW() - INTERVAL '1 minute'
          WHERE sandbox_id = $1 AND active"
    ))
    .await?;
    cluster.node.wakes.lock().unwrap().clear();

    let claim = sql!(
        "UPDATE sandbox_k8s_executions SET activation_attempt_id = gen_random_uuid(),
            activation_attempt_target_state = 'started',
            activation_attempt_expires_at = NOW() + INTERVAL '5 minutes'
          WHERE sandbox_id = $1 AND active"
    );
    run(claim).await?;

    let mut joiner = cluster.substrate_caching_the_pod(&pool);
    if joiner_on {
        joiner.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    }
    assert!(matches!(
        start_within(&joiner, sandbox_id, Duration::from_secs(2)).await,
        Err(SubstrateError::Unavailable { .. })
    ));
    let sbx = joiner.store.require_sandbox(sandbox_id).await?;
    let metric = SandboxApiMetricIdentity::native("command");
    let charge = RecoveryCharge::exempt_for_tests();
    let access = joiner
        .ensure_execution_ready_for_access(&sbx, metric, Duration::from_secs(2), charge)
        .await
        .unwrap_err();
    assert_eq!(access.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));

    run(sql!(
        "UPDATE sandbox_k8s_executions SET activation_attempt_id = NULL,
            activation_attempt_target_state = NULL, activation_attempt_expires_at = NULL
          WHERE sandbox_id = $1 AND active"
    ))
    .await?;
    let mut owner = cluster.substrate_caching_the_pod(&pool);
    owner.k8s.runtime_upgrade_at_activation = RuntimeUpgradeAtActivation::Enabled;
    cluster.node.report(Report::InProgress);
    let short = Duration::from_millis(800);
    assert!(matches!(
        start_within(&owner, sandbox_id, short).await,
        Err(SubstrateError::Timeout { .. })
    ));
    assert_ne!(
        cluster.pods.current_uid().as_deref(),
        Some(resident_uid.as_str())
    );

    run(claim).await?;
    if !joiner_on {
        assert!(matches!(
            start_within(&joiner, sandbox_id, Duration::from_secs(2)).await,
            Err(SubstrateError::Unavailable { .. })
        ));
        assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
        return Ok(());
    }
    assert!(matches!(
        start_within(&joiner, sandbox_id, short).await,
        Err(SubstrateError::Timeout { .. })
    ));
    assert!(wakes(&cluster).is_empty(), "{:?}", wakes(&cluster));
    cluster.node.report(Report::Upgraded { publish: false });
    let joined = start_within(&joiner, sandbox_id, Duration::from_secs(3)).await?;
    assert!(joined.lease_completion.is_none(), "{joined:?}");
    assert_eq!(wakes(&cluster).len(), 1);
    Ok(())
}
