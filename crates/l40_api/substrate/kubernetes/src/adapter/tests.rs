use pplx_space_snapshot_model::LocalArtifactId;

use super::*;
use pplx_space_sbx_mgr_client::proto::{PrepareTeardownSuspendResponse, TeardownSuspendOutcome};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tracing_subscriber::layer::SubscriberExt as _;

const PENDING_REASON: &str = "sandbox record is not present on this node";

#[derive(Clone, Default)]
struct SuspendDiagnosticCapture(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for SuspendDiagnosticCapture {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if !event
            .metadata()
            .fields()
            .iter()
            .any(|field| field.name() == "poll_elapsed_ms")
        {
            return;
        }
        struct Fields(BTreeMap<String, String>);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().to_owned(), format!("{value:?}"));
            }
        }
        let mut fields = Fields(BTreeMap::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

async fn poll_suspend_responses(
    responses: Vec<Result<PrepareTeardownSuspendResponse, tonic::Status>>,
    budget: Duration,
) -> (
    Result<super::suspend::GenerationSuspendOutcome, SubstrateError>,
    Vec<BTreeMap<String, String>>,
) {
    let sandbox_id = SandboxId::new();
    let generation = ExecutionGeneration::new(1).unwrap();
    let mut responses = std::collections::VecDeque::from(responses);
    let capture = SuspendDiagnosticCapture::default();
    pplx_space_observability::test_capture::ensure_scoped_capture_safe();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let result = poll_generation_suspend(
        move |request| {
            assert_eq!(request.get_ref().sandbox_id, sandbox_id.to_string());
            assert_eq!(request.get_ref().execution_generation, generation.get());
            let response = responses.pop_front();
            async move {
                match response {
                    Some(response) => response.map(tonic::Response::new),
                    None => std::future::pending().await,
                }
            }
        },
        sandbox_id,
        generation,
        "http://node-api",
        Instant::now() + budget,
        budget,
    )
    .await;
    let summaries: Vec<_> = capture
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|fields| fields.contains_key("poll_budget_ms"))
        .cloned()
        .collect();
    for summary in &summaries {
        assert_eq!(summary["sandbox_id"], sandbox_id.to_string());
        assert_eq!(summary["execution_generation"], "1");
        assert_eq!(summary["node_api_endpoint"], "\"http://node-api\"");
    }
    (result, summaries)
}

fn pending_suspend(reason: Option<&str>) -> Result<PrepareTeardownSuspendResponse, tonic::Status> {
    Ok(PrepareTeardownSuspendResponse {
        outcome: TeardownSuspendOutcome::Pending as i32,
        reason: reason.map(str::to_owned),
        published_artifact: None,
        pod_uid_rule_applied: false,
    })
}

#[tokio::test(start_paused = true)]
async fn generation_suspend_timeout_distinguishes_pending_transport_and_no_response() {
    for (responses, pending, reasonless, retries, reason, previous_reason, code) in [
        (vec![], 0, 0, 0, None, None, "None"),
        (
            vec![pending_suspend(Some(PENDING_REASON))],
            1,
            0,
            0,
            Some(PENDING_REASON),
            Some(PENDING_REASON),
            "None",
        ),
        (
            vec![Err(tonic::Status::unavailable("node restarting"))],
            0,
            0,
            1,
            None,
            None,
            "Some(Unavailable)",
        ),
        (
            vec![
                pending_suspend(Some(PENDING_REASON)),
                Err(tonic::Status::deadline_exceeded("RPC deadline")),
            ],
            1,
            0,
            1,
            Some(PENDING_REASON),
            Some(PENDING_REASON),
            "Some(DeadlineExceeded)",
        ),
        // A reasonless tail remains distinguishable from a wholly reasonless wait.
        (
            vec![pending_suspend(Some(PENDING_REASON)), pending_suspend(None)],
            2,
            1,
            0,
            None,
            Some(PENDING_REASON),
            "None",
        ),
        (vec![pending_suspend(None)], 1, 1, 0, None, None, "None"),
    ] {
        let (result, summaries) = poll_suspend_responses(responses, Duration::from_secs(2)).await;
        let error = result.unwrap_err();
        assert!(matches!(error, SubstrateError::Timeout { .. }));
        // Operator wire text and counters must not leak into client errors/events.
        assert!(!error.to_string().contains(PENDING_REASON));
        assert!(!error.to_string().contains("pending_responses"));
        assert_eq!(summaries.len(), 1);
        let summary = &summaries[0];
        assert_eq!(summary["pending_responses"], pending.to_string());
        assert_eq!(
            summary["reasonless_pending_responses"],
            reasonless.to_string()
        );
        assert_eq!(summary["retryable_errors"], retries.to_string());
        assert_eq!(summary["last_pending_reason"], format!("{reason:?}"));
        assert_eq!(
            summary["last_reasoned_pending_reason"],
            format!("{previous_reason:?}")
        );
        assert_eq!(summary["last_retryable_code"], code);
        assert_eq!(summary["poll_elapsed_ms"], "2000");
        assert_eq!(summary["poll_budget_ms"], "2000");
    }
    let (result, summaries) = poll_suspend_responses(vec![], Duration::from_millis(1)).await;
    assert!(matches!(result, Err(SubstrateError::Timeout { .. })));
    assert_eq!(summaries[0]["poll_budget_ms"], "1");
    assert_eq!(summaries[0]["poll_elapsed_ms"], "1");
    assert_eq!(summaries[0]["pending_responses"], "0");
}

#[tokio::test(start_paused = true)]
async fn generation_suspend_bounds_retained_reason_on_a_utf8_boundary() {
    let reason = "界".repeat(512);
    let (result, summaries) =
        poll_suspend_responses(vec![pending_suspend(Some(&reason))], Duration::from_secs(2)).await;
    assert!(matches!(result, Err(SubstrateError::Timeout { .. })));
    let diagnostic = &summaries[0]["last_pending_reason"];
    assert!(diagnostic.contains(&"界".repeat(170)));
    assert!(!diagnostic.contains(&"界".repeat(171)));
    assert!(diagnostic.contains("[truncated, original_bytes=1536]"));
    assert!(!result.unwrap_err().to_string().contains('界'));
}

// The budget-derived timeout messages print the budget with `Duration`'s
// `Debug`. For each production default that is byte-identical to the earlier
// `{}s` of `as_secs()`; a test's sub-second budget no longer reads `0s`.
#[test]
fn create_ready_timeout_message_names_the_budget() {
    let default = SubstrateBudgets::DEFAULT.create_ready;
    for (budget, expected) in [
        (
            default,
            format!(
                "sandbox create did not reach readiness within {}s",
                default.as_secs()
            ),
        ),
        (
            Duration::from_millis(500),
            "sandbox create did not reach readiness within 500ms".to_string(),
        ),
    ] {
        match create_ready_timeout_error(budget) {
            SubstrateError::Timeout {
                message,
                phase: None,
            } => assert_eq!(message, expected),
            other => panic!("unexpected create timeout error {other:?}"),
        }
    }
    assert_eq!(
        format!("{default:?}"),
        "135s",
        "the production create budget's rendering"
    );
}

#[tokio::test(start_paused = true)]
async fn generation_suspend_timeout_message_names_the_budget() {
    let default = SubstrateBudgets::DEFAULT.suspend_durability;
    let sandbox_id = SandboxId::new();
    let prefix = format!(
        "generation-bound suspend for sandbox {sandbox_id} generation 1 did not become durable within"
    );
    for (budget, expected) in [
        (default, format!("{prefix} {}s", default.as_secs())),
        (Duration::from_millis(600), format!("{prefix} 600ms")),
    ] {
        let result = poll_generation_suspend(
            |_request| std::future::pending(),
            sandbox_id,
            ExecutionGeneration::new(1).unwrap(),
            "http://node-api",
            Instant::now() + budget,
            budget,
        )
        .await;
        match result {
            Err(SubstrateError::Timeout {
                message,
                phase: None,
            }) => assert_eq!(message, expected),
            other => panic!("unexpected suspend timeout result {other:?}"),
        }
    }
    assert_eq!(
        format!("{default:?}"),
        "300s",
        "the production suspend budget's rendering"
    );
}

#[tokio::test(start_paused = true)]
async fn generation_suspend_polling_preserves_success_and_terminal_failure() {
    let artifact_id = LocalArtifactId::new();
    let durable = PrepareTeardownSuspendResponse {
        outcome: TeardownSuspendOutcome::Durable as i32,
        reason: None,
        published_artifact: Some(pplx_space_sbx_mgr_client::proto::PublishedArtifact {
            local_artifact_id: artifact_id.to_string(),
            artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32,
            origin: pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32,
            snapshot_name: None,
        }),
        pod_uid_rule_applied: false,
    };
    let (result, summaries) = poll_suspend_responses(
        vec![
            pending_suspend(Some(PENDING_REASON)),
            Err(tonic::Status::unavailable("node restarting")),
            Ok(durable),
        ],
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        result.unwrap(),
        super::suspend::GenerationSuspendOutcome::Durable(PublishedLocalArtifact {
            id: artifact_id,
            kind: ArtifactKind::Full,
        })
    );
    assert!(summaries.is_empty());

    // A generation-fenced node delete is an outcome for the caller to resolve
    // against the control plane's snapshot record, not a poll failure.
    let (result, summaries) = poll_suspend_responses(
        vec![
            pending_suspend(Some(PENDING_REASON)),
            Ok(PrepareTeardownSuspendResponse {
                outcome: TeardownSuspendOutcome::Deleted as i32,
                reason: None,
                published_artifact: None,
                pod_uid_rule_applied: false,
            }),
        ],
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        result.unwrap(),
        super::suspend::GenerationSuspendOutcome::NodeDeleted
    );
    assert!(summaries.is_empty());

    let mut terminal_responses = vec![
        Err(tonic::Status::permission_denied("denied")),
        Err(tonic::Status::not_found("sandbox record no longer exists")),
    ];
    terminal_responses.extend(
        [
            TeardownSuspendOutcome::Superseded,
            TeardownSuspendOutcome::Unspecified,
            TeardownSuspendOutcome::Durable, // Missing artifact must still fail.
        ]
        .map(|outcome| {
            Ok(PrepareTeardownSuspendResponse {
                outcome: outcome as i32,
                reason: None,
                published_artifact: None,
                pod_uid_rule_applied: false,
            })
        }),
    );
    for (index, response) in terminal_responses.into_iter().enumerate() {
        let (result, summaries) = poll_suspend_responses(
            vec![
                pending_suspend(Some(PENDING_REASON)),
                Err(tonic::Status::unavailable("node restarting")),
                response,
            ],
            Duration::from_secs(2),
        )
        .await;
        if index < 3 {
            assert!(matches!(result, Err(SubstrateError::Unavailable { .. })));
        } else {
            assert!(matches!(result, Err(SubstrateError::Failed { .. })));
        }
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0]["pending_responses"], "1");
        assert_eq!(summaries[0]["retryable_errors"], "1");
        assert_eq!(
            summaries[0]["last_pending_reason"],
            format!("{:?}", Some(PENDING_REASON))
        );
        assert_eq!(summaries[0]["last_retryable_code"], "Some(Unavailable)");
    }
}

#[tokio::test(start_paused = true)]
async fn generation_suspend_reason_change_logs_are_rate_limited_and_capped() {
    for reasoned in [false, true] {
        let capture = SuspendDiagnosticCapture::default();
        pplx_space_observability::test_capture::ensure_scoped_capture_safe();
        let _subscriber =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let mut attempts = 0;
        let result = poll_generation_suspend(
            |_| {
                attempts += 1;
                // Alternation continues well beyond the cap; an ordinary
                // reasonless wait should remain silent until the final summary.
                let reason = if reasoned && attempts % 2 == 1 {
                    Some(PENDING_REASON)
                } else {
                    None
                };
                let response = (attempts <= 480).then(|| pending_suspend(reason).unwrap());
                async move {
                    match response {
                        Some(response) => Ok(tonic::Response::new(response)),
                        None => std::future::pending().await,
                    }
                }
            },
            SandboxId::new(),
            ExecutionGeneration::new(1).unwrap(),
            "http://node-api",
            Instant::now() + Duration::from_secs(120),
            Duration::from_secs(120),
        )
        .await;
        assert!(matches!(result, Err(SubstrateError::Timeout { .. })));
        let events = capture.0.lock().unwrap();
        let changes: Vec<_> = events
            .iter()
            .filter(|fields| !fields.contains_key("poll_budget_ms"))
            .collect();
        assert_eq!(changes.len(), if reasoned { 3 } else { 0 });
        for pair in changes.windows(2) {
            let before: u64 = pair[0]["poll_elapsed_ms"].parse().unwrap();
            let after: u64 = pair[1]["poll_elapsed_ms"].parse().unwrap();
            assert!(after - before >= 30_000);
            assert_ne!(
                pair[0]["last_pending_reason"],
                pair[1]["last_pending_reason"]
            );
        }
        assert_eq!(events.len(), changes.len() + 1, "one final failure summary");
    }
}

#[test]
fn pooled_metadata_update_deadline_is_reclaimable() {
    let status = tonic::Status::deadline_exceeded(
        "worker-node-api/update_sandbox deadline exceeded while running RPC",
    );

    assert!(pooled_metadata_update_error_is_reclaimable(&status));
}

#[test]
fn generation_suspend_retries_only_transient_transport_failures() {
    assert!(generation_suspend_rpc_should_retry(
        &tonic::Status::unavailable("node restarting")
    ));
    assert!(generation_suspend_rpc_should_retry(
        &tonic::Status::deadline_exceeded("request timed out")
    ));
    assert!(generation_suspend_rpc_should_retry(
        &tonic::Status::unknown("transport error")
    ));
    assert!(generation_suspend_rpc_should_retry(
        &tonic::Status::cancelled("transport is closing")
    ));
    assert!(!generation_suspend_rpc_should_retry(
        &tonic::Status::cancelled("server rejected operation")
    ));
    assert!(!generation_suspend_rpc_should_retry(
        &tonic::Status::failed_precondition("generation superseded")
    ));
}

#[tokio::test]
async fn disconnected_suspend_waiter_does_not_cancel_continuation() {
    let task_tracker = TaskTracker::new();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let completed_in_task = Arc::clone(&completed);
    let tracker_for_waiter = task_tracker.clone();

    let waiter = tokio::spawn(async move {
        await_suspend_continuation(&tracker_for_waiter, async move {
            started_tx
                .send(())
                .expect("the request waiter must observe continuation startup");
            release_rx
                .await
                .expect("the test must release the suspend continuation");
            completed_in_task.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        })
        .await
    });
    started_rx
        .await
        .expect("suspend continuation must start before disconnect");

    waiter.abort();
    assert!(
        waiter
            .await
            .expect_err("the request waiter must be cancelled")
            .is_cancelled()
    );
    release_tx
        .send(())
        .expect("the suspend continuation must outlive its request waiter");
    task_tracker.close();
    tokio::time::timeout(Duration::from_secs(1), task_tracker.wait())
        .await
        .expect("detached suspend continuation must finish");

    assert!(
        completed.load(std::sync::atomic::Ordering::SeqCst),
        "request cancellation must not cancel suspend finalization"
    );
}

#[test]
fn teardown_suspend_budget_covers_remote_durability_work() {
    assert!(
        TEARDOWN_SUSPEND_DURABILITY_BUDGET > pplx_space_substrate::NODE_RPC_TIMEOUT,
        "remote snapshot durability can outlive a single node-RPC timeout"
    );
    assert!(
        TEARDOWN_SUSPEND_DURABILITY_BUDGET
            < Duration::from_secs(pplx_space_substrate::ALB_IDLE_TIMEOUT_SECS),
        "the API must answer before the outer load-balancer timeout"
    );
}

#[test]
fn generation_suspend_requires_the_exact_suspend_artifact() {
    let artifact_id = LocalArtifactId::new();
    let artifact = pplx_space_sbx_mgr_client::proto::PublishedArtifact {
        local_artifact_id: artifact_id.to_string(),
        artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32,
        origin: pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32,
        snapshot_name: None,
    };
    let parsed = published_generation_suspend_artifact(
        pplx_space_sbx_mgr_client::proto::PrepareTeardownSuspendResponse {
            outcome: pplx_space_sbx_mgr_client::proto::TeardownSuspendOutcome::Durable as i32,
            reason: None,
            published_artifact: Some(artifact),
            pod_uid_rule_applied: false,
        },
        "http://node-api",
    )
    .unwrap();
    assert_eq!(parsed.id, artifact_id);
    assert_eq!(parsed.kind, ArtifactKind::Full);

    let error = published_generation_suspend_artifact(
        pplx_space_sbx_mgr_client::proto::PrepareTeardownSuspendResponse {
            outcome: pplx_space_sbx_mgr_client::proto::TeardownSuspendOutcome::Durable as i32,
            reason: None,
            published_artifact: None,
            pod_uid_rule_applied: false,
        },
        "http://node-api",
    )
    .expect_err("durable without an exact artifact must be rejected");
    assert!(matches!(error, SubstrateError::Failed { .. }));
}

/// The pod-less give-up's evidence: each outcome maps to its answer, and an
/// outcome it can't read is an error rather than an answer.
#[test]
fn teardown_observation_maps_each_outcome() {
    for (outcome, expected) in [
        (
            TeardownSuspendOutcome::Deleted,
            GenerationTeardownEvidence::Deleted,
        ),
        (
            TeardownSuspendOutcome::Durable,
            GenerationTeardownEvidence::Durable,
        ),
        (
            TeardownSuspendOutcome::Superseded,
            GenerationTeardownEvidence::Superseded,
        ),
        (
            TeardownSuspendOutcome::Pending,
            GenerationTeardownEvidence::Pending,
        ),
    ] {
        let response = PrepareTeardownSuspendResponse {
            outcome: outcome as i32,
            reason: None,
            published_artifact: None,
            pod_uid_rule_applied: false,
        };
        assert_eq!(
            generation_teardown_evidence(response, "http://node-api").unwrap(),
            expected,
            "{outcome:?}"
        );
    }
    let unspecified = PrepareTeardownSuspendResponse {
        outcome: TeardownSuspendOutcome::Unspecified as i32,
        reason: None,
        published_artifact: None,
        pod_uid_rule_applied: false,
    };
    assert!(
        generation_teardown_evidence(unspecified, "http://node-api").is_err(),
        "an unreadable outcome must not read as evidence"
    );
}

/// A quarantined row is refused with `FAILED_PRECONDITION` under observe-only
/// (pinned on the node by
/// `teardown_suspend_terminal_driver_failures_stop_polling_without_release_proof`),
/// and that reads as the node's refusal, which the give-up parks under
/// `node_refused`, not as a node it couldn't reach. Other errors stay errors.
#[test]
fn a_refused_teardown_observation_is_an_answer_not_an_outage() {
    assert_eq!(
        failed_teardown_observation(
            tonic::Status::failed_precondition("sandbox is quarantined"),
            "http://node-api",
        )
        .unwrap(),
        GenerationTeardownEvidence::Refused
    );
    for status in [
        tonic::Status::unavailable("connection refused"),
        tonic::Status::internal("db error"),
    ] {
        assert!(matches!(
            failed_teardown_observation(status, "http://node-api"),
            Err(SubstrateError::Unavailable { .. })
        ));
    }
}

#[test]
fn unconfirmed_suspend_delete_never_authorizes_retirement() {
    for outcome in [
        K8sBlockingDeleteOutcome::TimedOut,
        K8sBlockingDeleteOutcome::ObserveError,
        K8sBlockingDeleteOutcome::PreconditionFailed,
    ] {
        assert!(
            suspend_pod_deletion_confirmation(outcome, "sandbox-pod", Duration::from_secs(30))
                .is_err(),
            "{outcome:?} must keep the active execution"
        );
    }
    suspend_pod_deletion_confirmation(
        K8sBlockingDeleteOutcome::Deleted,
        "sandbox-pod",
        Duration::from_secs(30),
    )
    .unwrap();
    suspend_pod_deletion_confirmation(
        K8sBlockingDeleteOutcome::NotFound,
        "sandbox-pod",
        Duration::from_secs(30),
    )
    .unwrap();
}

async fn seed_suspended_wake_on_access_sandbox(
    pool: &sqlx::PgPool,
) -> pplx_space_test_env::TestResult<(SandboxId, Sandbox, Sandbox)> {
    use pplx_space_auto_lifecycle::{
        AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleIdleAction,
        AutoLifecycleStage, AutoLifecycleWakePolicy, AutoLifecycleWakeSource,
    };
    use pplx_space_sandbox_test_fixtures::{
        ExecutionSeed, insert_unplaced_k8s_sandbox, seed_execution,
    };
    use pplx_space_snapshot_model::{ArtifactOrigin, SnapshotId, SnapshotKind, SnapshotState};

    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(pool, sandbox_id, "started").await?;

    let policy = AutoLifecyclePolicy {
        wake: AutoLifecycleWakePolicy {
            on: vec![AutoLifecycleWakeSource::Access],
        },
        condition_sets: BTreeMap::from([(
            AutoLifecycleConditionSetId::AccessIdle,
            AutoLifecycleConditionSet::access_idle(),
        )]),
        stages: vec![AutoLifecycleStage {
            condition_set: AutoLifecycleConditionSetId::AccessIdle,
            at: 60,
            action: AutoLifecycleIdleAction::Suspend,
        }],
    };
    assert!(pplx_space_sandbox_store::set_auto_lifecycle_policy(pool, sandbox_id, &policy).await?);
    let stale_started = pplx_space_substrate::fetch_sandbox(pool, sandbox_id)
        .await?
        .expect("started sandbox row");

    let pod_uid = PodUid::parse("suspend-uid-g1")?;
    seed_execution(
        pool,
        sandbox_id,
        ExecutionSeed {
            generation: 1,
            pod_uid: Some(pod_uid.as_str().to_owned()),
            k8s_node_name: Some(format!("worker-gone-{sandbox_id}")),
            state: "running".to_owned(),
            active: true,
            ..ExecutionSeed::default()
        },
    )
    .await?;

    assert!(
        pplx_space_sandbox_store::suspend::claim(
            pool,
            sandbox_id,
            ExecutionGeneration::new(1)?,
            &pod_uid,
            SandboxLifecycle::Started,
        )
        .await?
    );

    let artifact_id = LocalArtifactId::new();
    let snapshot_id = SnapshotId::new();
    let mut snap_tx = pool.begin().await?;
    let (_, outcome) = pplx_space_snapshot_store::insert(
        &mut *snap_tx,
        &pplx_space_snapshot_store::NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            SnapshotKind::Full,
            SnapshotState::Ready,
            pplx_space_accounts::OrgId::from_uuid(uuid::Uuid::from_u128(1)),
            pplx_space_artifact_model::ExactStorageUri::parse(&format!(
                "s3://space-test/{sandbox_id}/{snapshot_id}?region=us-east-1"
            ))?,
        )
        .with_artifact(pplx_space_snapshot_store::SnapshotArtifact::new(
            Some(artifact_id),
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
            None,
        )?)
        .with_generation(Some(ExecutionGeneration::new(1)?)),
    )
    .await?;
    snap_tx.commit().await?;
    assert_eq!(outcome, pplx_space_snapshot_store::InsertOutcome::Created);

    assert!(
        pplx_space_sandbox_store::k8s_executions::retire::finish_generation(
            pool,
            sandbox_id,
            1,
            "terminated"
        )
        .await?
    );
    let mut fin_tx = pool.begin().await?;
    pplx_space_sandbox_store::suspend::finalize_with_committed_artifact(
        &mut *fin_tx,
        sandbox_id,
        artifact_id,
        ArtifactKind::Full,
    )
    .await?;
    fin_tx.commit().await?;

    let suspended = pplx_space_substrate::fetch_sandbox(pool, sandbox_id)
        .await?
        .expect("suspended sandbox row");
    assert_eq!(suspended.lifecycle, "suspended");
    Ok((sandbox_id, stale_started, suspended))
}

#[tokio::test]
async fn access_runtime_client_fences_wake_on_access_against_open_and_committed_memory_drop_seal()
-> pplx_space_test_env::TestResult {
    use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
    use crate::test_fixtures::{mock_kubernetes_client, substrate_with_store_and_client};
    use pplx_space_sandbox_store::memory_drop;
    use pplx_space_sql_locator::sql;
    use pplx_space_substrate::{
        ActivationAttribution, ChargeState, ExecutionActivityKind, RecoveryCharge, SubstrateAdapter,
    };

    let uncapped_charge = || {
        RecoveryCharge::uncapped(
            ChargeState::Exempt,
            ActivationAttribution::inherit_unresolved(),
        )
    };

    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db_with_max_connections(5).await?
    else {
        return Ok(());
    };
    let pool = &db.pool;
    let (sandbox_id, stale_started, suspended) =
        seed_suspended_wake_on_access_sandbox(pool).await?;

    let pod_creates = Arc::new(Mutex::new(Vec::new()));
    let substrate = Arc::new(substrate_with_store_and_client(
        pool.clone(),
        mock_kubernetes_client(Arc::clone(&pod_creates)),
    ));

    // 1. Open seal -> `access_runtime_client` called with a stale `started`
    //    snapshot (captured just before suspend finished) must re-fetch the
    //    `suspended` row, route through the restore-lease claim, block on the
    //    open seal's row lock, and refuse once the seal commits without
    //    creating a pod or an active execution row.
    let mut seal_tx = pool.begin().await?;
    let seal_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *seal_tx)
        .await?;
    let token = uuid::Uuid::now_v7();
    let candidate = memory_drop::seal(&mut *seal_tx, sandbox_id, token, Duration::from_secs(60))
        .await?
        .expect("eligible suspended row must seal");

    let substrate_for_open = Arc::clone(&substrate);
    let stale_for_open = stale_started.clone();
    let open_charge = uncapped_charge();
    let access_task = tokio::spawn(async move {
        substrate_for_open
            .access_runtime_client(
                SandboxApiMetricIdentity::native("runtime_client"),
                &stale_for_open,
                ExecutionActivityKind::Access,
                Duration::from_millis(500),
                open_charge,
            )
            .await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let blocked: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1
                   FROM pg_stat_activity
                  WHERE datname = current_database()
                    AND wait_event_type = 'Lock'
                    AND $1 = ANY(pg_blocking_pids(pid))
             )"
        ))
        .bind(seal_pid)
        .fetch_one(pool)
        .await?;
        if blocked {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for access_runtime_client to block on open memory-drop seal"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    seal_tx.commit().await?;
    let open_err = match tokio::time::timeout(Duration::from_secs(5), access_task).await?? {
        Ok(_) => panic!("wake-on-access blocked on open seal must refuse once seal commits"),
        Err(err) => err,
    };
    assert_eq!(
        open_err.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(
        open_err
            .to_string()
            .contains("memory drop of it is in progress"),
        "unexpected error: {open_err:?}"
    );
    assert!(pod_creates.lock().unwrap().is_empty());

    // 2. Committed seal -> both a stale `started` snapshot and a fresh
    //    `suspended` snapshot refuse with 503 and create no pod or execution.
    for snapshot in [&stale_started, &suspended] {
        let err = match substrate
            .access_runtime_client(
                SandboxApiMetricIdentity::native("runtime_client"),
                snapshot,
                ExecutionActivityKind::Access,
                Duration::from_millis(500),
                uncapped_charge(),
            )
            .await
        {
            Ok(_) => panic!("sealed row must refuse wake-on-access"),
            Err(err) => err,
        };
        assert_eq!(err.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
        assert!(
            err.to_string().contains("memory drop of it is in progress"),
            "unexpected error: {err:?}"
        );
    }
    assert!(pod_creates.lock().unwrap().is_empty());

    // 3. Committed memory drop (`disk` pin) -> `access_runtime_client` with a
    //    stale `started` snapshot refuses with 503 (`memory was dropped`).
    let disk_artifact = LocalArtifactId::new();
    assert!(memory_drop::commit(pool, sandbox_id, token, &candidate, disk_artifact).await?);
    let dropped_err = match substrate
        .access_runtime_client(
            SandboxApiMetricIdentity::native("runtime_client"),
            &stale_started,
            ExecutionActivityKind::Access,
            Duration::from_millis(500),
            uncapped_charge(),
        )
        .await
    {
        Ok(_) => panic!("memory-dropped row must refuse wake-on-access"),
        Err(err) => err,
    };
    assert_eq!(
        dropped_err.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(
        dropped_err.to_string().contains("memory was dropped"),
        "unexpected error: {dropped_err:?}"
    );
    assert!(pod_creates.lock().unwrap().is_empty());
    let active_on_fenced: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?;
    assert_eq!(active_on_fenced, 0);

    // 4. Non-vacuity control on the same fixture shape: once a seal is released
    //    before commit, `access_runtime_client` with a stale `started` snapshot
    //    claims `restoring` under a restore lease and submits the restore Pod.
    let (unsealed_id, unsealed_stale_started, _) =
        seed_suspended_wake_on_access_sandbox(pool).await?;
    let release_token = uuid::Uuid::now_v7();
    let mut release_tx = pool.begin().await?;
    memory_drop::seal(
        &mut *release_tx,
        unsealed_id,
        release_token,
        Duration::from_secs(60),
    )
    .await?
    .expect("control row must seal");
    release_tx.commit().await?;
    assert!(memory_drop::release(pool, unsealed_id, release_token).await?);

    let substrate_for_control = Arc::clone(&substrate);
    let control_charge = uncapped_charge();
    let control_task = tokio::spawn(async move {
        substrate_for_control
            .access_runtime_client(
                SandboxApiMetricIdentity::native("runtime_client"),
                &unsealed_stale_started,
                ExecutionActivityKind::Access,
                Duration::from_secs(5),
                control_charge,
            )
            .await
    });

    let pod_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while pod_creates.lock().unwrap().is_empty() {
        assert!(
            tokio::time::Instant::now() < pod_deadline,
            "unsealed control row must submit a restore Pod"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let (control_lifecycle, control_lease): (String, Option<uuid::Uuid>) = sqlx::query_as(sql!(
        "SELECT lifecycle, restore_lease_token FROM sandboxes WHERE id = $1"
    ))
    .bind(unsealed_id)
    .fetch_one(pool)
    .await?;
    assert_eq!(control_lifecycle, "restoring");
    assert!(
        control_lease.is_some(),
        "wake-on-access of re-fetched suspended row must hold a restore lease"
    );
    let active_on_control: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(unsealed_id)
    .fetch_one(pool)
    .await?;
    assert_eq!(active_on_control, 1);

    control_task.abort();
    let _ = control_task.await;
    Ok(())
}

fn adopted_template_ref(generation: u64) -> pplx_space_net_common::EffectiveNetworkPolicyRef {
    pplx_space_net_common::EffectiveNetworkPolicyRef::cluster(
        pplx_space_net_common::EffectiveNetworkPolicyRefScope::Template,
        "base",
        generation,
        "a".repeat(64),
    )
    .expect("a template reference")
}

fn confirmed_inherited(
    generation: u64,
    applied_policy_ref: String,
) -> pplx_space_sbx_mgr_client::proto::SetNetworkPolicyResponse {
    pplx_space_sbx_mgr_client::proto::SetNetworkPolicyResponse {
        inherited: true,
        source_template: "base".to_string(),
        authority: PolicyAuthority::Cluster.as_proto_i32(),
        effective_generation: generation,
        applied_policy_ref,
        ..Default::default()
    }
}

/// An adoption writes an override's annotations with or without a
/// reference, and an inheritor's only with the reference its confirmed
/// template default names.
#[test]
fn an_adoption_annotates_an_inheritor_only_with_its_confirmed_template_reference() {
    use super::pooled::adopted_network_policy_annotations as annotations;

    let reference = adopted_template_ref(4);
    let at_reference = confirmed_inherited(4, reference.to_string());
    let unchecked = confirmed_inherited(4, String::new());

    // An override is written whatever the answer, with its reference if any.
    let overriding = pplx_space_sbx_mgr_client::proto::SetNetworkPolicyResponse {
        effective_generation: 7,
        ..Default::default()
    };
    assert_eq!(
        annotations(true, Some(&reference), &overriding),
        Some(Some(&reference))
    );
    assert_eq!(annotations(true, None, &overriding), Some(None));

    // An inheritor without a reference is left unannotated.
    assert_eq!(annotations(false, None, &at_reference), None);

    // An inheritor whose confirmed default is the one its reference names
    // is written with that reference, whether or not the gateway reports
    // the reference it installed.
    assert_eq!(
        annotations(false, Some(&reference), &at_reference),
        Some(Some(&reference))
    );
    assert_eq!(
        annotations(false, Some(&reference), &unchecked),
        Some(Some(&reference))
    );

    // The template moved after the request read it: nothing is written.
    let newer = adopted_template_ref(5);
    for (case, confirmed) in [
        (
            "a newer generation",
            confirmed_inherited(5, newer.to_string()),
        ),
        (
            "a newer generation, unchecked",
            confirmed_inherited(5, String::new()),
        ),
        (
            "another installed reference",
            confirmed_inherited(4, newer.to_string()),
        ),
        (
            "an override",
            pplx_space_sbx_mgr_client::proto::SetNetworkPolicyResponse {
                inherited: false,
                ..confirmed_inherited(4, String::new())
            },
        ),
    ] {
        assert_eq!(
            annotations(false, Some(&reference), &confirmed),
            None,
            "{case}"
        );
    }
}

/// One patch names all five annotations: the sandbox policy, its generation
/// and authority, the template policy, and its reference, with null for each
/// one not written.
#[test]
fn an_adopted_pod_takes_or_drops_its_policy_annotations_in_one_patch() {
    use super::pooled::{AdoptedPolicyAnnotations, adopted_network_policy_patch};
    use pplx_space_sandbox_pod::{
        SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION, SANDBOX_NETWORK_POLICY_ANNOTATION,
        SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION, SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION,
        SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION,
    };

    let reference = adopted_template_ref(4);
    let pod_uid = pplx_space_k8s_ids::PodUid::parse("pod-uid").expect("a pod UID");
    let written = |inherited, generation, reference| {
        Some(AdoptedPolicyAnnotations {
            policy_json: "{}".to_string(),
            inherited,
            generation,
            authority: PolicyAuthority::Cluster,
            reference,
        })
    };
    for (written, policy, generation, authority, template_policy, expected_ref) in [
        (
            written(true, 0, Some(&reference)),
            None,
            None,
            None,
            Some("{}"),
            Some(reference.to_string()),
        ),
        (
            written(false, 3, None),
            Some("{}"),
            Some("3"),
            Some("cluster"),
            None,
            None,
        ),
        (None, None, None, None, None, None),
    ] {
        assert_eq!(
            adopted_network_policy_patch(&pod_uid, written),
            serde_json::json!({ "metadata": { "uid": "pod-uid", "annotations": {
                (SANDBOX_NETWORK_POLICY_ANNOTATION): policy,
                (SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION): generation,
                (SANDBOX_NETWORK_POLICY_AUTHORITY_ANNOTATION): authority,
                (SANDBOX_TEMPLATE_NETWORK_POLICY_ANNOTATION): template_policy,
                (SANDBOX_EXPECTED_NETWORK_POLICY_REF_ANNOTATION): expected_ref,
            } } })
        );
    }
}
