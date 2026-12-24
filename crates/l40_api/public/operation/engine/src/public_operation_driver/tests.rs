use pplx_space_accounts::OrgId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, TestDbResult, pg_test_db};
use pplx_space_public_api::OperationTargetType;

use super::*;
use crate::public_operations::{
    ClaimLimits, ClaimPublicOperations, CreatePublicOperation, CreatePublicOperationResult,
};

// This crate's tests build with `test-hooks` on, so the staleness and deadline
// overrides read here as they do in a Kind build.
#[test]
fn execution_config_reads_the_dispatchers_settings() {
    let config =
        |env: &pplx_space_test_env::TestEnv| OperationExecutionConfig::from_environment(env);
    let mut env = pplx_space_test_env::TestEnv::default();
    assert_eq!(config(&env), OperationExecutionConfig::default());

    env.set(CLAIM_STALE_SECS_ENV, "9");
    env.set(NATIVE_MAX_AGE_ENV, "45");
    env.set(RETRY_DEFERRAL_ENABLED_ENV, "false");
    assert_eq!(
        config(&env),
        OperationExecutionConfig {
            claim_stale_after: Duration::from_secs(9),
            native_max_age: Some(Duration::from_secs(45)),
            defer_retry_waits: false,
            ..OperationExecutionConfig::default()
        }
    );

    // Zero turns the deadline off; it never makes a claim stale at once.
    env.set(CLAIM_STALE_SECS_ENV, "0");
    env.set(NATIVE_MAX_AGE_ENV, "0");
    assert_eq!(config(&env).claim_stale_after, DEFAULT_CLAIM_STALE_AFTER);
    assert_eq!(config(&env).native_max_age, None);

    for malformed in ["", "soon", "-1"] {
        env.set(CLAIM_STALE_SECS_ENV, malformed);
        env.set(NATIVE_MAX_AGE_ENV, malformed);
        env.set(RETRY_DEFERRAL_ENABLED_ENV, malformed);
        assert_eq!(
            config(&env),
            OperationExecutionConfig::default(),
            "{malformed:?}"
        );
    }
}

/// A claimed operation of `kind`, on a sandbox no other operation targets.
async fn claimed(
    store: &PublicOperationStore,
    kind: OperationKind,
    sandbox: &str,
) -> TestDbResult<(String, ClaimedPublicOperation)> {
    let created = store
        .create_operation(operation_input(kind, sandbox))
        .await?;
    let CreatePublicOperationResult::Created(operation_id) = created else {
        return Err(format!("{kind:?} was not admitted: {created:?}").into());
    };
    let mut claim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(1),
            claim_stale_after: DEFAULT_CLAIM_STALE_AFTER,
            claimable_kinds: &[kind],
        })
        .await?;
    let operation = claim.operations.pop().ok_or("the operation is claimable")?;
    assert_eq!(operation.id, operation_id);
    Ok((claim.claim_token, operation))
}

fn operation_input(kind: OperationKind, sandbox: &str) -> CreatePublicOperation<'_> {
    CreatePublicOperation {
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        actor_user_id: None,
        api_product: ApiProduct::Native,
        kind,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some(sandbox),
        payload_json: serde_json::json!({}),
        idempotency: None,
        traceparent: None,
    }
}

fn executed(state: OperationState) -> std::future::Ready<OperationExecutionResult> {
    std::future::ready(OperationExecutionResult {
        state,
        progress_message: String::new(),
        result_json: None,
        terminal_error_code: None,
        terminal_error_json: None,
        retry_after: None,
        requeue_reason: PublicOperationRequeueReason::TransientFailure,
    })
}

/// Each exit of an execution, run against the store, returns the outcome it
/// recorded beside its report. The match fails the build until a new outcome
/// has its exits here.
#[tokio::test]
async fn each_exit_of_an_execution_returns_how_it_ended() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let config = OperationExecutionConfig::default();
    let run = |store: &PublicOperationStore,
               (claim_token, operation): (String, ClaimedPublicOperation),
               config: OperationExecutionConfig,
               execution: std::future::Ready<OperationExecutionResult>| {
        execute_and_record(
            store.clone(),
            claim_token,
            config,
            operation,
            OperationExecutor::Dispatcher,
            execution,
        )
    };
    let wake = OperationKind::WakeSandbox;
    let outcomes = [
        ExecutionOutcome::Succeeded,
        ExecutionOutcome::Failed,
        ExecutionOutcome::Requeued,
        ExecutionOutcome::Canceled,
        ExecutionOutcome::Lost,
        ExecutionOutcome::Error,
    ];
    for outcome in outcomes {
        let exits = match outcome {
            ExecutionOutcome::Succeeded => {
                let claim = claimed(&store, wake, "sbx_succeeds").await?;
                let ended = run(&store, claim, config, executed(OperationState::Succeeded));
                vec![(
                    "completed",
                    ended.await?,
                    TickReport {
                        succeeded: 1,
                        ..TickReport::default()
                    },
                )]
            }
            ExecutionOutcome::Failed => {
                let failed = TickReport {
                    failed: 1,
                    ..TickReport::default()
                };
                let claim = claimed(&store, wake, "sbx_fails").await?;
                let reported = run(&store, claim, config, executed(OperationState::Failed));
                let claim = claimed(&store, wake, "sbx_exhausts_its_attempts").await?;
                let exhausted = OperationExecutionConfig {
                    max_retry_attempts: 1,
                    ..config
                };
                let exhausted = run(&store, claim, exhausted, executed(OperationState::Queued));
                let claim = claimed(&store, wake, "sbx_passes_its_deadline").await?;
                let overdue = OperationExecutionConfig {
                    native_max_age: Some(Duration::ZERO),
                    ..config
                };
                let overdue = run(&store, claim, overdue, executed(OperationState::Queued));
                vec![
                    ("reported", reported.await?, failed.clone()),
                    ("retry budget exhausted", exhausted.await?, failed.clone()),
                    ("deadline exceeded", overdue.await?, failed),
                ]
            }
            ExecutionOutcome::Requeued => {
                let claim = claimed(&store, wake, "sbx_retries").await?;
                let ended = run(&store, claim, config, executed(OperationState::Queued));
                vec![(
                    "released",
                    ended.await?,
                    TickReport {
                        retried: 1,
                        ..TickReport::default()
                    },
                )]
            }
            ExecutionOutcome::Canceled => {
                let sandbox = "sbx_deleted_while_created";
                let claim = claimed(&store, OperationKind::CreateSandbox, sandbox).await?;
                store
                    .create_operation(operation_input(OperationKind::DeleteSandbox, sandbox))
                    .await?;
                let ended = run(&store, claim, config, executed(OperationState::Queued));
                vec![(
                    "superseded by a delete",
                    ended.await?,
                    TickReport {
                        canceled: 1,
                        ..TickReport::default()
                    },
                )]
            }
            ExecutionOutcome::Lost => {
                let mut exits = Vec::new();
                // Another claimant holds the operation when its result is
                // recorded, whichever result it is.
                for state in [
                    OperationState::Succeeded,
                    OperationState::Failed,
                    OperationState::Queued,
                ] {
                    let (_, operation) =
                        claimed(&store, wake, &format!("sbx_lost_{state}")).await?;
                    let taken = ("taken".to_owned(), operation);
                    exits.push((
                        "result not recorded",
                        run(&store, taken, config, executed(state)).await?,
                        TickReport {
                            stale_claims: 1,
                            ..TickReport::default()
                        },
                    ));
                }
                // Or when the claim is renewed, before the execution ends.
                let (_, operation) = claimed(&store, wake, "sbx_lost_on_renewal").await?;
                let ended = execute_and_record(
                    store.clone(),
                    "taken".to_owned(),
                    OperationExecutionConfig {
                        claim_stale_after: Duration::from_millis(30),
                        ..config
                    },
                    operation,
                    OperationExecutor::Dispatcher,
                    std::future::pending(),
                );
                exits.push(("renewal refused", ended.await?, TickReport::default()));
                exits
            }
            ExecutionOutcome::Error => {
                // Nothing listens on port 1, so recording the result fails.
                let unreachable = PublicOperationStore::new(
                    sqlx::postgres::PgPoolOptions::new()
                        .acquire_timeout(Duration::from_millis(200))
                        .connect_lazy("postgres://space@127.0.0.1:1/space")?,
                );
                let claim = claimed(&store, wake, "sbx_unrecorded").await?;
                let ended = run(
                    &unreachable,
                    claim,
                    config,
                    executed(OperationState::Succeeded),
                );
                let ended = ended.await;
                assert!(ended.is_err(), "the store error ends it: {ended:?}");
                Vec::new()
            }
        };
        for (exit, (report, ended), expected) in exits {
            assert_eq!(ended, outcome, "{exit}");
            assert_eq!(report, expected, "{exit}");
        }
    }
    Ok(())
}

/// Executions that end their operation in a transaction of their own.
mod ended_by_the_execution {
    use pplx_space_postgres_pool::Tx;
    use pplx_space_public_api::{
        PublicOperationEventType, PublicSandboxId, PublicSandboxOperationResult,
        SandboxLifecycleState,
    };
    use pplx_space_sql_locator::sql;

    use super::*;
    use crate::public_operations::{complete_claimed_operation_tx, fail_claimed_operation_tx};

    #[derive(Debug, Clone, Copy)]
    enum How {
        Succeeds,
        Fails,
    }

    impl How {
        fn state(self) -> OperationState {
            match self {
                Self::Succeeds => OperationState::Succeeded,
                Self::Fails => OperationState::Failed,
            }
        }

        fn event(self) -> &'static str {
            match self {
                Self::Succeeds => "completed",
                Self::Fails => "failed",
            }
        }
    }

    /// A result that the store can read back from the row.
    fn a_result() -> serde_json::Value {
        serde_json::to_value(PublicOperationResult::Sandbox(
            PublicSandboxOperationResult {
                sandbox_id: PublicSandboxId::new(),
                state: SandboxLifecycleState::Running,
                action: None,
                controller_response: None,
            },
        ))
        .expect("the result serializes")
    }

    /// End the operation in `tx`, as an execution does beside its own
    /// writes. `None` means that the claim does not hold the operation.
    async fn end_in(
        tx: &mut Tx<'static>,
        how: How,
        claim_token: &str,
        operation_id: OperationId,
    ) -> Result<Option<OperationEnd>, PublicOperationStoreError> {
        let claim_token = claim_token.to_owned();
        let progress_message = "ended by the execution".to_owned();
        Ok(match how {
            How::Succeeds => complete_claimed_operation_tx(
                tx,
                CompleteClaimedPublicOperation {
                    claim_token,
                    operation_id,
                    progress_message,
                    result_json: a_result(),
                },
            )
            .await?
            .map(|duration_ms| OperationEnd::Succeeded { duration_ms }),
            How::Fails => fail_claimed_operation_tx(
                tx,
                FailClaimedPublicOperation {
                    claim_token,
                    operation_id,
                    progress_message,
                    terminal_error_code: PublicErrorCode::OperationFailed,
                    terminal_error_json: serde_json::json!({}),
                },
            )
            .await?
            .map(|duration_ms| OperationEnd::Failed {
                terminal_error_code: PublicErrorCode::OperationFailed,
                duration_ms,
            }),
        })
    }

    /// End the operation and commit, then hand the end to the driver.
    async fn end_and_commit(
        store: &PublicOperationStore,
        how: How,
        claim_token: &str,
        operation_id: OperationId,
    ) -> OperationExecution {
        let mut tx = store.db().begin().await.expect("a transaction begins");
        let end = end_in(&mut tx, how, claim_token, operation_id)
            .await
            .expect("the store answers")
            .expect("the claim holds the operation");
        tx.commit().await.expect("the transaction commits");
        OperationExecution::Ended(end)
    }

    async fn state(
        store: &PublicOperationStore,
        operation: &ClaimedPublicOperation,
    ) -> TestDbResult<OperationState> {
        let record = store
            .fetch_operation(operation.org_id, operation.id)
            .await?
            .ok_or("the operation exists")?;
        Ok(record.state)
    }

    /// The whole record of the operation and all its events, as text.
    async fn stored(
        store: &PublicOperationStore,
        operation: &ClaimedPublicOperation,
    ) -> TestDbResult<String> {
        let record = store
            .fetch_operation(operation.org_id, operation.id)
            .await?
            .ok_or("the operation exists")?;
        let events = store
            .fetch_operation_events(operation.org_id, operation.id, None, 50)
            .await?
            .ok_or("the operation exists")?;
        Ok(format!("{record:?} {events:?}"))
    }

    /// The events that end an operation, of the ones `operation` has.
    async fn end_events(
        store: &PublicOperationStore,
        operation: &ClaimedPublicOperation,
    ) -> TestDbResult<Vec<&'static str>> {
        let events = store
            .fetch_operation_events(operation.org_id, operation.id, None, 50)
            .await?
            .ok_or("the operation exists")?;
        Ok(events
            .iter()
            .filter_map(|event| match event.event_type {
                PublicOperationEventType::Completed => Some("completed"),
                PublicOperationEventType::Failed => Some("failed"),
                _ => None,
            })
            .collect())
    }

    fn counted(how: How) -> (TickReport, ExecutionOutcome) {
        match how {
            How::Succeeds => (
                TickReport {
                    succeeded: 1,
                    ..TickReport::default()
                },
                ExecutionOutcome::Succeeded,
            ),
            How::Fails => (
                TickReport {
                    failed: 1,
                    ..TickReport::default()
                },
                ExecutionOutcome::Failed,
            ),
        }
    }

    /// The end is part of the caller's transaction: it is gone with a
    /// rollback and stands with a commit. A repeat, and a claim that does
    /// not hold the operation, write nothing.
    #[tokio::test]
    async fn an_operation_ends_with_the_commit_of_the_callers_transaction_or_not_at_all()
    -> TestDbResult<()> {
        let db = pg_test_db().await?;
        let store = PublicOperationStore::new(db.pool.clone());
        for how in [How::Succeeds, How::Fails] {
            let sandbox = format!("sbx_ends_in_a_transaction_{how:?}");
            let (claim_token, operation) =
                claimed(&store, OperationKind::WakeSandbox, &sandbox).await?;

            let mut tx = store.db().begin().await?;
            let other = end_in(&mut tx, how, "taken", operation.id).await?;
            tx.commit().await?;
            assert!(other.is_none(), "{how:?}: {other:?}");
            assert_eq!(state(&store, &operation).await?, OperationState::Running);

            let mut tx = store.db().begin().await?;
            let end = end_in(&mut tx, how, &claim_token, operation.id).await?;
            tx.rollback().await?;
            assert!(end.is_some(), "{how:?}");
            assert_eq!(state(&store, &operation).await?, OperationState::Running);
            assert_eq!(end_events(&store, &operation).await?, Vec::<&str>::new());
            assert!(
                store
                    .renew_claimed_operation(&claim_token, &operation)
                    .await?,
                "{how:?}: the claim still holds the operation"
            );

            let mut tx = store.db().begin().await?;
            let end = end_in(&mut tx, how, &claim_token, operation.id).await?;
            tx.commit().await?;
            assert!(end.is_some(), "{how:?}");
            assert_eq!(state(&store, &operation).await?, how.state());
            assert_eq!(end_events(&store, &operation).await?, vec![how.event()]);

            for repeat in [How::Succeeds, How::Fails] {
                let mut tx = store.db().begin().await?;
                let again = end_in(&mut tx, repeat, &claim_token, operation.id).await?;
                tx.commit().await?;
                assert!(again.is_none(), "{how:?} then {repeat:?}: {again:?}");
            }
            assert_eq!(state(&store, &operation).await?, how.state());
            assert_eq!(end_events(&store, &operation).await?, vec![how.event()]);
        }
        Ok(())
    }

    /// A newer claimant took the operation over. An end under the older
    /// claim changes nothing: the record, its events and the newer claim are
    /// as before, whether or not the newer claimant has ended the operation.
    #[tokio::test]
    async fn an_end_under_an_older_claim_changes_nothing_once_a_newer_claimant_holds_the_operation()
    -> TestDbResult<()> {
        let db = pg_test_db().await?;
        let store = PublicOperationStore::new(db.pool.clone());
        let wake = OperationKind::WakeSandbox;
        for newer_ended_it in [false, true] {
            for how in [How::Succeeds, How::Fails] {
                let sandbox = format!("sbx_older_claim_{newer_ended_it}_{how:?}");
                let (older, operation) = claimed(&store, wake, &sandbox).await?;
                let mut newer = store
                    .claim_operations(ClaimPublicOperations {
                        limits: ClaimLimits::any(1),
                        claim_stale_after: Duration::ZERO,
                        claimable_kinds: &[wake],
                    })
                    .await?;
                let taken = newer
                    .operations
                    .pop()
                    .ok_or("the newer claimant takes the operation over")?;
                assert_eq!(taken.id, operation.id);
                assert_ne!(newer.claim_token, older);
                if newer_ended_it {
                    end_and_commit(&store, How::Succeeds, &newer.claim_token, operation.id).await;
                }
                let before = stored(&store, &operation).await?;

                let mut tx = store.db().begin().await?;
                let end = end_in(&mut tx, how, &older, operation.id).await?;
                tx.commit().await?;

                assert!(end.is_none(), "{newer_ended_it} {how:?}: {end:?}");
                assert_eq!(stored(&store, &operation).await?, before);
                if !newer_ended_it {
                    // The newer claim still holds the operation and ends it,
                    // so that the next round claims its own.
                    assert!(
                        store
                            .renew_claimed_operation(&newer.claim_token, &taken)
                            .await?,
                        "{how:?}"
                    );
                    end_and_commit(&store, How::Succeeds, &newer.claim_token, operation.id).await;
                }
            }
        }
        Ok(())
    }

    /// The driver counts an end that the execution made and writes nothing
    /// for it. An execution that hands back a result is recorded as before.
    #[tokio::test]
    async fn an_end_that_the_execution_made_is_counted_and_not_recorded() -> TestDbResult<()> {
        let db = pg_test_db().await?;
        let store = PublicOperationStore::new(db.pool.clone());
        let config = OperationExecutionConfig::default();
        let dispatcher = OperationExecutor::Dispatcher;
        let wake = OperationKind::WakeSandbox;
        for how in [How::Succeeds, How::Fails] {
            let sandbox = format!("sbx_ended_by_its_execution_{how:?}");
            let (claim_token, operation) = claimed(&store, wake, &sandbox).await?;
            let execution = end_and_commit(&store, how, &claim_token, operation.id);
            let ended = execute_and_count(
                store.clone(),
                claim_token.clone(),
                config,
                operation.clone(),
                dispatcher,
                RefusedRenewal::LostUnlessEnded,
                execution,
            )
            .await?;
            assert_eq!(ended, counted(how), "{how:?}");
            assert_eq!(state(&store, &operation).await?, how.state());
            assert_eq!(end_events(&store, &operation).await?, vec![how.event()]);

            // The driver takes the word of the execution: it writes nothing
            // for an end, also for one that no transaction holds.
            let sandbox = format!("sbx_not_ended_{how:?}");
            let (claim_token, operation) = claimed(&store, wake, &sandbox).await?;
            let end = match how {
                How::Succeeds => OperationEnd::Succeeded { duration_ms: 1.0 },
                How::Fails => OperationEnd::Failed {
                    terminal_error_code: PublicErrorCode::OperationFailed,
                    duration_ms: 1.0,
                },
            };
            let report = drive_claimed_execution(
                store.clone(),
                claim_token,
                config,
                operation.clone(),
                dispatcher,
                std::future::ready(OperationExecution::Ended(end)),
            )
            .await?;
            assert_eq!(report, counted(how).0, "{how:?}");
            assert_eq!(state(&store, &operation).await?, OperationState::Running);
            assert_eq!(end_events(&store, &operation).await?, Vec::<&str>::new());
        }

        let (claim_token, operation) = claimed(&store, wake, "sbx_recorded_by_the_driver").await?;
        let report = drive_claimed_execution(
            store.clone(),
            claim_token,
            config,
            operation.clone(),
            dispatcher,
            async {
                let mut result = executed(OperationState::Succeeded).await;
                result.result_json = Some(a_result());
                OperationExecution::Result(Box::new(result))
            },
        )
        .await?;
        assert_eq!(report, counted(How::Succeeds).0);
        assert_eq!(state(&store, &operation).await?, OperationState::Succeeded);
        assert_eq!(end_events(&store, &operation).await?, vec!["completed"]);
        Ok(())
    }

    /// Renewals that fall due when the test says so, and that tell how often
    /// the driver has asked for the next one and what it called, in order.
    struct RenewalsByHand {
        due: tokio::sync::mpsc::UnboundedReceiver<()>,
        asked: tokio::sync::watch::Sender<usize>,
        calls: std::sync::Arc<std::sync::Mutex<Vec<&'static str>>>,
    }

    impl RenewalClock for RenewalsByHand {
        async fn due(&mut self) {
            self.calls.lock().expect("calls").push("due");
            self.asked.send_modify(|asked| *asked += 1);
            if self.due.recv().await.is_none() {
                std::future::pending::<()>().await;
            }
        }

        fn restart(&mut self) {
            self.calls.lock().expect("calls").push("restart");
        }
    }

    /// The wait for the answer of an execution is a whole interval from the
    /// refusal, however much of the running interval the renewal took. An
    /// interval that is not restarted falls due after the rest of it.
    #[tokio::test]
    async fn a_restarted_interval_falls_due_a_whole_interval_later() {
        let every = Duration::from_millis(400);
        let mut renewals = tokio::time::interval(every);
        renewals.set_missed_tick_behavior(MissedTickBehavior::Delay);
        RenewalClock::due(&mut renewals).await;
        tokio::time::sleep(every * 3 / 4).await;

        RenewalClock::restart(&mut renewals);
        let restarted = std::time::Instant::now();
        RenewalClock::due(&mut renewals).await;

        let waited = restarted.elapsed();
        assert!(waited >= every * 9 / 10, "{waited:?}");
    }

    /// The commit of the execution ends the claim, so a renewal that runs
    /// before the execution answers is refused. The driver still takes the
    /// answer of the execution that it ended the operation. A driver that
    /// reads every refused renewal as a lost claim does not.
    ///
    /// The order is the one of the events, and no clock sets it: the commit,
    /// then the renewal that falls due, then its refusal, then the answer.
    #[tokio::test]
    async fn a_renewal_between_the_commit_and_the_answer_is_not_a_lost_claim() -> TestDbResult<()> {
        let db = pg_test_db().await?;
        let store = PublicOperationStore::new(db.pool.clone());
        for refused_renewal in [RefusedRenewal::LostUnlessEnded, RefusedRenewal::Lost] {
            let sandbox = format!("sbx_answers_late_{refused_renewal:?}");
            let (claim_token, operation) =
                claimed(&store, OperationKind::WakeSandbox, &sandbox).await?;
            let (fall_due, due) = tokio::sync::mpsc::unbounded_channel();
            let (asked, mut asks) = tokio::sync::watch::channel(0_usize);
            let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let execution = {
                let store = store.clone();
                let claim_token = claim_token.clone();
                let operation_id = operation.id;
                async move {
                    let ended =
                        end_and_commit(&store, How::Succeeds, &claim_token, operation_id).await;
                    fall_due.send(()).expect("the driver holds the renewals");
                    // The driver asks for a renewal a second time only when
                    // the first one was refused and it waits for this answer.
                    asks.wait_for(|asked| *asked >= 2)
                        .await
                        .expect("the driver holds the renewals");
                    ended
                }
            };

            let executed = run_under_renewed_claim(
                &store,
                &claim_token,
                &operation,
                refused_renewal,
                RenewalsByHand {
                    due,
                    asked,
                    calls: calls.clone(),
                },
                execution,
            )
            .await?;

            // The wait for the answer is counted from the refusal: the
            // driver restarts the renewals before it asks a second time.
            let calls = calls.lock().expect("calls").clone();
            match refused_renewal {
                RefusedRenewal::LostUnlessEnded => {
                    assert!(
                        matches!(
                            executed,
                            Some(OperationExecution::Ended(OperationEnd::Succeeded { .. }))
                        ),
                        "{executed:?}"
                    );
                    assert_eq!(calls, ["due", "restart", "due"]);
                }
                RefusedRenewal::Lost => {
                    assert!(executed.is_none(), "{executed:?}");
                    assert_eq!(calls, ["due"]);
                }
            }
            assert_eq!(state(&store, &operation).await?, OperationState::Succeeded);
            assert_eq!(end_events(&store, &operation).await?, vec!["completed"]);
        }
        Ok(())
    }

    /// An execution that ends its own operation holds the row of the
    /// operation from its ending statement to its commit, and a renewal that
    /// falls due in between waits for that row. The execution runs on
    /// meanwhile and commits. A driver that stands still on the renewal
    /// never lets it commit: the two wait for each other.
    #[tokio::test]
    async fn a_renewal_that_waits_for_the_row_of_the_execution_does_not_stop_the_execution()
    -> TestDbResult<()> {
        let db = pg_test_db().await?;
        let store = PublicOperationStore::new(db.pool.clone());
        let config = OperationExecutionConfig {
            claim_stale_after: Duration::from_millis(30),
            ..OperationExecutionConfig::default()
        };
        for how in [How::Succeeds, How::Fails] {
            let sandbox = format!("sbx_renewed_while_it_ends_{how:?}");
            let (claim_token, operation) =
                claimed(&store, OperationKind::WakeSandbox, &sandbox).await?;
            let execution = {
                let store = store.clone();
                let claim_token = claim_token.clone();
                let operation_id = operation.id;
                async move {
                    let mut tx = store.db().begin().await.expect("a transaction begins");
                    let end = end_in(&mut tx, how, &claim_token, operation_id)
                        .await
                        .expect("the store answers")
                        .expect("the claim holds the operation");
                    // The commit comes only once a renewal waits for the row.
                    crate::test_support::wait_until_blocked_by(&mut tx)
                        .await
                        .expect("a renewal waits for the row");
                    tx.commit().await.expect("the transaction commits");
                    OperationExecution::Ended(end)
                }
            };

            let ended = tokio::time::timeout(
                Duration::from_secs(30),
                execute_and_count(
                    store.clone(),
                    claim_token,
                    config,
                    operation.clone(),
                    OperationExecutor::Dispatcher,
                    RefusedRenewal::LostUnlessEnded,
                    execution,
                ),
            )
            .await
            .map_err(|_| format!("{how:?}: the execution and the renewal wait for each other"))??;

            assert_eq!(ended, counted(how), "{how:?}");
            assert_eq!(state(&store, &operation).await?, how.state());
            assert_eq!(end_events(&store, &operation).await?, vec![how.event()]);
        }
        Ok(())
    }

    /// An operation that another claimant holds or ended is lost to an
    /// execution that does not answer that it ended it.
    #[tokio::test]
    async fn an_operation_that_another_claimant_ended_is_lost() -> TestDbResult<()> {
        let db = pg_test_db().await?;
        let store = PublicOperationStore::new(db.pool.clone());
        let config = OperationExecutionConfig {
            claim_stale_after: Duration::from_millis(30),
            ..OperationExecutionConfig::default()
        };
        for other_ended_it in [false, true] {
            let sandbox = format!("sbx_of_another_claimant_{other_ended_it}");
            let (claim_token, operation) =
                claimed(&store, OperationKind::WakeSandbox, &sandbox).await?;
            if other_ended_it {
                end_and_commit(&store, How::Succeeds, &claim_token, operation.id).await;
            }
            let events = end_events(&store, &operation).await?;
            let ended = execute_and_count(
                store.clone(),
                "taken".to_owned(),
                config,
                operation.clone(),
                OperationExecutor::Dispatcher,
                RefusedRenewal::LostUnlessEnded,
                std::future::pending(),
            )
            .await?;
            assert_eq!(
                ended,
                (TickReport::default(), ExecutionOutcome::Lost),
                "{other_ended_it}"
            );
            assert_eq!(end_events(&store, &operation).await?, events);
        }
        Ok(())
    }

    /// A refused renewal of an operation that still runs is a lost claim at
    /// once. The driver waits for the answer of the execution only when the
    /// operation has ended, so an execution that would answer an end inside
    /// that wait is not counted.
    #[tokio::test]
    async fn a_refused_renewal_of_a_running_operation_is_lost_without_the_wait() -> TestDbResult<()>
    {
        let db = pg_test_db().await?;
        let store = PublicOperationStore::new(db.pool.clone());
        // A renewal runs every 200 ms. The execution answers after 300 ms:
        // after the first renewal, and inside the wait that follows a
        // refused renewal of an operation that has ended.
        let config = OperationExecutionConfig {
            claim_stale_after: Duration::from_millis(600),
            ..OperationExecutionConfig::default()
        };
        let (_, operation) = claimed(
            &store,
            OperationKind::WakeSandbox,
            "sbx_runs_under_another_claim",
        )
        .await?;
        let ended = execute_and_count(
            store.clone(),
            "taken".to_owned(),
            config,
            operation.clone(),
            OperationExecutor::Dispatcher,
            RefusedRenewal::LostUnlessEnded,
            async {
                tokio::time::sleep(Duration::from_millis(300)).await;
                OperationExecution::Ended(OperationEnd::Succeeded { duration_ms: 1.0 })
            },
        )
        .await?;
        assert_eq!(ended, (TickReport::default(), ExecutionOutcome::Lost));
        assert_eq!(state(&store, &operation).await?, OperationState::Running);
        assert_eq!(end_events(&store, &operation).await?, Vec::<&str>::new());
        Ok(())
    }

    /// When the claim of the operation was last renewed, as the store
    /// holds it.
    async fn claimed_at(pool: &sqlx::PgPool, operation_id: OperationId) -> String {
        sqlx::query_scalar::<_, String>(sql!(
            "SELECT claimed_at::TEXT FROM public_operations WHERE operation_id = $1"
        ))
        .bind(operation_id.as_uuid())
        .fetch_one(pool)
        .await
        .expect("the operation is claimed")
    }

    /// A renewal that the store takes leaves the execution running. The
    /// driver goes on to the next renewal and then to the answer, and it
    /// records the result under the claim that it kept. A driver that
    /// stops at a renewal that succeeds records nothing.
    #[tokio::test]
    async fn an_execution_runs_on_under_each_renewed_claim_to_its_result() -> TestDbResult<()> {
        let db = pg_test_db().await?;
        let store = PublicOperationStore::new(db.pool.clone());
        // A renewal runs every 10 ms.
        let config = OperationExecutionConfig {
            claim_stale_after: Duration::from_millis(30),
            ..OperationExecutionConfig::default()
        };
        for refused_renewal in [RefusedRenewal::Lost, RefusedRenewal::LostUnlessEnded] {
            let sandbox = format!("sbx_renewed_while_it_runs_{refused_renewal:?}");
            let (claim_token, operation) =
                claimed(&store, OperationKind::WakeSandbox, &sandbox).await?;
            let execution = {
                let pool = db.pool.clone();
                let operation_id = operation.id;
                async move {
                    // The answer comes once the store has taken two
                    // renewals: the second one shows that the driver went
                    // on after the first.
                    let mut renewed_at = claimed_at(&pool, operation_id).await;
                    let mut renewals = 0;
                    while renewals < 2 {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                        let now = claimed_at(&pool, operation_id).await;
                        if now != renewed_at {
                            renewed_at = now;
                            renewals += 1;
                        }
                    }
                    let mut result = executed(OperationState::Succeeded).await;
                    result.result_json = Some(a_result());
                    OperationExecution::Result(Box::new(result))
                }
            };

            let ended = tokio::time::timeout(
                Duration::from_secs(30),
                execute_and_count(
                    store.clone(),
                    claim_token,
                    config,
                    operation.clone(),
                    OperationExecutor::Dispatcher,
                    refused_renewal,
                    execution,
                ),
            )
            .await
            .map_err(|_| format!("{refused_renewal:?}: the store took no second renewal"))??;

            assert_eq!(
                ended,
                counted(How::Succeeds),
                "with RefusedRenewal::{refused_renewal:?}"
            );
            let record = store
                .fetch_operation(operation.org_id, operation.id)
                .await?
                .ok_or("the operation exists")?;
            assert_eq!(record.state, OperationState::Succeeded);
            assert!(record.result.is_some(), "{refused_renewal:?}");
            assert_eq!(end_events(&store, &operation).await?, vec!["completed"]);
        }
        Ok(())
    }

    /// The wait that follows a refused renewal of an ended operation is for
    /// the answer that the execution ended it. A result that comes in that
    /// wait is dropped. The claim is gone, so the store would record none,
    /// and the operation keeps the end that it has. The driver answers a lost
    /// claim, also where the execution itself ended the operation.
    #[tokio::test]
    async fn a_result_that_follows_a_refused_renewal_of_an_ended_operation_is_dropped()
    -> TestDbResult<()> {
        let db = pg_test_db().await?;
        let store = PublicOperationStore::new(db.pool.clone());
        let wake = OperationKind::WakeSandbox;
        // The result does not agree with the end that the store holds.
        let a_result_that_differs = || async {
            OperationExecution::Result(Box::new(executed(OperationState::Failed).await))
        };

        // A renewal runs every 400 ms. The execution ends the operation at
        // once and answers a result after 600 ms: after the renewal that the
        // store refuses, and inside the wait that follows it.
        let config = OperationExecutionConfig {
            claim_stale_after: Duration::from_millis(1200),
            ..OperationExecutionConfig::default()
        };
        let (claim_token, operation) = claimed(&store, wake, "sbx_result_after_its_end").await?;
        let execution = {
            let store = store.clone();
            let claim_token = claim_token.clone();
            let operation_id = operation.id;
            async move {
                end_and_commit(&store, How::Succeeds, &claim_token, operation_id).await;
                tokio::time::sleep(Duration::from_millis(600)).await;
                a_result_that_differs().await
            }
        };
        let ended = execute_and_count(
            store.clone(),
            claim_token,
            config,
            operation.clone(),
            OperationExecutor::Dispatcher,
            RefusedRenewal::LostUnlessEnded,
            execution,
        )
        .await?;
        // A driver that hands the result on asks the store to record it, is
        // refused, and counts a stale claim.
        assert_eq!(ended, (TickReport::default(), ExecutionOutcome::Lost));
        assert_eq!(state(&store, &operation).await?, OperationState::Succeeded);
        assert_eq!(end_events(&store, &operation).await?, vec!["completed"]);

        // The same order with no clock: the commit, the renewal that falls
        // due, its refusal, then the result.
        let (claim_token, operation) = claimed(&store, wake, "sbx_result_in_the_wait").await?;
        let (fall_due, due) = tokio::sync::mpsc::unbounded_channel();
        let (asked, mut asks) = tokio::sync::watch::channel(0_usize);
        let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let execution = {
            let store = store.clone();
            let claim_token = claim_token.clone();
            let operation_id = operation.id;
            async move {
                end_and_commit(&store, How::Succeeds, &claim_token, operation_id).await;
                fall_due.send(()).expect("the driver holds the renewals");
                // The driver asks for a renewal a second time only when the
                // first one was refused and it waits for the answer.
                asks.wait_for(|asked| *asked >= 2)
                    .await
                    .expect("the driver holds the renewals");
                a_result_that_differs().await
            }
        };
        let answer = run_under_renewed_claim(
            &store,
            &claim_token,
            &operation,
            RefusedRenewal::LostUnlessEnded,
            RenewalsByHand {
                due,
                asked,
                calls: calls.clone(),
            },
            execution,
        )
        .await?;
        assert!(answer.is_none(), "{answer:?}");
        assert_eq!(*calls.lock().expect("calls"), ["due", "restart", "due"]);
        assert_eq!(state(&store, &operation).await?, OperationState::Succeeded);
        assert_eq!(end_events(&store, &operation).await?, vec!["completed"]);
        Ok(())
    }

    /// What an execution keeps across its await, in bytes: far more than the
    /// driver keeps of its own.
    const LARGE: usize = 32 * 1024;

    async fn large<T>(answer: T) -> T {
        let kept = [0_u8; LARGE];
        tokio::task::yield_now().await;
        std::hint::black_box(&kept);
        answer
    }

    /// Each entry heap-pins the execution before the state machines of the
    /// driver embed it, so the future that a caller holds contains a large
    /// execution once. A driver that hands the execution on by value holds
    /// it once more for each layer, and a caller that is built without
    /// optimization pays for each on its stack.
    #[tokio::test]
    async fn the_future_of_each_entry_holds_a_large_execution_once() -> TestDbResult<()> {
        let db = pg_test_db().await?;
        let store = PublicOperationStore::new(db.pool.clone());
        let (claim_token, operation) =
            claimed(&store, OperationKind::WakeSandbox, "sbx_large_execution").await?;
        let config = OperationExecutionConfig::default();
        let result = executed(OperationState::Succeeded).await;
        let recording = size_of_val(&drive_claimed_operation(
            store.clone(),
            claim_token.clone(),
            config,
            operation.clone(),
            OperationExecutor::Dispatcher,
            large(result),
        ));
        let ending = size_of_val(&drive_claimed_execution(
            store,
            claim_token,
            config,
            operation,
            OperationExecutor::Dispatcher,
            large(OperationExecution::Ended(OperationEnd::Succeeded {
                duration_ms: 0.0,
            })),
        ));
        for (entry, size) in [("recording", recording), ("ending", ending)] {
            assert!((LARGE..2 * LARGE).contains(&size), "{entry}: {size} bytes");
        }
        Ok(())
    }

    /// A success that ends with JSON null has no result. The row of the
    /// operation then holds none, and the operation reads as succeeded with
    /// no result, whether the driver records the end or the execution writes
    /// it beside its own writes.
    #[tokio::test]
    async fn a_success_that_ends_with_json_null_is_stored_and_read_with_no_result()
    -> TestDbResult<()> {
        let db = pg_test_db().await?;
        let store = PublicOperationStore::new(db.pool.clone());
        for by_the_driver in [true, false] {
            let sandbox = format!("sbx_no_result_{by_the_driver}");
            let (claim_token, operation) =
                claimed(&store, OperationKind::WakeSandbox, &sandbox).await?;
            if by_the_driver {
                let result = OperationExecutionResult {
                    result_json: Some(serde_json::Value::Null),
                    ..executed(OperationState::Succeeded).await
                };
                drive_claimed_operation(
                    store.clone(),
                    claim_token,
                    OperationExecutionConfig::default(),
                    operation.clone(),
                    OperationExecutor::Dispatcher,
                    std::future::ready(result),
                )
                .await?;
            } else {
                let mut tx = store.db().begin().await?;
                let ended = complete_claimed_operation_tx(
                    &mut tx,
                    CompleteClaimedPublicOperation {
                        claim_token,
                        operation_id: operation.id,
                        progress_message: String::new(),
                        result_json: serde_json::Value::Null,
                    },
                )
                .await?;
                assert!(ended.is_some(), "the claim holds the operation");
                tx.commit().await?;
            }

            let stores_none = sqlx::query_scalar::<_, bool>(sql!(
                "SELECT result_json IS NULL FROM public_operations WHERE operation_id = $1"
            ))
            .bind(operation.id.as_uuid())
            .fetch_one(&db.pool)
            .await?;
            assert!(stores_none, "by the driver: {by_the_driver}");
            let record = store
                .fetch_operation(operation.org_id, operation.id)
                .await?
                .ok_or("the operation exists")?;
            assert_eq!(record.state, OperationState::Succeeded);
            assert_eq!(record.result, None, "by the driver: {by_the_driver}");
        }
        Ok(())
    }

    /// The entry that records: an execution that hands back its result
    /// leaves the end to the driver, which writes it once and counts it.
    /// The execution runs behind the heap pin of the entry.
    #[tokio::test]
    async fn a_result_that_the_execution_hands_back_is_recorded_by_the_driver() -> TestDbResult<()>
    {
        let db = pg_test_db().await?;
        let store = PublicOperationStore::new(db.pool.clone());
        let config = OperationExecutionConfig::default();
        for how in [How::Succeeds, How::Fails] {
            let sandbox = format!("sbx_recorded_by_the_driver_{how:?}");
            let (claim_token, operation) =
                claimed(&store, OperationKind::WakeSandbox, &sandbox).await?;
            let result = OperationExecutionResult {
                result_json: matches!(how, How::Succeeds).then(a_result),
                ..executed(how.state()).await
            };
            let report = drive_claimed_operation(
                store.clone(),
                claim_token,
                config,
                operation.clone(),
                OperationExecutor::Dispatcher,
                large(result),
            )
            .await?;
            assert_eq!(report, counted(how).0, "{how:?}");
            assert_eq!(state(&store, &operation).await?, how.state(), "{how:?}");
            assert_eq!(
                end_events(&store, &operation).await?,
                vec![how.event()],
                "{how:?}"
            );
        }
        Ok(())
    }
}
