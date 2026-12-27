use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pplx_space_accounts::OrgId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, TestDbResult, pg_test_db};
use pplx_space_postgres_pool::Executor as _;
use pplx_space_public_api::OperationTargetType;
use pplx_space_sql_locator::sql;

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
        ExecutionOutcome::Expired,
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
                let mut claim = claimed(&store, wake, "sbx_passes_its_deadline").await?;
                // Not a first start: that would expire before its work ran.
                claim.1.age_at_first_claim_secs = None;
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
            ExecutionOutcome::Expired => {
                let mut claim = claimed(&store, wake, "sbx_waits_past_its_deadline").await?;
                // Claimed in time, its first renewal long overdue.
                claim.1.claim_sent -= config.claim_stale_after / 2;
                claim.1.claim_answered -= config.claim_stale_after / 2;
                let max_age = u32::try_from(DEFAULT_NATIVE_MAX_AGE.as_secs())?;
                claim.1.age_at_first_claim_secs = Some(max_age - 1);
                let ended = run(&store, claim, config, executed(OperationState::Succeeded));
                vec![(
                    "deadline passed while waiting",
                    ended.await?,
                    TickReport {
                        expired: 1,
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
                        claim_stale_after: Duration::from_secs(3),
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

/// Renewals that fall due when the test says so.
struct RenewalsByHand(tokio::sync::mpsc::UnboundedReceiver<()>);

impl RenewalClock for RenewalsByHand {
    async fn due(&mut self) {
        if self.0.recv().await.is_none() {
            std::future::pending::<()>().await;
        }
    }
}

/// An execution may hold the row of its operation, and a renewal that falls
/// due meanwhile waits for that row. The execution runs on and lets go of it.
/// A driver that stands still on the renewal never lets it: the two wait for
/// each other.
#[tokio::test]
async fn a_renewal_that_waits_for_the_row_of_the_execution_does_not_stop_the_execution()
-> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let (claim_token, operation) = claimed(
        &store,
        OperationKind::WakeSandbox,
        "sbx_renewed_while_it_holds_the_row",
    )
    .await?;
    let (fall_due, due) = tokio::sync::mpsc::unbounded_channel();
    let execution = async {
        let mut tx = store.db().begin().await.expect("a transaction begins");
        sqlx::query(sql!(
            "SELECT 1 FROM public_operations WHERE operation_id = $1 FOR UPDATE"
        ))
        .bind(operation.id.as_uuid())
        .execute((&mut tx).into_sqlx())
        .await
        .expect("the row is locked");
        // The commit comes only once the renewal waits for the row.
        fall_due.send(()).expect("the driver holds the renewals");
        crate::test_support::wait_until_blocked_by(&mut tx)
            .await
            .expect("a renewal waits for the row");
        tx.commit().await.expect("the transaction commits");
        "the answer"
    };

    let executed = tokio::time::timeout(
        Duration::from_secs(30),
        run_under_renewed_claim(
            &store,
            &claim_token,
            &operation,
            DEFAULT_CLAIM_STALE_AFTER,
            RenewalsByHand(due),
            None,
            execution,
        ),
    )
    .await
    .map_err(|_| "the execution and the renewal wait for each other")??;

    assert_eq!(executed, Some("the answer"));
    Ok(())
}

/// Says when the execution that holds it was dropped.
struct SaysWhenDropped(Arc<AtomicBool>);

impl Drop for SaysWhenDropped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Work that never ends, and a mark that it was stopped.
fn unending_work() -> (impl Future<Output = ()> + Send, Arc<AtomicBool>) {
    let stopped = Arc::new(AtomicBool::new(false));
    let held = SaysWhenDropped(Arc::clone(&stopped));
    let work = async move {
        let _held = held;
        std::future::pending().await
    };
    (work, stopped)
}

/// A renewal that the store does not answer ends the attempt: the work stops
/// and the claim stays as it was, for a later claimant once it is stale.
#[tokio::test]
async fn a_renewal_that_errors_stops_the_work_and_leaves_the_claim() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let (claim_token, operation) =
        claimed(&store, OperationKind::WakeSandbox, "sbx_renewal_errors").await?;
    // Nothing listens on port 1.
    let unreachable = PublicOperationStore::new(
        sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(200))
            .connect_lazy("postgres://space@127.0.0.1:1/space")?,
    );
    let (fall_due, due) = tokio::sync::mpsc::unbounded_channel();
    fall_due.send(())?;
    let (work, stopped) = unending_work();

    // The retries and their waits run on the paused clock.
    tokio::time::pause();
    let ended = run_under_renewed_claim(
        &unreachable,
        &claim_token,
        &operation,
        // A failed renewal is asked again while the claim's time lasts, so a
        // short claim keeps the test short.
        Duration::from_secs(6),
        RenewalsByHand(due),
        None,
        work,
    )
    .await;
    tokio::time::resume();

    assert!(ended.is_err(), "the store error ends it: {ended:?}");
    assert!(stopped.load(Ordering::SeqCst), "the work is stopped");
    assert!(
        store
            .renew_claimed_operation(&claim_token, &operation)
            .await?,
        "the claim is still this one"
    );
    Ok(())
}

/// A renewal clock that panics where the next renewal falls due.
struct PanickingRenewals;

impl RenewalClock for PanickingRenewals {
    async fn due(&mut self) {
        panic!("the renewal panics");
    }
}

/// The renewal runs in the future of the attempt, so its panic takes the work
/// with it: none runs on under a claim that nothing renews.
#[tokio::test]
async fn a_renewal_that_panics_stops_the_work_and_leaves_the_claim() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let (claim_token, operation) =
        claimed(&store, OperationKind::WakeSandbox, "sbx_renewal_panics").await?;
    let (work, stopped) = unending_work();

    let attempt = tokio::spawn({
        let (store, claim_token, operation) =
            (store.clone(), claim_token.clone(), operation.clone());
        async move {
            run_under_renewed_claim(
                &store,
                &claim_token,
                &operation,
                DEFAULT_CLAIM_STALE_AFTER,
                PanickingRenewals,
                None,
                work,
            )
            .await
            .map(drop)
        }
    });
    let ended = tokio::time::timeout(Duration::from_secs(30), attempt).await?;

    assert!(
        ended.as_ref().is_err_and(tokio::task::JoinError::is_panic),
        "{ended:?}"
    );
    assert!(stopped.load(Ordering::SeqCst), "the work is stopped");
    assert!(
        store
            .renew_claimed_operation(&claim_token, &operation)
            .await?,
        "the claim is still this one"
    );
    Ok(())
}

/// A success that ends with JSON null has no result: the row holds none and
/// the operation reads as succeeded with no result. A row that already holds
/// JSON null reads the same way.
#[tokio::test]
async fn a_success_that_ends_with_json_null_is_stored_and_read_with_no_result() -> TestDbResult<()>
{
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let (claim_token, operation) = claimed(
        &store,
        OperationKind::WakeSandbox,
        "sbx_succeeds_with_no_result",
    )
    .await?;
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
    let stores_none = sqlx::query_scalar::<_, bool>(sql!(
        "SELECT result_json IS NULL FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    assert!(stores_none);

    for stored in ["NULL", "JSON null"] {
        if stored == "JSON null" {
            sqlx::query(sql!(
                "UPDATE public_operations SET result_json = 'null'::jsonb WHERE operation_id = $1"
            ))
            .bind(operation.id.as_uuid())
            .execute(&db.pool)
            .await?;
        }
        let record = store
            .fetch_operation(operation.org_id, operation.id)
            .await?
            .ok_or("the operation exists")?;
        assert_eq!(record.state, OperationState::Succeeded);
        assert_eq!(record.result, None, "{stored}");
        let admin = store
            .fetch_operation_admin(operation.id)
            .await?
            .ok_or("the operation exists")?;
        assert_eq!(admin.result, None, "admin, {stored}");
    }
    for kept in [serde_json::json!({}), serde_json::json!(false)] {
        sqlx::query(sql!(
            "UPDATE public_operations SET result_json = $2 WHERE operation_id = $1"
        ))
        .bind(operation.id.as_uuid())
        .bind(&kept)
        .execute(&db.pool)
        .await?;
        let admin = store.fetch_operation_admin(operation.id).await?;
        assert_eq!(admin.and_then(|admin| admin.result), Some(kept));
    }
    Ok(())
}
