//! The time a claim gives its work. Order comes from what the database shows
//! and from polling the work by hand; a sleep only lets time pass.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;

use pplx_space_accounts::OrgId;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, TestDb, TestDbResult, pg_test_db, pg_test_db_with_max_connections,
};
use pplx_space_postgres_pool::Executor as _;
use pplx_space_public_api::OperationTargetType;
use pplx_space_sql_locator::sql;
use sqlx::postgres::{PgPool, PgPoolOptions};
use tokio::sync::{mpsc, oneshot};

use super::*;
use crate::public_operations::{
    ClaimLimits, ClaimPublicOperations, CreateClaimedPublicOperationResult, CreatePublicOperation,
    CreatePublicOperationResult,
};

type Ended = Result<(TickReport, ExecutionOutcome), PublicOperationStoreError>;
type Claim = (String, ClaimedPublicOperation);

/// The limit after which another claimant may take the operation.
const SIX: Duration = Duration::from_secs(6);

fn config(stale: Duration) -> OperationExecutionConfig {
    OperationExecutionConfig {
        claim_stale_after: stale,
        ..OperationExecutionConfig::default()
    }
}

fn result(
    state: OperationState,
    result_json: Option<serde_json::Value>,
) -> OperationExecutionResult {
    OperationExecutionResult {
        state,
        progress_message: "done by a test".to_owned(),
        result_json,
        terminal_error_code: None,
        terminal_error_json: None,
        retry_after: None,
        requeue_reason: PublicOperationRequeueReason::TransientFailure,
    }
}

async fn create(
    store: &PublicOperationStore,
    kind: OperationKind,
    sandbox: &str,
) -> TestDbResult<OperationId> {
    let created = store
        .create_operation(CreatePublicOperation {
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            actor_user_id: None,
            api_product: ApiProduct::Native,
            kind,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(sandbox),
            payload_json: serde_json::json!({}),
            idempotency: None,
            traceparent: None,
        })
        .await?;
    let CreatePublicOperationResult::Created(id) = created else {
        return Err(format!("{kind:?} was not admitted: {created:?}").into());
    };
    Ok(id)
}

async fn claim_now(
    store: &PublicOperationStore,
    kind: OperationKind,
    stale: Duration,
    keyed: bool,
) -> TestDbResult<Option<Claim>> {
    let input = ClaimPublicOperations {
        limits: ClaimLimits::any(1),
        claim_stale_after: stale,
        claimable_kinds: &[kind],
    };
    let mut claim = if keyed {
        store.claim_operations(input).await?
    } else {
        store.claim_operations_unkeyed(input).await?
    };
    Ok(claim
        .operations
        .pop()
        .map(|operation| (claim.claim_token, operation)))
}

async fn claimed(
    store: &PublicOperationStore,
    kind: OperationKind,
    sandbox: &str,
    stale: Duration,
) -> TestDbResult<Claim> {
    let id = create(store, kind, sandbox).await?;
    let claim = claim_now(store, kind, stale, true)
        .await?
        .ok_or("the operation is claimable")?;
    assert_eq!(claim.1.id, id);
    Ok(claim)
}

/// The second replica claims until the claim is its own: once the claim of the
/// first is stale by the database clock, or at once if `backdate`.
async fn take_over(
    pool: &PgPool,
    second: &PublicOperationStore,
    operation: &ClaimedPublicOperation,
    stale: Duration,
    backdate: bool,
) -> TestDbResult<Claim> {
    let waiting = async {
        loop {
            if backdate {
                sqlx::query(sql!(
                    "UPDATE public_operations SET claimed_at = NOW() - INTERVAL '1 hour' WHERE operation_id = $1"
                ))
                .bind(operation.id.as_uuid())
                .execute(pool)
                .await?;
            }
            if let Some(claim) = claim_now(second, operation.kind, stale, true).await? {
                assert_eq!(claim.1.id, operation.id);
                return TestDbResult::Ok(claim);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), waiting)
        .await
        .map_err(|_| "the second replica never got the claim")?
}

/// A replica of its own: a pool of its own on the same database.
async fn replica(db: &TestDb, connections: u32) -> TestDbResult<PgPool> {
    Ok(PgPoolOptions::new()
        .max_connections(connections)
        .acquire_timeout(Duration::from_secs(600))
        .connect(&db.database_url)
        .await?)
}

/// `(state, claim_token, result_json, progress_message)` of the row.
async fn row(
    pool: &PgPool,
    operation: &ClaimedPublicOperation,
) -> TestDbResult<(String, String, Option<String>, String)> {
    Ok(sqlx::query_as::<_, (String, String, Option<String>, String)>(sql!(
        "SELECT state, claim_token, result_json::text, progress_message FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .fetch_one(pool)
    .await?)
}

async fn completed_events(pool: &PgPool, operation: &ClaimedPublicOperation) -> TestDbResult<i64> {
    Ok(sqlx::query_scalar::<_, i64>(sql!(
        "SELECT COUNT(*) FROM public_operation_events WHERE operation_id = $1 AND event_type = 'operation.completed'"
    ))
    .bind(operation.id.as_uuid())
    .fetch_one(pool)
    .await?)
}

/// Work that does a step only when the test asks: it answers a probe only while
/// something polls it.
struct Hand {
    commands: mpsc::UnboundedSender<Command>,
    started: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

enum Command {
    Probe(oneshot::Sender<()>),
    Finish(Box<OperationExecutionResult>),
}

fn work() -> (Hand, impl Future<Output = OperationExecutionResult>) {
    let (commands, mut received) = mpsc::unbounded_channel();
    let started = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let hand = Hand {
        commands,
        started: started.clone(),
        dropped: dropped.clone(),
    };
    let flag = DropFlag(dropped);
    let future = async move {
        let _flag = flag;
        started.store(true, Ordering::SeqCst);
        loop {
            match received.recv().await {
                Some(Command::Probe(reply)) => {
                    let _ = reply.send(());
                }
                Some(Command::Finish(result)) => return *result,
                None => std::future::pending::<()>().await,
            }
        }
    };
    (hand, future)
}

impl Hand {
    fn started(&self) -> bool {
        self.started.load(Ordering::SeqCst)
    }

    fn dropped(&self) -> bool {
        self.dropped.load(Ordering::SeqCst)
    }

    fn finish(&self, result: OperationExecutionResult) {
        let _ = self.commands.send(Command::Finish(Box::new(result)));
    }
}

/// One replica's `execute_and_record`, polled by hand.
struct Driven {
    future: Pin<Box<dyn Future<Output = Ended>>>,
    ended: Option<Ended>,
}

impl Driven {
    fn new<F>(store: PublicOperationStore, claim: Claim, stale: Duration, execution: F) -> Self
    where
        F: Future<Output = OperationExecutionResult> + 'static,
    {
        Self {
            future: Box::pin(execute_and_record(
                store,
                claim.0,
                config(stale),
                claim.1,
                OperationExecutor::Dispatcher,
                execution,
            )),
            ended: None,
        }
    }

    /// Await `other` while the replica goes on being polled.
    async fn while_driving<T>(&mut self, other: impl Future<Output = T>) -> T {
        let mut other = std::pin::pin!(other);
        loop {
            if self.ended.is_some() {
                return other.await;
            }
            tokio::select! {
                biased;
                value = &mut other => return value,
                ended = &mut self.future => self.ended = Some(ended),
            }
        }
    }

    /// Move the replica's clock to `at` in small steps, and give the database
    /// a real moment after each to answer. A paused clock skips ahead whenever
    /// the runtime is idle, but never past the end of the step. The database's
    /// clock does not move with it.
    async fn drive_to(&mut self, at: tokio::time::Instant) {
        while tokio::time::Instant::now() < at {
            let step = at.min(tokio::time::Instant::now() + Duration::from_millis(100));
            tokio::time::pause();
            self.while_driving(tokio::time::sleep_until(step)).await;
            tokio::time::resume();
            self.while_driving(tokio::time::sleep(Duration::from_millis(5)))
                .await;
        }
    }

    async fn drive_for(&mut self, span: Duration) {
        self.drive_to(tokio::time::Instant::now() + span).await;
    }

    async fn poll_once(&mut self) {
        if self.ended.is_some() {
            return;
        }
        std::future::poll_fn(|context| {
            if let Poll::Ready(ended) = self.future.as_mut().poll(context) {
                self.ended = Some(ended);
            }
            Poll::Ready(())
        })
        .await;
    }

    /// Whether the work does a step in one poll of its replica.
    async fn work_runs(&mut self, hand: &Hand) -> bool {
        if self.ended.is_some() || hand.dropped() {
            return false;
        }
        let (reply, mut answered) = oneshot::channel();
        if hand.commands.send(Command::Probe(reply)).is_err() {
            return false;
        }
        self.poll_once().await;
        answered.try_recv().is_ok()
    }

    async fn end(mut self) -> TestDbResult<Ended> {
        if let Some(ended) = self.ended.take() {
            return Ok(ended);
        }
        Ok(tokio::time::timeout(Duration::from_secs(60), self.future)
            .await
            .map_err(|_| "the replica did not end")?)
    }
}

/// A renewal that gets no answer, and a claim that goes stale.
#[tokio::test]
async fn an_unanswered_renewal_stops_the_work_before_another_claimant_begins() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let pool = replica(&db, 1).await?;
    let first = PublicOperationStore::new(pool.clone());
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_no_answer", SIX).await?;
    let operation = claim.1.clone();
    let (hand, execution) = work();
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven.poll_once().await;
    assert!(hand.started());
    // The only connection of the first replica, held: no renewal is answered.
    let held = driven.while_driving(pool.acquire()).await?;
    assert!(
        driven.work_runs(&hand).await,
        "the work runs before the claim is stale"
    );
    let taken = driven
        .while_driving(take_over(&db.pool, &second, &operation, SIX, false))
        .await?;
    // The second has begun. Three probes, each one poll of the first.
    let mut ran_on = false;
    for _ in 0..3 {
        ran_on |= driven.work_runs(&hand).await;
    }
    assert!(!ran_on, "the work of the first runs beside the second");
    assert!(!hand.dropped(), "with no answer the work is kept");
    drop(held);
    let (state, token, _, _) = row(&db.pool, &operation).await?;
    assert_eq!((state.as_str(), token), ("running", taken.0));
    Ok(())
}

/// The bound counts from the send of the last good renewal, not from its
/// answer: a renewal answered two seconds late, then no answer at all.
#[tokio::test]
async fn the_time_of_the_claim_counts_from_the_send_of_a_renewal() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let pool = replica(&db, 1).await?;
    let first = PublicOperationStore::new(pool.clone());
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_late_answer", SIX).await?;
    let operation = claim.1.clone();
    let (hand, execution) = work();
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven.poll_once().await;
    let mut tx = second.db().begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM public_operations WHERE operation_id = $1 FOR UPDATE"
    ))
    .bind(operation.id.as_uuid())
    .execute((&mut tx).into_sqlx())
    .await?;
    driven
        .while_driving(crate::test_support::wait_until_blocked_by(&mut tx))
        .await?;
    // The one connection is busy with the renewal: asking for it now puts the
    // test next in line, ahead of the next renewal.
    let next = pool.acquire();
    let mut next = std::pin::pin!(next);
    std::future::poll_fn(|context| {
        assert!(next.as_mut().poll(context).is_pending());
        Poll::Ready(())
    })
    .await;
    driven
        .while_driving(tokio::time::sleep(Duration::from_secs(2)))
        .await;
    tx.commit().await?;
    let held = driven.while_driving(next).await?;
    let taken = driven
        .while_driving(take_over(&db.pool, &second, &operation, SIX, false))
        .await?;
    let mut ran_on = false;
    for _ in 0..3 {
        ran_on |= driven.work_runs(&hand).await;
    }
    assert!(!ran_on, "the work of the first runs beside the second");
    drop(held);
    assert_eq!(row(&db.pool, &operation).await?.1, taken.0);
    Ok(())
}

/// Five sixths of the limit pass between the claim and the attempt. The claim
/// was the first start, so the operation reads as never started again.
#[tokio::test]
async fn work_whose_time_is_gone_before_the_attempt_never_runs() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let mut claim = claimed(&store, OperationKind::WakeSandbox, "sbx_time_gone", SIX).await?;
    claim.1.claim_sent -= Duration::from_millis(5_500);
    renewals_fail(&store).await?;
    let operation = claim.1.clone();
    let (hand, execution) = work();
    hand.finish(result(OperationState::Succeeded, None));
    let ended = Driven::new(store, claim, SIX, execution).end().await?;
    assert!(!hand.started(), "the work must never run");
    let (report, outcome) = ended?;
    assert_eq!(outcome, ExecutionOutcome::Requeued);
    assert_eq!(report, TickReport::default(), "nothing is recorded");
    let (state, _, stored, _) = row(&db.pool, &operation).await?;
    assert_eq!((state.as_str(), stored), ("queued", None));
    let handed_back = sqlx::query_as::<_, (bool, i32)>(sql!(
        "SELECT started_at IS NULL, attempts FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(handed_back, (true, 0));
    Ok(())
}

/// From here on every renewal fails; claims and releases still go through.
async fn renewals_fail(store: &PublicOperationStore) -> TestDbResult<()> {
    for statement in [
        sql!(
            "CREATE OR REPLACE FUNCTION fail_renewals() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN RAISE EXCEPTION 'failed'; END $$"
        ),
        sql!(
            "CREATE OR REPLACE TRIGGER fail_renewals BEFORE UPDATE ON public_operations
             FOR EACH ROW WHEN (OLD.claim_token = NEW.claim_token AND OLD.state = 'running'
                 AND NEW.state = 'running' AND NEW.claimed_at > OLD.claimed_at)
             EXECUTE FUNCTION fail_renewals()"
        ),
    ] {
        let mut tx = store.db().begin().await?;
        sqlx::query(statement)
            .execute((&mut tx).into_sqlx())
            .await?;
        tx.commit().await?;
    }
    Ok(())
}

/// A claim of `kind` whose time is already gone.
async fn late_claim(
    store: &PublicOperationStore,
    kind: OperationKind,
    sandbox: &str,
) -> TestDbResult<Claim> {
    let mut claim = claimed(store, kind, sandbox, SIX).await?;
    claim.1.claim_sent -= Duration::from_millis(5_500);
    renewals_fail(store).await?;
    Ok(claim)
}

async fn drive_late(store: PublicOperationStore, claim: Claim) -> TestDbResult<Ended> {
    let (hand, execution) = work();
    hand.finish(result(OperationState::Succeeded, None));
    let ended = Driven::new(store, claim, SIX, execution).end().await?;
    assert!(!hand.started(), "the work must never run");
    Ok(ended)
}

/// State, claim token and whether it reads as started.
async fn start_mark(
    pool: &PgPool,
    operation: &ClaimedPublicOperation,
) -> TestDbResult<(String, String, bool)> {
    Ok(sqlx::query_as::<_, (String, String, bool)>(sql!(
        "SELECT state, claim_token, started_at IS NOT NULL FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .fetch_one(pool)
    .await?)
}

#[tokio::test]
async fn a_first_start_that_never_ran_still_expires_past_its_deadline() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    for (kind, sandbox) in [
        (OperationKind::CreateSandbox, "sbx_late_create"),
        (OperationKind::PauseSandbox, "sbx_late_pause"),
        (OperationKind::SuspendSandbox, "sbx_late_suspend"),
        (OperationKind::WakeSandbox, "sbx_late_wake"),
    ] {
        let claim = late_claim(&store, kind, sandbox).await?;
        let operation = claim.1.clone();
        drive_late(store.clone(), claim).await??;
        sqlx::query(sql!(
            "UPDATE public_operations
             SET created_at = NOW() - INTERVAL '31 minutes', next_attempt_at = NOW()
             WHERE operation_id = $1"
        ))
        .bind(operation.id.as_uuid())
        .execute(&db.pool)
        .await?;

        let (token, again) = claim_now(&store, kind, SIX, true)
            .await?
            .ok_or("the handed back operation is claimable")?;
        assert_eq!(again.id, operation.id);
        let (hand, execution) = work();
        hand.finish(result(OperationState::Succeeded, None));
        let report = drive_claimed_operation(
            store.clone(),
            token,
            OperationExecutionConfig::default(),
            again,
            OperationExecutor::Dispatcher,
            execution,
        )
        .await?;
        assert_eq!(report.expired, 1, "{kind:?}");
        assert!(!hand.started(), "{kind:?} must not start past its deadline");
    }
    Ok(())
}

#[tokio::test]
async fn a_create_canceled_at_hand_back_reads_as_never_started() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let claim = late_claim(&store, OperationKind::CreateSandbox, "sbx_late_deleted").await?;
    let operation = claim.1.clone();
    create(&store, OperationKind::DeleteSandbox, "sbx_late_deleted").await?;
    let (_, outcome) = drive_late(store, claim).await??;
    assert_eq!(outcome, ExecutionOutcome::Canceled);
    let stored = sqlx::query_as::<_, (String, bool, i32)>(sql!(
        "SELECT state, started_at IS NULL, attempts FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(stored, ("canceled".to_owned(), true, 0));
    Ok(())
}

/// The work ran and asks for a retry while a delete waits: canceled, and the
/// attempt and its start mark stay.
#[tokio::test]
async fn a_create_canceled_after_its_work_ran_keeps_its_start_mark() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let claim = claimed(&store, OperationKind::CreateSandbox, "sbx_ran_deleted", SIX).await?;
    let operation = claim.1.clone();
    create(&store, OperationKind::DeleteSandbox, "sbx_ran_deleted").await?;
    let (hand, execution) = work();
    hand.finish(result(OperationState::Queued, None));
    Driven::new(store, claim, SIX, execution).end().await??;
    assert!(hand.started());
    let stored = sqlx::query_as::<_, (String, bool, i32)>(sql!(
        "SELECT state, started_at IS NOT NULL, attempts FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(stored, ("canceled".to_owned(), true, 1));
    Ok(())
}

#[tokio::test]
async fn a_late_second_claim_keeps_the_start_mark() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let first = claimed(&store, OperationKind::WakeSandbox, "sbx_late_second", SIX).await?;
    let mut second = take_over(&db.pool, &store, &first.1, SIX, true).await?;
    second.1.claim_sent -= Duration::from_millis(5_500);
    renewals_fail(&store).await?;
    let (token, operation) = second.clone();
    drive_late(store, second).await??;
    assert_eq!(
        start_mark(&db.pool, &operation).await?,
        ("running".to_owned(), token, true)
    );
    Ok(())
}

#[tokio::test]
async fn a_late_first_claim_undoes_nothing_after_a_takeover() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let first = late_claim(&store, OperationKind::WakeSandbox, "sbx_late_taken").await?;
    let operation = first.1.clone();
    let second = take_over(&db.pool, &store, &operation, SIX, true).await?;
    drive_late(store, first).await??;
    assert_eq!(
        start_mark(&db.pool, &operation).await?,
        ("running".to_owned(), second.0, true)
    );
    Ok(())
}

#[tokio::test]
async fn a_hand_back_that_fails_undoes_nothing() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let claim = late_claim(&store, OperationKind::WakeSandbox, "sbx_late_fails").await?;
    let (token, operation) = claim.clone();
    for statement in [
        sql!(
            "CREATE FUNCTION refuse_requeue() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN RAISE EXCEPTION 'refused'; END $$"
        ),
        sql!(
            "CREATE TRIGGER refuse_requeue BEFORE UPDATE ON public_operations
             FOR EACH ROW WHEN (NEW.state = 'queued') EXECUTE FUNCTION refuse_requeue()"
        ),
    ] {
        sqlx::query(statement).execute(&db.pool).await?;
    }
    drive_late(store.clone(), claim)
        .await?
        .expect_err("the database refused the hand-back");
    assert_eq!(
        start_mark(&db.pool, &operation).await?,
        ("running".to_owned(), token, true)
    );
    // The mark stays, so a takeover reads as a later start, which has no
    // deadline gate: what a claimant lost before its work ran leaves too.
    sqlx::query(sql!("DROP TRIGGER refuse_requeue ON public_operations"))
        .execute(&db.pool)
        .await?;
    let taken = take_over(&db.pool, &store, &operation, SIX, true).await?;
    assert_eq!(taken.1.age_at_first_claim_secs, None);
    Ok(())
}

/// The claim is taken while the work stands still: the late answer ends the
/// attempt, and the work never goes on or gets handed back.
#[tokio::test]
async fn a_claim_lost_while_the_work_is_stopped_ends_the_attempt() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let pool = replica(&db, 1).await?;
    let first = PublicOperationStore::new(pool.clone());
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_ran", SIX).await?;
    let operation = claim.1.clone();
    let (hand, execution) = work();
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven.poll_once().await;
    assert!(hand.started());
    // The only connection of the replica, held: no renewal is answered.
    let held = driven.while_driving(pool.acquire()).await?;
    tokio::time::pause();
    driven
        .while_driving(tokio::time::sleep(Duration::from_secs(7)))
        .await;
    tokio::time::resume();
    assert!(!hand.dropped(), "the work is kept");
    sqlx::query(sql!(
        "UPDATE public_operations SET claim_token = 'taken' WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .execute(&db.pool)
    .await?;
    // Free again, so that the renewal is answered.
    drop(held);
    let (_, outcome) = driven.end().await??;
    // Behind a release still waiting for the connection, so it has finished.
    drop(pool.acquire().await?);
    assert_eq!(outcome, ExecutionOutcome::Lost);
    assert_eq!(
        start_mark(&db.pool, &operation).await?,
        ("running".to_owned(), "taken".to_owned(), true)
    );
    let attempts = sqlx::query_scalar::<_, i32>(sql!(
        "SELECT attempts FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(attempts, 1);
    Ok(())
}

/// The lock goes before the bound: the renewal succeeds and the work is never
/// stopped.
#[tokio::test]
async fn a_slow_renewal_that_succeeds_in_time_keeps_the_work_alive() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let first = PublicOperationStore::new(replica(&db, 2).await?);
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_slow_renewal", SIX).await?;
    let operation = claim.1.clone();
    let (hand, execution) = work();
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven.poll_once().await;
    let mut tx = second.db().begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM public_operations WHERE operation_id = $1 FOR UPDATE"
    ))
    .bind(operation.id.as_uuid())
    .execute((&mut tx).into_sqlx())
    .await?;
    driven
        .while_driving(crate::test_support::wait_until_blocked_by(&mut tx))
        .await?;
    driven
        .while_driving(tokio::time::sleep(Duration::from_secs(1)))
        .await;
    tx.commit().await?;
    driven
        .while_driving(tokio::time::sleep(Duration::from_secs(5)))
        .await;
    assert!(
        driven.work_runs(&hand).await,
        "the work still runs past the first bound"
    );
    hand.finish(result(OperationState::Succeeded, None));
    let (report, outcome) = driven.end().await??;
    assert_eq!(outcome, ExecutionOutcome::Succeeded);
    assert_eq!(report.succeeded, 1);
    assert_eq!(completed_events(&db.pool, &operation).await?, 1);
    Ok(())
}

/// The renewal gets no connection until after the bound, or until after the
/// time it would give: the work stands still, is kept, and ends once.
#[rstest::rstest]
#[case::rollback(OperationKind::RollbackSandbox, Duration::from_millis(5500))]
#[case::create(OperationKind::CreateSandbox, Duration::from_secs(9))]
#[tokio::test]
async fn work_kept_through_a_slow_renewal_answer_runs_once(
    #[case] kind: OperationKind,
    #[case] answered_after: Duration,
) -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let pool = replica(&db, 1).await?;
    let claim = claimed(&second, kind, "sbx_kept", SIX).await?;
    let operation = claim.1.clone();
    let (hand, execution) = work();
    let store = PublicOperationStore::new(pool.clone());
    let mut driven = Driven::new(store, claim, SIX, execution);
    driven.poll_once().await;
    let taken = pool.acquire().await?;
    let answer_at = operation.claim_sent + answered_after;
    driven
        .drive_to(operation.claim_sent + Duration::from_millis(5200))
        .await;
    assert!(!driven.work_runs(&hand).await, "{kind:?} stands still");
    assert!(!hand.dropped(), "{kind:?} is kept");
    driven.drive_to(answer_at).await;
    drop(taken);
    let goes_on = async {
        while !driven.work_runs(&hand).await {
            driven
                .while_driving(tokio::time::sleep(Duration::from_millis(10)))
                .await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), goes_on)
        .await
        .map_err(|_| format!("{kind:?} does not go on"))?;
    hand.finish(result(OperationState::Succeeded, None));
    let (report, outcome) = driven.end().await??;
    assert_eq!(outcome, ExecutionOutcome::Succeeded);
    assert_eq!(report.succeeded, 1);
    assert_eq!(completed_events(&db.pool, &operation).await?, 1);
    Ok(())
}

/// The work has finished when its replica next looks, after the bound and
/// with the renewal unanswered: its result is taken, not left unread.
#[tokio::test]
async fn work_that_finished_as_its_time_ran_out_is_recorded() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let pool = replica(&db, 1).await?;
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_just_done", SIX).await?;
    let operation = claim.1.clone();
    let (hand, execution) = work();
    let store = PublicOperationStore::new(pool.clone());
    let mut driven = Driven::new(store, claim, SIX, execution);
    driven.poll_once().await;
    let taken = pool.acquire().await?;
    hand.finish(result(OperationState::Succeeded, None));
    tokio::time::sleep_until(operation.claim_sent + Duration::from_millis(5200)).await;
    driven.poll_once().await;
    assert!(hand.dropped(), "the finished work was read");
    drop(taken);
    let (report, outcome) = driven.end().await??;
    assert_eq!(outcome, ExecutionOutcome::Succeeded);
    assert_eq!(report.succeeded, 1);
    assert_eq!(completed_events(&db.pool, &operation).await?, 1);
    Ok(())
}

/// Work that holds the row of its operation past the bound, with the renewal
/// waiting for that row: the work still gets to let go of it.
#[tokio::test]
async fn work_that_holds_its_row_past_the_bound_can_let_it_go() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let claim = claimed(&store, OperationKind::WakeSandbox, "sbx_holds", SIX).await?;
    let operation = claim.1.clone();
    let (pool, id) = (db.pool.clone(), operation.id);
    let execution = async move {
        let held = async {
            let mut tx = pool.begin().await?;
            sqlx::query(sql!(
                "SELECT 1 FROM public_operations WHERE operation_id = $1 FOR UPDATE"
            ))
            .bind(id.as_uuid())
            .execute(&mut *tx)
            .await?;
            tokio::time::sleep(Duration::from_millis(5500)).await;
            tx.commit().await
        };
        let state = match held.await {
            Ok(()) => OperationState::Succeeded,
            Err(_) => OperationState::Failed,
        };
        result(state, None)
    };
    let driven = Driven::new(store, claim, SIX, execution);
    let (report, outcome) = driven.end().await??;
    assert_eq!(outcome, ExecutionOutcome::Succeeded);
    assert_eq!(report.succeeded, 1);
    assert_eq!(completed_events(&db.pool, &operation).await?, 1);
    Ok(())
}

/// A renewal that fails before the bound is asked again: the work is kept and
/// its result is recorded.
#[tokio::test]
async fn a_renewal_that_fails_is_asked_again_and_the_work_runs_once() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_millis(500))
        .connect(&db.database_url)
        .await?;
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_fails_once", SIX).await?;
    let operation = claim.1.clone();
    let (hand, execution) = work();
    let store = PublicOperationStore::new(pool.clone());
    let mut driven = Driven::new(store, claim, SIX, execution);
    driven.poll_once().await;
    let held = driven.while_driving(pool.acquire()).await?;
    driven
        .while_driving(tokio::time::sleep(Duration::from_millis(3_000)))
        .await;
    assert!(driven.ended.is_none() && !hand.dropped());
    let stamp = sql!("SELECT claimed_at::text FROM public_operations WHERE operation_id = $1");
    let before: String = sqlx::query_scalar(stamp)
        .bind(operation.id.as_uuid())
        .fetch_one(&db.pool)
        .await?;
    drop(held);
    // Only a retry moves the stamp, and it has to come before the work stops.
    let retried = async {
        loop {
            let now: String = sqlx::query_scalar(stamp)
                .bind(operation.id.as_uuid())
                .fetch_one(&db.pool)
                .await?;
            if now != before {
                return TestDbResult::Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    driven
        .while_driving(tokio::time::timeout_at(
            operation.claim_sent + Duration::from_millis(4_900),
            retried,
        ))
        .await??;
    hand.finish(result(OperationState::Succeeded, None));
    let (report, outcome) = driven.end().await??;
    assert_eq!(outcome, ExecutionOutcome::Succeeded);
    assert_eq!(report.succeeded, 1);
    assert_eq!(completed_events(&db.pool, &operation).await?, 1);
    Ok(())
}

/// Work that holds the only connection and is stopped: the renewal fails after
/// the bound, and the attempt ends and frees the connection.
#[tokio::test]
async fn stopped_work_that_holds_the_only_connection_ends_the_attempt() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_millis(500))
        .connect(&db.database_url)
        .await?;
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_only_one", SIX).await?;
    let held = pool.clone();
    let execution = async move {
        let _connection = held.acquire().await;
        std::future::pending::<OperationExecutionResult>().await
    };
    let store = PublicOperationStore::new(pool.clone());
    let driven = Driven::new(store, claim, SIX, execution);
    let Err(_) = driven.end().await? else {
        return Err("the attempt did not end on the failed renewal".into());
    };
    drop(pool.acquire().await?);
    Ok(())
}

/// The renewal fails after the bound, and the work had finished while it was
/// stopped: the result is recorded.
#[tokio::test]
async fn work_finished_before_a_late_renewal_error_is_recorded() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let stale = Duration::from_secs(12);
    let mut claim = claimed(&store, OperationKind::WakeSandbox, "sbx_late_error", stale).await?;
    // The first renewal is due after one second. The work stops after seven,
    // the renewal fails once the test lets it, and the claim ends after nine.
    claim.1.claim_sent -= Duration::from_secs(3);
    let operation = claim.1.clone();
    // Only the renewal writes `claimed_at` from here on. A statement trigger
    // fails it before it locks the row, so only the last poll can run the work.
    for statement in [
        sql!(
            "CREATE FUNCTION fail_renewal() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN PERFORM pg_advisory_xact_lock_shared(7703); RAISE EXCEPTION 'failed'; END $$"
        ),
        sql!(
            "CREATE TRIGGER fail_renewal BEFORE UPDATE OF claimed_at ON public_operations
             FOR EACH STATEMENT EXECUTE FUNCTION fail_renewal()"
        ),
    ] {
        sqlx::query(statement).execute(&db.pool).await?;
    }
    let mut failure = store.db().begin().await?;
    sqlx::query(sql!("SELECT pg_advisory_xact_lock(7703)"))
        .execute((&mut failure).into_sqlx())
        .await?;
    let (hand, execution) = work();
    let mut driven = Driven::new(store.clone(), claim, stale, execution);
    driven
        .while_driving(crate::test_support::wait_until_blocked_by(&mut failure))
        .await?;
    driven
        .drive_to(operation.claim_sent + Duration::from_millis(10_500))
        .await;
    assert!(driven.ended.is_none() && !hand.dropped());
    hand.finish(result(OperationState::Succeeded, None));
    failure.commit().await?;
    let (report, outcome) = driven.end().await??;
    assert_eq!(outcome, ExecutionOutcome::Succeeded);
    assert_eq!(report.succeeded, 1);
    assert_eq!(completed_events(&db.pool, &operation).await?, 1);
    Ok(())
}

/// The row is held at one look, and then another claimant has it: the work
/// runs for one slice at most after that claim.
#[tokio::test]
async fn work_on_a_row_freed_and_claimed_stops_within_a_slice() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_freed", SIX).await?;
    let id = claim.1.id;
    let (hand, execution) = work();
    let first = PublicOperationStore::new(replica(&db, 4).await?);
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven.poll_once().await;
    let mut tx = second.db().begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM public_operations WHERE operation_id = $1 FOR UPDATE"
    ))
    .bind(id.as_uuid())
    .execute((&mut tx).into_sqlx())
    .await?;
    driven
        .while_driving(tokio::time::sleep(Duration::from_millis(5_500)))
        .await;
    assert!(driven.work_runs(&hand).await, "it may hold the row itself");
    driven
        .while_driving(tokio::time::sleep(Duration::from_secs(1)))
        .await;
    assert!(!driven.work_runs(&hand).await);
    sqlx::query(sql!(
        "UPDATE public_operations SET claim_token = 'taken' WHERE operation_id = $1"
    ))
    .bind(id.as_uuid())
    .execute((&mut tx).into_sqlx())
    .await?;
    tx.commit().await?;
    driven
        .while_driving(tokio::time::sleep(Duration::from_millis(200)))
        .await;
    assert!(!driven.work_runs(&hand).await);
    let (_, outcome) = driven.end().await??;
    assert_eq!(outcome, ExecutionOutcome::Lost);
    Ok(())
}

/// Stopped work whose renewal waits, with its row not held, looks at it less
/// and less often.
#[tokio::test]
async fn the_looks_at_a_free_row_back_off() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let released = Arc::new(AtomicUsize::new(0));
    let counted = released.clone();
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .after_release(move |_, _| {
            counted.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(true) })
        })
        .connect(&db.database_url)
        .await?;
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_looks", SIX).await?;
    let (_hand, execution) = work();
    let mut driven = Driven::new(PublicOperationStore::new(pool), claim, SIX, execution);
    driven.poll_once().await;
    let mut tx = second.db().begin().await?;
    sqlx::query(sql!(
        "LOCK TABLE public_operations IN SHARE ROW EXCLUSIVE MODE"
    ))
    .execute((&mut tx).into_sqlx())
    .await?;
    driven.drive_for(Duration::from_secs(7)).await;
    let before = released.load(Ordering::SeqCst);
    driven.drive_for(Duration::from_secs(3)).await;
    let looks = released.load(Ordering::SeqCst) - before;
    assert!((1..=5).contains(&looks), "{looks} looks in 3 s");
    Ok(())
}

/// Each time the same operation is handed back unrun it waits longer.
#[tokio::test]
async fn an_operation_handed_back_again_waits_longer() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let mut claim = late_claim(&store, OperationKind::WakeSandbox, "sbx_late_again").await?;
    let id = claim.1.id;
    for wait in [5.0, 10.0, 20.0] {
        drive_late(store.clone(), claim).await??;
        let waits = sqlx::query_scalar::<_, f64>(sql!(
            "SELECT EXTRACT(EPOCH FROM next_attempt_at - NOW())::float8
             FROM public_operations WHERE operation_id = $1"
        ))
        .bind(id.as_uuid())
        .fetch_one(&db.pool)
        .await?;
        assert!(waits > wait - 2.0 && waits <= wait, "{waits} for {wait}");
        sqlx::query(sql!(
            "UPDATE public_operations SET next_attempt_at = NOW() WHERE operation_id = $1"
        ))
        .bind(id.as_uuid())
        .execute(&db.pool)
        .await?;
        claim = claim_now(&store, OperationKind::WakeSandbox, SIX, true)
            .await?
            .ok_or("the handed back operation is claimable")?;
        claim.1.claim_sent -= Duration::from_millis(5_500);
    }
    Ok(())
}

/// A refused renewal ends the attempt at once, not when the bound runs out:
/// renewal due at 4 s, bound at 10 s, the row waits 7 s.
#[tokio::test]
async fn a_refused_renewal_stops_the_work_at_once() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let stale = Duration::from_secs(12);
    let claim = claimed(&store, OperationKind::WakeSandbox, "sbx_refused", stale).await?;
    sqlx::query(sql!(
        "UPDATE public_operations SET claim_token = 'taken' WHERE operation_id = $1"
    ))
    .bind(claim.1.id.as_uuid())
    .execute(&db.pool)
    .await?;
    let (hand, execution) = work();
    let mut driven = Driven::new(store, claim, stale, execution);
    driven
        .while_driving(tokio::time::sleep(Duration::from_secs(7)))
        .await;
    assert!(
        driven.ended.is_some(),
        "the refusal ends the attempt at once"
    );
    assert!(hand.dropped());
    let (_, outcome) = driven.end().await??;
    assert_eq!(outcome, ExecutionOutcome::Lost);
    Ok(())
}

fn input(sandbox: &str) -> CreatePublicOperation<'_> {
    CreatePublicOperation {
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        actor_user_id: None,
        api_product: ApiProduct::Native,
        kind: OperationKind::WakeSandbox,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some(sandbox),
        payload_json: serde_json::json!({}),
        idempotency: None,
        traceparent: None,
    }
}

/// The claim statement takes one second more after it stamped `claimed_at`, so
/// a `claim_sent` taken after the answer is visibly later than the stamp.
async fn slow_claims(pool: &PgPool) -> TestDbResult<()> {
    sqlx::query(sql!(
        "CREATE FUNCTION slow_claim() RETURNS trigger LANGUAGE plpgsql AS
         $$ BEGIN PERFORM pg_sleep(1); RETURN NEW; END $$"
    ))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER slow_claim BEFORE UPDATE ON public_operations FOR EACH ROW
         WHEN (NEW.claim_token <> '' AND NEW.claim_token IS DISTINCT FROM OLD.claim_token)
         EXECUTE FUNCTION slow_claim()"
    ))
    .execute(pool)
    .await?;
    Ok(())
}

async fn sent_not_later_than_stamped(
    pool: &PgPool,
    operation: &ClaimedPublicOperation,
    path: &str,
) -> TestDbResult<()> {
    let stamped = sqlx::query_scalar::<_, f64>(sql!(
        "SELECT EXTRACT(EPOCH FROM (clock_timestamp() - claimed_at))::DOUBLE PRECISION FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .fetch_one(pool)
    .await?;
    // Read after the query, so it can only be larger than at the query.
    let sent = operation.claim_sent.elapsed();
    assert!(
        sent + Duration::from_millis(5) >= Duration::from_secs_f64(stamped),
        "{path}: claim_sent is later than claimed_at"
    );
    Ok(())
}

#[tokio::test]
async fn a_dispatcher_claim_counts_from_before_the_stored_time() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(4).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    slow_claims(&db.pool).await?;
    store.create_operation(input("sbx_dispatcher")).await?;
    let mut claim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(1),
            claim_stale_after: SIX,
            claimable_kinds: &[OperationKind::WakeSandbox],
        })
        .await?;
    let operation = claim.operations.pop().ok_or("claimable")?;
    sent_not_later_than_stamped(&db.pool, &operation, "dispatcher").await
}

#[tokio::test]
async fn an_inline_claim_counts_from_before_the_stored_time() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(4).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    slow_claims(&db.pool).await?;
    let CreateClaimedPublicOperationResult::Claimed { operation, .. } =
        store.create_claimed_operation(input("sbx_inline")).await?
    else {
        return Err("the inline create claims".into());
    };
    sent_not_later_than_stamped(&db.pool, &operation, "inline").await
}

/// The insert waits on a lock for longer than five sixths of the limit: the
/// claim taken after it is fresh, so the attempt is not ended as lost.
#[tokio::test]
async fn an_inline_claim_after_a_long_insert_is_fresh() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let holder = PublicOperationStore::new(db.pool.clone());
    let mut tx = holder.db().begin().await?;
    sqlx::query(sql!("LOCK TABLE public_operations IN SHARE MODE"))
        .execute((&mut tx).into_sqlx())
        .await?;
    let create = store.create_claimed_operation(input("sbx_waited"));
    let release = async {
        crate::test_support::wait_until_blocked_by(&mut tx).await?;
        tokio::time::sleep(Duration::from_millis(5_500)).await;
        tx.commit().await?;
        TestDbResult::Ok(())
    };
    let (created, released) = tokio::join!(create, release);
    released?;
    let CreateClaimedPublicOperationResult::Claimed {
        claim_token,
        operation,
    } = created?
    else {
        return Err("the inline create claims".into());
    };
    sent_not_later_than_stamped(&db.pool, &operation, "inline after a wait").await?;
    let (report, outcome) = execute_and_record(
        store,
        claim_token,
        OperationExecutionConfig {
            claim_stale_after: SIX,
            ..OperationExecutionConfig::default()
        },
        *operation,
        OperationExecutor::Dispatcher,
        async {
            OperationExecutionResult {
                state: OperationState::Succeeded,
                progress_message: String::new(),
                result_json: None,
                terminal_error_code: None,
                terminal_error_json: None,
                retry_after: None,
                requeue_reason: PublicOperationRequeueReason::TransientFailure,
            }
        },
    )
    .await?;
    assert_eq!(outcome, ExecutionOutcome::Succeeded);
    assert_eq!(report.succeeded, 1);
    Ok(())
}

/// The answer of a renewal comes longer after its stamp than a claim lives. It
/// is stale when it is answered, and another claimant takes the operation at
/// once.
#[tokio::test]
async fn a_renewal_answered_stale_does_not_let_the_work_go_on() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let pool = replica(&db, 2).await?;
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_stale_answer", SIX).await?;
    let operation = claim.1.clone();
    let (hand, execution) = work();
    let first = PublicOperationStore::new(pool.clone());
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven.poll_once().await;
    assert!(hand.started());
    // The renewal stamps the row and then waits, so its answer is late.
    for statement in [
        sql!(
            "CREATE FUNCTION hold_answer() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN PERFORM pg_advisory_xact_lock_shared(7705); RETURN NULL; END $$"
        ),
        sql!(
            "CREATE TRIGGER hold_answer AFTER UPDATE ON public_operations
             FOR EACH ROW WHEN (OLD.claim_token = NEW.claim_token)
             EXECUTE FUNCTION hold_answer()"
        ),
    ] {
        sqlx::query(statement).execute(&db.pool).await?;
    }
    let mut tx = db.pool.begin().await?;
    sqlx::query(sql!("SELECT pg_advisory_xact_lock(7705)"))
        .execute(&mut *tx)
        .await?;
    let before = sqlx::query_scalar::<_, String>(sql!(
        "SELECT claimed_at::text FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    driven
        .while_driving(tokio::time::sleep_until(
            operation.claim_sent + Duration::from_millis(8_500),
        ))
        .await;
    tx.commit().await?;
    // The first is not polled here: its renewal is at the server already.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (after, _) = sqlx::query_as::<_, (String, f64)>(sql!(
        "SELECT claimed_at::text, EXTRACT(EPOCH FROM clock_timestamp() - claimed_at)::float8 FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    assert_ne!(before, after, "the case needs an answered renewal");
    let taken = claim_now(&second, operation.kind, SIX, true)
        .await?
        .ok_or("the second could not take the claim")?;
    let ran_on = driven.work_runs(&hand).await;
    let (_, outcome) = driven.end().await??;
    let (_, token, _, _) = row(&db.pool, &operation).await?;
    assert_eq!((outcome, token), (ExecutionOutcome::Lost, taken.0));
    assert!(!ran_on, "the first runs beside the second");
    Ok(())
}

/// A renewal never gets its answer, and another claimant that took the
/// operation holds its row when the look reads it.
#[tokio::test]
async fn a_renewal_with_no_answer_does_not_run_the_work_beside_the_next_claimant()
-> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let pool = replica(&db, 2).await?;
    let claim = claimed(
        &second,
        OperationKind::WakeSandbox,
        "sbx_no_answer_held",
        SIX,
    )
    .await?;
    let operation = claim.1.clone();
    let (hand, execution) = work();
    let first = PublicOperationStore::new(pool.clone());
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven.poll_once().await;
    assert!(hand.started());
    for statement in [
        sql!(
            "CREATE FUNCTION hold_renewal() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF current_setting('test.hold_renewal', true) = '1' THEN PERFORM pg_advisory_xact_lock_shared(7701); END IF; RETURN NULL; END $$"
        ),
        sql!(
            "CREATE TRIGGER hold_renewal BEFORE UPDATE ON public_operations FOR EACH STATEMENT EXECUTE FUNCTION hold_renewal()"
        ),
    ] {
        sqlx::query(statement).execute(&db.pool).await?;
    }
    let mut no_answer = db.pool.begin().await?;
    sqlx::query(sql!("SELECT pg_advisory_xact_lock(7701)"))
        .execute(&mut *no_answer)
        .await?;
    let mut one = pool.acquire().await?;
    let mut two = pool.acquire().await?;
    for connection in [&mut one, &mut two] {
        sqlx::query(sql!("SET test.hold_renewal = '1'"))
            .execute(&mut **connection)
            .await?;
    }
    let taken = driven
        .while_driving(take_over(&db.pool, &second, &operation, SIX, false))
        .await?;
    let mut tx = db.pool.begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM public_operations WHERE operation_id = $1 FOR UPDATE"
    ))
    .bind(operation.id.as_uuid())
    .execute(&mut *tx)
    .await?;
    drop(one);
    drop(two);
    let mut beside = 0;
    for _ in 0..20 {
        driven
            .while_driving(tokio::time::sleep(Duration::from_millis(100)))
            .await;
        beside += i32::from(driven.work_runs(&hand).await);
    }
    let (_, token, _, _) = row(&db.pool, &operation).await?;
    assert_eq!(token, taken.0);
    tx.commit().await?;
    no_answer.commit().await?;
    let (_, outcome) = driven.end().await??;
    assert_eq!(outcome, ExecutionOutcome::Lost);
    assert_eq!(beside, 0, "the first runs beside the second");
    Ok(())
}

/// Too late to start on the claim alone, but nobody else can have it yet: a
/// renewal proves it, and the operation runs however near its deadline it is.
#[tokio::test]
async fn late_work_runs_once_a_renewal_proves_its_claim() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let id = create(&store, OperationKind::SuspendSandbox, "sbx_late_proven").await?;
    sqlx::query(sql!(
        "UPDATE public_operations SET created_at = NOW() - INTERVAL '29 minutes 50 seconds'
         WHERE operation_id = $1"
    ))
    .bind(id.as_uuid())
    .execute(&db.pool)
    .await?;
    let mut claim = claim_now(&store, OperationKind::SuspendSandbox, SIX, true)
        .await?
        .ok_or("the operation is claimable")?;
    claim.1.claim_sent -= Duration::from_millis(5_100);
    let operation = claim.1.clone();
    let (hand, execution) = work();
    hand.finish(result(OperationState::Succeeded, None));
    let (report, outcome) = Driven::new(store, claim, SIX, execution).end().await??;
    assert_eq!(outcome, ExecutionOutcome::Succeeded);
    assert_eq!(report.succeeded, 1);
    assert_eq!(completed_events(&db.pool, &operation).await?, 1);
    Ok(())
}

/// Another claimant holds the row of work that never ran: the holder cannot be
/// that work, so it gets no slice.
#[tokio::test]
async fn late_work_does_not_start_on_a_held_row() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let mut claim = claimed(&store, OperationKind::WakeSandbox, "sbx_late_held", SIX).await?;
    claim.1.claim_sent -= Duration::from_millis(5_100);
    let mut claiming = db.pool.begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM public_operations WHERE operation_id = $1 FOR UPDATE"
    ))
    .bind(claim.1.id.as_uuid())
    .execute(&mut *claiming)
    .await?;
    let (hand, execution) = work();
    let mut driven = Driven::new(store, claim, SIX, execution);
    driven
        .while_driving(tokio::time::sleep(Duration::from_millis(1_500)))
        .await;
    assert!(!hand.started(), "the work started on a held row");
    claiming.rollback().await?;
    hand.finish(result(OperationState::Succeeded, None));
    let (_, outcome) = driven.end().await??;
    assert_eq!(outcome, ExecutionOutcome::Succeeded);
    Ok(())
}

#[tokio::test]
async fn late_work_does_not_start_when_no_renewal_succeeds() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let mut claim = claimed(&store, OperationKind::WakeSandbox, "sbx_late_unproven", SIX).await?;
    claim.1.claim_sent -= Duration::from_millis(5_100);
    renewals_fail(&store).await?;
    let operation = claim.1.clone();
    let (hand, execution) = work();
    Driven::new(store, claim, SIX, execution).end().await??;
    assert!(!hand.started(), "the work started without a proven claim");
    let (state, attempts) = sqlx::query_as::<_, (String, i32)>(sql!(
        "SELECT state, attempts FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    assert_eq!((state.as_str(), attempts), ("queued", 0));
    Ok(())
}

/// The row stays free and the renewal gets no answer, past the time the claim
/// is surely this claimant's own.
#[tokio::test]
async fn late_work_does_not_start_while_its_renewal_gets_no_answer() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let mut claim = claimed(&second, OperationKind::WakeSandbox, "sbx_late_silent", SIX).await?;
    claim.1.claim_sent -= Duration::from_millis(5_100);
    on_renewal(
        &db.pool,
        sql!(
            "CREATE FUNCTION hold_renewal() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
             IF current_setting('test.hold_renewal', true) = '1' THEN
             PERFORM pg_advisory_xact_lock_shared(7702); END IF; RETURN NULL; END $$"
        ),
    )
    .await?;
    let mut no_answer = db.pool.begin().await?;
    sqlx::query(sql!("SELECT pg_advisory_xact_lock(7702)"))
        .execute(&mut *no_answer)
        .await?;
    let (hand, execution) = work();
    let first = PublicOperationStore::new(held_replica(&db, 2).await?);
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven
        .while_driving(tokio::time::sleep(Duration::from_millis(2_500)))
        .await;
    assert!(!hand.started(), "the work started without a proven claim");
    Ok(())
}

/// One claim has one answer, however long each row of its batch takes.
#[tokio::test]
async fn a_claimed_batch_shares_one_claim_answer_time() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    for sandbox in ["sbx_batch_one", "sbx_batch_two"] {
        create(&store, OperationKind::WakeSandbox, sandbox).await?;
    }
    let claim = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(2),
            claim_stale_after: SIX,
            claimable_kinds: &[OperationKind::WakeSandbox],
        })
        .await?;
    let [one, two] = claim.operations.as_slice() else {
        return Err("both operations are claimable".into());
    };
    assert_eq!(one.claim_answered, two.claim_answered);
    Ok(())
}

#[tokio::test]
async fn a_renewal_that_began_earlier_does_not_move_the_claim_time_back() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let (token, operation) =
        claimed(&store, OperationKind::WakeSandbox, "sbx_two_writers", SIX).await?;
    let claimed_at = sql!(
        "SELECT EXTRACT(EPOCH FROM claimed_at)::float8 FROM public_operations
         WHERE operation_id = $1"
    );
    let mut held = unanswered_renewals(&db.pool).await?;
    // Its statement starts before the other renewal's and writes after it.
    let earlier = tokio::spawn({
        let store = PublicOperationStore::new(held_replica(&db, 1).await?);
        let (token, operation) = (token.clone(), operation.clone());
        async move { store.renew_claimed_operation(&token, &operation).await }
    });
    crate::test_support::wait_until_blocked_by(&mut *held).await?;
    assert!(store.renew_claimed_operation(&token, &operation).await?);
    let later: f64 = sqlx::query_scalar(claimed_at)
        .bind(operation.id.as_uuid())
        .fetch_one(&db.pool)
        .await?;

    held.commit().await?;
    assert!(earlier.await??);

    let stored: f64 = sqlx::query_scalar(claimed_at)
        .bind(operation.id.as_uuid())
        .fetch_one(&db.pool)
        .await?;
    assert!(
        stored >= later,
        "the claim time went back {}s",
        later - stored
    );
    Ok(())
}

/// Makes renewals on a session with `test.hold_renewal` set run `body` first.
async fn on_renewal(pool: &PgPool, body: &'static str) -> TestDbResult<()> {
    for statement in [
        body,
        sql!(
            "CREATE TRIGGER hold_renewal BEFORE UPDATE ON public_operations
             FOR EACH STATEMENT EXECUTE FUNCTION hold_renewal()"
        ),
    ] {
        sqlx::query(statement).execute(pool).await?;
    }
    Ok(())
}

/// A replica whose sessions all have `test.hold_renewal` set.
async fn held_replica(db: &TestDb, connections: u32) -> TestDbResult<PgPool> {
    Ok(PgPoolOptions::new()
        .max_connections(connections)
        .acquire_timeout(Duration::from_millis(500))
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query(sql!("SET test.hold_renewal = '1'"))
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect(&db.database_url)
        .await?)
}

/// The renewal fails only after another claimant has taken the operation.
#[tokio::test]
async fn a_renewal_error_after_a_takeover_does_not_poll_the_work() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_error_taken", SIX).await?;
    let operation = claim.1.clone();
    on_renewal(
        &db.pool,
        sql!(
            "CREATE FUNCTION hold_renewal() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
             IF current_setting('test.hold_renewal', true) = '1' THEN
             PERFORM pg_sleep(7); RAISE EXCEPTION 'failed'; END IF; RETURN NULL; END $$"
        ),
    )
    .await?;
    let (hand, execution) = work();
    let first = PublicOperationStore::new(held_replica(&db, 1).await?);
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven.poll_once().await;
    driven
        .while_driving(take_over(&db.pool, &second, &operation, SIX, false))
        .await?;
    assert!(
        driven.ended.is_none(),
        "the case needs the renewal still out"
    );
    let (reply, mut answered) = oneshot::channel();
    hand.commands
        .send(Command::Probe(reply))
        .map_err(|_| "the work is gone")?;
    let Err(_) = driven.end().await? else {
        return Err("the attempt did not end on the failed renewal".into());
    };
    assert!(
        answered.try_recv().is_err(),
        "the first ran beside the second"
    );
    Ok(())
}

/// Past the time the claim is surely its own, another claimant holds the row
/// and has not committed, and the renewal gets no answer.
#[tokio::test]
async fn work_does_not_run_beside_a_claim_in_the_making() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_in_making", SIX).await?;
    let operation = claim.1.clone();
    on_renewal(
        &db.pool,
        sql!(
            "CREATE FUNCTION hold_renewal() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
             IF current_setting('test.hold_renewal', true) = '1' THEN
             PERFORM pg_advisory_xact_lock_shared(7702); END IF; RETURN NULL; END $$"
        ),
    )
    .await?;
    let mut no_answer = db.pool.begin().await?;
    sqlx::query(sql!("SELECT pg_advisory_xact_lock(7702)"))
        .execute(&mut *no_answer)
        .await?;
    let (hand, execution) = work();
    let first = PublicOperationStore::new(held_replica(&db, 2).await?);
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven.poll_once().await;
    driven
        .while_driving(tokio::time::sleep_until(
            operation.claim_sent + Duration::from_millis(6_200),
        ))
        .await;
    let mut claiming = db.pool.begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM public_operations WHERE operation_id = $1 FOR UPDATE"
    ))
    .bind(operation.id.as_uuid())
    .execute(&mut *claiming)
    .await?;
    let mut beside = 0;
    for _ in 0..20 {
        driven
            .while_driving(tokio::time::sleep(Duration::from_millis(100)))
            .await;
        beside += i32::from(driven.work_runs(&hand).await);
    }
    assert_eq!(beside, 0, "the work ran beside the claim");
    claiming.rollback().await?;
    no_answer.commit().await?;
    hand.finish(result(OperationState::Succeeded, None));
    let (_, outcome) = driven.end().await??;
    assert_eq!(outcome, ExecutionOutcome::Succeeded);
    Ok(())
}

type Polls = Arc<Mutex<Vec<tokio::time::Instant>>>;

/// Work that never finishes and notes every poll.
fn noted_work() -> (Polls, impl Future<Output = OperationExecutionResult>) {
    let polls: Polls = Arc::default();
    let noted = polls.clone();
    let future = std::future::poll_fn(move |_| {
        noted
            .lock()
            .expect("polls")
            .push(tokio::time::Instant::now());
        Poll::<OperationExecutionResult>::Pending
    });
    (polls, future)
}

fn polls_after(polls: &Polls, at: tokio::time::Instant) -> Vec<tokio::time::Instant> {
    let polls = polls.lock().expect("polls");
    polls.iter().copied().filter(|poll| *poll > at).collect()
}

/// A replica whose sessions all have `test.hold_renewal` set, counting how
/// often one of them is handed back to the pool.
async fn counted_replica(db: &TestDb, returned: Arc<AtomicUsize>) -> TestDbResult<PgPool> {
    Ok(PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(600))
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query(sql!("SET test.hold_renewal = '1'"))
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .after_release(move |_, _| {
            returned.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(true) })
        })
        .connect(&db.database_url)
        .await?)
}

/// No renewal of a held replica is answered while the returned transaction is
/// open.
async fn unanswered_renewals(
    pool: &PgPool,
) -> TestDbResult<sqlx::Transaction<'static, sqlx::Postgres>> {
    on_renewal(
        pool,
        sql!(
            "CREATE FUNCTION hold_renewal() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
             IF current_setting('test.hold_renewal', true) = '1' THEN
             PERFORM pg_advisory_xact_lock_shared(7702); END IF; RETURN NULL; END $$"
        ),
    )
    .await?;
    let mut held = pool.begin().await?;
    sqlx::query(sql!("SELECT pg_advisory_xact_lock(7702)"))
        .execute(&mut *held)
        .await?;
    Ok(held)
}

#[tokio::test]
async fn renewals_that_fail_for_ever_end_the_attempt_without_more_polls() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(12).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_fail_ever", SIX).await?;
    let operation = claim.1.clone();
    on_renewal(
        &db.pool,
        sql!(
            "CREATE FUNCTION hold_renewal() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
             IF current_setting('test.hold_renewal', true) = '1' THEN
             PERFORM pg_sleep(0.2); RAISE EXCEPTION 'failed'; END IF; RETURN NULL; END $$"
        ),
    )
    .await?;
    let (polls, execution) = noted_work();
    let first = PublicOperationStore::new(held_replica(&db, 4).await?);
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven.poll_once().await;
    let bound = operation.claim_sent + Duration::from_secs(5);
    let ended = driven.end().await?;
    assert!(ended.is_err(), "the attempt ends on the failed renewal");
    assert!(
        tokio::time::Instant::now() <= bound + Duration::from_millis(1_500),
        "the attempt ended long after the bound"
    );
    let later = polls_after(&polls, bound + Duration::from_millis(50)).len();
    assert!(later <= 1, "polled {later} times after the bound");
    Ok(())
}

#[tokio::test]
async fn stopped_work_ends_when_its_free_row_is_claimed() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(12).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let returned = Arc::new(AtomicUsize::new(0));
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_free_claimed", SIX).await?;
    let operation = claim.1.clone();
    let held = unanswered_renewals(&db.pool).await?;
    let (polls, execution) = noted_work();
    let first = PublicOperationStore::new(counted_replica(&db, returned.clone()).await?);
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven.poll_once().await;
    driven
        .while_driving(tokio::time::sleep(Duration::from_secs(8)))
        .await;
    // Just after a look, so that the next one is a whole pause away.
    let seen = returned.load(Ordering::SeqCst);
    driven
        .while_driving(async {
            while returned.load(Ordering::SeqCst) == seen {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
    claim_now(&second, operation.kind, SIX, true)
        .await?
        .ok_or("the second takes the claim")?;
    let taken_at = tokio::time::Instant::now();
    let (_, outcome) = driven.end().await??;
    assert_eq!(outcome, ExecutionOutcome::Lost);
    assert!(taken_at.elapsed() <= Duration::from_millis(1_200));
    assert_eq!(polls_after(&polls, taken_at).len(), 0);
    held.commit().await?;
    Ok(())
}

/// Stopped work whose renewal gets no answer ends once `change` has made the
/// claim on its row another one.
async fn stopped_work_ends_after(change: &'static str) -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(12).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_generation", SIX).await?;
    let operation = claim.1.clone();
    let held = unanswered_renewals(&db.pool).await?;
    let (_polls, execution) = noted_work();
    let first = PublicOperationStore::new(held_replica(&db, 4).await?);
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven.poll_once().await;
    driven
        .while_driving(tokio::time::sleep(Duration::from_millis(6_500)))
        .await;
    sqlx::query(change)
        .bind(operation.id.as_uuid())
        .execute(&db.pool)
        .await?;
    driven
        .while_driving(tokio::time::sleep(Duration::from_millis(1_500)))
        .await;
    assert!(driven.ended.is_some(), "the claim is another generation's");
    held.commit().await?;
    Ok(())
}

#[tokio::test]
async fn a_raised_generation_ends_stopped_work() -> TestDbResult<()> {
    stopped_work_ends_after(sql!(
        "UPDATE public_operations SET claim_generation = claim_generation + 1
         WHERE operation_id = $1"
    ))
    .await
}

#[tokio::test]
async fn a_replaced_claim_token_ends_stopped_work() -> TestDbResult<()> {
    stopped_work_ends_after(sql!(
        "UPDATE public_operations SET claim_token = 'other' WHERE operation_id = $1"
    ))
    .await
}

#[tokio::test]
async fn a_key_share_lock_does_not_count_as_holding_the_row() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(12).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let returned = Arc::new(AtomicUsize::new(0));
    let claim = claimed(&second, OperationKind::WakeSandbox, "sbx_key_share", SIX).await?;
    let operation = claim.1.clone();
    let held = unanswered_renewals(&db.pool).await?;
    let (polls, execution) = noted_work();
    let first = PublicOperationStore::new(counted_replica(&db, returned.clone()).await?);
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven.poll_once().await;
    // Before the claim can be another claimant's: a held row gets slices.
    driven
        .while_driving(tokio::time::sleep(Duration::from_millis(5_100)))
        .await;
    let mut tx = db.pool.begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM public_operations WHERE operation_id = $1 FOR KEY SHARE"
    ))
    .bind(operation.id.as_uuid())
    .execute(&mut *tx)
    .await?;
    let from = tokio::time::Instant::now();
    let looked = returned.load(Ordering::SeqCst);
    driven
        .while_driving(tokio::time::sleep(Duration::from_millis(800)))
        .await;
    assert_eq!(polls_after(&polls, from).len(), 0);
    assert!(returned.load(Ordering::SeqCst) > looked, "no look was made");
    tx.commit().await?;
    held.commit().await?;
    Ok(())
}

#[tokio::test]
async fn the_wait_of_a_hand_back_is_capped() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let id = create(&store, OperationKind::WakeSandbox, "sbx_capped_wait").await?;
    sqlx::query(sql!(
        "UPDATE public_operations SET claim_generation = 1000 WHERE operation_id = $1"
    ))
    .bind(id.as_uuid())
    .execute(&db.pool)
    .await?;
    let mut claim = claim_now(&store, OperationKind::WakeSandbox, SIX, true)
        .await?
        .ok_or("the operation is claimable")?;
    claim.1.claim_sent -= Duration::from_millis(5_500);
    renewals_fail(&store).await?;
    let (_, outcome) = drive_late(store, claim).await??;
    assert_eq!(outcome, ExecutionOutcome::Requeued);
    let waits = sqlx::query_scalar::<_, f64>(sql!(
        "SELECT EXTRACT(EPOCH FROM next_attempt_at - NOW())::float8
         FROM public_operations WHERE operation_id = $1"
    ))
    .bind(id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    assert!(waits > 28.0 && waits <= 30.0, "waits {waits}");
    Ok(())
}

/// The renewal fails after the claim has ended: the work is not asked again,
/// even beside a free row, so a result it had ready is left to the successor.
#[tokio::test]
async fn a_renewal_error_after_the_claim_ended_leaves_a_ready_result_unrecorded() -> TestDbResult<()>
{
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let mut claim = claimed(&second, OperationKind::WakeSandbox, "sbx_error_free", SIX).await?;
    // The first renewal is due after one second. The work stops after four and
    // the claim ends after five.
    claim.1.claim_sent -= Duration::from_secs(1);
    let operation = claim.1.clone();
    // Only the renewal writes `claimed_at`, so the result can still be written.
    for statement in [
        sql!(
            "CREATE FUNCTION fail_renewal() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN PERFORM pg_advisory_xact_lock_shared(7704); RAISE EXCEPTION 'failed'; END $$"
        ),
        sql!(
            "CREATE TRIGGER fail_renewal BEFORE UPDATE OF claimed_at ON public_operations
             FOR EACH STATEMENT EXECUTE FUNCTION fail_renewal()"
        ),
    ] {
        sqlx::query(statement).execute(&db.pool).await?;
    }
    let mut failure = second.db().begin().await?;
    sqlx::query(sql!("SELECT pg_advisory_xact_lock(7704)"))
        .execute((&mut failure).into_sqlx())
        .await?;
    let (hand, execution) = work();
    let first = PublicOperationStore::new(replica(&db, 4).await?);
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven
        .while_driving(crate::test_support::wait_until_blocked_by(&mut failure))
        .await?;
    driven
        .drive_to(operation.claim_sent + SIX + Duration::from_millis(300))
        .await;
    assert!(hand.started() && driven.ended.is_none());
    hand.finish(result(OperationState::Succeeded, None));
    failure.commit().await?;
    let Err(_) = driven.end().await? else {
        return Err("the attempt did not end on the failed renewal".into());
    };
    assert_eq!(completed_events(&db.pool, &operation).await?, 0);
    Ok(())
}

/// A process that stood still past the end of its claim does not ask its work
/// before a renewal succeeds in time, whether it stood still with no renewal
/// out or with one unanswered. No renewal is answered until that is checked.
#[rstest::rstest]
#[case::between_renewals(false)]
#[case::with_a_renewal_out(true)]
#[tokio::test]
async fn work_is_not_polled_after_a_stall_past_the_claim(
    #[case] renewal_out: bool,
) -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let second = PublicOperationStore::new(db.pool.clone());
    let mut claim = claimed(&second, OperationKind::WakeSandbox, "sbx_stood_still", SIX).await?;
    // A claim this old has its first renewal due a second after the first poll.
    if renewal_out {
        claim.1.claim_sent -= Duration::from_secs(1);
    }
    let claim_ends = claim.1.claim_sent + SIX;
    let held = unanswered_renewals(&db.pool).await?;
    let first = PublicOperationStore::new(held_replica(&db, 4).await?);
    let (hand, execution) = work();
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven.poll_once().await;
    assert!(hand.started());
    if renewal_out {
        driven
            .while_driving(tokio::time::sleep(Duration::from_millis(1_300)))
            .await;
    }
    // Nothing polls the replica while its clock skips past the claim.
    tokio::time::pause();
    tokio::time::sleep_until(claim_ends + Duration::from_millis(100)).await;
    tokio::time::resume();
    assert!(!driven.work_runs(&hand).await, "the claim has ended");
    drop(held);
    hand.finish(result(OperationState::Succeeded, None));
    let (_, outcome) = driven.end().await??;
    assert_eq!(outcome, ExecutionOutcome::Succeeded);
    Ok(())
}

/// Claimed 40 s ago, with the default limit of 60 s. The rollback is applied 8 s
/// after it starts and answers 7 s later, and every renewal fails until 52 s.
/// Dropped between the two, the next claimant would apply it again.
#[tokio::test]
async fn a_late_start_applies_a_rollback_once() -> TestDbResult<()> {
    const MINUTE: Duration = Duration::from_secs(60);
    let db = pg_test_db_with_max_connections(8).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let mut claim = claimed(&store, OperationKind::RollbackSandbox, "sbx_once", MINUTE).await?;
    let claimed_then = claim.1.claim_sent - Duration::from_secs(40);
    claim.1.claim_sent = claimed_then;
    let operation = claim.1.clone();
    renewals_fail(&store).await?;
    let applied = Arc::new(AtomicUsize::new(0));
    let rollback = |applied: Arc<AtomicUsize>| async move {
        tokio::time::sleep(Duration::from_secs(8)).await;
        applied.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(7)).await;
        result(OperationState::Succeeded, None)
    };
    let mut first = Driven::new(store.clone(), claim, MINUTE, rollback(applied.clone()));
    first.drive_to(claimed_then + Duration::from_secs(52)).await;
    first
        .while_driving(
            sqlx::query(sql!("DROP TRIGGER fail_renewals ON public_operations")).execute(&db.pool),
        )
        .await?;
    first.drive_to(claimed_then + Duration::from_secs(70)).await;
    let ended = first.end().await?;
    // Whatever the first left running is run again by the next claimant.
    if row(&db.pool, &operation).await?.0 == "running" {
        let next = take_over(&db.pool, &store, &operation, MINUTE, true).await?;
        let mut second = Driven::new(store, next, MINUTE, rollback(applied.clone()));
        second.drive_for(Duration::from_secs(16)).await;
        second.end().await??;
    }
    assert_eq!(applied.load(Ordering::SeqCst), 1, "the rollback ran twice");
    assert_eq!(ended?.1, ExecutionOutcome::Succeeded);
    Ok(())
}

/// A claim time ahead of the database clock, as a clock set back leaves it,
/// would keep others off the operation after a crash.
#[tokio::test]
async fn a_renewal_brings_a_claim_time_in_the_future_back_to_the_clock() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let (token, operation) = claimed(
        &store,
        OperationKind::WakeSandbox,
        "sbx_clock_set_back",
        SIX,
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE public_operations SET claimed_at = NOW() + INTERVAL '1 hour' WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .execute(&db.pool)
    .await?;
    assert!(store.renew_claimed_operation(&token, &operation).await?);
    let ahead: bool = sqlx::query_scalar(sql!(
        "SELECT claimed_at > clock_timestamp() FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    assert!(!ahead, "the claim time stayed in the future");
    Ok(())
}

#[tokio::test]
async fn a_renewal_that_waited_for_the_row_stamps_the_time_it_got_it() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let (token, operation) =
        claimed(&store, OperationKind::WakeSandbox, "sbx_row_wait", SIX).await?;
    let mut tx = store.db().begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM public_operations WHERE operation_id = $1 FOR UPDATE"
    ))
    .bind(operation.id.as_uuid())
    .execute((&mut tx).into_sqlx())
    .await?;
    let renewal = tokio::spawn({
        let (store, token, operation) = (
            PublicOperationStore::new(db.pool.clone()),
            token.clone(),
            operation.clone(),
        );
        async move { store.renew_claimed_operation(&token, &operation).await }
    });
    crate::test_support::wait_until_blocked_by(&mut tx).await?;
    let released: f64 =
        sqlx::query_scalar(sql!("SELECT EXTRACT(EPOCH FROM clock_timestamp())::float8"))
            .fetch_one((&mut tx).into_sqlx())
            .await?;
    tx.commit().await?;
    assert!(renewal.await??);
    let stored: f64 = sqlx::query_scalar(sql!(
        "SELECT EXTRACT(EPOCH FROM claimed_at)::float8 FROM public_operations
         WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    assert!(stored >= released, "stamped {}s early", released - stored);
    Ok(())
}

/// Claimed in time, with its first renewal overdue: the deadline passes while
/// that renewal waits for its answer.
#[tokio::test]
async fn a_start_that_waited_past_its_deadline_expires_unrun() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let mut held = unanswered_renewals(&db.pool).await?;
    let first = PublicOperationStore::new(held_replica(&db, 2).await?);
    let mut claim = claimed(&store, OperationKind::WakeSandbox, "sbx_too_late", SIX).await?;
    claim.1.claim_sent -= Duration::from_secs(3);
    let max_age = u32::try_from(DEFAULT_NATIVE_MAX_AGE.as_secs())?;
    claim.1.age_at_first_claim_secs = Some(max_age - 3);
    let start_by = claim.1.claim_answered + Duration::from_secs(3);
    let operation = claim.1.clone();
    let (hand, execution) = work();
    hand.finish(result(OperationState::Succeeded, None));
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven
        .while_driving(crate::test_support::wait_until_blocked_by(&mut *held))
        .await?;
    assert!(
        tokio::time::Instant::now() < start_by,
        "no renewal was waiting before the deadline"
    );
    driven
        .while_driving(tokio::time::sleep_until(
            start_by + Duration::from_millis(500),
        ))
        .await;
    held.commit().await?;
    let (report, _) = driven.end().await??;
    assert!(!hand.started(), "the work ran past its deadline");
    assert_eq!(report.expired, 1);
    assert_eq!(row(&db.pool, &operation).await?.0, "expired");
    Ok(())
}

/// Every renewal succeeds, each answered 2.5 s after it was sent: no answer
/// can start the work, and its deadline passes meanwhile.
#[tokio::test]
async fn late_successes_do_not_keep_an_overdue_start_from_expiring() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    sqlx::query(sql!("CREATE SEQUENCE renewals"))
        .execute(&db.pool)
        .await?;
    on_renewal(
        &db.pool,
        sql!(
            "CREATE FUNCTION hold_renewal() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
             IF current_setting('test.hold_renewal', true) = '1' THEN
             PERFORM nextval('renewals'); PERFORM pg_sleep(2.5); END IF; RETURN NULL; END $$"
        ),
    )
    .await?;
    let first = PublicOperationStore::new(held_replica(&db, 2).await?);
    let mut claim = claimed(&store, OperationKind::WakeSandbox, "sbx_always_late", SIX).await?;
    claim.1.claim_sent -= Duration::from_secs(3);
    let max_age = u32::try_from(DEFAULT_NATIVE_MAX_AGE.as_secs())?;
    claim.1.age_at_first_claim_secs = Some(max_age - 4);
    let start_by = claim.1.claim_answered + Duration::from_secs(4);
    let operation = claim.1.clone();
    let (hand, execution) = work();
    hand.finish(result(OperationState::Succeeded, None));
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven
        .while_driving(tokio::time::sleep(Duration::from_secs(3)))
        .await;
    let renewals: i64 = sqlx::query_scalar(sql!("SELECT last_value FROM renewals"))
        .fetch_one(&db.pool)
        .await?;
    assert!(
        renewals == 2 && tokio::time::Instant::now() < start_by,
        "no late answer before the deadline"
    );
    let (report, _) = tokio::time::timeout(Duration::from_secs(12), driven.end())
        .await
        .map_err(|_| "the start neither ran nor expired")???;
    assert!(!hand.started(), "the work ran past its deadline");
    assert_eq!(report.expired, 1);
    assert_eq!(row(&db.pool, &operation).await?.0, "expired");
    Ok(())
}

/// The deadline passes between the claim and the first drive, before any
/// renewal is due.
#[tokio::test]
async fn a_first_drive_past_the_deadline_does_not_start_the_work() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let mut claim = claimed(&store, OperationKind::WakeSandbox, "sbx_driven_late", SIX).await?;
    let max_age = u32::try_from(DEFAULT_NATIVE_MAX_AGE.as_secs())?;
    claim.1.age_at_first_claim_secs = Some(max_age - 1);
    claim.1.claim_answered -= Duration::from_secs(2);
    let operation = claim.1.clone();
    let (hand, execution) = work();
    hand.finish(result(OperationState::Succeeded, None));
    let (report, _) = Driven::new(store, claim, SIX, execution).end().await??;
    assert!(!hand.started(), "the work ran past its deadline");
    assert_eq!(report.expired, 1);
    assert_eq!(row(&db.pool, &operation).await?.0, "expired");
    Ok(())
}

/// Begun under an earlier claim, then taken over long past the age at which a
/// first start expires: it is not a first start, and runs.
#[tokio::test]
async fn work_begun_under_an_earlier_claim_does_not_expire() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let (_, operation) =
        claimed(&store, OperationKind::WakeSandbox, "sbx_begun_before", SIX).await?;
    sqlx::query(sql!(
        "UPDATE public_operations SET created_at = NOW() - INTERVAL '2 hours',
             claimed_at = NOW() - INTERVAL '1 hour'
         WHERE operation_id = $1"
    ))
    .bind(operation.id.as_uuid())
    .execute(&db.pool)
    .await?;
    let mut claim = claim_now(&store, OperationKind::WakeSandbox, SIX, true)
        .await?
        .ok_or("the stale claim is taken over")?;
    claim.1.claim_sent -= Duration::from_secs(3);
    let (hand, execution) = work();
    hand.finish(result(OperationState::Succeeded, None));
    let (report, _) = Driven::new(store, claim, SIX, execution).end().await??;
    assert!(hand.started(), "begun work was given up");
    assert_eq!(report.succeeded, 1);
    assert_eq!(row(&db.pool, &operation).await?.0, "succeeded");
    Ok(())
}

/// Work that has begun is stopped while three renewals are answered too late,
/// and takes its next step on the first answer in time.
#[tokio::test]
async fn begun_work_runs_on_once_at_the_first_answer_in_time() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    sqlx::query(sql!("CREATE SEQUENCE renewals"))
        .execute(&db.pool)
        .await?;
    // Each renewal waits for the lock of its own number.
    on_renewal(
        &db.pool,
        sql!(
            "CREATE FUNCTION hold_renewal() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
             IF current_setting('test.hold_renewal', true) = '1' THEN
             PERFORM pg_advisory_xact_lock_shared(7800 + nextval('renewals')); END IF;
             RETURN NULL; END $$"
        ),
    )
    .await?;
    let mut gate = db.pool.acquire().await?;
    for renewal in 1..=5_i64 {
        sqlx::query(sql!("SELECT pg_advisory_lock($1)"))
            .bind(7800 + renewal)
            .execute(&mut *gate)
            .await?;
    }
    let first = PublicOperationStore::new(held_replica(&db, 2).await?);
    let claim = claimed(&store, OperationKind::WakeSandbox, "sbx_late_then_ok", SIX).await?;
    let operation = claim.1.clone();
    let (hand, execution) = work();
    let mut driven = Driven::new(first, claim, SIX, execution);
    driven
        .while_driving(crate::test_support::wait_until_blocked_by(&mut *gate))
        .await?;
    assert!(hand.started());
    let (reply, mut step) = oneshot::channel();
    let mut reply = Some(reply);
    for renewal in 1..=3_i64 {
        // Longer than the 5 s for which an answer lets the work go on.
        driven
            .while_driving(tokio::time::sleep(Duration::from_millis(5_500)))
            .await;
        // The work is stopped by now: its next step is asked for, once.
        if let Some(reply) = reply.take() {
            hand.commands
                .send(Command::Probe(reply))
                .map_err(|_| "the work is gone")?;
        }
        sqlx::query(sql!("SELECT pg_advisory_unlock($1)"))
            .bind(7800 + renewal)
            .execute(&mut *gate)
            .await?;
        driven
            .while_driving(crate::test_support::wait_until_blocked_by(&mut *gate))
            .await?;
        assert!(step.try_recv().is_err(), "a late answer let the work go on");
    }
    // The fourth renewal is answered at once, and none after it.
    sqlx::query(sql!("SELECT pg_advisory_unlock($1)"))
        .bind(7804_i64)
        .execute(&mut *gate)
        .await?;
    driven
        .while_driving(tokio::time::timeout(Duration::from_secs(4), &mut step))
        .await
        .map_err(|_| "the work took no step on an answer in time")??;
    sqlx::query(sql!("SELECT pg_advisory_unlock($1)"))
        .bind(7805_i64)
        .execute(&mut *gate)
        .await?;
    hand.finish(result(OperationState::Succeeded, None));
    let (report, _) = driven.end().await??;
    assert_eq!(report.succeeded, 1);
    assert_eq!(completed_events(&db.pool, &operation).await?, 1);
    Ok(())
}

/// The renewal that an overdue start waits for is answered 2.5 s after it was
/// sent, past one renewal interval, and every later one fails.
#[tokio::test]
async fn work_does_not_start_on_a_renewal_sent_an_interval_ago() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let mut claim = claimed(&store, OperationKind::WakeSandbox, "sbx_old_answer", SIX).await?;
    claim.1.claim_sent -= Duration::from_secs(3);
    for statement in [
        sql!("CREATE SEQUENCE renewals"),
        sql!(
            "CREATE FUNCTION answer_first_late() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN
                 IF nextval('renewals') > 1 THEN RAISE EXCEPTION 'failed'; END IF;
                 PERFORM pg_sleep(2.5);
                 RETURN NULL;
             END $$"
        ),
        sql!(
            "CREATE TRIGGER answer_first_late BEFORE UPDATE OF claimed_at ON public_operations
             FOR EACH STATEMENT EXECUTE FUNCTION answer_first_late()"
        ),
    ] {
        sqlx::query(statement).execute(&db.pool).await?;
    }
    let (hand, execution) = work();
    hand.finish(result(OperationState::Succeeded, None));
    Driven::new(store, claim, SIX, execution).end().await??;
    assert!(!hand.started(), "the work started on an old renewal");
    Ok(())
}

/// The claim waits 2.1 s for a connection, and the operation is 1.5 s short of
/// its deadline when the claim takes it.
#[tokio::test]
async fn a_wait_for_the_claims_connection_does_not_bring_the_deadline_early() -> TestDbResult<()> {
    let db = pg_test_db_with_max_connections(8).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let id = create(&store, OperationKind::WakeSandbox, "sbx_slow_connection").await?;
    let pool = replica(&db, 1).await?;
    let claimant = PublicOperationStore::new(pool.clone());
    let held = pool.acquire().await?;
    let (claim, released) = tokio::join!(
        claim_now(&claimant, OperationKind::WakeSandbox, SIX, true),
        async {
            tokio::time::sleep(Duration::from_millis(2_100)).await;
            let aged = sqlx::query(sql!(
                "UPDATE public_operations SET created_at = clock_timestamp() - make_interval(secs => $2)
                 WHERE operation_id = $1"
            ))
            .bind(id.as_uuid())
            .bind(DEFAULT_NATIVE_MAX_AGE.as_secs_f64() - 1.5)
            .execute(&db.pool)
            .await;
            drop(held);
            aged
        }
    );
    released?;
    let claim = claim?.ok_or("the operation is claimable")?;
    let (hand, execution) = work();
    hand.finish(result(OperationState::Succeeded, None));
    let (report, _) = Driven::new(store, claim, SIX, execution).end().await??;
    assert_eq!((report.expired, report.succeeded), (0, 1));
    Ok(())
}
