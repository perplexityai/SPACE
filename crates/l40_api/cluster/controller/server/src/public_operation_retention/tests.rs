use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use pplx_space_accounts::OrgId;
use pplx_space_metrics_emit::test_capture::{
    CapturedCounter, capture_counters_guard, capture_values_guard,
};
use pplx_space_public_api::{OperationId, OperationKind, OperationTargetType};
use pplx_space_public_operation_engine::public_operations::{
    ApiProduct, CreatePublicOperation, CreatePublicOperationResult,
};
use pplx_space_public_operation_test_fixtures::aged;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::*;

/// How the fake answers one rule's scrub.
#[derive(Clone, Copy, Debug)]
enum Scrub {
    Scrubbed(u64),
    TimedOut,
    Failed,
}

#[derive(Clone, Default)]
struct FakeSink {
    requests: Arc<Mutex<Vec<PublicOperationGcRequest>>>,
    reports: Arc<Mutex<Vec<Result<PublicOperationGcReport, ()>>>>,
    /// Each scrub request's rules, by kind.
    scrub_requests: Arc<Mutex<Vec<Vec<OperationKind>>>>,
    /// Each kind's answers in turn; past them, a scrub of nothing.
    scrubs: Arc<Mutex<HashMap<OperationKind, VecDeque<Scrub>>>>,
    cancel_after_first: Option<CancellationToken>,
}

impl FakeSink {
    fn push_report(&self, report: PublicOperationGcReport) {
        self.reports.lock().unwrap().push(Ok(report));
    }

    fn push_failure(&self) {
        self.reports.lock().unwrap().push(Err(()));
    }

    fn script_scrubs(&self, kind: OperationKind, scrubs: impl IntoIterator<Item = Scrub>) {
        self.scrubs
            .lock()
            .unwrap()
            .entry(kind)
            .or_default()
            .extend(scrubs);
    }

    fn requests(&self) -> Vec<PublicOperationGcRequest> {
        self.requests.lock().unwrap().clone()
    }

    fn scrub_requests(&self) -> Vec<Vec<OperationKind>> {
        self.scrub_requests.lock().unwrap().clone()
    }
}

impl RetentionSink for FakeSink {
    async fn gc_expired(
        &self,
        request: PublicOperationGcRequest,
    ) -> Result<PublicOperationGcReport, PublicOperationStoreError> {
        self.requests.lock().unwrap().push(request);
        if let Some(token) = &self.cancel_after_first {
            token.cancel();
        }
        match self.reports.lock().unwrap().pop() {
            Some(Ok(report)) => Ok(report),
            Some(Err(())) => Err(PublicOperationStoreError::InvalidStoredForkResult),
            None => Ok(PublicOperationGcReport::default()),
        }
    }

    async fn scrub_finished_payloads(
        &self,
        request: PublicOperationPayloadScrubRequest<'_>,
    ) -> Vec<PublicOperationPayloadScrubReport> {
        self.scrub_requests
            .lock()
            .unwrap()
            .push(request.rules.iter().map(|rule| rule.kind).collect());
        let mut scripted = self.scrubs.lock().unwrap();
        request
            .rules
            .iter()
            .map(|rule| {
                let scrub = scripted
                    .get_mut(&rule.kind)
                    .and_then(VecDeque::pop_front)
                    .unwrap_or(Scrub::Scrubbed(0));
                PublicOperationPayloadScrubReport {
                    rule: *rule,
                    outcome: match scrub {
                        Scrub::Scrubbed(scrubbed) => {
                            PublicOperationPayloadScrubOutcome::Scrubbed(scrubbed)
                        }
                        Scrub::TimedOut => PublicOperationPayloadScrubOutcome::TimedOut,
                        Scrub::Failed => PublicOperationPayloadScrubOutcome::Failed(
                            PublicOperationStoreError::InvalidStoredForkResult,
                        ),
                    },
                }
            })
            .collect()
    }
}

fn config(max_records_per_batch: u32, max_batches_per_tick: u32) -> ReconcilerConfig {
    ReconcilerConfig {
        tick: Duration::from_secs(60),
        max_records_per_batch,
        max_batches_per_tick,
        payload_scrub_max_records: 10,
        payload_scrub_max_batches_per_tick: 2,
        payload_scrub_statement_timeout: Duration::from_secs(1),
    }
}

fn batch(operations_deleted: u64, idempotency_records_deleted: u64) -> PublicOperationGcReport {
    PublicOperationGcReport {
        operations_deleted,
        idempotency_records_deleted,
    }
}

fn counter(name: &str, value: u64, tags: &[&str]) -> CapturedCounter {
    CapturedCounter {
        name: name.to_string(),
        value,
        tags: tags.iter().map(ToString::to_string).collect(),
    }
}

const FORK: OperationKind = OperationKind::ForkSandbox;
const CREATE: OperationKind = OperationKind::CreateSandbox;

#[tokio::test]
async fn tick_uses_configured_batch_and_reports_counts() {
    let sink = FakeSink::default();
    sink.push_report(batch(3, 5));
    let reconciler = Reconciler::new(config(42, 20), sink.clone());

    let report = reconciler.tick().await.expect("tick should succeed");

    assert_eq!(
        sink.requests(),
        vec![PublicOperationGcRequest { max_records: 42 }]
    );
    assert_eq!(
        report,
        TickReport {
            operations_deleted: 3,
            idempotency_records_deleted: 5,
        }
    );
}

/// A full batch means more may be expired, so the tick runs another, until
/// one comes back short; either kind of record filling its batch counts.
#[tokio::test]
async fn tick_keeps_deleting_while_batches_come_back_full() {
    let sink = FakeSink::default();
    // Reports are popped from the end: full idempotency, full operations,
    // then a short batch.
    for report in [batch(1, 2), batch(10, 3), batch(0, 10)] {
        sink.push_report(report);
    }
    let reconciler = Reconciler::new(config(10, 20), sink.clone());

    let report = reconciler.tick().await.expect("tick should succeed");

    assert_eq!(sink.requests().len(), 3);
    assert_eq!(
        report,
        TickReport {
            operations_deleted: 11,
            idempotency_records_deleted: 15,
        }
    );
}

/// However far behind retention is, one tick runs at most its budget of
/// batches, of deletes and of each rule's scrubs, and leaves the rest for
/// the next.
#[tokio::test]
async fn tick_stops_at_its_batch_budget() {
    let sink = FakeSink::default();
    for _ in 0..5 {
        sink.push_report(batch(0, 10));
    }
    sink.script_scrubs(FORK, [Scrub::Scrubbed(10); 5]);
    let reconciler = Reconciler::new(config(10, 3), sink.clone());

    let report = reconciler.tick().await.expect("tick should succeed");

    assert_eq!(sink.requests().len(), 3);
    assert_eq!(report.idempotency_records_deleted, 30);
    assert_eq!(sink.scrub_requests().len(), 2);
}

/// When shutdown is requested during a full batch, the tick finishes that
/// batch, reports it, and starts neither another nor a scrub.
#[tokio::test]
async fn tick_stops_between_batches_on_shutdown() {
    let shutdown = CancellationToken::new();
    let sink = FakeSink {
        cancel_after_first: Some(shutdown.clone()),
        ..FakeSink::default()
    };
    for _ in 0..5 {
        sink.push_report(batch(0, 10));
    }
    let reconciler = Reconciler::new(config(10, 20), sink.clone());

    let report = reconciler
        .tick_until(&shutdown)
        .await
        .expect("tick should succeed");

    assert_eq!(sink.requests().len(), 1);
    assert_eq!(report.idempotency_records_deleted, 10);
    assert!(sink.scrub_requests().is_empty());
}

/// A rule scrubs again while its batches come back full. One that times out
/// is left for the next tick, without holding back the others.
#[tokio::test]
async fn tick_scrubs_full_rules_again_and_leaves_timed_out_ones() {
    let sink = FakeSink::default();
    sink.script_scrubs(
        FORK,
        [Scrub::Scrubbed(10), Scrub::Scrubbed(10), Scrub::Scrubbed(4)],
    );
    sink.script_scrubs(CREATE, [Scrub::TimedOut]);
    let reconciler = Reconciler::new(
        ReconcilerConfig {
            payload_scrub_max_batches_per_tick: 20,
            ..config(10, 20)
        },
        sink.clone(),
    );

    reconciler.tick().await.expect("tick should succeed");

    assert_eq!(
        sink.scrub_requests(),
        vec![vec![FORK, CREATE], vec![FORK], vec![FORK]]
    );
}

/// Failed deletes fail the tick, after the scrubs have still run.
#[tokio::test]
async fn tick_scrubs_when_its_deletes_fail() {
    let sink = FakeSink::default();
    sink.push_failure();
    let reconciler = Reconciler::new(config(10, 20), sink.clone());

    let counters = capture_counters_guard();
    let result = reconciler.tick().await;
    let counters = counters.finish();

    result.expect_err("failed deletes fail the tick");
    assert_eq!(sink.scrub_requests(), vec![vec![FORK, CREATE]]);
    assert!(
        counters.contains(&counter(
            "operations.retention.runs",
            1,
            &["outcome:failed"]
        )),
        "{counters:?}"
    );
}

/// Scrubs that time out or fail neither fail the tick nor stop its deletes,
/// and the run, its deletes and each scrub's outcome are counted.
#[tokio::test]
async fn tick_deletes_and_counts_when_payload_scrubs_fail() {
    let sink = FakeSink::default();
    sink.push_report(batch(3, 5));
    sink.script_scrubs(FORK, [Scrub::TimedOut]);
    sink.script_scrubs(CREATE, [Scrub::Failed]);
    let reconciler = Reconciler::new(config(10, 20), sink.clone());

    let counters = capture_counters_guard();
    let values = capture_values_guard();
    let report = reconciler.tick().await.expect("tick should succeed");
    let values = values.finish();
    let counters = counters.finish();

    assert_eq!(
        report,
        TickReport {
            operations_deleted: 3,
            idempotency_records_deleted: 5,
        }
    );
    assert_eq!(
        counters,
        vec![
            counter(
                "operations.retention.scrub_batches",
                1,
                &["kind:fork_sandbox", "outcome:timeout"],
            ),
            counter("operations.retention.scrubbed", 0, &["kind:fork_sandbox"]),
            counter(
                "operations.retention.scrub_batches",
                1,
                &["kind:create_sandbox", "outcome:error"],
            ),
            counter("operations.retention.scrubbed", 0, &["kind:create_sandbox"]),
            counter("operations.retention.runs", 1, &["outcome:ok"]),
            counter("operations.retention.deleted", 3, &["table:operations"]),
            counter(
                "operations.retention.deleted",
                5,
                &["table:idempotency_records"],
            ),
        ]
    );
    let durations: Vec<_> = values
        .iter()
        .filter(|value| value.name == "operations.retention.duration_ms")
        .map(|value| value.tags.clone())
        .collect();
    assert_eq!(durations, vec![vec!["outcome:ok".to_string()]]);
}

/// Against Postgres: a payload scrub the database refuses leaves the tick's
/// deletes committed, the next rule still scrubs, and the tick succeeds.
#[tokio::test]
async fn a_refused_payload_scrub_does_not_roll_back_retention() -> TestResult {
    let Some(db) = pplx_space_db_test_fixtures::try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = OrgId::from_uuid(seed_org(&db.pool).await?);
    let store = PublicOperationStore::new(db.pool.clone());
    let expired = finished_operation(
        &store,
        &db.pool,
        org_id,
        OperationKind::WakeSandbox,
        serde_json::json!({}),
    )
    .await?;
    aged::operation_retention_ended(&db.pool, expired).await?;
    let fork = finished_operation(
        &store,
        &db.pool,
        org_id,
        FORK,
        serde_json::json!({
            "payload": {"federated_create": {"service_grant_base64": "sensitive"}}
        }),
    )
    .await?;
    sqlx::query(sql!(
        "CREATE FUNCTION refuse_fork_scrub_for_test()
         RETURNS trigger
         LANGUAGE plpgsql
         AS $$
         BEGIN
             RAISE EXCEPTION 'fork scrub refused for test';
         END;
         $$"
    ))
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER refuse_fork_scrub_for_test
         BEFORE UPDATE ON public_operations
         FOR EACH ROW
         WHEN (NEW.kind = 'fork_sandbox')
         EXECUTE FUNCTION refuse_fork_scrub_for_test()"
    ))
    .execute(&db.pool)
    .await?;
    let reconciler = Reconciler::new(config(10, 20), store.clone());

    let counters = capture_counters_guard();
    let report = reconciler.tick().await?;
    let counters = counters.finish();

    assert_eq!(report.operations_deleted, 1);
    assert_eq!(stored_payload(&db.pool, expired).await?, None);
    assert_eq!(
        stored_payload(&db.pool, fork).await?,
        Some(serde_json::json!({
            "payload": {"federated_create": {"service_grant_base64": "sensitive"}}
        })),
        "the refused scrub changed nothing, so the next one selects the row again"
    );
    for expected in [
        counter(
            "operations.retention.scrub_batches",
            1,
            &["kind:fork_sandbox", "outcome:error"],
        ),
        counter(
            "operations.retention.scrub_batches",
            1,
            &["kind:create_sandbox", "outcome:ok"],
        ),
        counter("operations.retention.runs", 1, &["outcome:ok"]),
        counter("operations.retention.deleted", 1, &["table:operations"]),
    ] {
        assert!(counters.contains(&expected), "{expected:?} in {counters:?}");
    }
    Ok(())
}

async fn finished_operation(
    store: &PublicOperationStore,
    pool: &PgPool,
    org_id: OrgId,
    kind: OperationKind,
    payload_json: serde_json::Value,
) -> TestResult<OperationId> {
    use pplx_space_public_operation_store::operations;

    let target_id = format!("sbx_retention_{}", kind.as_str());
    let CreatePublicOperationResult::Created(operation_id) = store
        .create_operation(CreatePublicOperation {
            org_id,
            actor_user_id: None,
            api_product: ApiProduct::Native,
            kind,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&target_id),
            payload_json,
            idempotency: None,
            traceparent: None,
        })
        .await?
    else {
        return Err("the operation was not created".into());
    };
    let claim_token = format!("test-retention-{operation_id}");
    operations::claim_created(&mut *pool.acquire().await?, operation_id, &claim_token).await?;
    if !operations::complete_claimed(
        pool,
        operation_id,
        &claim_token,
        "operation completed",
        serde_json::json!({}),
    )
    .await?
    {
        return Err("the operation lost its claim".into());
    }
    Ok(operation_id)
}

async fn stored_payload(
    pool: &PgPool,
    operation_id: OperationId,
) -> TestResult<Option<serde_json::Value>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT payload_json FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .fetch_optional(pool)
    .await?)
}

async fn seed_org(pool: &PgPool) -> Result<uuid::Uuid, sqlx::Error> {
    let id = uuid::Uuid::now_v7();
    pplx_space_accounts_store::organizations::create_organization(
        pool,
        pplx_space_accounts_store::NewOrganization {
            id: OrgId::from_uuid(id),
            name: format!("Org {id}"),
            slug: format!("org-{}", id.simple()),
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?;
    Ok(id)
}
