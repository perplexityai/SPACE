use std::time::{Duration, Instant};

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_db_test_fixtures::try_pg_test_db_with_max_connections;
use pplx_space_guest_process::IdempotencyKey;
use pplx_space_postgres_pool::{Db, Executor as _};
use pplx_space_public_api::{
    OperationKind, OperationTargetType, PublicSandboxId, RequestFingerprint,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::*;
use crate::public_operations::{
    CreatePublicOperation, CreatePublicOperationIdempotency, CreatePublicOperationResult,
    HttpOperationMethod, OperationPathTemplate, PublicOperationStore, create_operation_tx,
};
use crate::test_support::wait_until_blocked_by;

#[test]
fn creates_lock_shared_well_under_a_limit_and_exclusively_near_it() {
    use LockMode::{Exclusive, Shared};
    for (held, limit, planned) in [
        // Within twice the minimum headroom, always exclusive.
        (0, 1, Ok(Exclusive)),
        (2, 3, Ok(Exclusive)),
        (3, 3, Err(())),
        (0, 128, Ok(Exclusive)),
        (0, 129, Ok(Shared)),
        // Larger limits keep a tenth of themselves as headroom.
        (799, 1000, Ok(Shared)),
        (800, 1000, Ok(Exclusive)),
        (999, 1000, Ok(Exclusive)),
        (1000, 1000, Err(())),
    ] {
        assert_eq!(plan_limit(held, limit), planned, "{held} held of {limit}");
    }
    for (held, mode, verdict) in [
        (999, Exclusive, Verdict::Admit),
        (1000, Exclusive, Verdict::Refuse),
        (899, Shared, Verdict::Admit),
        // A shared count that grew into the headroom cannot be decided.
        (900, Shared, Verdict::Contended),
        (999, Shared, Verdict::Contended),
        (1000, Shared, Verdict::Refuse),
    ] {
        assert_eq!(enforce_limit(held, 1000, mode), verdict, "{held} {mode:?}");
    }
}

/// The org limit counts every live sandbox of the org and its in-flight
/// creates, whoever owns them, so a federated caller cannot escape it by
/// arriving as a new subject; the subject limit counts the subject's own.
#[tokio::test]
async fn the_org_limit_counts_every_owner_and_a_subject_limit_its_own() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(2).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let org_id = seed_org(pool).await?;
    let local = seed_user(pool, org_id, None).await?;
    let subject_a = seed_user(pool, org_id, Some("subject-a")).await?;
    let subject_b = seed_user(pool, org_id, Some("subject-b")).await?;
    let new_subject = seed_user(pool, org_id, Some("subject-new")).await?;
    let other_org_id = seed_org(pool).await?;
    let other_org_user = seed_user(pool, other_org_id, None).await?;

    let materialized = SandboxId::new();
    for (owner, owner_org, sandbox_id, lifecycle) in [
        (local, org_id, materialized, "started"),
        (local, org_id, SandboxId::new(), "deleting"),
        (local, org_id, SandboxId::new(), "deleted"),
        (local, org_id, SandboxId::new(), "failed"),
        (local, org_id, SandboxId::new(), "quarantined"),
        (subject_a, org_id, SandboxId::new(), "started"),
        (subject_b, org_id, SandboxId::new(), "suspended"),
        (other_org_user, other_org_id, SandboxId::new(), "started"),
    ] {
        seed_sandbox(pool, sandbox_id, owner, owner_org, lifecycle).await?;
    }
    // A quarantined row the orphan reconciler left unplaced, with no node,
    // is not counted either.
    crate::test_support::seed_sandbox(
        pool,
        crate::test_support::SandboxSeed {
            lifecycle: pplx_space_sandbox_store::StoredSandboxLifecycle::Live(
                pplx_space_sandbox_model::SandboxLifecycle::Quarantined,
            ),
            ..started_k8s_sandbox(SandboxId::new(), local, org_id)
        },
    )
    .await?;
    let store = PublicOperationStore::new(pool.clone());
    // In flight past its row insert, so already counted by its row.
    record_create(&store, org_id, local, materialized).await?;
    // In flight while its row is terminal (a drain sweep failed it): it can
    // still retry and succeed, so it counts.
    let abandoned = SandboxId::new();
    seed_sandbox(pool, abandoned, local, org_id, "failed").await?;
    record_create(&store, org_id, local, abandoned).await?;
    // In flight before their row inserts.
    record_create(&store, org_id, local, SandboxId::new()).await?;
    record_create(&store, org_id, subject_a, SandboxId::new()).await?;
    for succeeded in [true, false] {
        let operation_id = record_create(&store, org_id, local, SandboxId::new()).await?;
        let finish = if succeeded {
            crate::test_support::Finish::Succeeded(serde_json::json!({}))
        } else {
            crate::test_support::Finish::Failed(
                pplx_space_public_operation_store::operations::TerminalError {
                    progress_message: "sandbox create failed",
                    code: "internal",
                    error: serde_json::json!({"message": "sandbox create failed"}),
                },
            )
        };
        crate::test_support::claim_and_finish(pool, operation_id, finish).await?;
    }

    // The org holds four live rows and three creates; subject A one of each.
    let subject = |user_id, limit| Some(SubjectSandboxQuota { user_id, limit });
    for (quota, expected) in [
        (
            org_quota(org_id, 7),
            SandboxQuotaOutcome::Refuse(SandboxQuotaRefusal::Org { limit: 7 }),
        ),
        (org_quota(org_id, 8), SandboxQuotaOutcome::Admit),
        (
            SandboxQuota {
                org_id,
                org_limit: Some(7),
                subject: subject(new_subject, 10),
            },
            SandboxQuotaOutcome::Refuse(SandboxQuotaRefusal::Org { limit: 7 }),
        ),
        (
            SandboxQuota {
                org_id,
                org_limit: None,
                subject: subject(subject_a, 2),
            },
            SandboxQuotaOutcome::Refuse(SandboxQuotaRefusal::Subject { limit: 2 }),
        ),
        (
            SandboxQuota {
                org_id,
                org_limit: Some(8),
                subject: subject(subject_a, 3),
            },
            SandboxQuotaOutcome::Admit,
        ),
        (
            SandboxQuota {
                org_id,
                org_limit: None,
                subject: subject(new_subject, 1),
            },
            SandboxQuotaOutcome::Admit,
        ),
    ] {
        let mut admission = begin(&store, org_id, "count").await?;
        assert_eq!(
            admission.admit_new_create(quota).await?,
            expected,
            "{quota:?}"
        );
        admission.finish().await?;
    }
    Ok(())
}

/// An in-flight create is matched to a live row only by the target its
/// public sandbox id spells, the text `PUBLIC_SANDBOX_ID_PREFIX || id::text`,
/// under either plan mode. Matched, it is counted once, by the row and as
/// the row's owner; any other target, including other spellings of the same
/// uuid, names no row and counts the create as its requester's, without
/// failing the count.
#[tokio::test]
async fn a_create_is_matched_to_its_row_only_by_its_public_sandbox_id() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(2).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let store = PublicOperationStore::new(pool.clone());
    let prefix = pplx_space_public_api::PUBLIC_SANDBOX_ID_PREFIX;
    let other_org_id = seed_org(pool).await?;
    let other_org_owner = seed_user(pool, other_org_id, None).await?;
    let row_ids = [(); 9].map(|()| SandboxId::new());
    let public_id = |row: usize| PublicSandboxId::from_uuid(row_ids[row].as_uuid()).to_string();
    let uuid_text = |row: usize| row_ids[row].as_uuid().hyphenated().to_string();
    let uppercase = format!("{prefix}{}", uuid_text(3).to_uppercase());
    let unhyphenated = format!("{prefix}{}", row_ids[4].as_uuid().simple());
    let other_prefix = format!("sbz_{}", uuid_text(6));
    // A hyphen moved one place left: five hex groups still, but not where a
    // uuid's text puts them, and not input `uuid` accepts.
    let mut misplaced = uuid_text(7);
    misplaced.remove(8);
    misplaced.insert(7, '-');
    let misplaced = format!("{prefix}{misplaced}");
    let not_a_uuid = format!("{prefix}not-a-sandbox-id");
    // Where the case's row is: live or non-terminal in the create's org, or
    // live in another org.
    #[derive(Clone, Copy)]
    enum Row {
        Started,
        Deleting,
        OtherOrg,
    }
    use Row::{Deleting, OtherOrg, Started};
    // (case, its row, target, where the row is, the create counted)
    let cases = [
        ("its public id", 0, public_id(0), Started, false),
        ("a non-terminal row", 1, public_id(1), Deleting, false),
        ("another org's row", 2, public_id(2), OtherOrg, true),
        ("uppercase hex", 3, uppercase, Started, true),
        ("no hyphens", 4, unhyphenated, Started, true),
        ("no prefix", 5, uuid_text(5), Started, true),
        ("another prefix", 6, other_prefix, Started, true),
        ("a misplaced hyphen", 7, misplaced, Started, true),
        ("not a uuid", 8, not_a_uuid, Started, true),
    ];
    for (case, row, target, placement, counted) in cases {
        let org_id = seed_org(pool).await?;
        let owner = seed_user(pool, org_id, None).await?;
        let requester = seed_user(pool, org_id, Some("requester")).await?;
        let (row_owner, row_org, lifecycle) = match placement {
            Started => (owner, org_id, "started"),
            Deleting => (owner, org_id, "deleting"),
            OtherOrg => (other_org_owner, other_org_id, "started"),
        };
        seed_sandbox(pool, row_ids[row], row_owner, row_org, lifecycle).await?;
        match store
            .create_operation(native_create(org_id, requester, &target, None))
            .await?
        {
            CreatePublicOperationResult::Created(_) => {}
            other => return Err(format!("create was not recorded: {other:?}").into()),
        }
        let row_counted = !matches!(placement, OtherOrg);
        let expected = (
            i64::from(row_counted) + i64::from(counted),
            i64::from(counted),
        );
        for plan_cache_mode in ["force_custom_plan", "force_generic_plan"] {
            let mut tx = Db::from(pool.clone()).begin().await?;
            let set_mode = format!("SET LOCAL plan_cache_mode = {plan_cache_mode}");
            sqlx::query(sqlx::AssertSqlSafe(sql!(set_mode.as_str())))
                .execute((&mut tx).into_sqlx())
                .await?;
            let held = sandboxes_held_tx(&mut tx, org_id, Some(requester)).await?;
            tx.rollback().await?;
            assert_eq!(
                (held.org, held.subject),
                expected,
                "a create targeting {case}, {plan_cache_mode}"
            );
        }
    }
    Ok(())
}

/// A create near either limit takes that limit's lock exclusively: it waits
/// for a racing create holding the lock and, once that one commits, counts
/// it.
#[tokio::test]
async fn an_exclusive_create_waits_for_a_racing_create_and_counts_it() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let store = PublicOperationStore::new(db.pool.clone());
    for per_subject in [false, true] {
        let org_id = seed_org(&db.pool).await?;
        let actor_id = seed_user(&db.pool, org_id, Some("racing-subject")).await?;
        let (lock_id, seed, quota, refusal) = if per_subject {
            (
                actor_id.as_uuid(),
                SUBJECT_LOCK_SEED,
                SandboxQuota {
                    org_id,
                    org_limit: None,
                    subject: Some(SubjectSandboxQuota {
                        user_id: actor_id,
                        limit: 1,
                    }),
                },
                SandboxQuotaRefusal::Subject { limit: 1 },
            )
        } else {
            (
                org_id.as_uuid(),
                ORG_LOCK_SEED,
                org_quota(org_id, 1),
                SandboxQuotaRefusal::Org { limit: 1 },
            )
        };

        let mut racing = Db::from(db.pool.clone()).begin().await?;
        lock_tx(&mut racing, lock_id, seed, LockMode::Exclusive).await?;
        let racing_target = PublicSandboxId::new().to_string();
        let (_created, _superseded) = create_operation_tx(
            &mut racing,
            native_create(org_id, actor_id, &racing_target, None),
        )
        .await?;

        let mut waiting = begin(&store, org_id, "exclusive-waiting").await?;
        let plan = planned(&mut waiting, quota).await?;
        let waiting = tokio::spawn(async move {
            let outcome = waiting.enforce_sandbox_quota(plan).await;
            waiting.finish().await.map(|()| outcome)
        });
        wait_until_blocked_by(&mut racing).await?;

        racing.commit().await?;
        assert_eq!(
            waiting.await???,
            SandboxQuotaOutcome::Refuse(refusal),
            "per subject: {per_subject}"
        );
    }
    Ok(())
}

/// A create well under the limit holds the lock shared through its commit,
/// so a create near the limit waits for it and counts it. Counting only
/// committed creates without that wait would admit the near one too and put
/// the org over its limit.
#[tokio::test]
async fn a_near_limit_create_waits_for_in_flight_shared_creates() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, org_id, None).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    // The smallest limit a create can plan under the shared lock (it must
    // be over twice the minimum headroom), so the race needs few rows.
    let limit = u32::try_from(2 * MIN_LOCK_HEADROOM + 1)?;
    let quota = org_quota(org_id, limit);

    // Well under the limit: admitted under the shared lock, not yet recorded.
    let mut shared = begin(&store, org_id, "shared-in-flight").await?;
    assert_eq!(
        shared.admit_new_create(quota).await?,
        SandboxQuotaOutcome::Admit
    );
    // Others fill the org to one under its limit.
    seed_sandboxes(&db.pool, org_id, actor_id, i32::try_from(limit - 1)?).await?;

    let mut near = begin(&store, org_id, "near-limit").await?;
    let plan = planned(&mut near, quota).await?;
    let near = tokio::spawn(async move {
        let outcome = near.enforce_sandbox_quota(plan).await;
        near.finish().await.map(|()| outcome)
    });
    wait_until_blocked_by(&mut shared.tx).await?;

    let target_id = PublicSandboxId::new().to_string();
    let key = IdempotencyKey::parse("shared-in-flight")?;
    let fingerprint = fingerprint();
    let recorded = shared
        .create(native_create(
            org_id,
            actor_id,
            &target_id,
            Some(idempotency(&key, &fingerprint)),
        ))
        .await?;
    assert!(matches!(recorded, CreatePublicOperationResult::Created(_)));
    assert_eq!(
        near.await???,
        SandboxQuotaOutcome::Refuse(SandboxQuotaRefusal::Org { limit })
    );
    Ok(())
}

/// A create that planned a shared lock but counts near the limit once it has
/// it (the count grew while it waited) is not admitted on that count.
#[tokio::test]
async fn a_shared_count_that_moved_near_the_limit_is_contended() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, org_id, None).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    // The smallest limit a create can plan under the shared lock (it must
    // be over twice the minimum headroom), so the race needs few rows.
    let limit = u32::try_from(2 * MIN_LOCK_HEADROOM + 1)?;
    let quota = org_quota(org_id, limit);

    let mut shared = begin(&store, org_id, "planned-shared").await?;
    let plan = planned(&mut shared, quota).await?;

    let mut racing = Db::from(db.pool.clone()).begin().await?;
    lock_tx(
        &mut racing,
        org_id.as_uuid(),
        ORG_LOCK_SEED,
        LockMode::Exclusive,
    )
    .await?;
    for _ in 1..limit {
        crate::test_support::seed_sandbox_in(
            &mut racing,
            started_k8s_sandbox(SandboxId::new(), actor_id, org_id),
        )
        .await?;
    }

    let shared = tokio::spawn(async move {
        let outcome = shared.enforce_sandbox_quota(plan).await;
        shared.finish().await.map(|()| outcome)
    });
    wait_until_blocked_by(&mut racing).await?;
    racing.commit().await?;
    assert_eq!(shared.await???, SandboxQuotaOutcome::Contended);
    Ok(())
}

/// Creates well under the limit do not wait for one another, and a create
/// at the limit is refused without taking a lock at all.
#[tokio::test]
async fn shared_creates_do_not_wait_for_each_other_and_refusals_take_no_lock() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let actor_id = seed_user(&db.pool, org_id, None).await?;
    seed_sandboxes(&db.pool, org_id, actor_id, 2).await?;
    let store = PublicOperationStore::new(db.pool.clone());

    for (held_mode, limit, expected) in [
        (LockMode::Shared, 1000, Ok(SandboxQuotaOutcome::Admit)),
        (
            LockMode::Exclusive,
            2,
            Err(SandboxQuotaRefusal::Org { limit: 2 }),
        ),
    ] {
        let mut holder = Db::from(db.pool.clone()).begin().await?;
        lock_tx(&mut holder, org_id.as_uuid(), ORG_LOCK_SEED, held_mode).await?;
        let quota = org_quota(org_id, limit);
        let check = async {
            let mut admission = begin(&store, org_id, "no-wait").await?;
            let outcome = match admission.plan_sandbox_quota(quota).await? {
                Ok(plan) => Ok(admission.enforce_sandbox_quota(plan).await?),
                Err(refusal) => Err(refusal),
            };
            admission.finish().await?;
            TestResult::Ok(outcome)
        };
        let outcome = tokio::time::timeout(Duration::from_secs(2), check)
            .await
            .map_err(|_| format!("limit {limit}: the create waited on the quota lock"))??;
        assert_eq!(outcome, expected, "limit {limit}");
        holder.rollback().await?;
    }
    Ok(())
}

/// A create waiting for its quota lock gives up after
/// [`QUOTA_LOCK_TIMEOUT`], or sooner under a shorter `statement_timeout` or
/// `lock_timeout`, as contended rather than holding its connection until the
/// holder commits.
/// The bound covers the lock statements only: the rest of an admitted
/// create's transaction keeps the session's own `lock_timeout`.
#[tokio::test]
async fn a_long_quota_lock_wait_ends_contended() -> TestResult {
    // The bound under test, set on each waiting admission: a fifth of
    // `QUOTA_LOCK_TIMEOUT`, and eight times the shorter bounds below, whose
    // waits so end well inside half of it.
    const BOUND: Duration = Duration::from_millis(400);
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let org_id = seed_org(&db.pool).await?;
    let store = PublicOperationStore::new(db.pool.clone());
    let quota = org_quota(org_id, 1);
    let bounded = async |key| {
        let mut admission = begin(&store, org_id, key).await?;
        admission.quota_lock_timeout = BOUND;
        TestResult::Ok(admission)
    };

    let mut holder = Db::from(db.pool.clone()).begin().await?;
    lock_tx(
        &mut holder,
        org_id.as_uuid(),
        ORG_LOCK_SEED,
        LockMode::Exclusive,
    )
    .await?;

    let mut waiting = bounded("lock-timeout").await?;
    let started = Instant::now();
    let outcome = tokio::time::timeout(3 * BOUND, waiting.admit_new_create(quota))
        .await
        .map_err(|_| "the lock wait was not bounded")??;
    assert_eq!(outcome, SandboxQuotaOutcome::Contended);
    assert!(started.elapsed() >= BOUND);
    drop(waiting);

    let mut waiting = bounded("statement-timeout").await?;
    sqlx::query(sql!("SET LOCAL statement_timeout = '50ms'"))
        .execute((&mut waiting.tx).into_sqlx())
        .await?;
    let outcome = tokio::time::timeout(BOUND / 2, waiting.admit_new_create(quota))
        .await
        .map_err(|_| "the statement timeout did not end the wait")??;
    assert_eq!(outcome, SandboxQuotaOutcome::Contended);
    drop(waiting);

    // A shorter bound already in force is kept, not raised.
    let mut waiting = bounded("shorter-lock-timeout").await?;
    sqlx::query(sql!("SET LOCAL lock_timeout = '50ms'"))
        .execute((&mut waiting.tx).into_sqlx())
        .await?;
    let outcome = tokio::time::timeout(BOUND / 2, waiting.admit_new_create(quota))
        .await
        .map_err(|_| "the shorter lock timeout was raised")??;
    assert_eq!(outcome, SandboxQuotaOutcome::Contended);
    drop(waiting);
    holder.rollback().await?;

    let mut admitted = begin(&store, org_id, "admitted").await?;
    let show = sql!("SHOW lock_timeout");
    let session_default: String = sqlx::query_scalar(show)
        .fetch_one((&mut admitted.tx).into_sqlx())
        .await?;
    assert_eq!(
        admitted.admit_new_create(quota).await?,
        SandboxQuotaOutcome::Admit
    );
    let after: String = sqlx::query_scalar(show)
        .fetch_one((&mut admitted.tx).into_sqlx())
        .await?;
    assert_eq!(after, session_default);
    drop(admitted);

    // A bound the caller set earlier in the transaction, longer or shorter
    // than ours, is back in force once the locks are held.
    for earlier in ["7s", "100ms"] {
        let mut admitted = begin(&store, org_id, "earlier-lock-timeout").await?;
        sqlx::query(sql!("SELECT set_config('lock_timeout', $1, TRUE)"))
            .bind(earlier)
            .execute((&mut admitted.tx).into_sqlx())
            .await?;
        assert_eq!(
            admitted.admit_new_create(quota).await?,
            SandboxQuotaOutcome::Admit
        );
        let after: String = sqlx::query_scalar(show)
            .fetch_one((&mut admitted.tx).into_sqlx())
            .await?;
        assert_eq!(after, earlier);
    }
    Ok(())
}

fn org_quota(org_id: OrgId, limit: u32) -> SandboxQuota {
    SandboxQuota {
        org_id,
        org_limit: Some(limit),
        subject: None,
    }
}

async fn planned(
    admission: &mut PublicOperationAdmission,
    quota: SandboxQuota,
) -> TestResult<SandboxQuotaPlan> {
    admission
        .plan_sandbox_quota(quota)
        .await?
        .map_err(|refusal| format!("refused at the lock-free count: {refusal:?}").into())
}

async fn begin(
    store: &PublicOperationStore,
    org_id: OrgId,
    key: &str,
) -> TestResult<PublicOperationAdmission> {
    let key = IdempotencyKey::parse(key)?;
    let fingerprint = fingerprint();
    Ok(store
        .begin_operation_admission(org_id, ApiProduct::Native, &idempotency(&key, &fingerprint))
        .await?)
}

fn fingerprint() -> RequestFingerprint {
    RequestFingerprint::parse("d".repeat(64)).expect("valid fingerprint")
}

fn idempotency<'a>(
    key: &'a IdempotencyKey,
    fingerprint: &'a RequestFingerprint,
) -> CreatePublicOperationIdempotency<'a> {
    CreatePublicOperationIdempotency {
        method: HttpOperationMethod::Post,
        path_template: OperationPathTemplate::new("/sandboxes"),
        key,
        request_fingerprint: fingerprint,
    }
}

fn native_create<'a>(
    org_id: OrgId,
    actor_id: UserId,
    target_id: &'a str,
    idempotency: Option<CreatePublicOperationIdempotency<'a>>,
) -> CreatePublicOperation<'a> {
    CreatePublicOperation {
        org_id,
        actor_user_id: Some(actor_id),
        api_product: ApiProduct::Native,
        kind: OperationKind::CreateSandbox,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some(target_id),
        payload_json: serde_json::json!({}),
        idempotency,
        traceparent: None,
    }
}

async fn record_create(
    store: &PublicOperationStore,
    org_id: OrgId,
    actor_id: UserId,
    target: SandboxId,
) -> TestResult<pplx_space_public_api::OperationId> {
    let target_id = PublicSandboxId::from_uuid(target.as_uuid()).to_string();
    match store
        .create_operation(native_create(org_id, actor_id, &target_id, None))
        .await?
    {
        CreatePublicOperationResult::Created(operation_id) => Ok(operation_id),
        other => Err(format!("create was not recorded: {other:?}").into()),
    }
}

async fn seed_org(pool: &PgPool) -> TestResult<OrgId> {
    let id = OrgId::new();
    let name = format!("quota-{id}");
    crate::test_support::create_organization(pool, id, &name, &name).await?;
    Ok(id)
}

/// A local user, or a federated-identity one for `subject`.
async fn seed_user(pool: &PgPool, org_id: OrgId, subject: Option<&str>) -> TestResult<UserId> {
    let id = UserId::new();
    let email = format!("{id}@example.test");
    let Some(subject) = subject else {
        crate::test_support::create_member(pool, id, org_id, &email, "hash", "Quota User").await?;
        return Ok(id);
    };
    let user = pplx_space_accounts_store::users::upsert_federated_user(
        pool,
        pplx_space_accounts_store::FederatedUser {
            proposed_id: id,
            proposed_email: &email,
            display_name: "Quota User",
            org_id,
            upstream_issuer: "example-issuer",
            upstream_subject_id: subject,
        },
    )
    .await?;
    if user.id != id {
        return Err(format!("subject {subject} already maps to user {:?}", user.id).into());
    }
    Ok(user.id)
}

/// A started Kubernetes sandbox of `user_id`.
fn started_k8s_sandbox(
    id: SandboxId,
    user_id: UserId,
    org_id: OrgId,
) -> crate::test_support::SandboxSeed<'static> {
    crate::test_support::SandboxSeed {
        managed_by: pplx_space_node_model::SubstrateKind::Kubernetes,
        ..crate::test_support::SandboxSeed::new(
            id,
            user_id,
            org_id,
            pplx_space_sandbox_model::SandboxLifecycle::Started,
        )
    }
}

/// A Kubernetes sandbox left `lifecycle`. A quarantine hold is its node's
/// report, so that row is seeded on a node, and only a Direct row is
/// tombstoned (the count reads neither the substrate nor the placement).
async fn seed_sandbox(
    pool: &PgPool,
    id: SandboxId,
    user_id: UserId,
    org_id: OrgId,
    lifecycle: &str,
) -> TestResult {
    use pplx_space_sandbox_store::StoredSandboxLifecycle;

    let lifecycle: StoredSandboxLifecycle = lifecycle.parse()?;
    let reported_by_node = lifecycle
        == StoredSandboxLifecycle::Live(pplx_space_sandbox_model::SandboxLifecycle::Quarantined);
    crate::test_support::seed_sandbox(
        pool,
        crate::test_support::SandboxSeed {
            managed_by: if lifecycle == StoredSandboxLifecycle::Deleted {
                pplx_space_node_model::SubstrateKind::Space
            } else {
                pplx_space_node_model::SubstrateKind::Kubernetes
            },
            lifecycle,
            placement: if reported_by_node {
                crate::test_support::SeedPlacement::OnNode(Some(pplx_space_accounts::NodeId::new()))
            } else {
                crate::test_support::SeedPlacement::Unplaced
            },
            ..started_k8s_sandbox(id, user_id, org_id)
        },
    )
    .await?;
    Ok(())
}

/// `count` started Kubernetes sandboxes of `user_id`, in one transaction.
async fn seed_sandboxes(pool: &PgPool, org_id: OrgId, user_id: UserId, count: i32) -> TestResult {
    let mut tx = pool.begin().await?;
    for _ in 0..count {
        crate::test_support::seed_sandbox_in(
            &mut *tx,
            started_k8s_sandbox(SandboxId::new(), user_id, org_id),
        )
        .await?;
    }
    tx.commit().await?;
    Ok(())
}
