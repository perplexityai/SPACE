//! `public_sandbox_bindings`: what a key holds once a create and a release
//! have both reached it, in either order and with either one still
//! uncommitted when the other arrives.

use std::time::{Duration, Instant};

use pplx_space_db_test_fixtures::{pg_test_db, pg_test_db_with_max_connections};
use pplx_space_public_api::{OperationId, OperationKind, PublicSandboxId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use tokio::task::JoinHandle;

use super::{insert_queued, seed_org};
use crate::bindings::{self, BoundCreate, NewBoundCreate, SandboxBinding};

const KEY: &str = "client-sandbox-1";
const FINGERPRINT: &str = "request-a";
/// One connection each for the open transaction, the writer waiting behind
/// it and the query that watches for the wait.
const RACE_CONNECTIONS: u32 = 3;

/// A queued create of a new sandbox, to bind a key to.
async fn queued_create(pool: &PgPool) -> TestResult<(OperationId, PublicSandboxId)> {
    let sandbox_id = PublicSandboxId::new();
    let operation_id =
        insert_queued(pool, OperationKind::CreateSandbox, &sandbox_id.to_string()).await?;
    Ok((operation_id, sandbox_id))
}

fn binding_of(
    key: &str,
    (operation_id, sandbox_id): (OperationId, PublicSandboxId),
) -> TestResult<NewBoundCreate<'_>> {
    Ok(NewBoundCreate {
        org_id: seed_org()?,
        binding_key: key,
        request_fingerprint: FINGERPRINT,
        operation_id,
        sandbox_id,
    })
}

fn held(
    (operation_id, sandbox_id): (OperationId, PublicSandboxId),
    released: bool,
) -> SandboxBinding {
    SandboxBinding {
        create: Some(BoundCreate {
            sandbox_id,
            request_fingerprint: FINGERPRINT.to_owned(),
            operation_id,
        }),
        released,
    }
}

/// Returns once `writer` waits on another transaction, as a writer of a key
/// does behind an uncommitted writer of the same key. A writer that finishes
/// instead did not wait, which is the failure these tests exist to catch.
async fn wait_until_blocked<T>(pool: &PgPool, writer: &JoinHandle<T>) -> TestResult {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let waiting: i64 = sqlx::query_scalar(sql!(
            "SELECT COUNT(*)
               FROM pg_stat_activity
              WHERE datname = current_database()
                AND wait_event_type = 'Lock'"
        ))
        .fetch_one(pool)
        .await?;
        if waiting > 0 {
            return Ok(());
        }
        if writer.is_finished() {
            return Err("the second writer of the key did not wait for the first".into());
        }
        if Instant::now() > deadline {
            return Err("the second writer of the key neither waited nor finished".into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_key_keeps_its_first_create_against_a_second_and_through_release() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org()?;
    let first = queued_create(&db.pool).await?;
    assert!(bindings::bind_create(&db.pool, binding_of(KEY, first)?).await?);

    let second = queued_create(&db.pool).await?;
    assert!(!bindings::bind_create(&db.pool, binding_of(KEY, second)?).await?);
    assert_eq!(
        bindings::find(&db.pool, org_id, KEY).await?,
        Some(held(first, false))
    );

    assert_eq!(
        bindings::release(&db.pool, org_id, KEY).await?,
        held(first, true)
    );
    assert!(!bindings::bind_create(&db.pool, binding_of(KEY, second)?).await?);
    assert_eq!(
        bindings::release(&db.pool, org_id, KEY).await?,
        held(first, true)
    );
    // The loss is the key's: the same create binds under another key.
    assert!(bindings::bind_create(&db.pool, binding_of("client-sandbox-2", second)?).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_key_released_before_any_create_takes_none() -> TestResult {
    let db = pg_test_db().await?;
    let org_id = seed_org()?;
    let unbound = SandboxBinding {
        create: None,
        released: true,
    };
    assert_eq!(bindings::release(&db.pool, org_id, KEY).await?, unbound);

    let create = queued_create(&db.pool).await?;
    assert!(!bindings::bind_create(&db.pool, binding_of(KEY, create)?).await?);
    assert_eq!(bindings::find(&db.pool, org_id, KEY).await?, Some(unbound));
    Ok(())
}

/// The create's transaction is open when the release arrives. The release
/// must not answer "nothing to delete" for a create that then commits.
#[tokio::test(flavor = "current_thread")]
async fn a_release_waits_for_an_uncommitted_create_and_returns_it() -> TestResult {
    let db = pg_test_db_with_max_connections(RACE_CONNECTIONS).await?;
    let org_id = seed_org()?;
    let create = queued_create(&db.pool).await?;
    let mut creating = db.pool.begin().await?;
    assert!(bindings::bind_create(&mut *creating, binding_of(KEY, create)?).await?);

    let pool = db.pool.clone();
    let release = tokio::spawn(async move { bindings::release(&pool, org_id, KEY).await });
    wait_until_blocked(&db.pool, &release).await?;
    creating.commit().await?;

    assert_eq!(release.await??, held(create, true));
    Ok(())
}

/// The release's transaction is open when the create arrives. The create
/// must not bind a key whose release then commits.
#[tokio::test(flavor = "current_thread")]
async fn a_create_waits_for_an_uncommitted_release_and_loses() -> TestResult {
    let db = pg_test_db_with_max_connections(RACE_CONNECTIONS).await?;
    let org_id = seed_org()?;
    let create = queued_create(&db.pool).await?;
    let mut releasing = db.pool.begin().await?;
    bindings::release(&mut *releasing, org_id, KEY).await?;

    let pool = db.pool.clone();
    let bind = tokio::spawn(async move {
        let new = NewBoundCreate {
            org_id,
            binding_key: KEY,
            request_fingerprint: FINGERPRINT,
            operation_id: create.0,
            sandbox_id: create.1,
        };
        bindings::bind_create(&pool, new).await
    });
    wait_until_blocked(&db.pool, &bind).await?;
    releasing.commit().await?;

    assert!(!bind.await??);
    Ok(())
}
