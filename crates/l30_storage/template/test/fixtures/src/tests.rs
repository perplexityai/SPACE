//! Each fixture writes exactly the row it promises, read back through
//! `pplx-space-template-store`'s and `pplx-space-template-release-store`'s
//! reads.

use std::time::Duration;

use pplx_space_accounts::OrgId;
use pplx_space_postgres_pool::DbErrorKind;
use pplx_space_sql_locator::sql;
use pplx_space_template_model::{TemplateDesiredState, TemplateId, TemplateVisibility};
use pplx_space_template_release_store::registration::{self, RegisteredRelease};
use pplx_space_template_store::templates::{self, NewTemplate};
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

mod aged;
mod other_release;

const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(60 * 60);
const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// Slack for comparing a timestamp written by one statement's `NOW()` with
/// another statement's.
const CLOCK_SLACK: Duration = Duration::from_secs(60);

/// A `sha256:` hash made from `byte`.
fn hash(byte: u8) -> String {
    format!("sha256:{}", format!("{byte:02x}").repeat(32))
}

/// Register `name`, owned by `org_id` when given, through the template
/// store's insert.
async fn template(pool: &PgPool, name: &str, org_id: Option<OrgId>) -> TestResult {
    templates::insert_if_absent(
        pool,
        NewTemplate {
            id: TemplateId::new(),
            name,
            description: None,
            org_id,
            visibility: match org_id {
                Some(_) => TemplateVisibility::OrgSpecific,
                None => TemplateVisibility::Generic,
            },
            network_policy: &Default::default(),
            desired_state: TemplateDesiredState::Present,
        },
    )
    .await?
    .ok_or_else(|| format!("template {name} is already registered"))?;
    Ok(())
}

/// Register a release of `template` at `hash` through registration's
/// insert, owned as the template is.
async fn register(
    pool: &PgPool,
    template: &str,
    hash: &str,
    execution: Option<&serde_json::Value>,
) -> TestResult<RegisteredRelease> {
    let mut tx = pool.begin().await?;
    let release = registration::insert_release(&mut *tx, template, "fc", hash, None, execution)
        .await?
        .ok_or("the release conflicted")?;
    tx.commit().await?;
    Ok(release)
}

/// The original release of `template` at `hash`, under either spelling.
async fn original(pool: &PgPool, template: &str, hash: &str) -> TestResult<RegisteredRelease> {
    let bare = hash.strip_prefix("sha256:").unwrap_or(hash);
    let canonical = format!("sha256:{bare}");
    Ok(
        registration::original_release(pool, template, &canonical, bare)
            .await?
            .ok_or("no release at that hash")?,
    )
}

/// The database clock now.
async fn db_now(pool: &PgPool) -> TestResult<OffsetDateTime> {
    Ok(sqlx::query_scalar(sql!("SELECT NOW()"))
        .fetch_one(pool)
        .await?)
}

/// `later - earlier` is `expected`, give or take the time between two
/// statements.
fn assert_apart(earlier: OffsetDateTime, later: OffsetDateTime, expected: Duration) {
    let apart = later - earlier;
    let expected = time::Duration::try_from(expected).expect("a test-sized duration");
    let slack = time::Duration::try_from(CLOCK_SLACK).expect("a test-sized duration");
    assert!(
        apart >= expected - slack && apart <= expected + slack,
        "{apart} apart, expected {expected}"
    );
}

fn assert_not_found<T: std::fmt::Debug>(result: Result<T, crate::DbError>) {
    assert_eq!(
        result.err().map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );
}

/// The execution metadata a current build records, in the shape the tests
/// that clear it start from.
fn bound_execution() -> serde_json::Value {
    serde_json::json!({
        "environment": format!("sha256:{}", "e".repeat(64)),
        "runtime": {"kind": "firecracker", "version": "1.0.0"},
        "guest": {"os": "linux", "architecture": "x86_64"},
        "components": [],
    })
}

/// A random id, for a fixture that should match no row.
fn missing() -> Uuid {
    Uuid::now_v7()
}
