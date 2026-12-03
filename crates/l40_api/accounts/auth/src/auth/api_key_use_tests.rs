//! What a successful API key lookup records.

use pplx_space_accounts::{ApiKeyId, OrgId, UserId};
use pplx_space_accounts_store::{ApiKeyRevocation, api_keys};
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::auth::{API_KEY_LAST_USED_GRANULARITY, get_api_key_org, hash_token, record_api_key_use};
use pplx_space_accounts_store::ApiSurface;

const SEED_ORG_ID: &str = "00000000-0000-0000-0000-000000000002";

async fn seed_key(
    pool: &PgPool,
    org_id: OrgId,
    created_by: Option<UserId>,
    raw_key: &str,
) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO api_keys (id, org_id, name, key_hash, created_by, allowed_surfaces)
         VALUES ($1, $2, $3, $4, $5, ARRAY['native'])"
    ))
    .bind(id)
    .bind(org_id)
    .bind(raw_key)
    .bind(hash_token(raw_key))
    .bind(created_by)
    .execute(pool)
    .await?;
    Ok(id)
}

/// The key's `last_used_at`, read from its organization's listing, revoked
/// keys included.
async fn last_used_at(
    pool: &PgPool,
    org_id: OrgId,
    id: Uuid,
) -> TestResult<Option<OffsetDateTime>> {
    let key = api_keys::list_organization_api_keys(pool, org_id, true)
        .await?
        .into_iter()
        .find(|key| key.id.as_uuid() == id)
        .ok_or("the key is listed")?;
    Ok(key.last_used_at)
}

#[tokio::test]
async fn a_use_records_last_used_at_once_per_window() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let raw_key = "key_last_used";
    let org_id = OrgId::from_uuid(Uuid::parse_str(SEED_ORG_ID)?);
    let id = seed_key(pool, org_id, None, raw_key).await?;
    assert_eq!(last_used_at(pool, org_id, id).await?, None);

    get_api_key_org(
        &pplx_space_postgres_pool::Db::from(pool.clone()),
        raw_key,
        ApiSurface::Native,
    )
    .await?
    .expect("key resolves");
    let first = last_used_at(pool, org_id, id)
        .await?
        .expect("the first use is recorded");

    get_api_key_org(
        &pplx_space_postgres_pool::Db::from(pool.clone()),
        raw_key,
        ApiSurface::Native,
    )
    .await?
    .expect("key resolves");
    assert_eq!(
        last_used_at(pool, org_id, id).await?,
        Some(first),
        "a use inside the window writes nothing"
    );

    let stale = first - API_KEY_LAST_USED_GRANULARITY - time::Duration::seconds(1);
    sqlx::query(sql!("UPDATE api_keys SET last_used_at = $2 WHERE id = $1"))
        .bind(id)
        .bind(stale)
        .execute(pool)
        .await?;
    get_api_key_org(
        &pplx_space_postgres_pool::Db::from(pool.clone()),
        raw_key,
        ApiSurface::Native,
    )
    .await?
    .expect("key resolves");
    let advanced = last_used_at(pool, org_id, id)
        .await?
        .expect("still recorded");
    assert!(advanced > stale, "a use after the window advances the time");

    assert!(
        get_api_key_org(
            &pplx_space_postgres_pool::Db::from(pool.clone()),
            raw_key,
            ApiSurface::Ecw
        )
        .await?
        .is_none()
    );
    Ok(())
}

/// A key revoked between its lookup and the recording of its use keeps its
/// `last_used_at`, so a revoked key never shows a use after its revocation.
#[tokio::test]
async fn a_key_revoked_after_its_lookup_keeps_its_last_used_at() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let raw_key = "key_revoked_after_lookup";
    let org_id = OrgId::from_uuid(Uuid::parse_str(SEED_ORG_ID)?);
    let id = seed_key(pool, org_id, None, raw_key).await?;
    // The key as its lookup read it: never used, so a use would be recorded.
    let looked_up = api_keys::api_key_auth_by_hash(pool, &hash_token(raw_key), ApiSurface::Native)
        .await?
        .ok_or("the key resolves")?
        .api_key;
    // Revoked before the use is recorded.
    let revocation =
        api_keys::revoke_organization_api_key(pool, org_id, ApiKeyId::from_uuid(id)).await?;
    if revocation != ApiKeyRevocation::Revoked {
        return Err(format!("the key was not revoked: {revocation:?}").into());
    }

    record_api_key_use(
        &pplx_space_postgres_pool::Db::from(pool.clone()),
        &looked_up,
    )
    .await;
    assert_eq!(last_used_at(pool, org_id, id).await?, None);
    Ok(())
}
