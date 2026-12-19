use pplx_space_accounts::{OrgId, UserId};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
use pplx_space_postgres_pool::DbErrorKind;
use pplx_space_public_api::limits::MAX_VOLUME_MIB;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{NewVolume, insert_volume};

type StoredVolume = (
    Uuid,
    Uuid,
    Uuid,
    Option<Uuid>,
    Option<String>,
    i64,
    OffsetDateTime,
);

fn volume(limit_mib: i64) -> NewVolume<'static> {
    NewVolume {
        id: Uuid::now_v7(),
        org_id: OrgId::from_uuid(SEED_ORG_ID),
        user_id: UserId::from_uuid(SEED_USER_ID),
        tenant_id: None,
        created_by: None,
        limit_mib,
    }
}

async fn stored(pool: &sqlx::PgPool, id: Uuid) -> TestResult<StoredVolume> {
    Ok(sqlx::query_as(sql!(
        "SELECT id, org_id, user_id, tenant_id, created_by, limit_mib, created_at
         FROM volumes WHERE id = $1"
    ))
    .bind(id)
    .fetch_one(pool)
    .await?)
}

/// Each column holds the field of its name, and the two optional ones hold
/// NULL when the field is `None`. The returned time is the stored one.
#[tokio::test]
async fn insert_volume_stores_every_field() -> TestResult {
    let db = pg_test_db().await?;
    let tenant = Uuid::now_v7();
    let tagged = NewVolume {
        tenant_id: Some(tenant),
        created_by: Some("subject-7"),
        ..volume(51_200)
    };
    let created_at = insert_volume(&db.pool, &tagged).await?;
    assert_eq!(
        stored(&db.pool, tagged.id).await?,
        (
            tagged.id,
            SEED_ORG_ID,
            SEED_USER_ID,
            Some(tenant),
            Some("subject-7".to_owned()),
            51_200,
            created_at,
        )
    );

    let plain = volume(1);
    let created_at = insert_volume(&db.pool, &plain).await?;
    assert_eq!(
        stored(&db.pool, plain.id).await?,
        (
            plain.id,
            SEED_ORG_ID,
            SEED_USER_ID,
            None,
            None,
            1,
            created_at
        )
    );
    Ok(())
}

/// The API refuses a size above `MAX_VOLUME_MIB` and the table's CHECK
/// refuses one outside `1..=524288`. The two bounds must stay equal: a larger
/// API bound would turn an accepted request into a failed insert.
#[tokio::test]
async fn max_volume_mib_is_the_bound_the_table_checks() -> TestResult {
    let db = pg_test_db().await?;
    let max = i64::try_from(MAX_VOLUME_MIB)?;
    assert_eq!(max, 524_288);
    for (limit_mib, accepted) in [(0, false), (1, true), (max, true), (max + 1, false)] {
        match insert_volume(&db.pool, &volume(limit_mib)).await {
            Ok(_) => assert!(accepted, "{limit_mib} MiB was stored"),
            Err(error) => {
                assert!(!accepted, "{limit_mib} MiB: {error}");
                assert_eq!(error.constraint(), Some("volumes_limit_mib_check"));
            }
        }
    }
    let sizes: Vec<i64> = sqlx::query_scalar(sql!("SELECT limit_mib FROM volumes ORDER BY 1"))
        .fetch_all(&db.pool)
        .await?;
    assert_eq!(sizes, [1, max]);
    Ok(())
}

async fn insert_org_with_user(pool: &sqlx::PgPool, org_id: Uuid, user_id: Uuid) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO organizations (id, name, slug) VALUES ($1, 'bind placement test', $2)"
    ))
    .bind(org_id)
    .bind(format!("bind-test-{org_id}"))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO users (id, email, password_hash, display_name, org_id, role)
         VALUES ($1, $2, 'unused', 'bind placement test', $3, 'member')"
    ))
    .bind(user_id)
    .bind(format!("bind-test-{user_id}@example.com"))
    .bind(org_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// The org and the user land in their own columns even when each id
/// also exists in the other table, so a swapped or duplicated bind passes the
/// foreign keys and is caught only by the stored values.
#[tokio::test]
async fn insert_volume_keeps_org_and_user_apart_when_both_ids_exist_in_both_tables() -> TestResult {
    let db = pg_test_db().await?;
    let (a, b) = (Uuid::now_v7(), Uuid::now_v7());
    // Org a has user b; org b has user a. Every id is both an org and a user.
    insert_org_with_user(&db.pool, a, b).await?;
    insert_org_with_user(&db.pool, b, a).await?;
    let new = NewVolume {
        org_id: OrgId::from_uuid(a),
        user_id: UserId::from_uuid(b),
        ..volume(7)
    };
    let created_at = insert_volume(&db.pool, &new).await?;
    assert_eq!(
        stored(&db.pool, new.id).await?,
        (new.id, a, b, None, None, 7, created_at)
    );
    Ok(())
}

/// A second insert with the same id is refused as a unique violation on
/// the primary key, and the first row is unchanged.
#[tokio::test]
async fn insert_volume_refuses_a_duplicate_id() -> TestResult {
    let db = pg_test_db().await?;
    let first = volume(10);
    let created_at = insert_volume(&db.pool, &first).await?;
    let error = insert_volume(
        &db.pool,
        &NewVolume {
            limit_mib: 20,
            ..first
        },
    )
    .await
    .expect_err("a duplicate id was stored");
    assert_eq!(error.kind(), DbErrorKind::UniqueViolation, "{error}");
    assert_eq!(error.constraint(), Some("volumes_pkey"));
    assert_eq!(
        stored(&db.pool, first.id).await?,
        (
            first.id,
            SEED_ORG_ID,
            SEED_USER_ID,
            None,
            None,
            10,
            created_at
        )
    );
    Ok(())
}

/// An org or a user that doesn't exist fails its own foreign key, and
/// nothing is stored.
#[tokio::test]
async fn insert_volume_refuses_an_unknown_org_or_user() -> TestResult {
    let db = pg_test_db().await?;
    let unknown_org = NewVolume {
        org_id: OrgId::from_uuid(Uuid::now_v7()),
        ..volume(1)
    };
    let unknown_user = NewVolume {
        user_id: UserId::from_uuid(Uuid::now_v7()),
        ..volume(1)
    };
    for (new, constraint) in [
        (unknown_org, "volumes_org_id_fkey"),
        (unknown_user, "volumes_user_id_fkey"),
    ] {
        let error = insert_volume(&db.pool, &new)
            .await
            .expect_err("a volume with an unknown owner was stored");
        assert_eq!(error.kind(), DbErrorKind::ForeignKeyViolation, "{error}");
        assert_eq!(error.constraint(), Some(constraint));
    }
    let count: i64 = sqlx::query_scalar(sql!("SELECT count(*) FROM volumes"))
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(count, 0);
    Ok(())
}
