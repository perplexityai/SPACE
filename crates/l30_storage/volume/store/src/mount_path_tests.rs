//! The longest mount path that admission takes is one `sandbox_mounts` holds,
//! and one byte more is refused by both.

use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_public_api::PublicVolumeId;
use pplx_space_public_api::mounts::{
    MountAccess, MountAdmissionError, MountAdmissionPolicy, MountSource, MountSourceType,
    RequestedMount, admit_volume_mounts,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use crate::bind_state_schema_tests::{new_volume, refusal, refused_by};

const CHECK_VIOLATION: &str = "23514";

fn admit(path: &str) -> Result<String, MountAdmissionError> {
    let requested = RequestedMount {
        path: path.to_owned(),
        access: MountAccess::Write,
        subpath: None,
        source: MountSource::Volume {
            volume_id: PublicVolumeId::new(),
        },
    };
    let policy = MountAdmissionPolicy {
        protected_paths: &[],
        served_source_types: &[MountSourceType::Volume],
    };
    let admitted = admit_volume_mounts(&[requested], &policy)?;
    Ok(admitted
        .iter()
        .map(|mount| mount.path().expose().to_owned())
        .collect())
}

async fn insert_mount(pool: &PgPool, volume: Uuid, path: &str) -> Result<(), sqlx::Error> {
    sqlx::query(sql!(
        "INSERT INTO sandbox_mounts
            (id, sandbox_id, path, source_type, volume_id, access, operation_id)
         VALUES ($1, $2, $3, 'volume', $4, 'write', $5)"
    ))
    .bind(Uuid::now_v7())
    .bind(Uuid::now_v7())
    .bind(path)
    .bind(volume)
    .bind(Uuid::now_v7())
    .execute(pool)
    .await
    .map(|_| ())
}

#[tokio::test]
async fn admission_and_the_mount_table_share_the_longest_path() -> TestResult {
    let db = pg_test_db().await?;
    let volume = new_volume(&db.pool).await?;
    let longest = format!("/{}", "x".repeat(255)).repeat(4);
    let three = format!("/{}", "x".repeat(255)).repeat(3);
    let over = format!("{three}/{}/y", "x".repeat(254));
    assert_eq!((longest.len(), over.len()), (1024, 1025));

    insert_mount(&db.pool, volume, &admit(&longest)?).await?;

    assert_eq!(
        admit(&over),
        Err(MountAdmissionError::PathInvalid { index: 0 })
    );
    let error = insert_mount(&db.pool, volume, &over)
        .await
        .expect_err("a path over the limit of the table");
    assert_eq!(
        refusal(&error),
        refused_by("sandbox_mounts_path_check", CHECK_VIOLATION)
    );
    Ok(())
}
