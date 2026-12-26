//! The schema that the `volume_layers_attachments_snapshots` migration and the
//! three index migrations after it add, tested with their own files.
//!
//! The statements of a release that does not know the new schema are copied
//! here as text, so a later change of the store's verbs does not change what
//! these tests run. No verb writes the new columns or tables yet, so the tests
//! write them with their own statements.

use std::time::{Duration, Instant};

use pplx_space_db_test_fixtures::{
    SEED_ORG_ID, SEED_USER_ID, pg_test_db, pg_test_db_with_max_connections,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use crate::bind_state_schema_tests::{
    CHECK_VIOLATION, FOREIGN_KEY_VIOLATION, LOCK_NOT_AVAILABLE, OBJECT_IN_USE, UNIQUE_VIOLATION,
    added, catalog, migrate, new_volume, refusal, refused_by, volume_count,
};
use crate::in_use_tests::wait_until_blocked;
use crate::prune_expired_volumes;

const UP: &str = include_str!(
    "../../../../../db/postgres/20261226070500_volume_layers_attachments_snapshots.up.sql"
);
const DOWN: &str = include_str!(
    "../../../../../db/postgres/20261226070500_volume_layers_attachments_snapshots.down.sql"
);
const INDEXES: [(&str, &str); 3] = [
    (
        include_str!(
            "../../../../../db/postgres/20261226070501_volumes_current_layer_id_index.up.sql"
        ),
        include_str!(
            "../../../../../db/postgres/20261226070501_volumes_current_layer_id_index.down.sql"
        ),
    ),
    (
        include_str!("../../../../../db/postgres/20261226070502_volumes_deleted_at_index.up.sql"),
        include_str!("../../../../../db/postgres/20261226070502_volumes_deleted_at_index.down.sql"),
    ),
    (
        include_str!(
            "../../../../../db/postgres/20261226070503_volume_snapshots_volume_id_index.up.sql"
        ),
        include_str!(
            "../../../../../db/postgres/20261226070503_volume_snapshots_volume_id_index.down.sql"
        ),
    ),
];

/// The insert of a release that does not know the new columns.
const OLD_INSERT: &str =
    "INSERT INTO volumes (id, org_id, user_id, tenant_id, created_by, limit_mib)
     VALUES ($1, $2, $3, NULL, NULL, 1024)
     RETURNING created_at";

/// Its read of one volume.
const OLD_READ: &str = "SELECT v.id
   FROM volumes v
   JOIN users u ON u.id = v.user_id AND u.org_id = v.org_id
   JOIN organizations o ON o.id = v.org_id
  WHERE v.id = $1
    AND v.org_id = $2
    AND NOT ((v.bind_state = 'available' AND v.bound_sandbox_id IS NULL
              AND NOT EXISTS (SELECT 1 FROM volume_mounts m WHERE m.volume_id = v.id))
             AND v.created_at <= now() - INTERVAL '2592000 seconds')";

/// Its delete of one volume.
const OLD_DELETE: &str = "DELETE FROM volumes v
  WHERE v.id = $1
    AND v.org_id = $2
    AND (v.bind_state = 'available' AND v.bound_sandbox_id IS NULL
         AND NOT EXISTS (SELECT 1 FROM volume_mounts m WHERE m.volume_id = v.id))
    AND NOT ((v.bind_state = 'available' AND v.bound_sandbox_id IS NULL
              AND NOT EXISTS (SELECT 1 FROM volume_mounts m WHERE m.volume_id = v.id))
             AND v.created_at <= now() - INTERVAL '2592000 seconds')";

/// Its delete of expired volumes.
const OLD_PRUNE: &str = "WITH candidates AS (
     SELECT v.id
       FROM volumes v
      WHERE (v.bind_state = 'available' AND v.bound_sandbox_id IS NULL
             AND NOT EXISTS (SELECT 1 FROM volume_mounts m WHERE m.volume_id = v.id))
        AND v.created_at <= now() - INTERVAL '2592000 seconds'
      ORDER BY v.created_at ASC, v.id ASC
      LIMIT $1
        FOR UPDATE OF v SKIP LOCKED
 )
 DELETE FROM volumes v
  USING candidates c
  WHERE v.id = c.id
    AND (v.bind_state = 'available' AND v.bound_sandbox_id IS NULL
         AND NOT EXISTS (SELECT 1 FROM volume_mounts m WHERE m.volume_id = v.id))
    AND v.created_at <= now() - INTERVAL '2592000 seconds'";

async fn run(pool: &PgPool, statement: &'static str, ids: &[Uuid]) -> Result<u64, sqlx::Error> {
    let mut query = sqlx::query(sqlx::AssertSqlSafe(statement));
    for id in ids {
        query = query.bind(*id);
    }
    Ok(query.execute(pool).await?.rows_affected())
}

async fn old_delete(pool: &PgPool, id: Uuid) -> Result<u64, sqlx::Error> {
    run(pool, OLD_DELETE, &[id, SEED_ORG_ID]).await
}

async fn old_prune(pool: &PgPool) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(sqlx::AssertSqlSafe(OLD_PRUNE))
        .bind(100_i64)
        .execute(pool)
        .await?
        .rows_affected())
}

async fn old_read(pool: &PgPool, id: Uuid) -> TestResult<Option<Uuid>> {
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(OLD_READ))
        .bind(id)
        .bind(SEED_ORG_ID)
        .fetch_optional(pool)
        .await?)
}

async fn expire(pool: &PgPool, id: Uuid, hours: i32) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(sql!(
        "UPDATE volumes SET created_at = now() - make_interval(hours => $2) WHERE id = $1"
    ))
    .bind(id)
    .bind(hours)
    .execute(pool)
    .await?
    .rows_affected())
}

/// A layer of `volume_id` with a location the database accepts.
async fn insert_layer(pool: &PgPool, volume_id: Uuid) -> Result<Uuid, sqlx::Error> {
    let id = Uuid::now_v7();
    insert_layer_at(
        pool,
        id,
        volume_id,
        "s3",
        r#"{"bucket": "b", "object_key": "k"}"#,
    )
    .await?;
    Ok(id)
}

async fn insert_layer_at(
    pool: &PgPool,
    id: Uuid,
    volume_id: Uuid,
    storage_type: &str,
    location: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(sql!(
        "INSERT INTO volume_layers
             (id, volume_id, storage_type, storage_location, size_bytes, content_sha256,
              source_node_id)
         VALUES ($1, $2, $3, $4::jsonb, 1, '\\x00', $1)"
    ))
    .bind(id)
    .bind(volume_id)
    .bind(storage_type)
    .bind(location)
    .execute(pool)
    .await
    .map(|_| ())
}

struct Mount<'a> {
    sandbox_id: Uuid,
    path: &'a str,
    source_type: &'a str,
    volume_id: Option<Uuid>,
    mounted: bool,
    failure_reason: Option<&'a str>,
    unmounted: bool,
}

impl<'a> Mount<'a> {
    fn live(sandbox_id: Uuid, path: &'a str, volume_id: Uuid) -> Self {
        Self {
            sandbox_id,
            path,
            source_type: "volume",
            volume_id: Some(volume_id),
            mounted: false,
            failure_reason: None,
            unmounted: false,
        }
    }

    async fn insert(&self, pool: &PgPool) -> Result<(), sqlx::Error> {
        sqlx::query(sql!(
            "INSERT INTO sandbox_mounts
                 (id, sandbox_id, path, source_type, volume_id, access, operation_id,
                  mounted_at, failure_reason, unmounted_at)
             VALUES ($1, $2, $3, $4, $5, 'write', $1,
                     CASE WHEN $6 THEN now() END, $7, CASE WHEN $8 THEN now() END)"
        ))
        .bind(Uuid::now_v7())
        .bind(self.sandbox_id)
        .bind(self.path)
        .bind(self.source_type)
        .bind(self.volume_id)
        .bind(self.mounted)
        .bind(self.failure_reason)
        .bind(self.unmounted)
        .execute(pool)
        .await
        .map(|_| ())
    }
}

async fn insert_attachment(
    pool: &PgPool,
    volume_id: Uuid,
    sandbox_id: Uuid,
    slot: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(sql!(
        "INSERT INTO volume_attachments (id, volume_id, sandbox_id, access, slot)
         VALUES ($1, $2, $3, 'write', $4)"
    ))
    .bind(Uuid::now_v7())
    .bind(volume_id)
    .bind(sandbox_id)
    .bind(slot)
    .execute(pool)
    .await
    .map(|_| ())
}

async fn insert_snapshot(
    pool: &PgPool,
    volume_id: Uuid,
    layer_id: Uuid,
    local_artifact_id: Option<Uuid>,
) -> Result<(), sqlx::Error> {
    sqlx::query(sql!(
        "INSERT INTO volume_snapshots (id, volume_id, layer_id, artifact_origin, local_artifact_id)
         VALUES ($1, $2, $3, 'snapshot', $4)"
    ))
    .bind(Uuid::now_v7())
    .bind(volume_id)
    .bind(layer_id)
    .bind(local_artifact_id)
    .execute(pool)
    .await
    .map(|_| ())
}

/// The down of the three indexes and then of the tables, as the migrator undoes
/// them: newest first.
async fn down_indexes(pool: &PgPool) -> Result<(), sqlx::Error> {
    for (_, down) in INDEXES.iter().rev() {
        sqlx::raw_sql(sqlx::AssertSqlSafe(*down))
            .execute(pool)
            .await?;
    }
    Ok(())
}

/// The volume of an old release's insert has the defaults, and its read, its
/// delete and its expiry work while nothing names the volume.
#[tokio::test]
async fn an_old_release_creates_reads_deletes_and_expires_volumes() -> TestResult {
    let db = pg_test_db().await?;
    let [deleted, expired] = [Uuid::now_v7(), Uuid::now_v7()];
    for id in [deleted, expired] {
        assert_eq!(
            run(&db.pool, OLD_INSERT, &[id, SEED_ORG_ID, SEED_USER_ID]).await?,
            1
        );
    }
    let defaults: (i64, String, String, String, bool) = sqlx::query_as(sql!(
        "SELECT fencing_token, lifetime, volume_type, settings::text,
                current_layer_id IS NULL AND delete_requested_at IS NULL AND deleted_at IS NULL
           FROM volumes WHERE id = $1"
    ))
    .bind(deleted)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        defaults,
        (0, "sandbox".into(), "s3".into(), "{}".into(), true)
    );

    assert_eq!(old_read(&db.pool, deleted).await?, Some(deleted));
    assert_eq!(old_delete(&db.pool, deleted).await?, 1);
    assert_eq!(old_read(&db.pool, deleted).await?, None);

    assert_eq!(expire(&db.pool, expired, 721).await?, 1);
    assert_eq!(old_read(&db.pool, expired).await?, None);
    assert_eq!(old_prune(&db.pool).await?, 1);
    assert_eq!(volume_count(&db.pool).await?, 0);
    Ok(())
}

/// An old release cannot delete a volume that a row of a new table names, and
/// its expiry is one statement: one such volume in the batch keeps every
/// volume of the batch.
#[tokio::test]
async fn an_old_release_is_refused_the_delete_of_a_volume_with_history() -> TestResult {
    let cases = [
        ("sandbox_mounts", "sandbox_mounts_volume_id_fkey"),
        ("volume_attachments", "volume_attachments_volume_id_fkey"),
        ("volume_layers", "volume_layers_volume_id_fkey"),
        ("volume_snapshots", "volume_snapshots_volume_id_fkey"),
    ];
    for (table, constraint) in cases {
        let db = pg_test_db().await?;
        let held = new_volume(&db.pool).await?;
        let free = new_volume(&db.pool).await?;
        // Owns the snapshot's layer, and is too young for the batch.
        let other = new_volume(&db.pool).await?;
        match table {
            "sandbox_mounts" => {
                Mount::live(Uuid::now_v7(), "/data", held)
                    .insert(&db.pool)
                    .await?
            }
            "volume_attachments" => {
                insert_attachment(&db.pool, held, Uuid::now_v7(), 0).await?;
            }
            "volume_layers" => {
                insert_layer(&db.pool, held).await?;
            }
            _ => {
                // The layer is another volume's, so only the snapshot names `held`.
                let layer = insert_layer(&db.pool, other).await?;
                insert_snapshot(&db.pool, held, layer, None).await?;
            }
        }
        let error = old_delete(&db.pool, held).await.expect_err(table);
        assert_eq!(
            refusal(&error),
            refused_by(constraint, FOREIGN_KEY_VIOLATION),
            "{table}"
        );
        assert_eq!(old_read(&db.pool, held).await?, Some(held), "{table}");

        // `free` is younger than `held`, so both are in one batch.
        expire(&db.pool, held, 800).await?;
        expire(&db.pool, free, 721).await?;
        let error = old_prune(&db.pool).await.expect_err(table);
        assert_eq!(refusal(&error).0, FOREIGN_KEY_VIOLATION, "{table}");
        assert_eq!(volume_count(&db.pool).await?, 3, "{table}");
    }
    Ok(())
}

/// A volume that only points at another volume's layer is deleted by an old
/// release, and the layer stays. The pointer must name a layer, although the
/// key is not validated against old rows.
#[tokio::test]
async fn the_current_layer_must_exist_and_does_not_hold_its_volume() -> TestResult {
    let db = pg_test_db().await?;
    let source = new_volume(&db.pool).await?;
    let fork = new_volume(&db.pool).await?;
    let layer = insert_layer(&db.pool, source).await?;
    let point = "UPDATE volumes SET current_layer_id = $2 WHERE id = $1";
    let error = run(&db.pool, point, &[fork, Uuid::now_v7()])
        .await
        .expect_err("a layer that does not exist");
    assert_eq!(
        refusal(&error),
        refused_by("volumes_current_layer_id_fkey", FOREIGN_KEY_VIOLATION)
    );
    let validated: bool = sqlx::query_scalar(sql!(
        "SELECT convalidated FROM pg_constraint WHERE conname = 'volumes_current_layer_id_fkey'"
    ))
    .fetch_one(&db.pool)
    .await?;
    assert!(!validated);

    assert_eq!(run(&db.pool, point, &[fork, layer]).await?, 1);
    assert_eq!(old_delete(&db.pool, fork).await?, 1);
    let layers: i64 = sqlx::query_scalar(sql!("SELECT COUNT(*) FROM volume_layers"))
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(layers, 1);
    Ok(())
}

#[tokio::test]
async fn a_storage_location_is_exactly_an_s3_bucket_and_key() -> TestResult {
    let db = pg_test_db().await?;
    let volume = new_volume(&db.pool).await?;
    insert_layer(&db.pool, volume).await?;
    let good = r#"{"bucket": "b", "object_key": "k"}"#;
    let refused = [
        ("s3", r#""b/k""#),
        ("s3", r#"["b", "k"]"#),
        ("s3", "null"),
        ("s3", "{}"),
        ("s3", r#"{"object_key": "k"}"#),
        ("s3", r#"{"bucket": "b"}"#),
        ("s3", r#"{"bucket": 1, "object_key": "k"}"#),
        ("s3", r#"{"bucket": "b", "object_key": null}"#),
        ("s3", r#"{"bucket": "", "object_key": "k"}"#),
        ("s3", r#"{"bucket": "b", "object_key": ""}"#),
        ("s3", r#"{"bucket": "b", "object_key": "k", "region": "r"}"#),
        ("local", good),
        ("ebs", good),
    ];
    for (storage_type, location) in refused {
        let error = insert_layer_at(&db.pool, Uuid::now_v7(), volume, storage_type, location)
            .await
            .expect_err(location);
        assert_eq!(
            refusal(&error),
            refused_by("volume_layers_storage_location_check", CHECK_VIOLATION),
            "{storage_type} {location}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_mount_path_has_at_most_1024_bytes_and_one_live_mount() -> TestResult {
    let db = pg_test_db().await?;
    let volume = new_volume(&db.pool).await?;
    let sandbox = Uuid::now_v7();
    // 1,024 bytes in one-byte and in two-byte characters, then one more.
    for path in ["a".repeat(1024), "é".repeat(512)] {
        Mount::live(sandbox, &path, volume).insert(&db.pool).await?;
        let longer = format!("{path}a");
        let error = Mount::live(sandbox, &longer, volume)
            .insert(&db.pool)
            .await
            .expect_err("1,025 bytes");
        assert_eq!(
            refusal(&error),
            refused_by("sandbox_mounts_path_check", CHECK_VIOLATION)
        );
    }

    let ended = Mount {
        unmounted: true,
        ..Mount::live(sandbox, "/data", volume)
    };
    ended.insert(&db.pool).await?;
    Mount::live(sandbox, "/data", volume)
        .insert(&db.pool)
        .await?;
    Mount::live(Uuid::now_v7(), "/data", volume)
        .insert(&db.pool)
        .await?;
    let error = Mount::live(sandbox, "/data", volume)
        .insert(&db.pool)
        .await
        .expect_err("a second live mount at the path");
    assert_eq!(
        refusal(&error),
        refused_by("sandbox_mounts_sandbox_id_path_key", UNIQUE_VIOLATION)
    );
    Ok(())
}

#[tokio::test]
async fn a_mount_has_a_volume_and_a_failure_reason_only_where_they_apply() -> TestResult {
    let db = pg_test_db().await?;
    let volume = new_volume(&db.pool).await?;
    let sandbox = Uuid::now_v7();
    let live = || Mount::live(sandbox, "/a", volume);
    let refused = [
        (
            "sandbox_mounts_volume_id_check",
            Mount {
                volume_id: None,
                ..live()
            },
        ),
        (
            "sandbox_mounts_volume_id_check",
            Mount {
                source_type: "local",
                ..live()
            },
        ),
        (
            "sandbox_mounts_failure_reason_check",
            Mount {
                failure_reason: Some("mount_failed"),
                ..live()
            },
        ),
        (
            "sandbox_mounts_failure_reason_check",
            Mount {
                failure_reason: Some("mount_failed"),
                mounted: true,
                unmounted: true,
                ..live()
            },
        ),
    ];
    for (constraint, mount) in refused {
        let error = mount.insert(&db.pool).await.expect_err(constraint);
        assert_eq!(refusal(&error), refused_by(constraint, CHECK_VIOLATION));
    }
    Mount {
        source_type: "local",
        volume_id: None,
        ..live()
    }
    .insert(&db.pool)
    .await?;
    Mount {
        path: "/b",
        failure_reason: Some("mount_failed"),
        unmounted: true,
        ..live()
    }
    .insert(&db.pool)
    .await?;
    Ok(())
}

#[tokio::test]
async fn open_attachments_share_neither_a_volume_and_sandbox_nor_a_slot() -> TestResult {
    let db = pg_test_db().await?;
    let first = new_volume(&db.pool).await?;
    let second = new_volume(&db.pool).await?;
    let sandbox = Uuid::now_v7();
    insert_attachment(&db.pool, first, sandbox, 0).await?;
    let refused = [
        (first, 1, "volume_attachments_volume_id_sandbox_id_key"),
        (second, 0, "volume_attachments_sandbox_id_slot_key"),
    ];
    for (volume, slot, constraint) in refused {
        let error = insert_attachment(&db.pool, volume, sandbox, slot)
            .await
            .expect_err(constraint);
        assert_eq!(refusal(&error), refused_by(constraint, UNIQUE_VIOLATION));
    }
    let detach = "UPDATE volume_attachments SET detached_at = now()";
    run(&db.pool, detach, &[]).await?;
    insert_attachment(&db.pool, first, sandbox, 0).await?;
    Ok(())
}

#[tokio::test]
async fn a_snapshot_has_one_row_per_artifact_and_volume() -> TestResult {
    let db = pg_test_db().await?;
    let volume = new_volume(&db.pool).await?;
    let layer = insert_layer(&db.pool, volume).await?;
    let artifact = Uuid::now_v7();
    insert_snapshot(&db.pool, volume, layer, Some(artifact)).await?;
    let error = insert_snapshot(&db.pool, volume, layer, Some(artifact))
        .await
        .expect_err("the same artifact again");
    assert_eq!(
        refusal(&error),
        refused_by(
            "volume_snapshots_local_artifact_id_volume_id_key",
            UNIQUE_VIOLATION
        )
    );
    // Rows without an artifact do not collide.
    insert_snapshot(&db.pool, volume, layer, None).await?;
    insert_snapshot(&db.pool, volume, layer, None).await?;
    Ok(())
}

/// The downs remove exactly what the migrations added and keep the volumes;
/// the ups bring the same catalog and index definitions back.
#[tokio::test]
async fn the_down_and_the_up_change_only_what_the_migrations_add() -> TestResult {
    let db = pg_test_db().await?;
    let indexes =
        sql!("SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' ORDER BY indexname");
    let kept = new_volume(&db.pool).await?;
    let with = catalog(&db.pool).await?;
    let with_indexes: Vec<String> = sqlx::query_scalar(indexes).fetch_all(&db.pool).await?;

    down_indexes(&db.pool).await?;
    migrate(&db.pool, DOWN).await?;
    let without = catalog(&db.pool).await?;
    for part in 0..3 {
        assert_eq!(added(&without[part], &with[part]), Vec::<String>::new());
    }
    // 4 tables, 4 primary keys, 15 indexes on them and 2 on volumes.
    assert_eq!(added(&with[0], &without[0]).len(), 25);
    // 7 columns of volumes and 13, 7, 12 and 9 of the new tables.
    assert_eq!(added(&with[1], &without[1]).len(), 48);
    assert_eq!(volume_count(&db.pool).await?, 1);
    assert_eq!(old_read(&db.pool, kept).await?, Some(kept));

    migrate(&db.pool, UP).await?;
    for (up, _) in INDEXES {
        sqlx::raw_sql(sqlx::AssertSqlSafe(up))
            .execute(&db.pool)
            .await?;
    }
    assert_eq!(catalog(&db.pool).await?, with);
    let again: Vec<String> = sqlx::query_scalar(indexes).fetch_all(&db.pool).await?;
    assert_eq!(again, with_indexes);
    Ok(())
}

#[tokio::test]
async fn the_down_refuses_while_a_column_is_set_or_a_new_table_has_a_row() -> TestResult {
    let db = pg_test_db().await?;
    let volume = new_volume(&db.pool).await?;
    down_indexes(&db.pool).await?;
    let with = catalog(&db.pool).await?;

    let columns = [
        "UPDATE volumes SET fencing_token = 1",
        "UPDATE volumes SET lifetime = 'other'",
        "UPDATE volumes SET volume_type = 'ebs'",
        "UPDATE volumes SET settings = '{\"a\": 1}'",
        "UPDATE volumes SET delete_requested_at = now()",
        "UPDATE volumes SET delete_requested_at = now(), deleted_at = now()",
    ];
    let reset = "UPDATE volumes SET fencing_token = 0, lifetime = 'sandbox', volume_type = 's3',
                        settings = '{}', delete_requested_at = NULL, deleted_at = NULL";
    for set in columns {
        run(&db.pool, set, &[]).await?;
        let error = migrate(&db.pool, DOWN).await.expect_err(set);
        assert_eq!(refusal(&error).0, OBJECT_IN_USE, "{set}: {error}");
        assert_eq!(catalog(&db.pool).await?, with, "{set}");
        run(&db.pool, reset, &[]).await?;
    }

    for table in [
        "sandbox_mounts",
        "volume_attachments",
        "volume_layers",
        "volume_snapshots",
    ] {
        match table {
            "sandbox_mounts" => {
                Mount::live(Uuid::now_v7(), "/data", volume)
                    .insert(&db.pool)
                    .await?
            }
            "volume_attachments" => {
                insert_attachment(&db.pool, volume, Uuid::now_v7(), 0).await?;
            }
            "volume_layers" => {
                insert_layer(&db.pool, volume).await?;
            }
            _ => {
                let layer = insert_layer(&db.pool, volume).await?;
                insert_snapshot(&db.pool, volume, layer, None).await?;
            }
        }
        let error = migrate(&db.pool, DOWN).await.expect_err(table);
        assert_eq!(refusal(&error).0, OBJECT_IN_USE, "{table}: {error}");
        assert_eq!(catalog(&db.pool).await?, with, "{table}");
        for clear in [
            "DELETE FROM volume_snapshots",
            "DELETE FROM volume_attachments",
            "DELETE FROM sandbox_mounts",
            "DELETE FROM volume_layers",
        ] {
            run(&db.pool, clear, &[]).await?;
        }
    }

    // A current layer on its own needs a layer row, so it is counted with one.
    let layer = insert_layer(&db.pool, volume).await?;
    run(
        &db.pool,
        "UPDATE volumes SET current_layer_id = $1",
        &[layer],
    )
    .await?;
    let error = migrate(&db.pool, DOWN).await.expect_err("a current layer");
    assert!(
        error
            .to_string()
            .contains("1 volume(s) have a new column set and 1 row(s)"),
        "{error}"
    );
    run(&db.pool, "UPDATE volumes SET current_layer_id = NULL", &[]).await?;
    run(&db.pool, "DELETE FROM volume_layers", &[]).await?;
    migrate(&db.pool, DOWN).await?;
    Ok(())
}

#[tokio::test]
async fn the_down_refuses_while_a_volume_is_kept() -> TestResult {
    let db = pg_test_db().await?;
    let volume = new_volume(&db.pool).await?;
    down_indexes(&db.pool).await?;
    let with = catalog(&db.pool).await?;
    let keep = "UPDATE volumes SET bind_state = 'kept', bound_sandbox_id = $2 WHERE id = $1";
    assert_eq!(run(&db.pool, keep, &[volume, Uuid::nil()]).await?, 1);
    let error = migrate(&db.pool, DOWN).await.expect_err("a kept volume");
    assert_eq!(refusal(&error).0, OBJECT_IN_USE, "{error}");
    assert!(
        error.to_string().contains("1 volume(s) are kept"),
        "{error}"
    );
    assert_eq!(catalog(&db.pool).await?, with);
    let release = "UPDATE volumes SET bind_state = 'available', bound_sandbox_id = NULL";
    run(&db.pool, release, &[]).await?;
    migrate(&db.pool, DOWN).await?;
    Ok(())
}

/// A write that commits while the down waits for its locks is still refused.
#[tokio::test]
async fn the_down_refuses_a_row_written_while_it_waited_for_its_lock() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let volume = new_volume(&db.pool).await?;
    down_indexes(&db.pool).await?;
    let with = catalog(&db.pool).await?;
    let mut writer = db.pool.begin().await?;
    sqlx::query(sql!("UPDATE volumes SET fencing_token = 1 WHERE id = $1"))
        .bind(volume)
        .execute(&mut *writer)
        .await?;
    let pool = db.pool.clone();
    let down = tokio::spawn(async move { migrate(&pool, DOWN).await });
    let seen = wait_until_blocked(&mut *writer, || down.is_finished()).await;
    writer.commit().await?;
    let error = down.await?.expect_err("the down ran over the write");
    assert_eq!(seen, Ok(()));
    assert_eq!(refusal(&error).0, OBJECT_IN_USE, "{error}");
    assert_eq!(catalog(&db.pool).await?, with);
    Ok(())
}

#[tokio::test]
async fn the_down_and_the_up_give_up_on_a_lock_after_one_second() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    down_indexes(&db.pool).await?;
    for (file, name) in [(DOWN, "down"), (UP, "up")] {
        let before = catalog(&db.pool).await?;
        let mut reader = db.pool.begin().await?;
        sqlx::query(sql!("LOCK TABLE volumes IN ACCESS SHARE MODE"))
            .execute(&mut *reader)
            .await?;
        let started = Instant::now();
        let error = migrate(&db.pool, file).await.expect_err(name);
        let waited = started.elapsed();
        reader.rollback().await?;
        assert_eq!(refusal(&error).0, LOCK_NOT_AVAILABLE, "{name}: {error}");
        assert!(waited >= Duration::from_millis(900), "{name}: {waited:?}");
        assert!(waited < Duration::from_secs(4), "{name}: {waited:?}");
        assert_eq!(catalog(&db.pool).await?, before, "{name}");
        migrate(&db.pool, file).await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_slot_is_not_negative() -> TestResult {
    let db = pg_test_db().await?;
    let volume = new_volume(&db.pool).await?;
    let error = insert_attachment(&db.pool, volume, Uuid::now_v7(), -1)
        .await
        .expect_err("a negative slot");
    assert_eq!(
        refusal(&error),
        refused_by("volume_attachments_slot_check", CHECK_VIOLATION)
    );

    let layer = insert_layer(&db.pool, volume).await?;
    insert_snapshot(&db.pool, volume, layer, None).await?;
    let error = run(&db.pool, "UPDATE volume_snapshots SET slot = -1", &[])
        .await
        .expect_err("a negative slot");
    assert_eq!(
        refusal(&error),
        refused_by("volume_snapshots_slot_check", CHECK_VIOLATION)
    );
    Ok(())
}

#[tokio::test]
async fn access_is_read_or_write_and_a_deletion_is_requested_first() -> TestResult {
    let db = pg_test_db().await?;
    let volume = new_volume(&db.pool).await?;
    insert_layer(&db.pool, volume).await?;
    Mount::live(Uuid::now_v7(), "/data", volume)
        .insert(&db.pool)
        .await?;
    insert_attachment(&db.pool, volume, Uuid::now_v7(), 0).await?;
    for (write, constraint) in [
        (
            "UPDATE sandbox_mounts SET access = 'admin'",
            "sandbox_mounts_access_check",
        ),
        (
            "UPDATE volume_attachments SET access = 'admin'",
            "volume_attachments_access_check",
        ),
        (
            "UPDATE volumes SET deleted_at = now()",
            "volumes_deleted_at_check",
        ),
        (
            "UPDATE volume_layers SET deleted_at = now()",
            "volume_layers_deleted_at_check",
        ),
    ] {
        let error = run(&db.pool, write, &[]).await.expect_err(write);
        assert_eq!(refusal(&error), refused_by(constraint, CHECK_VIOLATION));
    }
    for write in [
        "UPDATE sandbox_mounts SET access = 'read'",
        "UPDATE volume_attachments SET access = 'read'",
        "UPDATE volumes SET delete_requested_at = now(), deleted_at = now()",
        "UPDATE volume_layers SET delete_requested_at = now(), deleted_at = now()",
    ] {
        assert_eq!(run(&db.pool, write, &[]).await?, 1, "{write}");
    }
    Ok(())
}

/// A volume that is not `available` is in use to the release before this
/// migration, so its expiry keeps the volume at any age.
#[tokio::test]
async fn the_expiry_keeps_a_kept_volume_bound_to_the_nil_sandbox() -> TestResult {
    let db = pg_test_db().await?;
    let volume = new_volume(&db.pool).await?;
    let keep = "UPDATE volumes SET bind_state = 'kept', bound_sandbox_id = $2 WHERE id = $1";
    assert_eq!(run(&db.pool, keep, &[volume, Uuid::nil()]).await?, 1);
    assert_eq!(expire(&db.pool, volume, 31 * 24).await?, 1);
    assert_eq!(prune_expired_volumes(&db.pool, 100).await?, 0);
    assert_eq!(old_prune(&db.pool).await?, 0);
    assert_eq!(volume_count(&db.pool).await?, 1);
    Ok(())
}

/// Volumes in each state that the up refuses, one write each.
const IN_USE: [&str; 5] = [
    "UPDATE volumes SET bind_state = 'kept', bound_sandbox_id = id",
    "UPDATE volumes SET node_id = id",
    "UPDATE volumes SET node_asked_at = now()",
    "UPDATE volumes SET formatted_at = now()",
    "UPDATE volumes SET filesystem_uuid = id",
];

#[tokio::test]
async fn the_up_refuses_while_a_volume_is_bound_mounted_or_formatted() -> TestResult {
    let db = pg_test_db().await?;
    new_volume(&db.pool).await?;
    down_indexes(&db.pool).await?;
    migrate(&db.pool, DOWN).await?;
    let without = catalog(&db.pool).await?;
    let reset = "UPDATE volumes SET bind_state = 'available', bound_sandbox_id = NULL,
                        node_id = NULL, node_asked_at = NULL, formatted_at = NULL,
                        filesystem_uuid = NULL";
    for set in IN_USE {
        run(&db.pool, set, &[]).await?;
        let error = migrate(&db.pool, UP).await.expect_err(set);
        assert_eq!(refusal(&error).0, OBJECT_IN_USE, "{set}: {error}");
        assert_eq!(catalog(&db.pool).await?, without, "{set}");
        run(&db.pool, reset, &[]).await?;
    }
    migrate(&db.pool, UP).await?;
    Ok(())
}

/// A volume bound while the up waits for its lock is still refused.
#[tokio::test]
async fn the_up_refuses_a_volume_bound_while_it_waited_for_its_lock() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    new_volume(&db.pool).await?;
    down_indexes(&db.pool).await?;
    migrate(&db.pool, DOWN).await?;
    let without = catalog(&db.pool).await?;
    let mut writer = db.pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE volumes SET bind_state = 'kept', bound_sandbox_id = id"
    ))
    .execute(&mut *writer)
    .await?;
    let pool = db.pool.clone();
    let up = tokio::spawn(async move { migrate(&pool, UP).await });
    let seen = wait_until_blocked(&mut *writer, || up.is_finished()).await;
    writer.commit().await?;
    let error = up.await?.expect_err("the up ran over the write");
    assert_eq!(seen, Ok(()));
    assert_eq!(refusal(&error).0, OBJECT_IN_USE, "{error}");
    assert_eq!(catalog(&db.pool).await?, without);
    Ok(())
}
