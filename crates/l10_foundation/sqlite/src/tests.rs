use std::sync::{Arc, Mutex};

use pplx_space_observability::test_capture::{RecordingVisitor, field_value};
use tracing::{Event, Subscriber};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::{Context as LayerContext, SubscriberExt as _};

use super::*;

#[derive(Clone, Default)]
struct CapturedSqliteStatements {
    statements: Arc<Mutex<Vec<String>>>,
}

impl<S: Subscriber> Layer<S> for CapturedSqliteStatements {
    fn on_event(&self, event: &Event<'_>, _ctx: LayerContext<'_, S>) {
        if event.metadata().target() != "rusqlite::query" {
            return;
        }

        let mut visitor = RecordingVisitor::default();
        event.record(&mut visitor);
        let fields = visitor.into_fields();
        if let Some(statement) = field_value(&fields, "db.statement") {
            self.statements.lock().unwrap().push(statement.to_string());
        }
    }
}

#[test]
fn sqlite_query_summary_uses_operation_name() {
    let cases = [
        ("select * from sandboxes", "sqlite SELECT"),
        ("  INSERT INTO sandboxes VALUES (1)", "sqlite INSERT"),
        ("pragma journal_mode=WAL", "sqlite PRAGMA"),
        (
            "WITH stale AS (SELECT 1) SELECT * FROM stale",
            "sqlite query",
        ),
        (
            "/*pplx_space_common_svc::sql::sqlite:1*/ SELECT 1",
            "sqlite SELECT",
        ),
    ];

    for (sql, expected) in cases {
        let actual = sqlite_query_summary(sql);

        assert_eq!(actual, expected);
    }
}

#[test]
fn rusqlite_profile_emits_statement_without_bind_values() {
    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("test.db");
    let captured = CapturedSqliteStatements::default();
    let statements = captured.statements.clone();
    let subscriber = tracing_subscriber::registry().with(captured);
    let secret = "secret-sandbox-value";

    // Migration tests also emit this callsite from worker threads. Keep the
    // capture subscriber alive globally while those parallel tests run.
    tracing::subscriber::set_global_default(subscriber).unwrap();
    {
        let conn = open_rusqlite(&db_path, RusqliteOpenOptions::default()).unwrap();
        conn.execute_batch("CREATE TABLE secrets (value TEXT);")
            .unwrap();
        conn.execute(
            "INSERT INTO secrets (value) VALUES (?1)",
            rusqlite::params![secret],
        )
        .unwrap();
    }

    let statements = statements.lock().unwrap();
    let insert = statements
        .iter()
        .find(|statement| statement.contains("INSERT INTO secrets"))
        .expect("captured INSERT profile event");

    assert!(
        insert.contains("?1"),
        "expected raw SQL with placeholder, got {insert}"
    );
    assert!(
        !insert.contains(secret),
        "profiled db.statement leaked bind value: {insert}"
    );
}

#[tokio::test]
async fn node_manager_migration_chain_preserves_leases_on_history_failure() {
    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("node-manager.db");
    let migrator =
        Migrator::new(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../db/node-manager"))
            .await
            .unwrap();

    migrate("node-manager", &db_path, &migrator).await.unwrap();
    let conn = open_rusqlite(&db_path, RusqliteOpenOptions::default()).unwrap();
    conn.execute_batch(
        "INSERT INTO network_slots
        (slot_id, slot_label, generation, schema_version, state, health, sandbox_id, sandbox_uid,
         memory_reservation_mib, created_at, updated_at, lease_kind)
        VALUES (0, 'slot-0', 7, 1, 'leased', 'healthy', 'sandbox-a', 10000, 8320, 1, 1, 'pooled');",
    )
    .unwrap();
    drop(conn);
    // A compatible reopen must preserve the real migrated lease schema.
    migrate("node-manager", &db_path, &migrator).await.unwrap();
    let conn = open_rusqlite(&db_path, RusqliteOpenOptions::default()).unwrap();
    conn.execute(
        "UPDATE _sqlx_migrations SET checksum = X'00' WHERE version = ?1",
        [migrator
            .iter()
            .filter(|migration| migration.migration_type.is_up_migration())
            .map(|migration| migration.version)
            .max()
            .unwrap()],
    )
    .unwrap();
    drop(conn);
    migrate("node-manager", &db_path, &migrator)
        .await
        .unwrap_err();
    let conn = open_rusqlite(&db_path, RusqliteOpenOptions::default()).unwrap();
    let lease = conn.query_row("SELECT sandbox_id, generation, memory_reservation_mib FROM network_slots WHERE slot_id = 0", [], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?))
    }).unwrap();
    assert_eq!(lease, ("sandbox-a".into(), 7, 8320));
}

#[tokio::test]
async fn migrate_preserves_untracked_schema() {
    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("test.db");
    let migrations_dir = temp.path().join("migrations");
    std::fs::create_dir(&migrations_dir).unwrap();
    std::fs::write(
        migrations_dir.join("001_initial.up.sql"),
        "CREATE TABLE current_schema (id INTEGER PRIMARY KEY);\n",
    )
    .unwrap();
    std::fs::write(
        migrations_dir.join("001_initial.down.sql"),
        "DROP TABLE current_schema;\n",
    )
    .unwrap();

    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "CREATE TABLE stale_schema (id INTEGER PRIMARY KEY); INSERT INTO stale_schema VALUES (42);",
    )
    .unwrap();
    drop(conn);

    let migrator = Migrator::new(migrations_dir).await.unwrap();
    let error = migrate("test", &db_path, &migrator).await.unwrap_err();
    assert!(error.to_string().contains("failed to migrate test SQLite"));

    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(&db_path)
                .create_if_missing(false),
        )
        .await
        .unwrap();
    assert!(table_exists(&pool, "stale_schema").await.unwrap());
    assert!(!table_exists(&pool, "current_schema").await.unwrap());
    assert_eq!(
        sqlx::query_scalar::<_, i64>(sql!("SELECT id FROM stale_schema"))
            .fetch_one(&pool)
            .await
            .unwrap(),
        42
    );
}

#[tokio::test]
async fn migrate_rejects_unknown_migration_version() {
    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("test.db");
    let migrations_dir = temp.path().join("migrations");
    std::fs::create_dir(&migrations_dir).unwrap();
    write_table_migration(&migrations_dir, 1, "initial");
    write_table_migration(&migrations_dir, 3, "latest");
    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        r#"
        CREATE TABLE _sqlx_migrations (
            version BIGINT PRIMARY KEY,
            description TEXT NOT NULL,
            installed_on TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            success BOOLEAN NOT NULL,
            checksum BLOB NOT NULL,
            execution_time BIGINT NOT NULL
        );
        INSERT INTO _sqlx_migrations
            (version, description, success, checksum, execution_time)
        VALUES (2, 'unknown', TRUE, x'00', 0);
        "#,
    )
    .unwrap();
    drop(conn);
    let migrator = Migrator::new(migrations_dir).await.unwrap();

    let error = migrate("test", &db_path, &migrator).await.unwrap_err();

    assert!(format!("{error:#}").contains("migration 2"), "{error:#}");
}

#[tokio::test]
async fn migrate_rejects_legacy_history_without_restamping() {
    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("test.db");
    let migrations_dir = temp.path().join("migrations");
    std::fs::create_dir(&migrations_dir).unwrap();
    std::fs::write(
        migrations_dir.join("002_baseline.up.sql"),
        "CREATE TABLE baseline_schema (id INTEGER PRIMARY KEY);\n",
    )
    .unwrap();
    std::fs::write(
        migrations_dir.join("002_baseline.down.sql"),
        "DROP TABLE baseline_schema;\n",
    )
    .unwrap();
    std::fs::write(
        migrations_dir.join("003_next.up.sql"),
        "CREATE TABLE next_schema (id INTEGER PRIMARY KEY);\n",
    )
    .unwrap();
    std::fs::write(
        migrations_dir.join("003_next.down.sql"),
        "DROP TABLE next_schema;\n",
    )
    .unwrap();

    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        r#"
        CREATE TABLE baseline_schema (id INTEGER PRIMARY KEY);
        CREATE TABLE _sqlx_migrations (
            version BIGINT PRIMARY KEY,
            description TEXT NOT NULL,
            installed_on TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            success BOOLEAN NOT NULL,
            checksum BLOB NOT NULL,
            execution_time BIGINT NOT NULL
        );
        INSERT INTO _sqlx_migrations
            (version, description, success, checksum, execution_time)
        VALUES
            (1, 'old', TRUE, x'00', 0),
            (2, 'old_baseline', TRUE, x'00', 0);
        "#,
    )
    .unwrap();
    drop(conn);

    let migrator = Migrator::new(migrations_dir).await.unwrap();
    migrate("test", &db_path, &migrator).await.unwrap_err();

    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(&db_path)
                .create_if_missing(false),
        )
        .await
        .unwrap();
    assert!(table_exists(&pool, "baseline_schema").await.unwrap());
    assert!(!table_exists(&pool, "next_schema").await.unwrap());

    let versions: Vec<i64> = sqlx::query_scalar(sql!(
        "SELECT version FROM _sqlx_migrations ORDER BY version"
    ))
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(versions, vec![1, 2]);
    let preserved_checksum: Vec<u8> = sqlx::query_scalar(sql!(
        "SELECT checksum FROM _sqlx_migrations WHERE version = 2"
    ))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(preserved_checksum, vec![0]);
}

#[tokio::test]
async fn migrate_rejects_goose_history_without_importing() {
    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("test.db");
    let migrations_dir = temp.path().join("migrations");
    std::fs::create_dir(&migrations_dir).unwrap();
    std::fs::write(
        migrations_dir.join("002_baseline.up.sql"),
        "CREATE TABLE baseline_schema (id INTEGER PRIMARY KEY);\n",
    )
    .unwrap();
    std::fs::write(
        migrations_dir.join("002_baseline.down.sql"),
        "DROP TABLE baseline_schema;\n",
    )
    .unwrap();
    std::fs::write(
        migrations_dir.join("003_next.up.sql"),
        "CREATE TABLE next_schema (id INTEGER PRIMARY KEY);\n",
    )
    .unwrap();
    std::fs::write(
        migrations_dir.join("003_next.down.sql"),
        "DROP TABLE next_schema;\n",
    )
    .unwrap();

    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        r#"
        CREATE TABLE baseline_schema (id INTEGER PRIMARY KEY);
        CREATE TABLE goose_db_version (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            version_id INTEGER NOT NULL,
            is_applied BOOLEAN NOT NULL,
            tstamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        INSERT INTO goose_db_version (version_id, is_applied)
        VALUES
            (1, 1),
            (2, 1);
        "#,
    )
    .unwrap();
    drop(conn);

    let migrator = Migrator::new(migrations_dir).await.unwrap();
    migrate("test", &db_path, &migrator).await.unwrap_err();

    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(&db_path)
                .create_if_missing(false),
        )
        .await
        .unwrap();
    assert!(table_exists(&pool, "baseline_schema").await.unwrap());
    assert!(!table_exists(&pool, "next_schema").await.unwrap());

    assert!(!table_exists(&pool, "_sqlx_migrations").await.unwrap());
    let versions: Vec<i64> = sqlx::query_scalar(sql!(
        "SELECT version_id FROM goose_db_version WHERE is_applied = 1 ORDER BY version_id"
    ))
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(versions, vec![1, 2]);
}

fn write_table_migration(migrations_dir: &Path, version: i64, name: &str) {
    let prefix = format!("{version:03}_{name}");
    std::fs::write(
        migrations_dir.join(format!("{prefix}.up.sql")),
        format!("CREATE TABLE {name}_schema (id INTEGER PRIMARY KEY);\n"),
    )
    .unwrap();
    std::fs::write(
        migrations_dir.join(format!("{prefix}.down.sql")),
        format!("DROP TABLE {name}_schema;\n"),
    )
    .unwrap();
}

#[tokio::test]
async fn public_baseline_preserves_rejected_history() {
    let version = crate::baselines::PUBLIC_SQLITE_BASELINE;
    for damage in [
        "UPDATE _sqlx_migrations SET checksum = x'00'",
        "UPDATE _sqlx_migrations SET success = FALSE",
        "UPDATE _sqlx_migrations SET version = 1",
        "UPDATE _sqlx_migrations SET version = version + 1",
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
         SELECT version + 1, description, FALSE, checksum, execution_time FROM _sqlx_migrations",
    ] {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("test.db");
        let migrations_dir = temp.path().join("migrations");
        std::fs::create_dir(&migrations_dir).unwrap();
        std::fs::write(
            migrations_dir.join(format!("{version}_baseline.up.sql")),
            "CREATE TABLE evidence (value TEXT NOT NULL);",
        )
        .unwrap();
        let mut migrator = Migrator::new(migrations_dir).await.unwrap();
        migrate("test", &db_path, &migrator).await.unwrap();
        migrate("test", &db_path, &migrator).await.unwrap();
        let conn = Connection::open(&db_path).unwrap();
        conn.execute("INSERT INTO evidence VALUES ('retained')", [])
            .unwrap();
        conn.execute_batch(damage).unwrap();
        let history = |conn: &Connection| {
            conn.prepare("SELECT version, success, checksum FROM _sqlx_migrations ORDER BY version")
                .unwrap()
                .query_map([], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, bool>(1)?,
                        row.get::<_, Vec<u8>>(2)?,
                    ))
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        let before = history(&conn);
        drop(conn);

        migrator.set_ignore_missing(true);
        let result = migrate("test", &db_path, &migrator).await;

        assert!(result.is_err(), "accepted {damage}");
        let conn = Connection::open(&db_path).unwrap();
        assert_eq!(history(&conn), before);
        assert_eq!(
            conn.query_row("SELECT value FROM evidence", [], |row| row
                .get::<_, String>(0))
                .unwrap(),
            "retained"
        );
    }
}

fn public_test_migrators() -> (&'static Migrator, &'static Migrator) {
    static MIGRATORS: std::sync::LazyLock<(Migrator, Migrator)> = std::sync::LazyLock::new(|| {
        use sqlx::SqlSafeStr as _;
        use sqlx::migrate::MigrationType;
        use std::borrow::Cow;

        let migration = |sql: &'static str| {
            Migrator::with_migrations(vec![Migration::new(
                crate::baselines::PUBLIC_SQLITE_BASELINE,
                Cow::Borrowed("baseline"),
                MigrationType::Simple,
                sql.into_sql_str(),
                false,
            )])
        };
        (
            migration("CREATE INDEX jobs_by_status ON jobs(status);"),
            migration(
                "CREATE TABLE jobs (job_id TEXT PRIMARY KEY, status TEXT, lease_owner TEXT, payload TEXT);",
            ),
        )
    });
    (&MIGRATORS.0, &MIGRATORS.1)
}

/// A temporary directory for a test that commits to many file-backed
/// databases and does not test what survives a host crash. It is on
/// `/dev/shm` when that is a writable tmpfs with room, so an fsync costs
/// nothing and a stalled disk cannot slow the test; otherwise it is where
/// [`tempfile::tempdir`] puts it. Every write still reaches the page cache,
/// so reopening, restarting and a second connection see what they would on
/// disk.
fn tmpfs_tempdir() -> std::io::Result<tempfile::TempDir> {
    #[cfg(target_os = "linux")]
    {
        // Docker's default /dev/shm is 64 MiB, shared by the whole container.
        const MIN_FREE_BYTES: u64 = 16 * 1024 * 1024;
        let shm = std::path::Path::new("/dev/shm");
        if let Ok(stats) = nix::sys::statfs::statfs(shm)
            && stats.filesystem_type() == nix::sys::statfs::TMPFS_MAGIC
            && u64::try_from(stats.block_size())
                .is_ok_and(|size| stats.blocks_available().saturating_mul(size) >= MIN_FREE_BYTES)
            && let Ok(directory) = tempfile::tempdir_in(shm)
        {
            return Ok(directory);
        }
    }
    tempfile::tempdir()
}

#[tokio::test]
async fn embedded_migrations_accept_registered_revisions_and_preserve_history() {
    use sqlx::SqlSafeStr as _;
    use sqlx::migrate::MigrationType;
    use std::borrow::Cow;

    let (service, common) = public_test_migrators();
    for store in ["common", "test"] {
        let baseline = &if store == "common" { common } else { service }.migrations[0];
        let revisions: Vec<_> = ["original", "intermediate", "current", "unknown"]
            .iter()
            .map(|comment| {
                Migration::new(
                    baseline.version,
                    Cow::Borrowed("baseline"),
                    MigrationType::Simple,
                    sqlx::AssertSqlSafe(format!("-- {comment}\n{}", baseline.sql.as_ref()))
                        .into_sql_str(),
                    false,
                )
            })
            .collect();
        let digests: Vec<_> = revisions[..3]
            .iter()
            .map(|migration| hex::encode(&migration.checksum))
            .collect();
        let checksums = AcceptedChecksums::from_toml(&format!(
            "[[migrations]]\nstore = {store:?}\nversion = {}\naccepted_checksums = {digests:?}",
            baseline.version,
        ))
        .unwrap();
        let current = Migrator::with_migrations(vec![revisions[2].clone()]);
        let migrators = EmbeddedMigrators {
            service: if store == "test" { &current } else { service },
            common: Some(if store == "common" { &current } else { common }),
        };

        for previous in [None, Some(0), Some(1), Some(2), Some(3)] {
            let directory = tmpfs_tempdir().unwrap();
            let path = directory.path().join("database.sqlite");
            let before = if let Some(previous) = previous {
                let old = Migrator::with_migrations(vec![revisions[previous].clone()]);
                migrate_embedded(
                    "test",
                    &path,
                    EmbeddedMigrators {
                        service: if store == "test" { &old } else { service },
                        common: Some(if store == "common" { &old } else { common }),
                    },
                )
                .await
                .unwrap();
                let conn = Connection::open(&path).unwrap();
                conn.execute("INSERT INTO jobs (job_id) VALUES ('retained')", [])
                    .unwrap();
                Some(embedded_history(&conn))
            } else {
                None
            };

            for _ in 0..2 {
                let result = migrate_once("test", &path, migrators, &checksums).await;

                assert_eq!(result.is_ok(), previous != Some(3), "{store}: {result:?}");
            }
            let conn = Connection::open(&path).unwrap();
            if let Some(before) = before {
                assert_eq!(embedded_history(&conn), before);
                assert_eq!(
                    conn.query_row("SELECT job_id FROM jobs", [], |row| row.get::<_, String>(0))
                        .unwrap(),
                    "retained"
                );
            } else {
                assert_eq!(embedded_history(&conn).len(), 2);
            }
        }
    }
}

#[tokio::test]
async fn public_embedded_migrations_reject_both_histories_before_writes() {
    use sqlx::SqlSafeStr as _;
    use sqlx::migrate::MigrationType;
    use std::borrow::Cow;

    let (service, common) = public_test_migrators();
    let migrators = EmbeddedMigrators {
        service,
        common: Some(common),
    };
    let pending_version = crate::baselines::PUBLIC_SQLITE_BASELINE + 1;
    let mut common_migrations = common.iter().cloned().collect::<Vec<_>>();
    common_migrations.push(Migration::new(
        pending_version,
        Cow::Borrowed("pending shared work"),
        MigrationType::Simple,
        "CREATE TABLE pending_common_work (id INTEGER);".into_sql_str(),
        false,
    ));
    let next_common = Migrator::with_migrations(common_migrations);
    for table in ["_sqlx_migrations", "_space_common_schema_migrations"] {
        for change in ["checksum", "failed", "legacy", "future", "missing"] {
            let directory = tmpfs_tempdir().unwrap();
            let path = directory.path().join("database.sqlite");
            migrate_embedded("test", &path, migrators).await.unwrap();
            let conn = Connection::open(&path).unwrap();
            conn.execute(
                "INSERT INTO jobs VALUES ('retained', 'running', 'owner', 'intent')",
                [],
            )
            .unwrap();
            let mutation = match change {
                "checksum" => format!("UPDATE {table} SET checksum = x'00'"),
                "failed" => format!("UPDATE {table} SET success = 0"),
                "legacy" => format!("UPDATE {table} SET version = 1"),
                "future" => format!("UPDATE {table} SET version = version + 2"),
                "missing" => format!("DELETE FROM {table}"),
                _ => unreachable!(),
            };
            conn.execute_batch(&mutation).unwrap();
            let before = embedded_history(&conn);
            let schema_before: i64 = conn
                .pragma_query_value(None, "schema_version", |row| row.get(0))
                .unwrap();
            drop(conn);

            let result = migrate_embedded(
                "test",
                &path,
                EmbeddedMigrators {
                    service,
                    common: Some(&next_common),
                },
            )
            .await;

            assert!(result.is_err(), "{table} {change}");
            let conn = Connection::open(&path).unwrap();
            assert_eq!(embedded_history(&conn), before);
            assert_eq!(
                conn.query_row(
                    "SELECT COUNT(*) FROM sqlite_schema WHERE name = 'pending_common_work'",
                    [],
                    |row| row.get::<_, i64>(0)
                )
                .unwrap(),
                0
            );
            assert_eq!(
                conn.query_row(
                    "SELECT COUNT(*) FROM _space_common_schema_migrations WHERE version = ?1",
                    [pending_version],
                    |row| row.get::<_, i64>(0)
                )
                .unwrap(),
                0
            );
            assert_eq!(
                conn.pragma_query_value(None, "schema_version", |row| row.get::<_, i64>(0))
                    .unwrap(),
                schema_before
            );
            let row: (String, String, String) = conn
                .query_row(
                    "SELECT status, lease_owner, payload FROM jobs WHERE job_id = 'retained'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .unwrap();
            assert_eq!(row, ("running".into(), "owner".into(), "intent".into()));
        }
    }
}

fn embedded_history(conn: &Connection) -> Vec<(String, i64, bool, Vec<u8>)> {
    conn.prepare("SELECT 'service', version, success, checksum FROM _sqlx_migrations UNION ALL SELECT 'common', version, success, checksum FROM _space_common_schema_migrations ORDER BY 1, 2")
        .unwrap().query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))).unwrap().collect::<Result<_, _>>().unwrap()
}

#[tokio::test]
async fn public_common_with_legacy_service_preserves_rejected_store() {
    use sqlx::SqlSafeStr as _;
    use sqlx::migrate::MigrationType;
    use std::{borrow::Cow, sync::LazyLock};

    static SERVICE: LazyLock<Migrator> = LazyLock::new(|| {
        Migrator::with_migrations(vec![Migration::new(
            1,
            Cow::Borrowed("initial"),
            MigrationType::Simple,
            "CREATE TABLE service_state (id TEXT PRIMARY KEY);".into_sql_str(),
            false,
        )])
    });
    static COMMON: LazyLock<Migrator> = LazyLock::new(|| {
        let mut migrations = public_test_migrators()
            .1
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        migrations[0].version = 1;
        Migrator::with_migrations(migrations)
    });
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("database.sqlite");
    migrate_embedded(
        "test",
        &path,
        EmbeddedMigrators {
            service: &SERVICE,
            common: Some(&COMMON),
        },
    )
    .await
    .unwrap();
    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "INSERT INTO jobs VALUES ('retained', 'running', 'owner', 'intent')",
        [],
    )
    .unwrap();
    let before = embedded_history(&conn);
    let schema: i64 = conn
        .pragma_query_value(None, "schema_version", |row| row.get(0))
        .unwrap();
    drop(conn);

    let result = migrate_embedded(
        "test",
        &path,
        EmbeddedMigrators {
            service: &SERVICE,
            common: Some(public_test_migrators().1),
        },
    )
    .await;

    assert!(result.is_err());
    let conn = Connection::open(&path).unwrap();
    assert_eq!(embedded_history(&conn), before);
    assert_eq!(
        conn.pragma_query_value(None, "schema_version", |row| row.get::<_, i64>(0))
            .unwrap(),
        schema
    );
    assert_eq!(
        conn.query_row("SELECT lease_owner FROM jobs", [], |row| row
            .get::<_, String>(0))
            .unwrap(),
        "owner"
    );
}

#[tokio::test]
async fn public_embedded_migrations_resume_after_common_schema_initialization() {
    let (service, common) = public_test_migrators();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("database.sqlite");
    let conn = Connection::open(&path).unwrap();
    let baseline = common
        .iter()
        .find(|migration| migration.migration_type.is_up_migration())
        .unwrap();
    conn.execute_batch(baseline.sql.as_ref()).unwrap();
    // Model a database written by the former shared-schema runner, before
    // service initialization. SQLx must adopt its table without restamping it.
    conn.execute_batch(
        "CREATE TABLE _space_common_schema_migrations (
        version BIGINT PRIMARY KEY, description TEXT NOT NULL,
        installed_on TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        success BOOLEAN NOT NULL, checksum BLOB NOT NULL, execution_time BIGINT NOT NULL
    );",
    )
    .unwrap();
    conn.execute("INSERT INTO _space_common_schema_migrations VALUES (?1, 'baseline', '2026-01-01 00:00:00', TRUE, ?2, 42)",
        rusqlite::params![baseline.version, baseline.checksum.as_ref()]).unwrap();
    conn.execute(
        "INSERT INTO jobs VALUES ('retained', 'running', 'owner', 'intent')",
        [],
    )
    .unwrap();
    drop(conn);

    for _ in 0..2 {
        migrate_embedded(
            "test",
            &path,
            EmbeddedMigrators {
                service,
                common: Some(common),
            },
        )
        .await
        .unwrap();
    }

    let conn = Connection::open(&path).unwrap();
    assert_eq!(embedded_history(&conn).len(), 2);
    let recorded: (String, i64, Vec<u8>) = conn
        .query_row(
            "SELECT installed_on, execution_time, checksum FROM _space_common_schema_migrations",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        recorded,
        ("2026-01-01 00:00:00".into(), 42, baseline.checksum.to_vec())
    );
    assert_eq!(
        conn.query_row("SELECT payload FROM jobs", [], |row| row
            .get::<_, String>(0))
            .unwrap(),
        "intent"
    );
}

/// A catalog bundling `versions`, each of which creates `{prefix}_{version}`.
fn numbered_catalog(prefix: &str, versions: &[i64]) -> Migrator {
    use sqlx::SqlSafeStr as _;
    use sqlx::migrate::MigrationType;
    use std::borrow::Cow;

    Migrator::with_migrations(
        versions
            .iter()
            .map(|&version| {
                Migration::new(
                    version,
                    Cow::Borrowed("step"),
                    MigrationType::Simple,
                    sqlx::AssertSqlSafe(format!(
                        "CREATE TABLE {prefix}_{version} (id INTEGER PRIMARY KEY);"
                    ))
                    .into_sql_str(),
                    false,
                )
            })
            .collect(),
    )
}

/// The newer release's catalogs: three service and three shared migrations.
const NEWER: &[i64] = &[1, 2, 3];

/// A database the newer release migrated and then wrote to.
async fn newer_release_database(path: &Path) {
    let (service, common) = (
        numbered_catalog("service", NEWER),
        numbered_catalog("common", NEWER),
    );
    migrate_embedded(
        "test",
        path,
        EmbeddedMigrators {
            service: &service,
            common: Some(&common),
        },
    )
    .await
    .unwrap();
    Connection::open(path)
        .unwrap()
        .execute_batch("INSERT INTO service_1 VALUES (42); INSERT INTO common_1 VALUES (7);")
        .unwrap();
}

type StoredState = (
    Vec<(String, String)>,
    Vec<(String, i64, bool, Vec<u8>)>,
    Vec<(String, i64)>,
);

/// The schema, both histories and the rows written: everything a refused or
/// accepted rollback must leave as it found it.
fn stored_state(path: &Path) -> StoredState {
    let conn = Connection::open(path).unwrap();
    let schema = conn
        .prepare("SELECT name, sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY name")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let rows = conn
        .prepare(
            "SELECT 'service', id FROM service_1 UNION ALL SELECT 'common', id FROM common_1
             ORDER BY 1, 2",
        )
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    (schema, embedded_history(&conn), rows)
}

const SERVICE_HISTORY: &str = "_sqlx_migrations";
const COMMON_HISTORY: &str = "_space_common_schema_migrations";

/// What the newer release's database records before the older release starts.
#[derive(Clone, Copy)]
enum Recorded {
    /// Every migration succeeded with the checksum its catalog bundles.
    AsApplied,
    /// Migration 3 failed in this history.
    Failed(&'static str),
    /// Migration 2 records another well-formed checksum in this history.
    Modified(&'static str),
    /// Migration 2 is missing from this history.
    Missing(&'static str),
    /// Migration 3 records a checksum that isn't a SHA-384 digest.
    Malformed(&'static str),
}

#[derive(Clone, Copy, Debug)]
enum Outcome {
    /// Starts twice and leaves the store unchanged, as does the newer release
    /// afterwards.
    Starts,
    /// Refused with this history's message for this version.
    Invalid(&'static str, i64),
    /// Refused because the first history records newer migration 3 but the
    /// second doesn't record bundled migration 2.
    MissingBelowNewer(&'static str, &'static str),
}

/// Starts the older release, which bundles `older_service` and `older_common`
/// of the newer release's catalogs, on a database the newer release left as
/// `recorded`, and checks `outcome`.
async fn run_older_release(
    case: &'static str,
    older_service: &[i64],
    older_common: &[i64],
    recorded: Recorded,
    outcome: Outcome,
) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("database.sqlite");
    newer_release_database(&path).await;
    let change = match recorded {
        Recorded::AsApplied => None,
        Recorded::Failed(history) => Some(format!(
            "UPDATE {history} SET success = 0 WHERE version = 3"
        )),
        // A SHA-384 digest's length, so only the comparison refuses it.
        Recorded::Modified(history) => Some(format!(
            "UPDATE {history} SET checksum = zeroblob(48) WHERE version = 2"
        )),
        Recorded::Missing(history) => Some(format!("DELETE FROM {history} WHERE version = 2")),
        Recorded::Malformed(history) => Some(format!(
            "UPDATE {history} SET checksum = x'00' WHERE version = 3"
        )),
    };
    if let Some(change) = change {
        Connection::open(&path)
            .unwrap()
            .execute(&change, [])
            .unwrap();
    }
    let before = stored_state(&path);
    let (older_service, older_common) = (
        numbered_catalog("service", older_service),
        numbered_catalog("common", older_common),
    );
    let older = EmbeddedMigrators {
        service: &older_service,
        common: Some(&older_common),
    };

    let result = migrate_embedded("test", &path, older).await;

    match outcome {
        Outcome::Starts => {
            assert!(result.is_ok(), "{case}: {result:?}");
            assert_eq!(stored_state(&path), before, "{case}");
            migrate_embedded("test", &path, older).await.unwrap();
            assert_eq!(stored_state(&path), before, "{case}");
            // Rolling forward again applies nothing.
            let (newer_service, newer_common) = (
                numbered_catalog("service", NEWER),
                numbered_catalog("common", NEWER),
            );
            migrate_embedded(
                "test",
                &path,
                EmbeddedMigrators {
                    service: &newer_service,
                    common: Some(&newer_common),
                },
            )
            .await
            .unwrap();
        }
        Outcome::Invalid(history, version) => {
            let error = format!("{:#}", result.expect_err(case));
            assert!(
                error.ends_with(&format!(
                    "{history} has failed, modified, or unbundled migration {version}; \
                     see db/README.md"
                )),
                "{case}: {error}"
            );
        }
        Outcome::MissingBelowNewer(newer, missing) => {
            let error = format!("{:#}", result.expect_err(case));
            let expected = if newer == missing {
                format!(
                    "{newer} records newer migration 3 but not bundled migration 2; \
                     see db/README.md"
                )
            } else {
                format!(
                    "{newer} records newer migration 3 but {missing} does not record \
                     bundled migration 2; see db/README.md"
                )
            };
            assert!(error.ends_with(&expected), "{case}: {error}");
        }
    }
    assert_eq!(stored_state(&path), before, "{case}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_older_release_runs_on_newer_successful_migrations() {
    use Outcome::{Invalid, MissingBelowNewer, Starts};
    use Recorded::{AsApplied, Failed, Malformed, Missing, Modified};
    // (case, what the older release bundles of the service and shared
    // catalogs, what the database records, outcome)
    type Case = (
        &'static str,
        &'static [i64],
        &'static [i64],
        Recorded,
        Outcome,
    );
    let cases: [Case; 17] = [
        ("same release", NEWER, NEWER, AsApplied, Starts),
        ("service newer", &[1, 2], NEWER, AsApplied, Starts),
        ("common newer", NEWER, &[1, 2], AsApplied, Starts),
        ("two service newer", &[1], NEWER, AsApplied, Starts),
        ("both newer", &[1, 2], &[1], AsApplied, Starts),
        (
            "service withdrawn",
            &[1, 3],
            NEWER,
            AsApplied,
            Invalid(SERVICE_HISTORY, 2),
        ),
        (
            "common withdrawn",
            NEWER,
            &[1, 3],
            AsApplied,
            Invalid(COMMON_HISTORY, 2),
        ),
        (
            "service newer but failed",
            &[1, 2],
            NEWER,
            Failed(SERVICE_HISTORY),
            Invalid(SERVICE_HISTORY, 3),
        ),
        (
            "common newer but failed",
            NEWER,
            &[1, 2],
            Failed(COMMON_HISTORY),
            Invalid(COMMON_HISTORY, 3),
        ),
        (
            "bundled but failed",
            NEWER,
            NEWER,
            Failed(SERVICE_HISTORY),
            Invalid(SERVICE_HISTORY, 3),
        ),
        (
            "bundled but modified",
            &[1, 2],
            NEWER,
            Modified(COMMON_HISTORY),
            Invalid(COMMON_HISTORY, 2),
        ),
        (
            "service newer but bundled missing",
            &[1, 2],
            NEWER,
            Missing(SERVICE_HISTORY),
            MissingBelowNewer(SERVICE_HISTORY, SERVICE_HISTORY),
        ),
        (
            "common newer but bundled missing",
            NEWER,
            &[1, 2],
            Missing(COMMON_HISTORY),
            MissingBelowNewer(COMMON_HISTORY, COMMON_HISTORY),
        ),
        // The newer release applied the shared catalog in full before the
        // service one, and the service catalog in full after it.
        (
            "service newer but bundled common missing",
            &[1, 2],
            NEWER,
            Missing(COMMON_HISTORY),
            MissingBelowNewer(SERVICE_HISTORY, COMMON_HISTORY),
        ),
        (
            "common newer but bundled service missing",
            NEWER,
            &[1, 2],
            Missing(SERVICE_HISTORY),
            MissingBelowNewer(COMMON_HISTORY, SERVICE_HISTORY),
        ),
        (
            "service newer with a malformed checksum",
            &[1, 2],
            NEWER,
            Malformed(SERVICE_HISTORY),
            Invalid(SERVICE_HISTORY, 3),
        ),
        (
            "common newer with a malformed checksum",
            NEWER,
            &[1, 2],
            Malformed(COMMON_HISTORY),
            Invalid(COMMON_HISTORY, 3),
        ),
    ];
    // Each case has a database of its own, so they run at once.
    let runs: Vec<_> = cases
        .into_iter()
        .map(|(case, older_service, older_common, recorded, outcome)| {
            tokio::spawn(run_older_release(
                case,
                older_service,
                older_common,
                recorded,
                outcome,
            ))
        })
        .collect();
    for run in runs {
        run.await.unwrap();
    }
}

#[tokio::test]
async fn the_retired_acceptance_setting_changes_nothing() {
    // Malformed, and listing a withdrawn version: the release that read it
    // would have refused to start on either.
    if !pplx_space_test_env::enter_test_process(&[(
        RETIRED_ACCEPT_NEWER_MIGRATIONS,
        Some(std::ffi::OsStr::new("test:2,not an entry")),
    )]) {
        return;
    }
    run_older_release("newer", &[1, 2], &[1], Recorded::AsApplied, Outcome::Starts).await;
    run_older_release(
        "withdrawn",
        &[1, 3],
        NEWER,
        Recorded::AsApplied,
        Outcome::Invalid(SERVICE_HISTORY, 2),
    )
    .await;
}

#[tokio::test]
async fn the_retired_acceptance_setting_is_ignored_when_valid() {
    // Well formed, and listing none of the newer rows: the release that read
    // it would have refused newer migration 3 because it isn't listed.
    if !pplx_space_test_env::enter_test_process(&[(
        RETIRED_ACCEPT_NEWER_MIGRATIONS,
        Some(std::ffi::OsStr::new("test:2")),
    )]) {
        return;
    }
    run_older_release(
        "newer",
        &[1, 2],
        NEWER,
        Recorded::AsApplied,
        Outcome::Starts,
    )
    .await;
    // Nor does a valid entry admit a withdrawn migration.
    run_older_release(
        "withdrawn",
        &[1, 3],
        NEWER,
        Recorded::AsApplied,
        Outcome::Invalid(SERVICE_HISTORY, 2),
    )
    .await;
}

#[tokio::test]
async fn sqlx_refuses_a_history_that_changes_after_validation_accepted_a_newer_row() {
    use sqlx::migrate::MigrateError;

    // (case, what another runner does to the service history between
    // validation and this release's run, the error SQLx then returns)
    type Case = (&'static str, &'static str, fn(&MigrateError) -> bool);
    let cases: [Case; 2] = [
        (
            "records an unaccepted row",
            "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
             VALUES (4, 'concurrent', TRUE, x'00', 0)",
            |error| matches!(error, MigrateError::VersionMissing(4)),
        ),
        (
            "reverses the accepted row",
            "DROP TABLE service_3; DELETE FROM _sqlx_migrations WHERE version = 3",
            |error| matches!(error, MigrateError::ExecuteMigration(_, 3)),
        ),
    ];
    let checksums = AcceptedChecksums::from_toml("migrations = []").unwrap();
    let older_service = numbered_catalog("service", &[1, 2]);
    let common = numbered_catalog("common", NEWER);
    for (case, change, refused) in cases {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("database.sqlite");
        newer_release_database(&path).await;
        let validated = validate_schema(
            "test",
            &path,
            EmbeddedMigrators {
                service: &older_service,
                common: Some(&common),
            },
            &checksums,
        )
        .await
        .unwrap();
        assert_eq!(
            validated
                .service
                .accepted_newer
                .iter()
                .map(|(version, _)| *version)
                .collect::<Vec<_>>(),
            [3],
            "{case}"
        );
        Connection::open(&path)
            .unwrap()
            .execute_batch(change)
            .unwrap();
        let before = stored_state(&path);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(SqliteConnectOptions::new().filename(&path))
            .await
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();

        let result = checksums
            .run(
                "test",
                &with_newer_placeholders(&older_service, &validated.service.accepted_newer),
                &mut *conn,
            )
            .await;

        assert!(result.as_ref().is_err_and(refused), "{case}: {result:?}");
        drop(conn);
        pool.close().await;
        assert_eq!(stored_state(&path), before, "{case}");
    }
}
