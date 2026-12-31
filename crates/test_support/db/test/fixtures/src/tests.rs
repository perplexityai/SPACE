use std::sync::{Arc, Barrier, mpsc};
use std::time::Duration;

use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestEnv;
use sqlx::{Connection, PgConnection, PgPool};

use super::{
    SchemaVariant, TestDbResult, TestDepsPolicy, append_skip_record, check_migrations_current,
    end_connections, parse_image_ref, pg_test_db, quote_ident, report_dependency_skip_to,
    unavailable_dependency_outcome,
};

#[test]
fn parse_image_ref_handles_tags_digests_and_registry_ports() {
    let cases = [
        (
            "public.ecr.aws/docker/library/postgres:16-alpine",
            "public.ecr.aws/docker/library/postgres",
            "16-alpine",
        ),
        (
            "public.ecr.aws/docker/library/postgres:16-alpine@sha256:0123456789abcdef",
            "public.ecr.aws/docker/library/postgres",
            "16-alpine@sha256:0123456789abcdef",
        ),
        (
            "public.ecr.aws/docker/library/postgres@sha256:0123456789abcdef",
            "public.ecr.aws/docker/library/postgres@sha256",
            "0123456789abcdef",
        ),
        (
            "localhost:5000/postgres@sha256:0123456789abcdef",
            "localhost:5000/postgres@sha256",
            "0123456789abcdef",
        ),
        (
            "localhost:5000/postgres:16-alpine",
            "localhost:5000/postgres",
            "16-alpine",
        ),
    ];
    for (image, expected_name, expected_tag) in cases {
        let (name, tag) = parse_image_ref("TESTCONTAINERS_POSTGRES_IMAGE", image).unwrap();
        assert_eq!((name.as_str(), tag.as_str()), (expected_name, expected_tag));
        assert_eq!(format!("{name}:{tag}"), image);
    }

    for invalid in [
        "public.ecr.aws/docker/library/postgres",
        "localhost:5000/postgres",
        "postgres:",
        "postgres@sha256:",
        "postgres@invalid",
    ] {
        assert!(
            parse_image_ref("TESTCONTAINERS_POSTGRES_IMAGE", invalid).is_err(),
            "expected error for {invalid}"
        );
    }
}

#[test]
fn test_deps_are_required_unless_the_run_opts_out() {
    const OPTED_OUT: TestDepsPolicy = TestDepsPolicy::Optional {
        opted_out_by: "SPACE_TEST_DEPS_OPTIONAL is set",
    };
    const LEGACY_OPT_OUT: TestDepsPolicy = TestDepsPolicy::Optional {
        opted_out_by: "SPACE_CI_REQUIRE_TEST_DEPS is empty or 0",
    };
    const BY_DEFAULT: TestDepsPolicy = TestDepsPolicy::Required { required_by: None };
    const BY_CI: TestDepsPolicy = TestDepsPolicy::Required {
        required_by: Some("SPACE_CI_REQUIRE_TEST_DEPS is set"),
    };
    // (SPACE_CI_REQUIRE_TEST_DEPS, SPACE_TEST_DEPS_OPTIONAL, policy)
    for (require, optional, expected) in [
        (None, None, BY_DEFAULT),
        (None, Some("1"), OPTED_OUT),
        (None, Some("true"), OPTED_OUT),
        (None, Some("0"), BY_DEFAULT),
        (None, Some(""), BY_DEFAULT),
        // Every value CI may already set keeps its meaning: a requirement
        // outranks an opt-out inherited from the surrounding shell, and empty
        // or 0 stays optional, now saying so in each skip marker.
        (Some("1"), None, BY_CI),
        (Some("true"), None, BY_CI),
        (Some("1"), Some("1"), BY_CI),
        (Some("0"), None, LEGACY_OPT_OUT),
        (Some(""), None, LEGACY_OPT_OUT),
        (Some("0"), Some("1"), OPTED_OUT),
        (Some("0"), Some("0"), LEGACY_OPT_OUT),
    ] {
        assert_eq!(
            TestDepsPolicy::from_values(require, optional),
            expected,
            "SPACE_CI_REQUIRE_TEST_DEPS={require:?} SPACE_TEST_DEPS_OPTIONAL={optional:?}"
        );
    }
}

#[test]
fn the_policy_reads_each_variable_by_its_own_name() {
    let mut env = TestEnv::default();
    env.set("SPACE_CI_REQUIRE_TEST_DEPS", "1");
    assert_eq!(
        TestDepsPolicy::from_env(&env),
        TestDepsPolicy::Required {
            required_by: Some("SPACE_CI_REQUIRE_TEST_DEPS is set"),
        }
    );

    let mut env = TestEnv::default();
    env.set("SPACE_TEST_DEPS_OPTIONAL", "1");
    assert_eq!(
        TestDepsPolicy::from_env(&env),
        TestDepsPolicy::Optional {
            opted_out_by: "SPACE_TEST_DEPS_OPTIONAL is set",
        }
    );
}

#[test]
fn an_unavailable_dependency_fails_unless_opted_out_and_then_counts_a_skip() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("skips.log");

    let error = unavailable_dependency_outcome(
        TestDepsPolicy::Required { required_by: None },
        "redis",
        &"connection refused",
        Some(&log),
    )
    .unwrap_err()
    .to_string();
    // The failure has to tell whoever reads it what is missing and how to opt out.
    assert!(
        error.contains("redis") && error.contains("SPACE_TEST_DEPS_OPTIONAL=1"),
        "{error}"
    );
    // Required by the CI variable, the opt-out cannot help, so it is not offered.
    let error = unavailable_dependency_outcome(
        TestDepsPolicy::Required {
            required_by: Some("SPACE_CI_REQUIRE_TEST_DEPS is set"),
        },
        "redis",
        &"connection refused",
        Some(&log),
    )
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("SPACE_CI_REQUIRE_TEST_DEPS is set")
            && !error.contains("SPACE_TEST_DEPS_OPTIONAL=1"),
        "{error}"
    );
    assert!(!log.exists(), "a required dependency must not count a skip");

    unavailable_dependency_outcome(
        TestDepsPolicy::Optional {
            opted_out_by: "SPACE_TEST_DEPS_OPTIONAL is set",
        },
        "redis",
        &"connection refused",
        Some(&log),
    )
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(&log).unwrap(),
        "SPACE-TEST-DEP-SKIP: redis unavailable (SPACE_TEST_DEPS_OPTIONAL is set): \
         connection refused\n"
    );
}

#[test]
fn report_dependency_skip_appends_marker_lines_to_the_log_file() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("skips.log");

    report_dependency_skip_to("postgres unavailable: first", Some(&log)).unwrap();
    report_dependency_skip_to("redis unavailable: second", Some(&log)).unwrap();

    let contents = std::fs::read_to_string(&log).unwrap();
    assert_eq!(
        contents,
        "SPACE-TEST-DEP-SKIP: postgres unavailable: first\n\
         SPACE-TEST-DEP-SKIP: redis unavailable: second\n"
    );
}

#[test]
fn report_dependency_skip_without_log_env_only_writes_stderr() {
    // Must not panic or create files; stderr output is captured by the harness.
    report_dependency_skip_to("postgres unavailable: no log configured", None).unwrap();
}

#[test]
fn report_dependency_skip_keeps_each_record_on_one_line() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("skips.log");

    report_dependency_skip_to(
        "docker failed\ncaused by: daemon\r\nunavailable",
        Some(&log),
    )
    .unwrap();

    assert_eq!(
        std::fs::read_to_string(log).unwrap(),
        "SPACE-TEST-DEP-SKIP: docker failed caused by: daemon unavailable\n"
    );
}

#[test]
fn append_skip_record_preserves_concurrent_records() {
    const WRITERS: usize = 16;
    const RECORDS_PER_WRITER: usize = 1_000;

    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("skips.log");
    let barrier = Arc::new(Barrier::new(WRITERS));

    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let log = log.clone();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                for record in 0..RECORDS_PER_WRITER {
                    let line = format!("SPACE-TEST-DEP-SKIP: writer={writer} record={record}\n");
                    append_skip_record(&log, line.as_bytes()).unwrap();
                }
            })
        })
        .collect();
    for writer in writers {
        writer.join().unwrap();
    }

    let mut actual: Vec<_> = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    let mut expected: Vec<_> = (0..WRITERS)
        .flat_map(|writer| {
            (0..RECORDS_PER_WRITER)
                .map(move |record| format!("SPACE-TEST-DEP-SKIP: writer={writer} record={record}"))
        })
        .collect();
    actual.sort_unstable();
    expected.sort_unstable();
    assert_eq!(actual, expected);
}

#[test]
fn report_dependency_skip_surfaces_configured_log_errors() {
    let dir = tempfile::tempdir().unwrap();
    // A directory cannot be opened as the configured append-only log file.
    let result = report_dependency_skip_to("postgres unavailable: broken log", Some(dir.path()));

    let error = result.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::IsADirectory);
    assert!(
        error
            .to_string()
            .contains("failed to append SPACE_TEST_DEP_SKIP_LOG at")
    );
    assert!(error.to_string().contains(dir.path().to_str().unwrap()));
}

#[test]
fn report_dependency_skip_rejects_relative_log_paths() {
    let result = report_dependency_skip_to(
        "postgres unavailable: relative log",
        Some(std::path::Path::new("skips.log")),
    );

    assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::InvalidInput);
}

#[test]
fn schema_variant_names_round_trip_and_unknown_names_fail() {
    assert_eq!(SchemaVariant::parse(None).unwrap(), None);
    assert_eq!(SchemaVariant::parse(Some("")).unwrap(), None);
    for &variant in SchemaVariant::ALL {
        assert_eq!(
            SchemaVariant::parse(Some(variant.as_str())).unwrap(),
            Some(variant)
        );
    }
    // A misspelled variant must not run the suites against the default schema
    // and report them as passing against the variant.
    let error = SchemaVariant::parse(Some("execution-records-views")).unwrap_err();
    assert!(
        error.to_string().contains("execution-record-views"),
        "the error lists the known variants: {error}"
    );
}

#[cfg(unix)]
#[test]
fn schema_variant_values_that_are_not_utf8_fail() {
    use std::os::unix::ffi::OsStrExt as _;

    let mut env = TestEnv::default();
    env.set(
        super::SCHEMA_VARIANT_ENV,
        std::ffi::OsStr::from_bytes(b"execution-record-views\xff"),
    );
    // Read as unset, this would run the suites against the default schema.
    let error = SchemaVariant::from_environment(&env).unwrap_err();
    assert!(
        error.to_string().contains(super::SCHEMA_VARIANT_ENV),
        "the error names the variable: {error}"
    );
}

/// `end_connections` ends a test database's connections, including ones the
/// test still has checked out, and refuses new ones; the cleanup then drops
/// the database while the test still holds them.
#[tokio::test]
async fn cleanup_ends_held_connections_refuses_new_ones_and_drops_the_database() -> TestDbResult<()>
{
    let db = pg_test_db().await?;
    // Keeps the server up after `drop(db)`: without a shared server the
    // fixture runs its own container, and `db` holds the last reference to it.
    let server = Arc::clone(&db._shared_postgres);
    let name = db._cleanup.database_name.clone();
    let admin = PgPool::connect(&db._cleanup.admin_database_url).await?;
    let mut held = db.pool.acquire().await?;
    let _also_held = db.pool.acquire().await?;

    // A generous timeout: this checks what the cleanup waits for, not how
    // long it takes.
    assert!(end_connections(&admin, &name, Duration::from_secs(30)).await?);
    let remaining: i64 = sqlx::query_scalar(sql!(
        "SELECT count(*) FROM pg_stat_get_activity(NULL)
         WHERE datid = (SELECT oid FROM pg_database WHERE datname = $1)"
    ))
    .bind(&name)
    .fetch_one(&admin)
    .await?;
    assert_eq!(remaining, 0);
    let refused = PgConnection::connect(&db.database_url)
        .await
        .expect_err("the database must refuse new connections");
    // object_not_in_prerequisite_state: "not currently accepting connections".
    assert_eq!(
        refused
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref(),
        Some("55000"),
        "{refused}"
    );
    sqlx::query(sql!("SELECT 1"))
        .execute(&mut *held)
        .await
        .expect_err("an ended connection must not answer");

    // Dropped while the test still holds both connections.
    drop(db);
    let exists: bool = sqlx::query_scalar(sql!(
        "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)"
    ))
    .bind(&name)
    .fetch_one(&admin)
    .await?;
    assert!(!exists, "{name} survived its TestDb");
    // A database that is already gone has nothing to end.
    assert!(end_connections(&admin, &name, Duration::from_secs(30)).await?);
    admin.close().await;
    drop(server);
    Ok(())
}

/// A session still in a transaction that changed the database's
/// `pg_database` row blocks the cleanup's `ALTER DATABASE` until it ends. The
/// cleanup stops waiting for it, and the drop ends that session, as it did
/// before the cleanup ended connections itself.
#[tokio::test]
async fn cleanup_drops_a_database_whose_row_a_session_has_locked() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    // As in the test above. The thread below has no runtime to stop a
    // container from.
    let server = Arc::clone(&db._shared_postgres);
    let name = db._cleanup.database_name.clone();
    let admin = PgPool::connect(&db._cleanup.admin_database_url).await?;
    let mut locking = db.pool.acquire().await?;
    sqlx::query(sql!("BEGIN")).execute(&mut *locking).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "GRANT CONNECT ON DATABASE {} TO PUBLIC",
        quote_ident(&name)
    )))
    .execute(&mut *locking)
    .await?;
    // Without the row lock the cleanup's ALTER would not wait, and this test
    // would pass without reaching its lock timeout.
    let locked: bool = sqlx::query_scalar(sql!(
        "SELECT xmax::text <> '0' FROM pg_database WHERE datname = $1"
    ))
    .bind(&name)
    .fetch_one(&admin)
    .await?;
    assert!(
        locked,
        "the session must hold {name}'s pg_database row lock"
    );

    // On its own thread, so a cleanup that waits for the lock fails this test
    // instead of hanging it.
    let (dropped, wait) = mpsc::channel();
    std::thread::spawn(move || {
        drop(db);
        // Fails only if the test has stopped waiting.
        let _ = dropped.send(());
    });
    match wait.recv_timeout(Duration::from_secs(30)) {
        Ok(()) => {}
        Err(mpsc::RecvTimeoutError::Timeout) => {
            return Err(format!("dropping {name} waited 30 s for a session's lock").into());
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            return Err(format!("the thread dropping {name} panicked").into());
        }
    }

    let exists: bool = sqlx::query_scalar(sql!(
        "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)"
    ))
    .bind(&name)
    .fetch_one(&admin)
    .await?;
    assert!(!exists, "{name} survived its TestDb");
    sqlx::query(sql!("SELECT 1"))
        .execute(&mut *locking)
        .await
        .expect_err("the drop must end the session holding the lock");
    admin.close().await;
    drop(server);
    Ok(())
}

#[test]
fn test_image_ref_preserves_digest_on_tag() -> TestDbResult<()> {
    let (name, tag) = crate::test_image_ref(
        "SPACE_TEST_UNSET_IMAGE_REF_FOR_UNIT_TEST",
        crate::DEFAULT_POSTGRES_IMAGE,
    )?;
    assert_eq!(name, "public.ecr.aws/docker/library/postgres");
    assert!(
        tag.starts_with("16-alpine@sha256:"),
        "expected pinned tag with digest, got {tag}"
    );
    Ok(())
}

#[tokio::test]
async fn an_edited_added_or_removed_migration_fails_the_check() -> TestDbResult<()> {
    let directory = tempfile::tempdir()?;
    let first = directory.path().join("1_first.up.sql");
    let second = directory.path().join("2_second.up.sql");
    std::fs::write(&first, "SELECT 1;")?;
    let built = sqlx::migrate::Migrator::new(directory.path()).await?;
    check_migrations_current(&built, directory.path()).await?;

    std::fs::write(&first, "SELECT 2;")?;
    let edited = check_migrations_current(&built, directory.path()).await;
    std::fs::write(&first, "SELECT 1;")?;
    std::fs::write(&second, "SELECT 1;")?;
    let added = check_migrations_current(&built, directory.path()).await;
    std::fs::remove_file(&second)?;
    std::fs::remove_file(&first)?;
    let removed = check_migrations_current(&built, directory.path()).await;

    for (outcome, version) in [(edited, "{1}"), (added, "{2}"), (removed, "{1}")] {
        let error = outcome.expect_err("a changed migration set must fail");
        assert!(error.to_string().contains(version), "{error}");
    }
    Ok(())
}
