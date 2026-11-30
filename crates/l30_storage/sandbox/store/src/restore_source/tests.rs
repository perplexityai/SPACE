//! [`select_restore_source`] against Postgres: capture generation outranks
//! registration time, the pin outranks both, and the retry window bounds
//! which rows can outrank a retry's source.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{
    SEED_ORG_ID as SEED_ORG, SEED_USER_ID as SEED_USER, insert_ready_worker_node, try_pg_test_db,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_portability::{
    fresh_ready_snapshot_exists, latest_full_snapshot_ready,
    missing_suspending_pod_revert_eligibility, newest_full_snapshot_unambiguous,
    newest_suspend_snapshot_activity_current, newest_suspend_snapshot_current,
    pinned_capture_is_restore_source, restore_order_unordered,
    restore_retry_source_snapshot_exists, restore_retry_suspended_revert_snapshot_exists,
    snapshot_durable_copy_exists, snapshot_durable_for_source_release,
    suspend_snapshot_is_current_capture,
};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    RestoreSourceMode, RestoreSourcePlacement, RestoreSourceSelection, select_restore_source,
};

const FRESH: RestoreSourceMode = RestoreSourceMode::PlacementFresh;
const NEWEST: RestoreSourceMode = RestoreSourceMode::NewestFull;
const RETRY: RestoreSourceMode = RestoreSourceMode::Retry;
const NODE_FALLBACK: RestoreSourceMode = RestoreSourceMode::NodeLookup;

/// A sandbox in `lifecycle`, which entered it `lifecycle_minutes_ago`, placed
/// on `node` when one is given.
async fn insert_sandbox(
    pool: &PgPool,
    lifecycle: &str,
    lifecycle_minutes_ago: i32,
    node: Option<NodeId>,
) -> TestResult<Uuid> {
    let id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, lifecycle_changed_at,
             active_node_id, template_id, network_policy_generation)
         VALUES ($1, $2, $3, 'k8s', $4, NOW() - make_interval(mins => $5::INT),
                 $6, 'tmpl-restore-source-test', 1)"
    ))
    .bind(id)
    .bind(SEED_USER)
    .bind(SEED_ORG)
    .bind(lifecycle)
    .bind(lifecycle_minutes_ago)
    .bind(node)
    .execute(pool)
    .await?;
    Ok(id)
}

async fn pin(pool: &PgPool, sandbox: Uuid, artifact: Uuid) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'full',
                current_local_artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(sandbox)
    .bind(artifact)
    .execute(pool)
    .await?;
    Ok(())
}

async fn insert_node(pool: &PgPool) -> TestResult<NodeId> {
    let node = NodeId::new();
    insert_ready_worker_node(pool, node).await?;
    Ok(node)
}

/// One backup row of a full artifact.
struct Backup<'a> {
    artifact: Uuid,
    /// `suspend`, or `snapshot` for a user's named snapshot.
    origin: &'a str,
    state: &'a str,
    generation: Option<i64>,
    /// Registered this many minutes ago.
    minutes_ago: i32,
    uri: &'a str,
}

impl<'a> Backup<'a> {
    /// A ready suspend capture of a fresh artifact.
    fn suspend(generation: Option<i64>, minutes_ago: i32, uri: &'a str) -> Self {
        Self {
            artifact: Uuid::now_v7(),
            origin: "suspend",
            state: "ready",
            generation,
            minutes_ago,
            uri,
        }
    }
}

async fn insert_backup(pool: &PgPool, sandbox: Uuid, backup: &Backup<'_>) -> TestResult<Uuid> {
    let snapshot = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO snapshots (
             id, sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind,
             artifact_origin, artifact_snapshot_name, generation, org_id
         )
         VALUES ($1, $2, 'full', $3, NOW() - make_interval(mins => $4::INT), $5, 'full',
                 $6, CASE WHEN $6 = 'snapshot' THEN 'f-named' END, $7, $8)"
    ))
    .bind(snapshot)
    .bind(sandbox)
    .bind(backup.state)
    .bind(backup.minutes_ago)
    .bind(backup.artifact)
    .bind(backup.origin)
    .bind(backup.generation)
    .bind(SEED_ORG)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, $2, $3)"
    ))
    .bind(snapshot)
    .bind(backup.uri)
    .bind(SEED_ORG)
    .execute(pool)
    .await?;
    Ok(snapshot)
}

async fn selected_uri(
    pool: &PgPool,
    sandbox: Uuid,
    rule: RestoreSourceMode,
    placement: RestoreSourcePlacement<'_>,
) -> TestResult<Option<String>> {
    Ok(
        select_restore_source(pool, SandboxId::from_uuid(sandbox), rule, placement)
            .await?
            .selected()
            .map(|selected| selected.storage_connection_string),
    )
}

/// Suspends A, B, D and E captured generations 1, 2, 4 and 5. C's upload
/// failed, and its artifact was re-uploaded after E: a fresh row with the
/// newest registration time and generation 3. By registration time the
/// history reads A, B, D, E, C, and restoring C rolls back D and E. Both
/// unpinned rules restore E.
#[tokio::test(flavor = "current_thread")]
async fn a_re_upload_of_an_older_capture_does_not_outrank_the_latest_capture() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool, "suspended", 60, None).await?;
    let c_artifact = Uuid::now_v7();
    for backup in [
        Backup::suspend(Some(1), 50, "s3://test/a?region=us-east-1"),
        Backup::suspend(Some(2), 40, "s3://test/b?region=us-east-1"),
        Backup {
            artifact: c_artifact,
            state: "failed",
            ..Backup::suspend(Some(3), 30, "s3://test/c?region=us-east-1")
        },
        Backup::suspend(Some(4), 20, "s3://test/d?region=us-east-1"),
        Backup::suspend(Some(5), 10, "s3://test/e?region=us-east-1"),
        Backup {
            artifact: c_artifact,
            ..Backup::suspend(Some(3), 0, "s3://test/c-reupload?region=us-east-1")
        },
    ] {
        insert_backup(pool, sandbox, &backup).await?;
    }

    for rule in [FRESH, NEWEST] {
        assert_eq!(
            selected_uri(pool, sandbox, rule, RestoreSourcePlacement::Any)
                .await?
                .as_deref(),
            Some("s3://test/e?region=us-east-1"),
            "{rule:?}"
        );
    }
    Ok(())
}

/// What [`select_restore_source`] answers, as one comparable string: the
/// selected URI, `unordered` or `unavailable`.
async fn outcome(pool: &PgPool, sandbox: Uuid, rule: RestoreSourceMode) -> TestResult<String> {
    Ok(
        match select_restore_source(
            pool,
            SandboxId::from_uuid(sandbox),
            rule,
            RestoreSourcePlacement::Any,
        )
        .await?
        {
            RestoreSourceSelection::Selected(selected) => selected.storage_connection_string,
            RestoreSourceSelection::Unordered => "unordered".to_owned(),
            RestoreSourceSelection::Unavailable => "unavailable".to_owned(),
        },
    )
}

/// The execution of generation `generation`, started `minutes_ago`.
async fn insert_execution(
    pool: &PgPool,
    sandbox: Uuid,
    generation: i64,
    minutes_ago: i32,
) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions (
             sandbox_id, generation, pod_name, pod_namespace, state, active, created_at
         )
         VALUES ($1, $2, $3, 'sandboxes', 'suspended', FALSE,
                 NOW() - make_interval(mins => $4::INT))"
    ))
    .bind(sandbox)
    .bind(generation)
    .bind(format!("space-sbx-{}-g{generation}", sandbox.simple()))
    .bind(minutes_ago)
    .execute(pool)
    .await?;
    Ok(())
}

/// A capture without a generation ranks below a later execution's capture
/// only when that execution started after it first registered. Its own
/// registration and that capture's can't show the order: the later capture's
/// first backup may have been pruned, so a re-upload of it registers late
/// (`a` below), or it may first upload long after it was taken (`c`). Either
/// way the execution that took it started before `b` registered, so `b` may be
/// the latest capture, and the history refuses. When the execution started
/// after `b` registered, `b` is older, and its capture wins. A Direct sandbox
/// records no executions and keeps the registration order.
#[tokio::test(flavor = "current_thread")]
async fn a_capture_ranks_below_a_later_execution_only_when_that_execution_started_after_it()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // (case, execution of generation 5 started minutes ago or none, expected)
    for (case, execution_minutes_ago, expected) in [
        ("started before b", Some(50), "unordered"),
        ("started after b", Some(15), "s3://test/a?region=us-east-1"),
        (
            "a Direct sandbox, which has no execution history",
            None,
            "s3://test/a?region=us-east-1",
        ),
    ] {
        // `a`'s first backup is gone: its re-upload registered after `b`.
        let sandbox = insert_sandbox(pool, "suspended", 60, None).await?;
        let b = Uuid::now_v7();
        for backup in [
            Backup {
                artifact: b,
                ..Backup::suspend(None, 20, "s3://test/b?region=us-east-1")
            },
            Backup::suspend(Some(5), 10, "s3://test/a?region=us-east-1"),
            Backup {
                artifact: b,
                ..Backup::suspend(None, 5, "s3://test/b-again?region=us-east-1")
            },
        ] {
            insert_backup(pool, sandbox, &backup).await?;
        }
        if let Some(minutes_ago) = execution_minutes_ago {
            insert_execution(pool, sandbox, 5, minutes_ago).await?;
        } else {
            sqlx::query(sql!(
                "UPDATE sandboxes SET managed_by = 'space' WHERE id = $1"
            ))
            .bind(sandbox)
            .execute(pool)
            .await?;
        }
        for rule in [FRESH, NEWEST, NODE_FALLBACK] {
            assert_eq!(
                outcome(pool, sandbox, rule).await?,
                expected,
                "{case}, {rule:?}"
            );
        }
    }

    // `c` first uploaded after `b` registered, though its execution started
    // first.
    let sandbox = insert_sandbox(pool, "suspended", 60, None).await?;
    insert_backup(
        pool,
        sandbox,
        &Backup::suspend(None, 20, "s3://test/b?region=us-east-1"),
    )
    .await?;
    insert_backup(
        pool,
        sandbox,
        &Backup::suspend(Some(5), 10, "s3://test/c?region=us-east-1"),
    )
    .await?;
    insert_execution(pool, sandbox, 5, 30).await?;
    for rule in [FRESH, NEWEST, NODE_FALLBACK] {
        assert_eq!(
            outcome(pool, sandbox, rule).await?,
            "unordered",
            "late first upload, {rule:?}"
        );
    }
    Ok(())
}

/// A capture without a generation registered after one with a generation,
/// with no later execution's capture after it, has no order against it: it
/// may be the latest capture from a node that couldn't vouch for it, or a
/// re-upload of an older one. Every rule refuses that history explicitly,
/// whatever registered last, and whether the row without a generation is
/// ready or still uploading. A later execution's capture registered after it
/// ends the refusal: the capture without a generation is older. A re-upload
/// of an older capture with a generation registered after it doesn't: its
/// registration says nothing about when its capture was taken. Captures
/// without a generation registered before the first one with a generation
/// are ordered too: they predate recorded generations, and a capture with a
/// generation outranks them. A pinned row restores its pin whatever the
/// history.
#[tokio::test(flavor = "current_thread")]
async fn a_capture_without_a_generation_after_one_with_is_refused_unless_ordered() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let uri = |name: &str| format!("s3://test/{name}?region=us-east-1");
    let in_flight = |minutes_ago| Backup {
        state: "creating",
        ..Backup::suspend(None, minutes_ago, "s3://test/in-flight?region=us-east-1")
    };
    let gen_3 = Uuid::now_v7();
    let cases: [(&str, Vec<Backup<'_>>, &str); 5] = [
        (
            "re-upload without a generation after the latest capture with one",
            vec![
                Backup::suspend(Some(5), 50, "s3://test/gen-5?region=us-east-1"),
                Backup::suspend(None, 20, "s3://test/no-generation?region=us-east-1"),
            ],
            "unordered",
        ),
        (
            "row without a generation between one with a generation and an outranked re-upload",
            vec![
                Backup {
                    artifact: gen_3,
                    ..Backup::suspend(Some(3), 60, "s3://test/gen-3?region=us-east-1")
                },
                Backup::suspend(Some(5), 50, "s3://test/gen-5?region=us-east-1"),
                Backup::suspend(None, 20, "s3://test/no-generation?region=us-east-1"),
                Backup {
                    artifact: gen_3,
                    ..Backup::suspend(Some(3), 0, "s3://test/gen-3-reupload?region=us-east-1")
                },
            ],
            "unordered",
        ),
        (
            "upload without a generation in flight after the latest capture with one",
            vec![
                Backup::suspend(Some(5), 50, "s3://test/gen-5?region=us-east-1"),
                in_flight(10),
            ],
            "unordered",
        ),
        (
            "a later execution's capture registered after the one without a generation",
            vec![
                Backup::suspend(Some(5), 50, "s3://test/gen-5?region=us-east-1"),
                Backup::suspend(None, 30, "s3://test/no-generation?region=us-east-1"),
                Backup::suspend(Some(6), 10, "s3://test/gen-6?region=us-east-1"),
            ],
            "gen-6",
        ),
        (
            "captures from before generations were recorded",
            vec![
                Backup::suspend(None, 50, "s3://test/pre-1?region=us-east-1"),
                Backup::suspend(None, 40, "s3://test/pre-2?region=us-east-1"),
                Backup::suspend(Some(2), 30, "s3://test/gen-2?region=us-east-1"),
            ],
            "gen-2",
        ),
    ];
    let mut mismatches = Vec::new();
    for (name, backups, expected) in cases {
        let expected = if expected == "unordered" {
            expected.to_owned()
        } else {
            uri(expected)
        };
        let sandbox = insert_sandbox(pool, "suspended", 60, None).await?;
        for backup in &backups {
            insert_backup(pool, sandbox, backup).await?;
        }
        for rule in [FRESH, NEWEST, NODE_FALLBACK] {
            let actual = outcome(pool, sandbox, rule).await?;
            if actual != expected {
                mismatches.push(format!("{name}, {rule:?}: {actual}"));
            }
        }
        // The gates agree: a refused history releases no source and counts
        // as not restorable.
        for (gate, fragment) in [
            (
                "fresh_ready_snapshot_exists",
                fresh_ready_snapshot_exists("s"),
            ),
            (
                "latest_full_snapshot_ready",
                latest_full_snapshot_ready("s"),
            ),
            (
                "snapshot_durable_for_source_release",
                snapshot_durable_for_source_release("s"),
            ),
        ] {
            let holds: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(format!(
                "SELECT {fragment} FROM sandboxes s WHERE s.id = $1"
            ))))
            .bind(sandbox)
            .fetch_one(pool)
            .await?;
            if holds != (expected != "unordered") {
                mismatches.push(format!("{name}, {gate}: {holds}"));
            }
        }
        // The markerless revert proofs don't vouch for a refused history.
        for (proof, fragment) in [
            (
                "newest_full_snapshot_unambiguous",
                newest_full_snapshot_unambiguous("s"),
            ),
            (
                "newest_suspend_snapshot_activity_current",
                newest_suspend_snapshot_activity_current("s"),
            ),
            (
                "newest_suspend_snapshot_current",
                newest_suspend_snapshot_current("s"),
            ),
        ] {
            let holds: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(format!(
                "SELECT {fragment} FROM sandboxes s WHERE s.id = $1"
            ))))
            .bind(sandbox)
            .fetch_one(pool)
            .await?;
            if expected == "unordered" && holds {
                mismatches.push(format!("{name}, {proof}: vouches"));
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");

    // Pinned, the same refused history restores the pin.
    let sandbox = insert_sandbox(pool, "suspended", 60, None).await?;
    let with_generation = Backup::suspend(Some(5), 50, "s3://test/gen-5?region=us-east-1");
    insert_backup(pool, sandbox, &with_generation).await?;
    insert_backup(
        pool,
        sandbox,
        &Backup::suspend(None, 20, "s3://test/no-generation?region=us-east-1"),
    )
    .await?;
    pin(pool, sandbox, with_generation.artifact).await?;
    for rule in [FRESH, NEWEST, NODE_FALLBACK] {
        assert_eq!(
            outcome(pool, sandbox, rule).await?,
            uri("gen-5"),
            "{rule:?}"
        );
    }

    // So does a retry of a claimed restore whose window holds the pin: the
    // state its first attempt loaded.
    let sandbox = insert_sandbox(pool, "restoring", 0, None).await?;
    let with_generation = Backup::suspend(Some(5), 50, "s3://test/gen-5?region=us-east-1");
    insert_backup(pool, sandbox, &with_generation).await?;
    insert_backup(
        pool,
        sandbox,
        &Backup::suspend(None, 20, "s3://test/no-generation?region=us-east-1"),
    )
    .await?;
    pin(pool, sandbox, with_generation.artifact).await?;
    let retry_gate = |sandbox: Uuid| async move {
        sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql!(format!(
            "SELECT {} FROM sandboxes s WHERE s.id = $1",
            restore_retry_source_snapshot_exists("s")
        ))))
        .bind(sandbox)
        .fetch_one(pool)
        .await
    };
    // The history is unordered, and the retry and its gate still take the
    // pin. So they do once a later execution's capture in the window, which
    // the one without a generation registered after, outranks it: the first attempt
    // loaded the pin whatever ranked above it.
    for later in [false, true] {
        if later {
            insert_backup(
                pool,
                sandbox,
                &Backup::suspend(Some(7), 30, "s3://test/gen-7?region=us-east-1"),
            )
            .await?;
        }
        for rule in [RETRY, NODE_FALLBACK] {
            assert_eq!(
                outcome(pool, sandbox, rule).await?,
                uri("gen-5"),
                "{later}, {rule:?}"
            );
        }
        assert!(
            retry_gate(sandbox).await?,
            "{later}: the retry gate vouches for the pin"
        );
    }
    // Unpinned, an unordered window refuses, and so does the retry gate.
    let sandbox = insert_sandbox(pool, "restoring", 0, None).await?;
    for backup in [
        Backup::suspend(Some(5), 50, "s3://test/gen-5?region=us-east-1"),
        Backup::suspend(None, 20, "s3://test/no-generation?region=us-east-1"),
    ] {
        insert_backup(pool, sandbox, &backup).await?;
    }
    assert_eq!(outcome(pool, sandbox, RETRY).await?, "unordered");
    assert!(!retry_gate(sandbox).await?);
    Ok(())
}

/// Two histories that look unordered row by row and aren't. An artifact
/// whose first backup records no generation and whose later backup records
/// one is a single capture with a generation. And a restore retry's window
/// bounds its ambiguity: a row without a generation registered after the
/// claim, by the failed branch, doesn't make the pre-claim source ambiguous.
#[tokio::test(flavor = "current_thread")]
async fn rows_outside_the_choice_do_not_make_a_history_unordered() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool, "suspended", 60, None).await?;
    let first = Backup::suspend(None, 50, "s3://test/a-first?region=us-east-1");
    insert_backup(pool, sandbox, &first).await?;
    insert_backup(
        pool,
        sandbox,
        &Backup {
            generation: Some(5),
            minutes_ago: 30,
            uri: "s3://test/a-with-generation?region=us-east-1",
            ..first
        },
    )
    .await?;
    for rule in [FRESH, NEWEST, NODE_FALLBACK] {
        assert_eq!(
            outcome(pool, sandbox, rule).await?,
            "s3://test/a-with-generation?region=us-east-1",
            "{rule:?}"
        );
    }

    let sandbox = insert_sandbox(pool, "restoring", 15, None).await?;
    for backup in [
        Backup::suspend(Some(5), 50, "s3://test/source?region=us-east-1"),
        Backup::suspend(None, 5, "s3://test/failed-branch?region=us-east-1"),
    ] {
        insert_backup(pool, sandbox, &backup).await?;
    }
    for rule in [RETRY, NODE_FALLBACK] {
        assert_eq!(
            outcome(pool, sandbox, rule).await?,
            "s3://test/source?region=us-east-1",
            "{rule:?}"
        );
    }
    let gate: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(format!(
        "SELECT {} FROM sandboxes s WHERE s.id = $1",
        restore_retry_source_snapshot_exists("s")
    ))))
    .bind(sandbox)
    .fetch_one(pool)
    .await?;
    assert!(gate, "the retry gate agrees");

    // Nor can a later execution's capture the failed branch registered after
    // the claim order the window: before the claim, the capture without a
    // generation came after the one with a generation with nothing after it,
    // so the retry refuses.
    let sandbox = insert_sandbox(pool, "restoring", 15, None).await?;
    for backup in [
        Backup::suspend(Some(5), 50, "s3://test/gen-5?region=us-east-1"),
        Backup::suspend(None, 20, "s3://test/no-generation?region=us-east-1"),
        Backup::suspend(Some(7), 5, "s3://test/failed-branch?region=us-east-1"),
    ] {
        insert_backup(pool, sandbox, &backup).await?;
    }
    for rule in [RETRY, NODE_FALLBACK] {
        assert_eq!(outcome(pool, sandbox, rule).await?, "unordered", "{rule:?}");
    }
    let gate: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(format!(
        "SELECT {} FROM sandboxes s WHERE s.id = $1",
        restore_retry_source_snapshot_exists("s")
    ))))
    .bind(sandbox)
    .fetch_one(pool)
    .await?;
    assert!(!gate, "the retry gate agrees");

    // A window of captures without a generation stays legacy-ordered even
    // when the failed branch registers the sandbox's first capture with a
    // generation after the claim.
    let sandbox = insert_sandbox(pool, "restoring", 15, None).await?;
    for backup in [
        Backup::suspend(None, 50, "s3://test/older?region=us-east-1"),
        Backup::suspend(None, 30, "s3://test/newer?region=us-east-1"),
        Backup::suspend(Some(7), 5, "s3://test/failed-branch?region=us-east-1"),
    ] {
        insert_backup(pool, sandbox, &backup).await?;
    }
    for rule in [RETRY, NODE_FALLBACK] {
        assert_eq!(
            outcome(pool, sandbox, rule).await?,
            "s3://test/newer?region=us-east-1",
            "{rule:?}"
        );
    }

    // A node's lookup for a pinned restore whose pin's only pre-claim backup
    // failed, under a later execution's capture in the window, returns the
    // pin's backup redone after the claim, never the other capture.
    let sandbox = insert_sandbox(pool, "restoring", 15, None).await?;
    let pinned = Backup {
        state: "failed",
        ..Backup::suspend(Some(3), 50, "s3://test/pin-failed?region=us-east-1")
    };
    insert_backup(pool, sandbox, &pinned).await?;
    insert_backup(
        pool,
        sandbox,
        &Backup::suspend(Some(5), 30, "s3://test/other?region=us-east-1"),
    )
    .await?;
    insert_backup(
        pool,
        sandbox,
        &Backup {
            state: "ready",
            minutes_ago: 5,
            uri: "s3://test/pin-redone?region=us-east-1",
            ..pinned
        },
    )
    .await?;
    pin(pool, sandbox, pinned.artifact).await?;
    assert_eq!(
        outcome(pool, sandbox, NODE_FALLBACK).await?,
        "s3://test/pin-redone?region=us-east-1"
    );

    // A failed restore left the placement clock newer than the pin's backup:
    // the pin still restores, by retry and by a node's lookup, and the retry
    // gate vouches for it.
    let sandbox = insert_sandbox(pool, "restoring", 15, None).await?;
    let pinned = Backup::suspend(Some(5), 50, "s3://test/pinned?region=us-east-1");
    insert_backup(pool, sandbox, &pinned).await?;
    pin(pool, sandbox, pinned.artifact).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET placement_changed_at = NOW() - make_interval(mins => 20)
          WHERE id = $1"
    ))
    .bind(sandbox)
    .execute(pool)
    .await?;
    for rule in [RETRY, NODE_FALLBACK] {
        assert_eq!(
            outcome(pool, sandbox, rule).await?,
            "s3://test/pinned?region=us-east-1",
            "{rule:?}"
        );
    }
    let gate: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(format!(
        "SELECT {} FROM sandboxes s WHERE s.id = $1",
        restore_retry_source_snapshot_exists("s")
    ))))
    .bind(sandbox)
    .fetch_one(pool)
    .await?;
    assert!(gate, "the retry gate vouches for the pin");

    // A re-upload, registered after the last placement, of a capture taken
    // before it isn't fresh: its capture registered before the placement.
    // The sandbox ran since, and its latest capture hasn't registered.
    let sandbox = insert_sandbox(pool, "suspended", 60, None).await?;
    let before = Backup::suspend(None, 50, "s3://test/before?region=us-east-1");
    insert_backup(pool, sandbox, &before).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET placement_changed_at = NOW() - make_interval(mins => 30)
          WHERE id = $1"
    ))
    .bind(sandbox)
    .execute(pool)
    .await?;
    insert_backup(
        pool,
        sandbox,
        &Backup {
            minutes_ago: 10,
            uri: "s3://test/before-again?region=us-east-1",
            ..before
        },
    )
    .await?;
    assert_eq!(outcome(pool, sandbox, FRESH).await?, "unavailable");
    for (gate, fragment) in [
        (
            "fresh_ready_snapshot_exists",
            fresh_ready_snapshot_exists("s"),
        ),
        (
            "snapshot_durable_for_source_release",
            snapshot_durable_for_source_release("s"),
        ),
    ] {
        let holds: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(format!(
            "SELECT {fragment} FROM sandboxes s WHERE s.id = $1"
        ))))
        .bind(sandbox)
        .fetch_one(pool)
        .await?;
        assert!(!holds, "{gate}");
    }
    Ok(())
}

/// The re-upload regression: capture A, then a newer capture B, then a new backup
/// attempt of A's artifact. Every rule, and a retry of a claimed restore,
/// restores B, whether the captures record a generation or not, and when they
/// tie on it: the re-upload's capture registered with A's first backup.
#[tokio::test(flavor = "current_thread")]
async fn a_new_backup_of_an_older_capture_never_outranks_a_newer_capture() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for (a_generation, b_generation) in [(Some(1), Some(2)), (Some(5), Some(5)), (None, None)] {
        for lifecycle in ["suspended", "restoring"] {
            // A `restoring` row's claim is newer than every backup.
            let sandbox = insert_sandbox(pool, lifecycle, 0, None).await?;
            let a = Backup::suspend(a_generation, 50, "s3://test/a?region=us-east-1");
            insert_backup(pool, sandbox, &a).await?;
            insert_backup(
                pool,
                sandbox,
                &Backup::suspend(b_generation, 30, "s3://test/b?region=us-east-1"),
            )
            .await?;
            insert_backup(
                pool,
                sandbox,
                &Backup {
                    uri: "s3://test/a-again?region=us-east-1",
                    minutes_ago: 1,
                    ..a
                },
            )
            .await?;
            let rules: &[RestoreSourceMode] = if lifecycle == "restoring" {
                &[RETRY, NODE_FALLBACK]
            } else {
                &[FRESH, NEWEST, NODE_FALLBACK]
            };
            for &rule in rules {
                assert_eq!(
                    outcome(pool, sandbox, rule).await?,
                    "s3://test/b?region=us-east-1",
                    "{a_generation:?}, {lifecycle}, {rule:?}"
                );
            }
        }
    }
    Ok(())
}

/// A history that records no generation keeps registration order.
#[tokio::test(flavor = "current_thread")]
async fn a_history_without_generations_keeps_registration_order() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool, "suspended", 60, None).await?;
    for backup in [
        Backup::suspend(None, 50, "s3://test/old?region=us-east-1"),
        Backup::suspend(None, 10, "s3://test/mid?region=us-east-1"),
        Backup::suspend(None, 0, "s3://test/newest?region=us-east-1"),
    ] {
        insert_backup(pool, sandbox, &backup).await?;
    }

    for rule in [FRESH, NEWEST] {
        assert_eq!(
            selected_uri(pool, sandbox, rule, RestoreSourcePlacement::Any)
                .await?
                .as_deref(),
            Some("s3://test/newest?region=us-east-1"),
            "{rule:?}"
        );
    }
    Ok(())
}

/// A pinned row restores its pinned artifact, the newest of its backup
/// attempts, even when another artifact records a later generation or
/// registered later. A user's full named snapshot backed up after the
/// suspend is the case the Direct substrate used to restore.
#[tokio::test(flavor = "current_thread")]
async fn a_pinned_row_restores_its_pinned_artifact() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool, "suspended", 60, None).await?;
    let pinned = Uuid::now_v7();
    pin(pool, sandbox, pinned).await?;
    for backup in [
        Backup {
            artifact: pinned,
            ..Backup::suspend(Some(4), 30, "s3://test/pinned-1?region=us-east-1")
        },
        Backup {
            artifact: pinned,
            ..Backup::suspend(Some(4), 20, "s3://test/pinned-2?region=us-east-1")
        },
        Backup::suspend(Some(7), 10, "s3://test/other-artifact?region=us-east-1"),
        Backup {
            origin: "snapshot",
            ..Backup::suspend(None, 0, "s3://test/named?region=us-east-1")
        },
    ] {
        insert_backup(pool, sandbox, &backup).await?;
    }

    for rule in [FRESH, NEWEST] {
        assert_eq!(
            selected_uri(pool, sandbox, rule, RestoreSourcePlacement::Any)
                .await?
                .as_deref(),
            Some("s3://test/pinned-2?region=us-east-1"),
            "{rule:?}"
        );
    }
    Ok(())
}

/// A retry restores the latest capture registered before its claim. A
/// re-upload of an older capture inside the window doesn't outrank it, and
/// the failed branch's own later capture, registered after the claim,
/// neither outranks it nor is selected, even once that branch has pinned it:
/// a pin with no backup before the claim isn't the state the restore started
/// from. A node asking during the restore gets the retry's capture.
#[tokio::test(flavor = "current_thread")]
async fn a_retry_restores_the_latest_capture_in_its_source_window() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for pinned_by_the_failed_branch in [false, true] {
        let sandbox = insert_sandbox(pool, "restoring", 5, None).await?;
        let failed_branch = Backup::suspend(Some(6), 1, "s3://test/failed-branch?region=us-east-1");
        for backup in [
            &Backup::suspend(Some(5), 20, "s3://test/source?region=us-east-1"),
            &Backup::suspend(Some(3), 10, "s3://test/old-reupload?region=us-east-1"),
            &failed_branch,
        ] {
            insert_backup(pool, sandbox, backup).await?;
        }
        if pinned_by_the_failed_branch {
            pin(pool, sandbox, failed_branch.artifact).await?;
        }

        assert_eq!(
            [
                outcome(pool, sandbox, RETRY).await?,
                outcome(pool, sandbox, NODE_FALLBACK).await?,
            ],
            ["s3://test/source?region=us-east-1"; 2],
            "retry, then node lookup; pinned by the failed branch: {pinned_by_the_failed_branch}"
        );
    }
    Ok(())
}

/// On Direct, which keeps no execution history, C and A register without a
/// generation and generation-5 B after both, before the claim: B ranks them,
/// and the retry restores B. A backup of C registered after the claim that
/// records generation 5 doesn't change that. It would lend C generation 5,
/// and, as a capture with generation 5 first registered before A, keep B
/// from ranking A, leaving the retry's history unordered.
#[tokio::test(flavor = "current_thread")]
async fn a_backup_registered_after_the_claim_does_not_reorder_the_retry() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let gate = restore_retry_source_snapshot_exists("s");
    let sandbox = insert_sandbox(pool, "restoring", 5, None).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET managed_by = 'space' WHERE id = $1"
    ))
    .bind(sandbox)
    .execute(pool)
    .await?;
    let c = Backup::suspend(None, 30, "s3://test/c?region=us-east-1");
    insert_backup(pool, sandbox, &c).await?;
    for backup in [
        Backup::suspend(None, 20, "s3://test/a?region=us-east-1"),
        Backup::suspend(Some(5), 10, "s3://test/b?region=us-east-1"),
    ] {
        insert_backup(pool, sandbox, &backup).await?;
    }
    for rule in [RETRY, NODE_FALLBACK] {
        assert_eq!(
            outcome(pool, sandbox, rule).await?,
            "s3://test/b?region=us-east-1",
            "{rule:?}"
        );
    }
    assert!(gate_holds(pool, sandbox, &gate).await?);

    insert_backup(
        pool,
        sandbox,
        &Backup {
            generation: Some(5),
            minutes_ago: 1,
            uri: "s3://test/c-after-claim?region=us-east-1",
            ..c
        },
    )
    .await?;
    for rule in [RETRY, NODE_FALLBACK] {
        assert_eq!(
            outcome(pool, sandbox, rule).await?,
            "s3://test/b?region=us-east-1",
            "{rule:?}"
        );
    }
    assert!(gate_holds(pool, sandbox, &gate).await?);
    Ok(())
}

/// A newer failed full snapshot excuses an older ready one only as a failed
/// retry of the same artifact. A failed full-kind row with no artifact id,
/// which `snapshots_artifact_identity_check` rejects now but, being
/// `NOT VALID`, leaves in place from before it, names none, so it can't
/// prove that: it still makes the older capture stale, and the unpinned
/// retry has no source. A failed backup of the capture's own artifact
/// doesn't.
#[tokio::test(flavor = "current_thread")]
async fn a_newer_failed_row_without_an_artifact_id_keeps_a_retry_off_older_captures() -> TestResult
{
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // This test's own database: recreate a row from before the check.
    sqlx::query(sql!(
        "ALTER TABLE snapshots DROP CONSTRAINT snapshots_artifact_identity_check"
    ))
    .execute(pool)
    .await?;
    for markerless in [true, false] {
        let sandbox = insert_sandbox(pool, "restoring", 5, None).await?;
        let capture = Backup::suspend(None, 20, "s3://test/older?region=us-east-1");
        insert_backup(pool, sandbox, &capture).await?;
        if markerless {
            sqlx::query(sql!(
                "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, artifact_kind, org_id)
                 VALUES ($1, $2, 'full', 'failed', NOW() - INTERVAL '10 minutes', 'full', $3)"
            ))
            .bind(Uuid::now_v7())
            .bind(sandbox)
            .bind(SEED_ORG)
            .execute(pool)
            .await?;
        } else {
            insert_backup(
                pool,
                sandbox,
                &Backup {
                    state: "failed",
                    minutes_ago: 10,
                    uri: "s3://test/failed-retry?region=us-east-1",
                    ..capture
                },
            )
            .await?;
        }
        let expected = if markerless {
            "unavailable"
        } else {
            "s3://test/older?region=us-east-1"
        };
        assert_eq!(
            outcome(pool, sandbox, RETRY).await?,
            expected,
            "markerless {markerless}"
        );
    }
    Ok(())
}

/// A full named snapshot backed up after the suspend and before the claim
/// isn't the state the restore started from: the retry, and a node asking on
/// the restore's behalf, load the suspend, whether or not the row is pinned.
#[tokio::test(flavor = "current_thread")]
async fn a_retry_never_restores_a_named_snapshot() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for pinned_row in [true, false] {
        let sandbox = insert_sandbox(pool, "restoring", 5, None).await?;
        let suspended = Uuid::now_v7();
        if pinned_row {
            pin(pool, sandbox, suspended).await?;
        }
        for backup in [
            Backup {
                artifact: suspended,
                ..Backup::suspend(Some(5), 20, "s3://test/suspend?region=us-east-1")
            },
            // Generationless, as a node registers a named snapshot.
            Backup {
                origin: "snapshot",
                ..Backup::suspend(None, 10, "s3://test/named?region=us-east-1")
            },
        ] {
            insert_backup(pool, sandbox, &backup).await?;
        }

        for rule in [RETRY, NODE_FALLBACK] {
            assert_eq!(
                selected_uri(pool, sandbox, rule, RestoreSourcePlacement::Any)
                    .await?
                    .as_deref(),
                Some("s3://test/suspend?region=us-east-1"),
                "pinned {pinned_row}, {rule:?}"
            );
        }
    }
    Ok(())
}

/// A retry whose pin predates the claim restores only the pin, so while the
/// pin's pre-claim backup failed and nothing redid it, the retry has no
/// source, and the retry gate agrees: a later execution's ready capture in
/// the window doesn't vouch. Once the pin's backup is redone in the window,
/// both restore it.
#[tokio::test(flavor = "current_thread")]
async fn the_retry_gate_vouches_only_for_the_pin_a_claim_started_from() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let gate = restore_retry_source_snapshot_exists("s");
    let sandbox = insert_sandbox(pool, "restoring", 15, None).await?;
    let pinned = Backup {
        state: "failed",
        ..Backup::suspend(Some(3), 50, "s3://test/pin-failed?region=us-east-1")
    };
    insert_backup(pool, sandbox, &pinned).await?;
    insert_backup(
        pool,
        sandbox,
        &Backup::suspend(Some(5), 30, "s3://test/other?region=us-east-1"),
    )
    .await?;
    pin(pool, sandbox, pinned.artifact).await?;
    assert_eq!(outcome(pool, sandbox, RETRY).await?, "unavailable");
    assert!(!gate_holds(pool, sandbox, &gate).await?);

    insert_backup(
        pool,
        sandbox,
        &Backup {
            state: "ready",
            minutes_ago: 20,
            uri: "s3://test/pin-redone?region=us-east-1",
            ..pinned
        },
    )
    .await?;
    assert_eq!(
        outcome(pool, sandbox, RETRY).await?,
        "s3://test/pin-redone?region=us-east-1"
    );
    assert!(gate_holds(pool, sandbox, &gate).await?);
    Ok(())
}

/// Whether `fragment`, over the sandbox aliased `s`, holds for `sandbox`.
async fn gate_holds(pool: &PgPool, sandbox: Uuid, fragment: &str) -> TestResult<bool> {
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(format!(
        "SELECT {fragment} FROM sandboxes s WHERE s.id = $1"
    ))))
    .bind(sandbox)
    .fetch_one(pool)
    .await?)
}

/// A named snapshot is taken while the sandbox runs, so one of the same
/// execution registered after its suspend capture is older state: an unpinned
/// first attempt restores the suspend under every rule. One of a later
/// execution outranks the suspend, and the restore waits rather than load
/// either. The source-release gate agrees: with no suspend capture to restore,
/// the source isn't released. An evacuation-marked row releases on the
/// suspend capture too, newest among suspend captures, as the evacuation
/// restore selects.
///
/// A give-up keeps a row only for a suspend capture, and a named snapshot's
/// backup keeps none. Nothing restores the sandbox from one and no pin
/// accepts one, so a row with only that left would block its node for good:
/// one whose suspend capture a later execution's named snapshot outranks,
/// which no pin accepts either, and one whose suspend capture never uploaded.
#[tokio::test(flavor = "current_thread")]
async fn an_unpinned_restore_never_takes_a_named_snapshot() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let suspend = "s3://test/suspend?region=us-east-1";
    // (case, named snapshot's generation, evacuation-marked, expected, released)
    for (case, named_generation, evacuation, expected, released) in [
        ("same execution", Some(5_i64), false, suspend, true),
        ("same execution, evacuating", Some(5), true, suspend, true),
        ("later execution", Some(6), false, "unavailable", false),
    ] {
        let sandbox = insert_sandbox(pool, "suspended", 30, None).await?;
        if evacuation {
            sqlx::query(sql!(
                "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1"
            ))
            .bind(sandbox)
            .execute(pool)
            .await?;
        }
        for backup in [
            Backup::suspend(Some(5), 20, "s3://test/suspend?region=us-east-1"),
            Backup {
                origin: "snapshot",
                ..Backup::suspend(named_generation, 10, "s3://test/named?region=us-east-1")
            },
        ] {
            insert_backup(pool, sandbox, &backup).await?;
        }
        for rule in [FRESH, NEWEST, NODE_FALLBACK] {
            assert_eq!(
                outcome(pool, sandbox, rule).await?,
                expected,
                "{case}, {rule:?}"
            );
        }
        let release = snapshot_durable_for_source_release("s");
        assert_eq!(
            gate_holds(pool, sandbox, &release).await?,
            released,
            "{case}"
        );
        // A give-up keeps exactly the rows with a suspend capture to restore.
        let copy = snapshot_durable_copy_exists("s");
        assert_eq!(gate_holds(pool, sandbox, &copy).await?, released, "{case}");
    }

    // The suspend capture never uploaded, and the named snapshot's backup is
    // the only ready one.
    let sandbox = insert_sandbox(pool, "suspended", 30, None).await?;
    for backup in [
        Backup {
            state: "failed",
            ..Backup::suspend(Some(5), 20, "s3://test/suspend?region=us-east-1")
        },
        Backup {
            origin: "snapshot",
            ..Backup::suspend(Some(5), 10, "s3://test/named?region=us-east-1")
        },
    ] {
        insert_backup(pool, sandbox, &backup).await?;
    }
    for rule in [FRESH, NEWEST, NODE_FALLBACK] {
        assert_eq!(
            outcome(pool, sandbox, rule).await?,
            "unavailable",
            "{rule:?}"
        );
    }
    for gate in [
        snapshot_durable_for_source_release("s"),
        snapshot_durable_copy_exists("s"),
    ] {
        assert!(!gate_holds(pool, sandbox, &gate).await?);
    }
    Ok(())
}

/// A node registers a named snapshot without a generation: only a suspend's
/// capture record vouches for one. Taken while a later execution runs, it
/// can't rank, yet an unpinned restore never loads it, so it doesn't make the
/// suspend captures unordered: the restore takes execution 6's capture, and
/// the drain releases on it.
#[tokio::test(flavor = "current_thread")]
async fn a_named_snapshot_without_a_generation_leaves_the_captures_ordered() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool, "suspended", 10, None).await?;
    insert_execution(pool, sandbox, 5, 60).await?;
    insert_execution(pool, sandbox, 6, 40).await?;
    for backup in [
        Backup::suspend(Some(5), 50, "s3://test/gen5?region=us-east-1"),
        Backup {
            origin: "snapshot",
            ..Backup::suspend(None, 30, "s3://test/named?region=us-east-1")
        },
        Backup::suspend(Some(6), 20, "s3://test/gen6?region=us-east-1"),
    ] {
        insert_backup(pool, sandbox, &backup).await?;
    }
    for rule in [FRESH, NEWEST, NODE_FALLBACK] {
        assert_eq!(
            outcome(pool, sandbox, rule).await?,
            "s3://test/gen6?region=us-east-1",
            "{rule:?}"
        );
    }
    let release = snapshot_durable_for_source_release("s");
    assert!(gate_holds(pool, sandbox, &release).await?);
    Ok(())
}

/// A restore's window can order a history the suspended selector refuses: a
/// capture without a generation that registered before the last placement,
/// after execution 5 started, leaves the history unordered, and the window
/// excludes it. Reverting the row to `suspended` and clearing its placement
/// clock would leave it a restore that refuses where the retry restores, so
/// the revert proof doesn't hold and `restore_revert_forfeits_source_window`
/// tells the rollback to keep `lifecycle = 'restoring'` even when no
/// post-claim snapshot exists. Conversely, a pre-claim named snapshot
/// (`artifact_origin = 'snapshot'`) or a post-claim backup retry of a
/// pre-claim suspend artifact doesn't hold the row in `restoring`, so a
/// suspend backup finishing after the claim can restore once reverted. The
/// rollback that acts on these answers is covered where it's decided, in the
/// Kubernetes store's restore-revert tests.
#[tokio::test(flavor = "current_thread")]
async fn a_revert_never_trades_the_window_for_an_unordered_history() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let revert = restore_retry_suspended_revert_snapshot_exists("s");
    let forfeits = pplx_space_sandbox_portability::restore_revert_forfeits_source_window("s");
    let unordered = restore_order_unordered("s");
    for with_unranked in [true, false] {
        let sandbox = insert_sandbox(pool, "restoring", 15, None).await?;
        insert_execution(pool, sandbox, 5, 60).await?;
        if with_unranked {
            insert_backup(
                pool,
                sandbox,
                &Backup::suspend(None, 40, "s3://test/unranked?region=us-east-1"),
            )
            .await?;
        }
        insert_backup(
            pool,
            sandbox,
            &Backup::suspend(Some(5), 20, "s3://test/source?region=us-east-1"),
        )
        .await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET placement_changed_at = NOW() - make_interval(mins => 30)
              WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        let case = format!("unranked capture {with_unranked}");
        assert_eq!(
            gate_holds(pool, sandbox, &unordered).await?,
            with_unranked,
            "{case}"
        );
        assert_eq!(
            outcome(pool, sandbox, RETRY).await?,
            "s3://test/source?region=us-east-1",
            "{case}"
        );
        assert_eq!(
            gate_holds(pool, sandbox, &revert).await?,
            !with_unranked,
            "{case}"
        );
        assert_eq!(
            gate_holds(pool, sandbox, &forfeits).await?,
            with_unranked,
            "{case}"
        );
    }

    // Pre-claim named snapshot (`snapshot`) or pre-claim failed suspend attempt
    // whose retry completes post-claim: neither forfeits a source window.
    for case in ["named_pre_claim", "retried_pre_claim_suspend"] {
        let sandbox = insert_sandbox(pool, "restoring", 15, None).await?;
        let artifact = Uuid::now_v7();
        match case {
            "named_pre_claim" => {
                insert_backup(
                    pool,
                    sandbox,
                    &Backup {
                        origin: "snapshot",
                        ..Backup::suspend(None, 25, "s3://test/named?region=us-east-1")
                    },
                )
                .await?;
            }
            "retried_pre_claim_suspend" => {
                insert_backup(
                    pool,
                    sandbox,
                    &Backup {
                        artifact,
                        state: "failed",
                        ..Backup::suspend(Some(5), 25, "s3://test/failed-attempt?region=us-east-1")
                    },
                )
                .await?;
            }
            _ => unreachable!(),
        }
        insert_backup(
            pool,
            sandbox,
            &Backup {
                artifact,
                ..Backup::suspend(Some(5), 5, "s3://test/post-claim-suspend?region=us-east-1")
            },
        )
        .await?;
        assert!(!gate_holds(pool, sandbox, &forfeits).await?, "{case}");
    }

    // A marked row whose current artifact has no durable backup yet must not
    // treat an older pre-claim snapshot as forfeiting a retry window when no
    // post-claim snapshot exists: rollback converges to `suspended`.
    let marked_without_backup = insert_sandbox(pool, "restoring", 15, None).await?;
    insert_backup(
        pool,
        marked_without_backup,
        &Backup::suspend(Some(4), 25, "s3://test/older-cycle?region=us-east-1"),
    )
    .await?;
    pin(pool, marked_without_backup, Uuid::now_v7()).await?;
    assert!(!gate_holds(pool, marked_without_backup, &revert).await?);
    assert!(!gate_holds(pool, marked_without_backup, &forfeits).await?);
    Ok(())
}

/// The placement-fresh gate vouches for an unpinned row only with a suspend
/// capture, as its restore loads: a named snapshot's backup alone is a copy
/// no unpinned restore takes.
#[tokio::test(flavor = "current_thread")]
async fn the_fresh_gate_never_vouches_with_a_named_snapshot() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let fresh = fresh_ready_snapshot_exists("s");
    for (origin, vouched) in [("snapshot", false), ("suspend", true)] {
        let sandbox = insert_sandbox(pool, "suspended", 30, None).await?;
        let backup = Backup {
            origin,
            ..Backup::suspend(Some(5), 20, "s3://test/only?region=us-east-1")
        };
        insert_backup(pool, sandbox, &backup).await?;
        assert_eq!(
            gate_holds(pool, sandbox, &fresh).await?,
            vouched,
            "{origin}"
        );
        let expected = if vouched {
            "s3://test/only?region=us-east-1"
        } else {
            "unavailable"
        };
        assert_eq!(outcome(pool, sandbox, FRESH).await?, expected, "{origin}");
    }
    Ok(())
}

/// A later suspend capture of another artifact holds the source, since it may
/// hold bytes only the source node has. An upload in flight holds it until it
/// finishes, or the stuck-snapshot reaper fails it. A failed one holds it
/// too, marked or not: a restore's retry refuses the ready copy it follows,
/// so releasing the source would leave the retry nothing to restore. A forced
/// drain re-uploads the failed capture's bytes, or an operator pins a
/// capture. A give-up keeps the row, marked or not, for the ready copy: its
/// retry refuses a copy a later capture follows, but an operator can pin it.
#[tokio::test(flavor = "current_thread")]
async fn a_later_capture_holds_the_source_only_while_it_can_land() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // (later capture's state, its generation, evacuation-marked, released)
    for (state, generation, evacuation, released) in [
        ("creating", 5_i64, false, false),
        ("creating", 6, false, false),
        ("failed", 5, false, false),
        ("failed", 6, false, false),
        ("failed", 5, true, false),
        ("failed", 6, true, false),
    ] {
        let case = format!("{state}, generation {generation}, evacuation {evacuation}");
        let sandbox = insert_sandbox(pool, "suspended", 30, None).await?;
        if evacuation {
            sqlx::query(sql!(
                "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1"
            ))
            .bind(sandbox)
            .execute(pool)
            .await?;
        }
        for backup in [
            Backup::suspend(Some(5), 20, "s3://test/ready?region=us-east-1"),
            Backup {
                state,
                ..Backup::suspend(Some(generation), 10, "s3://test/later?region=us-east-1")
            },
        ] {
            insert_backup(pool, sandbox, &backup).await?;
        }
        let release = snapshot_durable_for_source_release("s");
        assert_eq!(
            gate_holds(pool, sandbox, &release).await?,
            released,
            "{case}"
        );
        // The give-up runs only once no upload is in flight. Then the row
        // keeps the ready copy, marked or not: it isn't restored from it
        // automatically, but an operator can pin it.
        if state == "failed" {
            let copy = snapshot_durable_copy_exists("s");
            assert!(gate_holds(pool, sandbox, &copy).await?, "{case}");
        }
        // The newest-full rule waits past any newer capture, ready or not.
        assert_eq!(
            outcome(pool, sandbox, NEWEST).await?,
            "unavailable",
            "{case}, NEWEST"
        );
        // A first attempt loads the ready copy unless a later execution's
        // capture outranks it. The release agrees with the retry
        // that may follow: the source is released only for a copy the retry
        // restores, and the retry refuses one a failed capture follows.
        if !evacuation {
            let first_attempt = if generation == 5 {
                "s3://test/ready?region=us-east-1"
            } else {
                "unavailable"
            };
            for rule in [FRESH, NODE_FALLBACK] {
                assert_eq!(
                    outcome(pool, sandbox, rule).await?,
                    first_attempt,
                    "{case}, {rule:?}"
                );
            }
        }
        if !evacuation && state == "failed" {
            sqlx::query(sql!(
                "UPDATE sandboxes SET lifecycle = 'restoring', lifecycle_changed_at = NOW()
                  WHERE id = $1"
            ))
            .bind(sandbox)
            .execute(pool)
            .await?;
            let retry = if released {
                "s3://test/ready?region=us-east-1"
            } else {
                "unavailable"
            };
            assert_eq!(outcome(pool, sandbox, RETRY).await?, retry, "{case}");
        }
    }
    Ok(())
}

/// A give-up keeps an unordered history's last ready copy though later
/// captures outrank it, as long as none of them uploaded: a capture with a
/// higher generation and a later one without a generation both failed. The
/// source isn't released for it, since its restore refuses.
#[tokio::test(flavor = "current_thread")]
async fn a_give_up_keeps_an_unordered_historys_outranked_copy() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool, "suspended", 30, None).await?;
    for backup in [
        Backup::suspend(Some(3), 25, "s3://test/three?region=us-east-1"),
        Backup {
            state: "failed",
            ..Backup::suspend(Some(5), 20, "s3://test/five?region=us-east-1")
        },
        Backup {
            state: "failed",
            ..Backup::suspend(None, 10, "s3://test/unranked?region=us-east-1")
        },
    ] {
        insert_backup(pool, sandbox, &backup).await?;
    }
    let copy = snapshot_durable_copy_exists("s");
    assert!(gate_holds(pool, sandbox, &copy).await?);
    let release = snapshot_durable_for_source_release("s");
    assert!(!gate_holds(pool, sandbox, &release).await?);
    assert_eq!(outcome(pool, sandbox, FRESH).await?, "unordered");
    Ok(())
}

/// A give-up keeps an unpinned row only for a copy a restore or a pin takes.
/// Ready generation-5 captures A and B, B's location orphaned, and a later
/// execution's failed capture C: the restore refuses A, which C outranks.
/// When A and B tie on first registration, neither provably follows the
/// other, so A stays pinnable and keeps the row. When B registered after A,
/// B outranks A for a pin and has no live copy itself, so nothing restores
/// the sandbox and the row isn't kept.
#[tokio::test(flavor = "current_thread")]
async fn a_give_up_keeps_a_row_only_for_a_copy_a_restore_or_pin_takes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // (case, B ties A's first registration, kept)
    for (case, tied, kept) in [("tied", true, true), ("B later", false, false)] {
        let sandbox = insert_sandbox(pool, "suspended", 30, None).await?;
        let a = insert_backup(
            pool,
            sandbox,
            &Backup::suspend(Some(5), 20, "s3://test/a?region=us-east-1"),
        )
        .await?;
        let b = insert_backup(
            pool,
            sandbox,
            &Backup::suspend(Some(5), 15, "s3://test/b?region=us-east-1"),
        )
        .await?;
        insert_backup(
            pool,
            sandbox,
            &Backup {
                state: "failed",
                ..Backup::suspend(Some(6), 10, "s3://test/c?region=us-east-1")
            },
        )
        .await?;
        if tied {
            sqlx::query(sql!(
                "UPDATE snapshots
                    SET timestamp = (SELECT timestamp FROM snapshots WHERE id = $1)
                  WHERE id = $2"
            ))
            .bind(a)
            .bind(b)
            .execute(pool)
            .await?;
        }
        sqlx::query(sql!(
            "UPDATE snapshot_storage_locations SET orphaned_at = NOW() WHERE snapshot_id = $1"
        ))
        .bind(b)
        .execute(pool)
        .await?;
        for rule in [FRESH, NEWEST, NODE_FALLBACK] {
            assert_eq!(
                outcome(pool, sandbox, rule).await?,
                "unavailable",
                "{case}, {rule:?}"
            );
        }
        let copy = snapshot_durable_copy_exists("s");
        assert_eq!(gate_holds(pool, sandbox, &copy).await?, kept, "{case}");
    }
    Ok(())
}

/// The claim's source upload failed and its artifact was backed up again after
/// the claim. A node asking during the restore gets that backup, the same
/// bytes, although the retry window ends at the claim. Before that backup
/// lands, neither the retry nor the node restores another capture, though a
/// later execution's ready capture is in the window: the pin predates the
/// claim, so it's the state the restore started from.
#[tokio::test(flavor = "current_thread")]
async fn a_node_restores_a_source_re_uploaded_after_the_claim() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool, "restoring", 5, None).await?;
    let pinned = Uuid::now_v7();
    pin(pool, sandbox, pinned).await?;
    for backup in [
        Backup {
            artifact: pinned,
            state: "failed",
            ..Backup::suspend(Some(5), 20, "s3://test/failed-upload?region=us-east-1")
        },
        Backup::suspend(Some(6), 15, "s3://test/other?region=us-east-1"),
    ] {
        insert_backup(pool, sandbox, &backup).await?;
    }
    for rule in [RETRY, NODE_FALLBACK] {
        assert_eq!(
            outcome(pool, sandbox, rule).await?,
            "unavailable",
            "{rule:?}"
        );
    }

    insert_backup(
        pool,
        sandbox,
        &Backup {
            artifact: pinned,
            ..Backup::suspend(Some(5), 1, "s3://test/reupload?region=us-east-1")
        },
    )
    .await?;
    assert_eq!(
        selected_uri(pool, sandbox, NODE_FALLBACK, RestoreSourcePlacement::Any)
            .await?
            .as_deref(),
        Some("s3://test/reupload?region=us-east-1"),
    );
    // The retry window ends at the claim, so the retry still waits.
    assert_eq!(outcome(pool, sandbox, RETRY).await?, "unavailable");
    Ok(())
}

/// The claim's source is a backup, registered after the last placement, whose
/// upload failed or is still in flight; its artifact's only ready backup
/// registered before that placement. The retry restores nothing: its window starts at the placement,
/// and holds no ready backup. A node asking during the restore gets the
/// pre-placement backup, the same bytes as the claim's source.
#[tokio::test(flavor = "current_thread")]
async fn a_node_restores_the_claims_source_from_a_backup_before_the_placement() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // The claim's source upload failed, or is still in flight.
    for source_state in ["failed", "creating"] {
        let sandbox = insert_sandbox(pool, "restoring", 5, None).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET placement_changed_at = NOW() - INTERVAL '15 minutes'
          WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        let artifact = Uuid::now_v7();
        for backup in [
            Backup {
                artifact,
                ..Backup::suspend(Some(5), 20, "s3://test/before-placement?region=us-east-1")
            },
            // A ready backup of another artifact, newer than the claim
            // artifact's but still before the placement: the node fallback
            // matches the artifact, not the newest pre-placement backup.
            Backup::suspend(
                Some(5),
                17,
                "s3://test/other-before-placement?region=us-east-1",
            ),
            Backup {
                artifact,
                state: source_state,
                ..Backup::suspend(Some(5), 10, "s3://test/failed-upload?region=us-east-1")
            },
            // A newer ready backup of another artifact, registered after the
            // claim: neither the retry nor the node fallback takes it.
            Backup::suspend(Some(5), 2, "s3://test/other-artifact?region=us-east-1"),
        ] {
            insert_backup(pool, sandbox, &backup).await?;
        }
        assert_eq!(
            outcome(pool, sandbox, RETRY).await?,
            "unavailable",
            "{source_state}"
        );
        assert_eq!(
            outcome(pool, sandbox, NODE_FALLBACK).await?,
            "s3://test/before-placement?region=us-east-1",
            "{source_state}"
        );
    }
    Ok(())
}

/// Two artifacts' generation-5 captures tie on first registration, their
/// failed uploads registered at the same instant, and their ready backups
/// registered apart: the restore leaves the pick to the artifact id, so the
/// source is ambiguous. With their ready backups registered at the same
/// instant but their captures registered apart, the later capture is the
/// source, and it isn't.
#[tokio::test(flavor = "current_thread")]
async fn a_tie_on_first_registration_makes_the_newest_full_snapshot_ambiguous() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // (case, captures tie on first registration, unambiguous)
    for (case, tied_captures, unambiguous) in [
        ("captures tied, ready backups apart", true, false),
        ("captures apart, ready backups tied", false, true),
    ] {
        let sandbox = insert_sandbox(pool, "suspended", 30, None).await?;
        let (x, y) = (Uuid::now_v7(), Uuid::now_v7());
        let mut failed = Vec::new();
        for (artifact, minutes) in [(x, 30), (y, if tied_captures { 30 } else { 25 })] {
            failed.push(
                insert_backup(
                    pool,
                    sandbox,
                    &Backup {
                        artifact,
                        state: "failed",
                        ..Backup::suspend(Some(5), minutes, "s3://test/failed?region=us-east-1")
                    },
                )
                .await?,
            );
        }
        let mut ready = Vec::new();
        for (artifact, minutes, uri) in [
            (x, 20, "s3://test/x?region=us-east-1"),
            (y, 15, "s3://test/y?region=us-east-1"),
        ] {
            ready.push(
                insert_backup(
                    pool,
                    sandbox,
                    &Backup {
                        artifact,
                        ..Backup::suspend(Some(5), minutes, uri)
                    },
                )
                .await?,
            );
        }
        // Tie whichever pair the case ties, to the microsecond.
        let pair = if tied_captures { &failed } else { &ready };
        sqlx::query(sql!(
            "UPDATE snapshots
                SET timestamp = (SELECT timestamp FROM snapshots WHERE id = $1)
              WHERE id = $2"
        ))
        .bind(pair[0])
        .bind(pair[1])
        .execute(pool)
        .await?;
        let gate = newest_full_snapshot_unambiguous("s");
        assert_eq!(
            gate_holds(pool, sandbox, &gate).await?,
            unambiguous,
            "{case}"
        );
    }
    Ok(())
}

/// Two ready generation-5 captures tie on first registration. The unpinned
/// restore loads the one with the higher artifact id, so unpinning a row
/// pinned to it leaves the restore loading its pin, and unpinning one pinned
/// to the other doesn't.
#[tokio::test(flavor = "current_thread")]
async fn unpinning_a_tied_capture_keeps_the_pin_only_for_the_selectors_pick() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (low, high) = {
        let (a, b) = (Uuid::now_v7(), Uuid::now_v7());
        if a < b { (a, b) } else { (b, a) }
    };
    // (pinned artifact, its unpinned restore loads it)
    for (pinned, kept) in [(low, false), (high, true)] {
        let sandbox = insert_sandbox(pool, "suspended", 30, None).await?;
        let mut tied = Vec::new();
        // The higher artifact id gets the lower snapshot id, so a path that
        // breaks the tie by snapshot id picks the other capture.
        for (artifact, uri) in [
            (high, "s3://test/high?region=us-east-1"),
            (low, "s3://test/low?region=us-east-1"),
        ] {
            tied.push(
                insert_backup(
                    pool,
                    sandbox,
                    &Backup {
                        artifact,
                        ..Backup::suspend(Some(5), 20, uri)
                    },
                )
                .await?,
            );
        }
        assert!(tied[0] < tied[1], "snapshot ids follow insertion");
        sqlx::query(sql!(
            "UPDATE snapshots SET timestamp = NOW() - INTERVAL '20 minutes' WHERE id = ANY($1)"
        ))
        .bind(&tied)
        .execute(pool)
        .await?;
        assert_eq!(
            outcome(pool, sandbox, FRESH).await?,
            "s3://test/high?region=us-east-1"
        );
        pin(pool, sandbox, pinned).await?;
        let gate = pinned_capture_is_restore_source("s");
        assert_eq!(
            gate_holds(pool, sandbox, &gate).await?,
            kept,
            "pinned to the {} artifact id",
            if pinned == high { "higher" } else { "lower" }
        );
    }
    Ok(())
}

/// A re-upload of an older capture registers late, but the restore orders
/// captures by their first registration. So the proofs that the restore's
/// capture postdates the sandbox's last activity, or its last lifecycle
/// change, bound that capture's first registration, not the re-upload's own:
/// captures A then B of one generation, the activity or the lifecycle change,
/// then a re-upload of A. The restore loads B, which predates it, so neither
/// proof holds, though the newest full snapshot is unambiguous. With B first
/// registered after it, both do.
#[tokio::test(flavor = "current_thread")]
async fn a_re_upload_doesnt_prove_the_restores_capture_current() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // (case, B first registered this many minutes ago, the proofs hold)
    for (case, b_minutes_ago, current) in [("B before", 40, false), ("B after", 25, true)] {
        // The lifecycle changed, and the last command ran, 30 minutes ago.
        let sandbox = insert_sandbox(pool, "suspended", 30, None).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET last_command_at = NOW() - INTERVAL '30 minutes' WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        let a = Backup::suspend(Some(5), 50, "s3://test/a?region=us-east-1");
        let b = Backup::suspend(Some(5), b_minutes_ago, "s3://test/b?region=us-east-1");
        let a_reupload = Backup {
            artifact: a.artifact,
            ..Backup::suspend(Some(5), 20, "s3://test/a-reupload?region=us-east-1")
        };
        for backup in [&a, &b, &a_reupload] {
            insert_backup(pool, sandbox, backup).await?;
        }
        assert_eq!(outcome(pool, sandbox, NEWEST).await?, b.uri, "{case}");
        assert!(
            gate_holds(pool, sandbox, &newest_full_snapshot_unambiguous("s")).await?,
            "{case}"
        );
        for (proof, fragment) in [
            ("activity", newest_suspend_snapshot_activity_current("s")),
            ("lifecycle", newest_suspend_snapshot_current("s")),
        ] {
            assert_eq!(
                gate_holds(pool, sandbox, &fragment).await?,
                current,
                "{case}, {proof}"
            );
        }
    }
    Ok(())
}

/// The missing-pod revert proves the active node's capture is the newest by
/// capture order, as the restore orders them: capture A from the active
/// node, then capture B of the same generation from another node, then a
/// later backup of A from the active node. The restore loads B, so A's late
/// backup doesn't prove the revert. Without B, it does. The order is capture
/// order, generation first: a later B of a lower generation doesn't hold A,
/// since A outranks it. A failed B doesn't either, as it doesn't hold the
/// placement-fresh restore the finalized sandbox's wake makes, and nor does a
/// named snapshot, which that restore doesn't load.
#[tokio::test(flavor = "current_thread")]
async fn a_late_backup_doesnt_prove_the_active_nodes_capture_newest() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // (case, another node's B between: its generation, state and origin, eligible)
    for (case, b_shape, eligible) in [
        ("B between", Some((Some(5_i64), "ready", "suspend")), false),
        (
            "failed B between",
            Some((Some(5), "failed", "suspend")),
            true,
        ),
        (
            "lower-generation B between",
            Some((Some(4), "ready", "suspend")),
            true,
        ),
        ("named B between", Some((None, "ready", "snapshot")), true),
        ("no B", None, true),
    ] {
        let with_b = b_shape.is_some();
        let (b_generation, b_state, b_origin) = b_shape.unwrap_or((Some(5), "ready", "suspend"));
        let (active, other) = (insert_node(pool).await?, insert_node(pool).await?);
        let sandbox = insert_sandbox(pool, "suspending", 60, Some(active)).await?;
        let a = Backup::suspend(Some(5), 40, "s3://test/a?region=us-east-1");
        let b = Backup {
            state: b_state,
            origin: b_origin,
            ..Backup::suspend(b_generation, 30, "s3://test/b?region=us-east-1")
        };
        let a_later = Backup {
            artifact: a.artifact,
            ..Backup::suspend(Some(5), 20, "s3://test/a-later?region=us-east-1")
        };
        let mut rows = vec![(&a, active), (&a_later, active)];
        if with_b {
            rows.insert(1, (&b, other));
        }
        for (backup, node) in rows {
            let snapshot = insert_backup(pool, sandbox, backup).await?;
            sqlx::query(sql!(
                "UPDATE snapshots SET source_node_id = $2 WHERE id = $1"
            ))
            .bind(snapshot)
            .bind(node)
            .execute(pool)
            .await?;
        }
        let proof = missing_suspending_pod_revert_eligibility("s").eligible;
        assert_eq!(gate_holds(pool, sandbox, &proof).await?, eligible, "{case}");
    }
    Ok(())
}

/// Two suspend captures of the active execution tie on rank and first
/// registration: neither is the suspend's capture as far as capture order can
/// tell, so neither is pinned. With one registered later, it is.
#[tokio::test(flavor = "current_thread")]
async fn a_tie_leaves_no_capture_to_pin_for_the_suspend() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // (case, tied, the later capture is the suspend's)
    for (case, tied, current) in [("tied", true, false), ("apart", false, true)] {
        let sandbox = insert_sandbox(pool, "started", 30, None).await?;
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions (
                 sandbox_id, generation, pod_name, pod_namespace, state, active
             )
             VALUES ($1, 5, $2, 'sandboxes', 'running', TRUE)"
        ))
        .bind(sandbox)
        .bind(format!("space-sbx-{}-g5", sandbox.simple()))
        .execute(pool)
        .await?;
        let first = insert_backup(
            pool,
            sandbox,
            &Backup::suspend(Some(5), 20, "s3://test/first?region=us-east-1"),
        )
        .await?;
        let second = insert_backup(
            pool,
            sandbox,
            &Backup::suspend(Some(5), 10, "s3://test/second?region=us-east-1"),
        )
        .await?;
        if tied {
            sqlx::query(sql!(
                "UPDATE snapshots
                    SET timestamp = (SELECT timestamp FROM snapshots WHERE id = $1)
                  WHERE id = $2"
            ))
            .bind(first)
            .bind(second)
            .execute(pool)
            .await?;
        }
        let fragment = suspend_snapshot_is_current_capture("s", "sn");
        // Tied, neither capture is the suspend's; apart, only the later one.
        for (capture, expected) in [("first", false), ("second", current)] {
            let snapshot = if capture == "first" { first } else { second };
            let is_current: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(format!(
                "SELECT {fragment} FROM sandboxes s JOIN snapshots sn ON sn.sandbox_id = s.id
                  WHERE s.id = $1 AND sn.id = $2"
            ))))
            .bind(sandbox)
            .bind(snapshot)
            .fetch_one(pool)
            .await?;
            assert_eq!(is_current, expected, "{case}, {capture}");
        }
    }
    Ok(())
}

/// Two captures of an unpinned row tie on generation and first registration.
/// The retry picks one; a node asking during the restore picks the same
/// capture, though the other one's artifact is backed up again after the
/// claim. So is the retry's own pick: the node keeps the backup the retry
/// reads.
#[tokio::test(flavor = "current_thread")]
async fn a_node_keeps_the_retrys_pick_between_tied_captures() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool, "restoring", 5, None).await?;
    let first = Backup::suspend(Some(5), 20, "s3://test/first?region=us-east-1");
    let second = Backup::suspend(Some(5), 20, "s3://test/second?region=us-east-1");
    let mut tied = Vec::new();
    for backup in [&first, &second] {
        tied.push(insert_backup(pool, sandbox, backup).await?);
    }
    sqlx::query(sql!(
        "UPDATE snapshots SET timestamp = NOW() - INTERVAL '20 minutes' WHERE id = ANY($1)"
    ))
    .bind(&tied)
    .execute(pool)
    .await?;
    let picked = outcome(pool, sandbox, RETRY).await?;
    let (pick, other) = if picked == first.uri {
        (&first, &second)
    } else {
        assert_eq!(picked, second.uri);
        (&second, &first)
    };

    insert_backup(
        pool,
        sandbox,
        &Backup {
            minutes_ago: 1,
            uri: "s3://test/other-after-claim?region=us-east-1",
            ..*other
        },
    )
    .await?;
    assert_eq!(outcome(pool, sandbox, RETRY).await?, pick.uri);
    assert_eq!(outcome(pool, sandbox, NODE_FALLBACK).await?, pick.uri);

    insert_backup(
        pool,
        sandbox,
        &Backup {
            minutes_ago: 1,
            uri: "s3://test/pick-after-claim?region=us-east-1",
            ..*pick
        },
    )
    .await?;
    assert_eq!(outcome(pool, sandbox, RETRY).await?, pick.uri);
    assert_eq!(outcome(pool, sandbox, NODE_FALLBACK).await?, pick.uri);
    Ok(())
}

/// Two captures of an unpinned row tie on generation and first registration,
/// and only one of them uploaded before the claim: the other's upload failed.
/// The retry picks the uploaded one, and so does a node asking during the
/// restore, though the other's artifact is backed up after the claim and
/// sorts first by artifact id. A backup registered after the claim stands in
/// only for a claim whose window holds no ready source: with the uploaded
/// capture gone, the node takes that backup.
#[tokio::test(flavor = "current_thread")]
async fn a_node_keeps_the_retrys_pick_over_a_tied_capture_uploaded_after_the_claim() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool, "restoring", 5, None).await?;
    // The capture whose upload failed sorts first by artifact id.
    let mut artifacts = [Uuid::now_v7(), Uuid::now_v7()];
    artifacts.sort();
    let uploaded = Backup {
        artifact: artifacts[0],
        ..Backup::suspend(Some(5), 20, "s3://test/uploaded?region=us-east-1")
    };
    let failed = Backup {
        artifact: artifacts[1],
        state: "failed",
        ..Backup::suspend(Some(5), 20, "s3://test/failed?region=us-east-1")
    };
    let mut tied = Vec::new();
    for backup in [&uploaded, &failed] {
        tied.push(insert_backup(pool, sandbox, backup).await?);
    }
    sqlx::query(sql!(
        "UPDATE snapshots SET timestamp = NOW() - INTERVAL '20 minutes' WHERE id = ANY($1)"
    ))
    .bind(&tied)
    .execute(pool)
    .await?;
    for rule in [RETRY, NODE_FALLBACK] {
        assert_eq!(
            outcome(pool, sandbox, rule).await?,
            uploaded.uri,
            "{rule:?}"
        );
    }

    insert_backup(
        pool,
        sandbox,
        &Backup {
            state: "ready",
            minutes_ago: 1,
            uri: "s3://test/failed-after-claim?region=us-east-1",
            ..failed
        },
    )
    .await?;
    for rule in [RETRY, NODE_FALLBACK] {
        assert_eq!(
            outcome(pool, sandbox, rule).await?,
            uploaded.uri,
            "{rule:?}"
        );
    }

    sqlx::query(sql!("UPDATE snapshots SET state = 'failed' WHERE id = $1"))
        .bind(tied[0])
        .execute(pool)
        .await?;
    assert_eq!(outcome(pool, sandbox, RETRY).await?, "unavailable");
    assert_eq!(
        outcome(pool, sandbox, NODE_FALLBACK).await?,
        "s3://test/failed-after-claim?region=us-east-1"
    );
    Ok(())
}

/// A node reads only the source of a sandbox placed on it. Its fallback
/// serves a `started` sandbox whose runtime is being recovered, restoring
/// the pinned artifact, which the control plane's own rules refuse for a
/// row that isn't `suspended` or `restoring`.
#[tokio::test(flavor = "current_thread")]
async fn a_node_reads_the_source_of_the_sandboxes_placed_on_it() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = insert_node(pool).await?;
    let other = insert_node(pool).await?;
    let sandbox = insert_sandbox(pool, "started", 5, Some(node)).await?;
    let pinned = Uuid::now_v7();
    pin(pool, sandbox, pinned).await?;
    insert_backup(
        pool,
        sandbox,
        &Backup {
            artifact: pinned,
            ..Backup::suspend(Some(2), 20, "s3://test/pinned?region=us-east-1")
        },
    )
    .await?;
    insert_backup(
        pool,
        sandbox,
        &Backup::suspend(Some(3), 10, "s3://test/other?region=us-east-1"),
    )
    .await?;

    assert!(matches!(
        select_restore_source(
            pool,
            SandboxId::from_uuid(sandbox),
            NODE_FALLBACK,
            RestoreSourcePlacement::PlacedOn(&[other])
        )
        .await?,
        RestoreSourceSelection::Unavailable
    ));
    assert_eq!(
        selected_uri(
            pool,
            sandbox,
            NODE_FALLBACK,
            RestoreSourcePlacement::PlacedOn(&[other, node])
        )
        .await?
        .as_deref(),
        Some("s3://test/pinned?region=us-east-1"),
    );
    assert_eq!(outcome(pool, sandbox, FRESH).await?, "unavailable");
    Ok(())
}

/// A capture whose newest backup attempt failed, or is still in flight,
/// isn't restored from an older attempt's generation, and an older capture
/// can't stand in for it under the newest-full rule: the latest capture's
/// failed upload outranks every older capture's re-upload.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_upload_of_the_latest_capture_blocks_older_re_uploads() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool, "suspended", 60, None).await?;
    let old = Backup::suspend(Some(3), 20, "s3://test/old?region=us-east-1");
    insert_backup(pool, sandbox, &old).await?;
    insert_backup(
        pool,
        sandbox,
        &Backup {
            state: "failed",
            ..Backup::suspend(Some(5), 10, "s3://test/latest-failed?region=us-east-1")
        },
    )
    .await?;
    insert_backup(
        pool,
        sandbox,
        &Backup {
            uri: "s3://test/old-reupload?region=us-east-1",
            minutes_ago: 0,
            ..old
        },
    )
    .await?;

    assert_eq!(outcome(pool, sandbox, NEWEST).await?, "unavailable");
    Ok(())
}

/// An unpinned user restore loads only a capture from after the last
/// placement, the capture itself and not merely some snapshot, and only the
/// latest one. A re-upload registered since the placement isn't that: not one
/// of an older capture, which the previous cycle's outranks, nor one of the
/// previous cycle's capture while the current one's upload is in flight.
#[tokio::test(flavor = "current_thread")]
async fn an_unpinned_restore_waits_for_a_capture_since_the_last_placement() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let in_flight_prior = Backup::suspend(Some(5), 20, "s3://test/prior-cycle?region=us-east-1");
    let in_flight_reupload = Backup {
        artifact: in_flight_prior.artifact,
        ..Backup::suspend(
            Some(5),
            10,
            "s3://test/prior-cycle-reupload?region=us-east-1",
        )
    };
    for (case, backups) in [
        (
            "older re-upload",
            vec![
                Backup::suspend(Some(5), 20, "s3://test/prior-cycle?region=us-east-1"),
                Backup::suspend(Some(3), 10, "s3://test/old-reupload?region=us-east-1"),
            ],
        ),
        (
            "current upload in flight",
            vec![
                in_flight_prior,
                in_flight_reupload,
                Backup {
                    state: "creating",
                    ..Backup::suspend(Some(6), 5, "s3://test/current?region=us-east-1")
                },
            ],
        ),
    ] {
        let sandbox = insert_sandbox(pool, "suspended", 60, None).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET placement_changed_at = NOW() - make_interval(mins => 15)
              WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        for backup in &backups {
            insert_backup(pool, sandbox, backup).await?;
        }

        assert_eq!(
            outcome(pool, sandbox, FRESH).await?,
            "unavailable",
            "{case}"
        );
        // The portability and source-release gates agree: nothing a restore
        // would load is durable, so the source node isn't released.
        for (gate, fragment) in [
            (
                "fresh_ready_snapshot_exists",
                fresh_ready_snapshot_exists("s"),
            ),
            (
                "snapshot_durable_for_source_release",
                snapshot_durable_for_source_release("s"),
            ),
        ] {
            let holds: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(format!(
                "SELECT {fragment} FROM sandboxes s WHERE s.id = $1"
            ))))
            .bind(sandbox)
            .fetch_one(pool)
            .await?;
            assert!(!holds, "{case}: {gate}");
        }
    }
    Ok(())
}

/// A node recovering a `started` sandbox asks after the recovery placed it,
/// so the capture predates the placement. Its lookup still returns it, by
/// capture, where a user restore's placement-freshness rule wouldn't, but not
/// while a later capture's upload is in flight.
#[tokio::test(flavor = "current_thread")]
async fn a_node_lookup_skips_the_placement_freshness_check() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool, "started", 60, None).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET placement_changed_at = NOW() - make_interval(mins => 5)
          WHERE id = $1"
    ))
    .bind(sandbox)
    .execute(pool)
    .await?;
    for backup in [
        Backup::suspend(Some(5), 20, "s3://test/latest?region=us-east-1"),
        Backup::suspend(Some(3), 10, "s3://test/old-reupload?region=us-east-1"),
    ] {
        insert_backup(pool, sandbox, &backup).await?;
    }

    assert_eq!(
        selected_uri(pool, sandbox, NODE_FALLBACK, RestoreSourcePlacement::Any)
            .await?
            .as_deref(),
        Some("s3://test/latest?region=us-east-1"),
    );
    // A later capture whose upload is still in flight outranks it: the
    // lookup waits rather than restore older state.
    insert_backup(
        pool,
        sandbox,
        &Backup {
            state: "creating",
            ..Backup::suspend(Some(6), 1, "s3://test/in-flight?region=us-east-1")
        },
    )
    .await?;
    assert_eq!(outcome(pool, sandbox, NODE_FALLBACK).await?, "unavailable");
    Ok(())
}

/// The admin runtime-environment population binds a suspended Kubernetes
/// sandbox to the capture its restore loads: for every history the selector
/// tests above use, the population's environment is the selector's pick under
/// the placement-fresh rule, and a sandbox the selector refuses or finds no
/// source for counts as unrecorded.
#[tokio::test(flavor = "current_thread")]
async fn the_population_binds_the_capture_the_selector_restores() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let suspend = |generation, minutes_ago, name: &'static str| {
        Backup::suspend(generation, minutes_ago, name)
    };
    let named = |generation, minutes_ago, name: &'static str| Backup {
        origin: "snapshot",
        ..Backup::suspend(generation, minutes_ago, name)
    };
    let failed_suspend = |generation, minutes_ago, name: &'static str| Backup {
        state: "failed",
        ..Backup::suspend(generation, minutes_ago, name)
    };
    // (history, add a re-upload, unordered)
    let histories: Vec<(Vec<Backup<'_>>, bool, bool)> = vec![
        (
            vec![
                suspend(Some(1), 50, "a"),
                suspend(Some(5), 10, "e"),
                suspend(Some(3), 2, "c-reupload"),
            ],
            true,
            false,
        ),
        (
            vec![
                suspend(Some(5), 50, "gen-5"),
                suspend(None, 20, "no-generation"),
            ],
            true,
            true,
        ),
        (
            vec![
                suspend(Some(5), 50, "gen-5"),
                suspend(None, 30, "no-generation"),
                suspend(Some(6), 10, "gen-6"),
            ],
            true,
            false,
        ),
        (
            vec![suspend(None, 50, "pre-1"), suspend(Some(2), 30, "gen-2")],
            true,
            false,
        ),
        (
            vec![
                suspend(Some(5), 50, "gen-5"),
                suspend(None, 5, "late-no-generation"),
            ],
            true,
            true,
        ),
        (
            vec![
                suspend(None, 50, "old"),
                suspend(None, 10, "mid"),
                suspend(None, 2, "newest"),
            ],
            true,
            false,
        ),
        // Failed pre-claim pin alongside a ready later capture: neither fresh
        // nor retry may fall back to the later capture while the pin predates
        // the claim.
        (
            vec![
                failed_suspend(Some(1), 50, "failed-pin"),
                suspend(Some(5), 30, "competing-ready"),
            ],
            false,
            false,
        ),
        // Named-snapshot-only history, generationless as a node registers
        // it: unpinned restores never load a named snapshot.
        (vec![named(None, 50, "named-only")], false, false),
        // Suspend capture followed by a same-generation named snapshot:
        // unpinned restores (including evacuation) still load the suspend
        // capture.
        (
            vec![
                suspend(Some(5), 50, "suspend-5"),
                named(Some(5), 10, "later-named"),
            ],
            false,
            false,
        ),
    ];
    // Each history as a suspended sandbox, as a restoring one claimed after
    // every backup (placement-fresh and retry rules), pinned and unpinned,
    // claimed 15 minutes ago so later rows fall outside the retry window,
    // under an evacuation marker (`NEWEST`), and as a suspended sandbox
    // placed after every capture, which has nothing fresh to restore.
    let cases = histories
        .iter()
        .flat_map(|(history, add_reupload, unordered)| {
            [
                ("suspended", 60, FRESH, false, false, false),
                ("suspended", 60, FRESH, true, false, false),
                ("restoring", 0, RETRY, false, false, false),
                ("restoring", 0, RETRY, true, false, false),
                ("restoring", 15, RETRY, false, false, false),
                ("suspended", 60, NEWEST, false, true, false),
                ("restoring", 15, NEWEST, false, true, false),
                ("suspended", 60, FRESH, false, false, true),
            ]
            .map(
                |(lifecycle, claimed, rule, pinned, evacuating, placed_after)| {
                    (
                        history,
                        *add_reupload,
                        *unordered,
                        lifecycle,
                        claimed,
                        rule,
                        pinned,
                        evacuating,
                        placed_after,
                    )
                },
            )
        });
    let mut mismatches = Vec::new();
    let mut previous: Option<Uuid> = None;
    for (
        index,
        (
            history,
            add_reupload,
            unordered,
            lifecycle,
            claimed,
            rule,
            pinned,
            evacuating,
            placed_after,
        ),
    ) in cases.enumerate()
    {
        let mut history: Vec<Backup<'_>> =
            history.iter().map(|backup| Backup { ..*backup }).collect();
        if let Some(previous) = previous {
            sqlx::query(sql!(
                "UPDATE sandboxes SET lifecycle = 'deleted' WHERE id = $1"
            ))
            .bind(previous)
            .execute(pool)
            .await?;
        }
        let sandbox = insert_sandbox(pool, lifecycle, claimed, None).await?;
        previous = Some(sandbox);
        if evacuating {
            sqlx::query(sql!(
                "UPDATE sandboxes SET evacuation_restore_target = 'started' WHERE id = $1"
            ))
            .bind(sandbox)
            .execute(pool)
            .await?;
        }
        if add_reupload {
            // A re-upload of the first capture's artifact, registered after
            // every other row.
            let reupload = Backup {
                uri: "again",
                minutes_ago: 1,
                ..history[0]
            };
            history.push(reupload);
        }
        for backup in &history {
            let snapshot = insert_backup(pool, sandbox, backup).await?;
            sqlx::query(sql!(
                "UPDATE snapshots SET execution_metadata = jsonb_build_object('environment', $2::TEXT)
                  WHERE id = $1"
            ))
            .bind(snapshot)
            .bind(backup.uri)
            .execute(pool)
            .await?;
        }
        if pinned {
            pin(pool, sandbox, history[0].artifact).await?;
        }
        if placed_after {
            sqlx::query(sql!(
                "UPDATE sandboxes SET placement_changed_at = NOW() WHERE id = $1"
            ))
            .bind(sandbox)
            .execute(pool)
            .await?;
        }
        let selected = outcome(pool, sandbox, rule).await?;
        let population = crate::runtime_population::sandbox_population(pool).await?;
        let bound: Vec<_> = population
            .iter()
            .filter(|row| row.lifecycle == lifecycle)
            .map(|row| (row.recorded, row.environment_ref.clone()))
            .collect();
        // Stated, not read off the selector: a capture from before the
        // placement is unrecorded whatever the selector answers.
        let refused = matches!(selected.as_str(), "unordered" | "unavailable");
        let expected = if placed_after || refused {
            vec![(false, None)]
        } else {
            vec![(true, Some(selected.clone()))]
        };
        // Stated too: an unpinned restore of a history with only named
        // snapshots finds nothing to load.
        let named_only = history.iter().all(|backup| backup.origin == "snapshot");
        let unpinned_named_wrong = named_only && !pinned && selected != "unavailable";
        // And a pin to a failed capture holds: the restore waits rather than
        // fall back to the later ready capture. Unpinned, the placement-fresh
        // rule loads that ready capture, which the failed one doesn't outrank.
        let failed_pin = history[0].state == "failed";
        let failed_pin_wrong = failed_pin
            && if pinned {
                selected != "unavailable"
            } else {
                lifecycle == "suspended"
                    && rule == FRESH
                    && !placed_after
                    && selected != "competing-ready"
            };
        // A history placed after every capture has nothing fresh to load: an
        // ordered one waits, and an unordered one is refused as it is
        // without the placement.
        let placed_after_refusal = if unordered {
            "unordered"
        } else {
            "unavailable"
        };
        // And the retry window: claimed 15 minutes ago, the generationless
        // history's retry restores `old`, the only capture registered before
        // the claim, while the evacuation's newest-full rule restores `newest`.
        let window_wrong = history[0].uri == "old"
            && claimed == 15
            && selected
                != match rule {
                    RETRY => "old",
                    _ => "newest",
                };
        // And the evacuation's newest-full rule isn't bounded by the claim:
        // generation 6, registered after it, outranks the generationless
        // capture, and the evacuation restores it.
        let evacuation_wrong = history.get(2).is_some_and(|backup| backup.uri == "gen-6")
            && evacuating
            && selected != "gen-6";
        if bound != expected
            || (placed_after && selected != placed_after_refusal)
            || unpinned_named_wrong
            || failed_pin_wrong
            || window_wrong
            || evacuation_wrong
        {
            mismatches.push(format!(
                "case {index} ({lifecycle}, claimed {claimed}m ago, pinned {pinned}, evacuating {evacuating}, placed after {placed_after}): selector {selected}, population {bound:?}"
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// A failed Kubernetes sandbox the repair can revert is bound by the capture
/// it then restores. Its pin counts only while a current backup holds it: a
/// pin a later capture has superseded is cleared by the repair, and the row
/// restores the later capture as an unpinned one would.
#[tokio::test(flavor = "current_thread")]
async fn the_population_binds_a_failed_row_past_a_pin_its_repair_clears() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // (the later capture's generation)
    for later_generation in [5_i64, 6] {
        let sandbox = insert_sandbox(pool, "failed", 60, None).await?;
        let pinned = Backup::suspend(Some(5), 50, "a");
        let later = Backup::suspend(Some(later_generation), 10, "b");
        for backup in [&pinned, &later] {
            let snapshot = insert_backup(pool, sandbox, backup).await?;
            sqlx::query(sql!(
                "UPDATE snapshots SET execution_metadata = jsonb_build_object('environment', $2::TEXT)
                  WHERE id = $1"
            ))
            .bind(snapshot)
            .bind(backup.uri)
            .execute(pool)
            .await?;
        }
        pin(pool, sandbox, pinned.artifact).await?;
        let population = crate::runtime_population::sandbox_population(pool).await?;
        let bound: Vec<_> = population
            .iter()
            .filter(|row| row.lifecycle == "failed")
            .map(|row| (row.environment_ref.clone(), row.recorded))
            .collect();
        assert_eq!(
            bound,
            [(Some("b".to_owned()), true)],
            "later generation {later_generation}"
        );
        // Out of the next case's count: the population skips deleted rows.
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'deleted' WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// A Direct sandbox whose history is unordered restores from the copy its
/// source node holds, so the population attributes it to the environment that
/// node reports for it, not to no record: the remote selection refuses, but
/// the own-node restore doesn't.
#[tokio::test(flavor = "current_thread")]
async fn the_population_binds_a_direct_unordered_history_to_its_nodes_copy() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let node = NodeId::new();
    pplx_space_db_test_fixtures::insert_ready_worker_node(pool, node).await?;
    let sandbox = insert_sandbox(pool, "suspended", 0, Some(node)).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET managed_by = 'space' WHERE id = $1"
    ))
    .bind(sandbox)
    .execute(pool)
    .await?;
    for backup in [
        Backup::suspend(Some(5), 30, "ranked"),
        Backup::suspend(None, 10, "unranked"),
    ] {
        insert_backup(pool, sandbox, &backup).await?;
    }
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status, execution_metadata)
         VALUES ($1, $2, 'suspended', jsonb_build_object('environment', 'node-copy'))"
    ))
    .bind(sandbox)
    .bind(node)
    .execute(pool)
    .await?;
    let population = crate::runtime_population::sandbox_population(pool).await?;
    let bound: Vec<_> = population
        .iter()
        .filter(|row| row.lifecycle == "suspended")
        .map(|row| (row.environment_ref.clone(), row.recorded))
        .collect();
    assert_eq!(bound, [(Some("node-copy".to_owned()), true)]);
    Ok(())
}

/// A Direct sandbox's own-node restore loads the copy its source node holds
/// before any capture the remote leg would select, so the population binds
/// an unpinned row to that node's copy though an ordered capture exists; a
/// pinned one, to its pin.
#[tokio::test(flavor = "current_thread")]
async fn the_population_binds_a_direct_row_to_its_nodes_copy_unless_pinned() -> TestResult {
    // (pinned to the capture, the environment bound)
    for (pinned, expected) in [(false, "node-copy"), (true, "capture")] {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let pool = &db.pool;
        let node = NodeId::new();
        pplx_space_db_test_fixtures::insert_ready_worker_node(pool, node).await?;
        let sandbox = insert_sandbox(pool, "suspended", 0, Some(node)).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET managed_by = 'space' WHERE id = $1"
        ))
        .bind(sandbox)
        .execute(pool)
        .await?;
        let capture = Backup::suspend(Some(5), 10, "capture");
        let snapshot = insert_backup(pool, sandbox, &capture).await?;
        sqlx::query(sql!(
            "UPDATE snapshots SET execution_metadata = jsonb_build_object('environment', 'capture')
              WHERE id = $1"
        ))
        .bind(snapshot)
        .execute(pool)
        .await?;
        if pinned {
            pin(pool, sandbox, capture.artifact).await?;
        }
        sqlx::query(sql!(
            "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status, execution_metadata)
             VALUES ($1, $2, 'suspended', jsonb_build_object('environment', 'node-copy'))"
        ))
        .bind(sandbox)
        .bind(node)
        .execute(pool)
        .await?;
        let population = crate::runtime_population::sandbox_population(pool).await?;
        let bound: Vec<_> = population
            .iter()
            .filter(|row| row.lifecycle == "suspended")
            .map(|row| row.environment_ref.clone())
            .collect();
        assert_eq!(bound, [Some(expected.to_owned())], "pinned {pinned}");
    }
    Ok(())
}

/// A Direct sandbox restoring from a pinned capture is attributed, like the
/// selector restores it, to the pin, even below a later execution's capture
/// in its window.
#[tokio::test(flavor = "current_thread")]
async fn the_population_binds_a_direct_retry_to_its_pin() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let sandbox = insert_sandbox(pool, "restoring", 0, None).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET managed_by = 'space' WHERE id = $1"
    ))
    .bind(sandbox)
    .execute(pool)
    .await?;
    let pinned = Backup::suspend(Some(3), 50, "pinned");
    for backup in [&pinned, &Backup::suspend(Some(5), 30, "later")] {
        let snapshot = insert_backup(pool, sandbox, backup).await?;
        sqlx::query(sql!(
            "UPDATE snapshots SET execution_metadata = jsonb_build_object('environment', $2::TEXT)
              WHERE id = $1"
        ))
        .bind(snapshot)
        .bind(backup.uri)
        .execute(pool)
        .await?;
    }
    pin(pool, sandbox, pinned.artifact).await?;
    let population = crate::runtime_population::sandbox_population(pool).await?;
    let bound: Vec<_> = population
        .iter()
        .filter(|row| row.lifecycle == "restoring")
        .map(|row| row.environment_ref.clone())
        .collect();
    assert_eq!(bound, [Some("pinned".to_owned())]);
    Ok(())
}
