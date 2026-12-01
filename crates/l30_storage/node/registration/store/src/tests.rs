//! Recording a node's EC2 instance through registration, against Postgres:
//! which reports write it, which leave it alone, and that an instance alone
//! neither dates the row's Kubernetes metadata nor clears drain state. The
//! `direct_*` submodules test the Direct-node reads in [`crate::direct`]'s
//! `endpoints` and `placement_candidates`; `direct_seed` seeds them and the
//! registry-row reads' tests in `direct::registry`.

use pplx_space_node_model::NodeRole;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{TestDb, TestDbResult, pg_test_db};
use pplx_space_k8s_node_id::Ec2InstanceId;
use pplx_space_sql_locator::sql;
use sqlx::{PgConnection, PgPool};

use super::*;

mod direct_endpoints;
mod direct_placement_candidates;
pub(crate) mod direct_seed;

const NAME: &str = "space-test-instance-node";
const INSTANCE_A: &str = "i-0000000a";
const INSTANCE_B: &str = "i-0000000b";
/// A `nodes.drain_engine` value this build doesn't know.
const UNKNOWN_ENGINE: &str = "v9";

fn instance(id: &str) -> Ec2InstanceId {
    Ec2InstanceId::parse(id).expect("a valid instance id")
}

fn registration<'a>(
    node_id: NodeId,
    uid: &'a str,
    instance_id: Option<&'a Ec2InstanceId>,
) -> K8sNodeRegistration<'a> {
    K8sNodeRegistration {
        node_id,
        name: NAME,
        uid,
        role: NodeRole::Worker,
        address: Some("10.0.0.10"),
        state: "ready",
        manage_state: true,
        instance_id,
    }
}

/// Register in a transaction of its own, committed only on success.
async fn register(
    pool: &PgPool,
    registration: K8sNodeRegistration<'_>,
) -> TestDbResult<Result<bool, K8sNodeRegistrationError>> {
    let mut tx = pool.begin().await?;
    let result = register_k8s_node(&mut *tx, registration, |_| {}).await;
    if result.is_ok() {
        tx.commit().await?;
    }
    Ok(result)
}

async fn registered(pool: &PgPool, registration: K8sNodeRegistration<'_>) -> TestDbResult<bool> {
    Ok(register(pool, registration).await??)
}

#[derive(Debug, PartialEq, Eq)]
struct NodeK8s {
    k8s_node_uid: Option<String>,
    instance_id: Option<String>,
    updated_at: String,
    /// The row version: unchanged means no statement wrote the row.
    version: String,
}

async fn node_k8s(executor: &mut PgConnection, node_id: NodeId) -> TestDbResult<Option<NodeK8s>> {
    let row: Option<(Option<String>, Option<String>, String)> = sqlx::query_as(sql!(
        "SELECT k8s_node_uid, instance_id, updated_at::TEXT FROM node_k8s WHERE node_id = $1"
    ))
    .bind(node_id)
    .fetch_optional(&mut *executor)
    .await?;
    let Some((k8s_node_uid, instance_id, updated_at)) = row else {
        return Ok(None);
    };
    // A schema variant can make `node_k8s` a view, which has no `xmin`.
    let version = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(format!(
        "SELECT xmin::TEXT FROM {} WHERE node_id = $1",
        pplx_space_db_test_fixtures::physical_table("node_k8s")?
    ))))
    .bind(node_id)
    .fetch_one(&mut *executor)
    .await?;
    Ok(Some(NodeK8s {
        k8s_node_uid,
        instance_id,
        updated_at,
        version,
    }))
}

async fn db() -> TestDbResult<TestDb> {
    pg_test_db().await
}

/// A node's first instance is recorded on a new row and on a row registered
/// before instances were recorded.
#[tokio::test]
async fn a_first_instance_is_recorded() -> TestDbResult<()> {
    let db = db().await?;
    let a = instance(INSTANCE_A);
    let mut conn = db.pool.acquire().await?;

    let new_node = NodeId::new();
    assert!(registered(&db.pool, registration(new_node, "uid-1", Some(&a))).await?);
    assert_eq!(
        node_k8s(&mut conn, new_node)
            .await?
            .unwrap()
            .instance_id
            .as_deref(),
        Some(INSTANCE_A)
    );

    let older_row = NodeId::new();
    assert!(registered(&db.pool, registration(older_row, "uid-1", None)).await?);
    let before = node_k8s(&mut conn, older_row).await?.unwrap();
    assert_eq!(before.instance_id, None);
    assert!(registered(&db.pool, registration(older_row, "uid-1", Some(&a))).await?);
    let after = node_k8s(&mut conn, older_row).await?.unwrap();
    assert_eq!(after.instance_id.as_deref(), Some(INSTANCE_A));
    // An instance report doesn't date the row's Kubernetes metadata, which
    // absence demotion reads.
    assert_eq!(after.updated_at, before.updated_at);
    Ok(())
}

/// The recorded instance again, or no instance (a caller that has none),
/// writes nothing; but a UID change with no instance drops the recorded one:
/// a new Node may be a replacement on another machine.
#[tokio::test]
async fn the_same_instance_or_none_writes_nothing() -> TestDbResult<()> {
    let db = db().await?;
    let a = instance(INSTANCE_A);
    let mut conn = db.pool.acquire().await?;
    let node_id = NodeId::new();
    registered(&db.pool, registration(node_id, "uid-1", Some(&a))).await?;
    let before = node_k8s(&mut conn, node_id).await?.unwrap();

    for instance_id in [Some(&a), None] {
        assert!(
            !registered(&db.pool, registration(node_id, "uid-1", instance_id)).await?,
            "{instance_id:?}"
        );
        assert_eq!(
            node_k8s(&mut conn, node_id).await?.unwrap(),
            before,
            "{instance_id:?}"
        );
    }

    registered(&db.pool, registration(node_id, "uid-2", None)).await?;
    let after = node_k8s(&mut conn, node_id).await?.unwrap();
    assert_eq!(after.k8s_node_uid.as_deref(), Some("uid-2"));
    assert_eq!(after.instance_id.as_deref(), None);
    Ok(())
}

/// Another instance replaces the recorded one, with or without a UID change,
/// and only a UID change dates the row.
#[tokio::test]
async fn another_instance_replaces_the_recorded_one() -> TestDbResult<()> {
    let db = db().await?;
    let (a, b) = (instance(INSTANCE_A), instance(INSTANCE_B));
    let mut conn = db.pool.acquire().await?;
    for uid in ["uid-1", "uid-2"] {
        let node_id = NodeId::new();
        registered(&db.pool, registration(node_id, "uid-1", Some(&a))).await?;
        let before = node_k8s(&mut conn, node_id).await?.unwrap();
        // `NOW()` is the transaction's start, so a later one differs.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;

        assert!(registered(&db.pool, registration(node_id, uid, Some(&b))).await?);

        let after = node_k8s(&mut conn, node_id).await?.unwrap();
        assert_eq!(
            (after.k8s_node_uid.as_deref(), after.instance_id.as_deref()),
            (Some(uid), Some(INSTANCE_B)),
            "{uid}"
        );
        assert_eq!(
            after.updated_at == before.updated_at,
            uid == "uid-1",
            "{uid}"
        );
    }
    Ok(())
}

/// A tombstoned node refuses before anything is written, an instance
/// included.
#[tokio::test]
async fn a_tombstoned_node_refuses_without_recording_an_instance() -> TestDbResult<()> {
    let db = db().await?;
    let (a, b) = (instance(INSTANCE_A), instance(INSTANCE_B));
    let mut conn = db.pool.acquire().await?;
    let node_id = NodeId::new();
    registered(&db.pool, registration(node_id, "uid-1", Some(&a))).await?;
    let before = node_k8s(&mut conn, node_id).await?.unwrap();
    sqlx::query(sql!(
        "INSERT INTO node_k8s_tombstones (node_id, k8s_node_name, role, reason)
         VALUES ($1, $2, 'worker', 'admin-terminate')"
    ))
    .bind(node_id)
    .bind(NAME)
    .execute(&mut *conn)
    .await?;

    let result = register(&db.pool, registration(node_id, "uid-2", Some(&b))).await?;
    assert!(
        matches!(result, Err(K8sNodeRegistrationError::Tombstoned)),
        "{result:?}"
    );
    assert_eq!(node_k8s(&mut conn, node_id).await?.unwrap(), before);
    Ok(())
}

/// A UID change clears drain state, a v2 drain's engine and status with it,
/// and an instance change alone does not. A v2 drain survives a UID change
/// on the same instance: the same machine, still sealed; any other instance
/// is a replacement (none reported is deferred:
/// `an_engine_rows_new_uid_is_decided_by_its_instance`). A drain under an
/// engine this build doesn't know is held as a v2 one is. A v1 drain clears
/// on any UID change.
#[tokio::test]
async fn an_instance_change_alone_keeps_drain_state() -> TestDbResult<()> {
    let db = db().await?;
    let (a, b) = (instance(INSTANCE_A), instance(INSTANCE_B));
    let mut conn = db.pool.acquire().await?;
    for (engine, uid, instance_id, cleared_expected) in [
        (Some("v2"), "uid-1", Some(&a), false),
        (Some("v2"), "uid-2", Some(&a), false),
        (Some("v2"), "uid-1", Some(&b), false),
        (Some("v2"), "uid-2", Some(&b), true),
        (Some(UNKNOWN_ENGINE), "uid-1", Some(&a), false),
        (Some(UNKNOWN_ENGINE), "uid-2", Some(&a), false),
        (Some(UNKNOWN_ENGINE), "uid-1", Some(&b), false),
        (Some(UNKNOWN_ENGINE), "uid-2", Some(&b), true),
        (None, "uid-2", Some(&a), true),
        (None, "uid-1", Some(&b), false),
    ] {
        let node_id = NodeId::new();
        registered(&db.pool, registration(node_id, "uid-1", Some(&a))).await?;
        sqlx::query(sql!(
            "UPDATE nodes
             SET drain_phase = 'draining',
                 drain_mode = CASE WHEN $2::TEXT IS NULL THEN 'forced' END,
                 drain_started_at = NOW(), drain_last_error = 'seeded',
                 drain_engine = $2,
                 drain_status = CASE WHEN $2::TEXT IS NULL THEN NULL
                                     ELSE '{\"generation\": 7, \"deadline_at\": 0}'::JSONB END
             WHERE id = $1"
        ))
        .bind(node_id)
        .bind(engine)
        .execute(&mut *conn)
        .await?;

        let mut cleared = None;
        let mut tx = db.pool.begin().await?;
        register_k8s_node(&mut *tx, registration(node_id, uid, instance_id), |v2| {
            cleared = Some(v2)
        })
        .await?;
        tx.commit().await?;

        let drain: (
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        ) = sqlx::query_as(sql!(
            "SELECT drain_phase, drain_mode, drain_engine, drain_status::TEXT
                   FROM nodes WHERE id = $1"
        ))
        .bind(node_id)
        .fetch_one(&mut *conn)
        .await?;
        let case = format!("{engine:?} {uid} {instance_id:?}");
        // The clear says whether the drain it abandoned was a v2 one.
        assert_eq!(
            cleared,
            cleared_expected.then_some(engine == Some("v2")),
            "{case}"
        );
        assert_eq!(
            drain,
            if cleared_expected {
                (None, None, None, None)
            } else {
                (
                    Some("draining".to_string()),
                    engine.is_none().then(|| "forced".to_string()),
                    engine.map(str::to_owned),
                    engine.map(|_| r#"{"generation": 7, "deadline_at": 0}"#.to_string()),
                )
            },
            "{case}"
        );
        assert_eq!(
            node_k8s(&mut conn, node_id)
                .await?
                .unwrap()
                .instance_id
                .as_deref(),
            // A new Node takes the instance it reports, none included; the
            // same Node keeps the recorded one when it reports none.
            match (uid, instance_id) {
                ("uid-1", None) => Some(INSTANCE_A),
                (_, reported) => reported.map(Ec2InstanceId::as_str),
            },
            "{case}"
        );
    }
    Ok(())
}

/// For every row with a v2 drain, or a drain under an engine this build
/// doesn't know, a registration under a new UID is decided by the instance
/// it reports, read against the recorded one (`node_k8s.instance_id`), never
/// the drain's status: none yet is deferred, as a tombstone refuses, writing
/// nothing; the recorded instance is the same machine, which keeps the drain;
/// any other is a replacement, which takes the row and clears it. Without a
/// UID change nothing is deferred. Each phase decides the same, a cancel
/// pending and a fenced row included.
#[tokio::test]
async fn an_engine_rows_new_uid_is_decided_by_its_instance() -> TestDbResult<()> {
    let db = db().await?;
    let mut conn = db.pool.acquire().await?;
    let (a, b) = (instance(INSTANCE_A), instance(INSTANCE_B));
    let cases = [
        ("unknown", "uid-2", None, "deferred"),
        ("the recorded instance", "uid-2", Some(&a), "kept"),
        ("another instance", "uid-2", Some(&b), "cleared"),
        ("same uid, no instance", "uid-1", None, "kept"),
    ];
    let fenced =
        format!(r#"{{"generation": 7, "deadline_at": 0, "terminate_instance": "{INSTANCE_B}"}}"#);
    let unfenced = r#"{"generation": 7, "deadline_at": 0}"#;
    let statuses = [
        (Some("terminating"), fenced.as_str()),
        (Some("draining"), unfenced),
        (Some("drained"), unfenced),
        (None, unfenced),
    ];
    for (engine, (phase, fenced_status), (case, uid, instance_id, outcome)) in
        ["v2", UNKNOWN_ENGINE].into_iter().flat_map(|engine| {
            statuses
                .into_iter()
                .flat_map(move |status| cases.map(|case| (engine, status, case)))
        })
    {
        let case = format!("{engine} {phase:?} {fenced_status} {case}");
        let node_id = NodeId::new();
        registered(&db.pool, registration(node_id, "uid-1", Some(&a))).await?;
        sqlx::query(sql!(
            "UPDATE nodes
             SET drain_phase = $3, drain_mode = NULL,
                 drain_started_at = NOW(), drain_engine = $4,
                 drain_status = $2::JSONB
             WHERE id = $1"
        ))
        .bind(node_id)
        .bind(fenced_status)
        .bind(phase)
        .bind(engine)
        .execute(&mut *conn)
        .await?;
        let before = node_k8s(&mut conn, node_id).await?.unwrap();

        let result = register(&db.pool, registration(node_id, uid, instance_id)).await?;
        let drain: (Option<String>, Option<String>, Option<String>) = sqlx::query_as(sql!(
            "SELECT drain_phase, drain_engine, drain_status::TEXT FROM nodes WHERE id = $1"
        ))
        .bind(node_id)
        .fetch_one(&mut *conn)
        .await?;
        let after = node_k8s(&mut conn, node_id).await?.unwrap();
        match outcome {
            "deferred" => {
                assert!(
                    matches!(result, Err(K8sNodeRegistrationError::AwaitingInstance)),
                    "{case}: {result:?}"
                );
                assert_eq!(after, before, "{case}");
            }
            "kept" => {
                assert!(result.is_ok(), "{case}: {result:?}");
                assert_eq!(after.k8s_node_uid.as_deref(), Some(uid), "{case}");
                assert_eq!(after.instance_id.as_deref(), Some(INSTANCE_A), "{case}");
            }
            _ => {
                assert!(result.is_ok(), "{case}: {result:?}");
                assert_eq!(after.k8s_node_uid.as_deref(), Some(uid), "{case}");
                assert_eq!(after.instance_id.as_deref(), Some(INSTANCE_B), "{case}");
            }
        }
        let expected = if outcome == "cleared" {
            (None, None, None)
        } else {
            (
                phase.map(str::to_owned),
                Some(engine.to_owned()),
                Some(fenced_status.to_owned()),
            )
        };
        assert_eq!(drain, expected, "{case}");
    }
    Ok(())
}

/// A UID change clears a row's drain state only when it has some: any drain
/// column set, a stray one alone included, is cleared and reported as an
/// abandoned drain; a row with none matches nothing and reports none.
#[tokio::test]
async fn a_uid_change_clears_only_a_row_with_drain_state() -> TestDbResult<()> {
    let db = db().await?;
    let a = instance(INSTANCE_A);
    let mut conn = db.pool.acquire().await?;
    for (case, seed, reported) in [
        ("no drain state", None, false),
        ("drain_phase", Some("drain_phase = 'draining'"), true),
        ("drain_mode", Some("drain_mode = 'gentle'"), true),
        ("drain_started_at", Some("drain_started_at = NOW()"), true),
        (
            "drain_last_error",
            Some("drain_last_error = 'seeded'"),
            true,
        ),
        ("drain_engine", Some("drain_engine = 'v2'"), true),
        (
            "drain_status",
            Some("drain_status = '{\"generation\": 7, \"deadline_at\": 0}'::JSONB"),
            true,
        ),
    ] {
        let node_id = NodeId::new();
        registered(&db.pool, registration(node_id, "uid-1", Some(&a))).await?;
        if let Some(seed) = seed {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE nodes SET {seed} WHERE id = $1"
            )))
            .bind(node_id)
            .execute(&mut *conn)
            .await?;
        }

        let mut cleared = false;
        let mut tx = db.pool.begin().await?;
        // Another instance, so a drain under an engine is a replacement's
        // too.
        let b = instance(INSTANCE_B);
        let changed = register_k8s_node(&mut *tx, registration(node_id, "uid-2", Some(&b)), |_| {
            cleared = true
        })
        .await?;
        tx.commit().await?;

        assert_eq!(cleared, reported, "{case}");
        // The new UID is recorded either way.
        assert!(changed, "{case}");
        let any_drain_state: bool = sqlx::query_scalar(sql!(
            "SELECT drain_phase IS NOT NULL OR drain_mode IS NOT NULL
                    OR drain_started_at IS NOT NULL OR drain_last_error IS NOT NULL
                    OR drain_engine IS NOT NULL OR drain_status IS NOT NULL
               FROM nodes WHERE id = $1"
        ))
        .bind(node_id)
        .fetch_one(&mut *conn)
        .await?;
        assert!(!any_drain_state, "{case}");
    }
    Ok(())
}

/// A v2 drain that commits while a registration waits on the node's row lock
/// defers the registration of a Node under a new UID that reports no
/// instance, and the drain is kept. The upsert's own fallback read of the row
/// sees its statement's snapshot, from before the drain committed, so the
/// deferral reads the row in a statement of its own. A no-instance
/// registration under a new UID of a row without a v2 drain goes through.
#[tokio::test]
async fn a_v2_drain_that_commits_while_a_registration_waits_defers_it() -> TestDbResult<()> {
    // Three connections at once: the drain's, the registration's and the
    // poll's.
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let a = instance(INSTANCE_A);
    let mut conn = db.pool.acquire().await?;
    let node_id = NodeId::new();
    registered(&db.pool, registration(node_id, "uid-1", Some(&a))).await?;

    let mut drain = db.pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE nodes
         SET drain_phase = 'draining', drain_started_at = NOW(), drain_engine = 'v2',
             drain_status = '{\"generation\": 7, \"deadline_at\": 0}'::JSONB
         WHERE id = $1"
    ))
    .bind(node_id)
    .execute(&mut *drain)
    .await?;
    let waiting = tokio::spawn({
        let pool = db.pool.clone();
        async move { register(&pool, registration(node_id, "uid-2", None)).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let blocked: bool = sqlx::query_scalar(sql!(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_stat_activity
                      WHERE datname = current_database() AND wait_event_type = 'Lock'
                 )"
            ))
            .fetch_one(&mut *conn)
            .await?;
            if blocked {
                return TestDbResult::Ok(());
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the registration waits on the node's row lock")?;
    drain.commit().await?;

    let result = waiting.await.expect("the registration doesn't panic")?;
    assert!(
        matches!(result, Err(K8sNodeRegistrationError::AwaitingInstance)),
        "{result:?}"
    );
    let kept: (Option<String>, Option<String>) = sqlx::query_as(sql!(
        "SELECT drain_phase, drain_engine FROM nodes WHERE id = $1"
    ))
    .bind(node_id)
    .fetch_one(&mut *conn)
    .await?;
    assert_eq!(kept, (Some("draining".to_owned()), Some("v2".to_owned())));
    let k8s = node_k8s(&mut conn, node_id).await?.unwrap();
    assert_eq!(k8s.k8s_node_uid.as_deref(), Some("uid-1"));

    let plain = NodeId::new();
    registered(&db.pool, registration(plain, "uid-1", Some(&a))).await?;
    assert!(registered(&db.pool, registration(plain, "uid-2", None)).await?);
    let k8s = node_k8s(&mut conn, plain).await?.unwrap();
    assert_eq!(k8s.k8s_node_uid.as_deref(), Some("uid-2"));
    Ok(())
}

/// The phase counts are v1's: a node under no engine is counted in its
/// phase, and one under v2 or an engine this build doesn't know isn't.
#[tokio::test]
async fn drain_phase_counts_count_only_v1_drains() -> TestDbResult<()> {
    let db = db().await?;
    for (phase, engine) in [
        ("draining", None),
        ("draining", None),
        ("drained", None),
        ("draining", Some("v2")),
        ("drained", Some("v2")),
        ("terminating", Some("v2")),
        ("draining", Some(UNKNOWN_ENGINE)),
        ("terminating", Some(UNKNOWN_ENGINE)),
    ] {
        sqlx::query(sql!(
            "INSERT INTO nodes (id, address, role, managed_by, state, drain_phase, drain_engine)
             VALUES ($1, '10.0.0.10', 'worker', 'k8s', 'registered', $2, $3)"
        ))
        .bind(NodeId::new())
        .bind(phase)
        .bind(engine)
        .execute(&db.pool)
        .await?;
    }
    let mut counts = drain_reads::drain_phase_counts(&db.pool).await?;
    counts.sort_by(|a, b| a.drain_phase.cmp(&b.drain_phase));
    assert_eq!(
        counts,
        [("drained", 1), ("draining", 2)].map(|(phase, count)| drain_reads::DrainPhaseCount {
            drain_phase: Some(phase.to_owned()),
            count,
        })
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn k8s_worker_ready_distinguishes_ready_unready_builder_and_deleted_rows() -> TestDbResult<()>
{
    let db = pg_test_db().await?;
    assert_eq!(lookup::k8s_worker_ready(&db.pool, NAME).await?, None);

    let builder_id = NodeId::new();
    let mut builder = registration(builder_id, "uid-builder", None);
    builder.role = NodeRole::Builder;
    assert!(registered(&db.pool, builder).await?);
    assert_eq!(lookup::k8s_worker_ready(&db.pool, NAME).await?, None);

    let worker_id = NodeId::new();
    let mut worker = registration(worker_id, "uid-worker", None);
    worker.state = "registered";
    assert!(registered(&db.pool, worker).await?);
    assert_eq!(lookup::k8s_worker_ready(&db.pool, NAME).await?, Some(false));
    assert!(
        lookup::node_api_target(&db.pool, worker_id)
            .await?
            .is_some()
    );

    // `nodes.state` is nullable: a NULL state reads as unready (`Some(false)`)
    // rather than failing bool decode or sorting ahead of a `'ready'` row for
    // the same Kubernetes node name under `DESC` (`NULLS FIRST`).
    sqlx::query(sql!("UPDATE nodes SET state = NULL WHERE id = $1"))
        .bind(worker_id)
        .execute(&db.pool)
        .await?;
    assert_eq!(lookup::k8s_worker_ready(&db.pool, NAME).await?, Some(false));
    assert!(
        lookup::node_api_target(&db.pool, worker_id)
            .await?
            .is_some()
    );

    let ready_peer_id = NodeId::new();
    let mut ready_peer = registration(ready_peer_id, "uid-worker-ready", None);
    ready_peer.state = "ready";
    assert!(registered(&db.pool, ready_peer).await?);
    assert_eq!(lookup::k8s_worker_ready(&db.pool, NAME).await?, Some(true));
    sqlx::query(sql!("UPDATE nodes SET state = 'deleted' WHERE id = $1"))
        .bind(ready_peer_id)
        .execute(&db.pool)
        .await?;

    sqlx::query(sql!("UPDATE nodes SET state = 'ready' WHERE id = $1"))
        .bind(worker_id)
        .execute(&db.pool)
        .await?;
    assert_eq!(lookup::k8s_worker_ready(&db.pool, NAME).await?, Some(true));

    sqlx::query(sql!("UPDATE nodes SET state = 'deleted' WHERE id = $1"))
        .bind(worker_id)
        .execute(&db.pool)
        .await?;
    assert_eq!(lookup::k8s_worker_ready(&db.pool, NAME).await?, None);
    assert!(
        lookup::node_api_target(&db.pool, worker_id)
            .await?
            .is_none()
    );
    Ok(())
}
