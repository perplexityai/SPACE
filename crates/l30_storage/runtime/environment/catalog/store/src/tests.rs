use std::collections::BTreeSet;

use pplx_space_accounts::NodeId;
use pplx_space_content_digest::Digest;
use pplx_space_db_test_fixtures::{
    insert_ready_worker_node, try_pg_test_db, try_pg_test_db_with_max_connections,
};
use pplx_space_execution_spec::{EnvironmentReference, VersionSortKey};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::*;

fn environment(byte: u8) -> EnvironmentReference {
    EnvironmentReference::new(Digest::sha256([byte; 32]))
}

/// Insert a catalog row as a node publish would, retired or not.
async fn insert(pool: &PgPool, environment: &str, retired: bool) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO runtime_environments (
             environment_ref, runtime, runtime_version, version_sort_key,
             kernel_version, state_format_name, state_format_version, retired_at
         )
         VALUES ($1, 'firecracker', '1.17.0', '{1,17,0}', '6.1.155',
                 'firecracker-snapshot', '12.0.0',
                 CASE WHEN $2 THEN now() END)"
    ))
    .bind(environment)
    .bind(retired)
    .execute(pool)
    .await?;
    Ok(())
}

async fn retire(pool: &PgPool, environment: EnvironmentReference) -> TestResult {
    sqlx::query(sql!(
        "UPDATE runtime_environments SET retired_at = now() WHERE environment_ref = $1"
    ))
    .bind(environment.to_string())
    .execute(pool)
    .await?;
    Ok(())
}

/// A fresh status row as a publication leaves it, with `known` as the node's
/// known set (NULL when `None`).
async fn insert_status(
    pool: &PgPool,
    node_id: NodeId,
    known: Option<&[EnvironmentReference]>,
) -> TestResult {
    let known: Option<Vec<String>> =
        known.map(|known| known.iter().map(ToString::to_string).collect());
    sqlx::query(sql!(
        "INSERT INTO node_status_snapshots (
             node_id, observed_at, updated_at, stale_after, reachable, services, execution_inventory_status,
             execution_inventory_received_at, usable_environment_refs,
             known_environment_refs, environment_refs_received_at
         )
         VALUES ($1, now(), now(), now() + interval '150 seconds', TRUE, '[]', 'complete', now(),
                 CASE WHEN $2::TEXT[] IS NULL THEN NULL ELSE '{}'::TEXT[] END,
                 $2::TEXT[], CASE WHEN $2::TEXT[] IS NULL THEN NULL ELSE now() END)"
    ))
    .bind(node_id)
    .bind(known)
    .execute(pool)
    .await?;
    Ok(())
}

async fn node(pool: &PgPool) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    insert_ready_worker_node(pool, node_id).await?;
    Ok(node_id)
}

#[tokio::test(flavor = "current_thread")]
async fn a_node_is_assigned_the_unretired_environments_it_knows() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    insert(&db.pool, &environment(2).to_string(), false).await?;
    insert(&db.pool, &environment(1).to_string(), true).await?;
    insert(&db.pool, &environment(0).to_string(), false).await?;
    insert(&db.pool, &environment(3).to_string(), false).await?;

    // No status row and a NULL known set both mean no report: the whole
    // unretired catalog, as before nodes reported.
    let unreported = node(&db.pool).await?;
    let all = vec![environment(0), environment(2), environment(3)];
    assert_eq!(
        list_unretired_for_node(&Db::from(db.pool.clone()), unreported).await?,
        all
    );
    insert_status(&db.pool, unreported, None).await?;
    assert_eq!(
        list_unretired_for_node(&Db::from(db.pool.clone()), unreported).await?,
        all
    );

    // A known set narrows it, and a known retired environment stays out.
    let reporting = node(&db.pool).await?;
    insert_status(
        &db.pool,
        reporting,
        Some(&[environment(1), environment(2), environment(9)]),
    )
    .await?;
    assert_eq!(
        list_unretired_for_node(&Db::from(db.pool.clone()), reporting).await?,
        vec![environment(2)]
    );

    // An empty known set is a build that certifies nothing.
    let empty = node(&db.pool).await?;
    insert_status(&db.pool, empty, Some(&[])).await?;
    assert!(
        list_unretired_for_node(&Db::from(db.pool.clone()), empty)
            .await?
            .is_empty()
    );

    assert_eq!(list_unretired_within(&db.pool, None).await?, all);
    assert_eq!(
        retired_among(
            &db.pool,
            &[environment(1), environment(2), environment(9)].map(|e| e.to_string())
        )
        .await?,
        BTreeSet::from([environment(1).to_string()])
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_unparseable_reference_fails_the_read() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // The schema refuses a malformed reference, so drop its CHECK in this
    // isolated database to stand in for a row the parser rejects.
    sqlx::query(sql!(
        "ALTER TABLE runtime_environments
         DROP CONSTRAINT runtime_environments_environment_ref_check"
    ))
    .execute(&db.pool)
    .await?;
    insert(&db.pool, &environment(0).to_string(), false).await?;
    insert(&db.pool, "sha256:not-a-digest", false).await?;

    let node_id = node(&db.pool).await?;
    let error = list_unretired_for_node(&Db::from(db.pool.clone()), node_id)
        .await
        .expect_err("a malformed reference must fail the whole read");
    assert!(
        matches!(
            &error,
            ListUnretiredError::InvalidEnvironmentReference { value, .. }
                if value == "sha256:not-a-digest"
        ),
        "{error:?}"
    );
    Ok(())
}

fn identity(runtime_version: &str) -> CatalogIdentity {
    CatalogIdentity {
        runtime: "fc".into(),
        runtime_version: runtime_version.into(),
        kernel_version: "6.1.155".into(),
        state_format_name: "firecracker-snapshot".into(),
        state_format_version: "12.0.0".into(),
    }
}

fn certified(
    reference: EnvironmentReference,
    upgrade: &[EnvironmentReference],
    memory: &[EnvironmentReference],
) -> CertifiedEnvironment {
    CertifiedEnvironment {
        reference,
        identity: Some(identity("1.17.0")),
        version_sort_key: Some(VersionSortKey::new(vec![1, 17, 0]).unwrap()),
        upgrade_edges: upgrade.iter().copied().collect(),
        memory_edges: memory.iter().copied().collect(),
    }
}

async fn record(
    pool: &PgPool,
    node_id: NodeId,
    certified: &[CertifiedEnvironment],
) -> TestResult<CertificationOutcome> {
    let mut tx = pool.begin().await?;
    let changed = record_node_certifications(&mut *tx, node_id, certified).await?;
    tx.commit().await?;
    Ok(changed)
}

type Edges = (
    BTreeSet<EnvironmentReference>,
    BTreeSet<EnvironmentReference>,
);

async fn edges(pool: &PgPool, environment: EnvironmentReference) -> TestResult<Edges> {
    let (upgrade, memory): (Vec<String>, Vec<String>) = sqlx::query_as(sql!(
        "SELECT upgrade_edges, memory_edges FROM runtime_environments
         WHERE environment_ref = $1"
    ))
    .bind(environment.to_string())
    .fetch_one(pool)
    .await?;
    let parse = |edges: Vec<String>| edges.iter().map(|edge| edge.parse().unwrap()).collect();
    Ok((parse(upgrade), parse(memory)))
}

fn set(edges: &[EnvironmentReference]) -> BTreeSet<EnvironmentReference> {
    edges.iter().copied().collect()
}

#[tokio::test(flavor = "current_thread")]
async fn builds_that_disagree_keep_only_the_edges_every_judging_build_certifies() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (e0, e1, e2, e3) = (
        environment(0),
        environment(1),
        environment(2),
        environment(3),
    );
    let (a, b, c, d) = (
        node(&db.pool).await?,
        node(&db.pool).await?,
        node(&db.pool).await?,
        node(&db.pool).await?,
    );
    // A certifies E0 to E1 (with memory) and to E2.
    assert_eq!(
        record(
            &db.pool,
            a,
            &[
                certified(e0, &[e1, e2], &[e1]),
                certified(e1, &[], &[]),
                certified(e2, &[], &[]),
            ],
        )
        .await?,
        CertificationOutcome::Recorded
    );
    assert_eq!(edges(&db.pool, e0).await?, (set(&[e1, e2]), set(&[e1])));
    // B knows all three but certifies only E0 to E1, without memory: E2 and
    // the memory edge are vetoed.
    record(
        &db.pool,
        b,
        &[
            certified(e0, &[e1], &[]),
            certified(e1, &[], &[]),
            certified(e2, &[], &[]),
        ],
    )
    .await?;
    assert_eq!(edges(&db.pool, e0).await?, (set(&[e1]), set(&[])));
    // C doesn't know E1 at all, so it abstains on E0 to E1 rather than
    // vetoing it, and adds E0 to E3, which only it can judge.
    record(
        &db.pool,
        c,
        &[
            certified(e0, &[e2, e3], &[]),
            certified(e2, &[], &[]),
            certified(e3, &[], &[]),
        ],
    )
    .await?;
    assert_eq!(edges(&db.pool, e0).await?, (set(&[e1, e3]), set(&[])));

    // B upgrades to a build that certifies E2 and the memory edge: the
    // aggregate is recomputed from every node's rows, so the edges A and C
    // already certify come back.
    record(
        &db.pool,
        b,
        &[
            certified(e0, &[e1, e2], &[e1]),
            certified(e1, &[], &[]),
            certified(e2, &[], &[]),
        ],
    )
    .await?;
    assert_eq!(edges(&db.pool, e0).await?, (set(&[e1, e2, e3]), set(&[e1])));

    // D's build knows E0 and E3 and certifies no edge: its veto holds until it
    // withdraws, and withdrawing restores the edge.
    record(
        &db.pool,
        d,
        &[certified(e0, &[], &[]), certified(e3, &[], &[])],
    )
    .await?;
    assert_eq!(edges(&db.pool, e0).await?, (set(&[e1, e2]), set(&[e1])));
    assert_eq!(
        record(&db.pool, d, &[]).await?,
        CertificationOutcome::Recorded
    );
    assert_eq!(edges(&db.pool, e0).await?, (set(&[e1, e2, e3]), set(&[e1])));
    let rows: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM node_environment_certifications WHERE node_id = $1"
    ))
    .bind(d)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(rows, 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_environment_no_node_certifies_keeps_its_last_edges() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    let node_id = node(&db.pool).await?;
    record(
        &db.pool,
        node_id,
        &[certified(e0, &[e1], &[]), certified(e1, &[], &[])],
    )
    .await?;
    // A build that dropped E0 from its catalog: E0's sandboxes keep their
    // upgrade path rather than losing it with the last reporter.
    record(&db.pool, node_id, &[certified(e1, &[], &[])]).await?;
    assert_eq!(edges(&db.pool, e0).await?, (set(&[e1]), set(&[])));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_unchanged_report_writes_nothing_and_takes_no_lock() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    let (node_id, other) = (node(&db.pool).await?, node(&db.pool).await?);
    let report = [certified(e0, &[e1], &[e1]), certified(e1, &[], &[])];
    assert_eq!(
        record(&db.pool, node_id, &report).await?,
        CertificationOutcome::Recorded
    );
    // An unchanged report, left uncommitted, holds no aggregate lock: another
    // node's change still records rather than deferring.
    let mut unchanged = db.pool.begin().await?;
    assert_eq!(
        record_node_certifications(&mut *unchanged, node_id, &report).await?,
        CertificationOutcome::Unchanged
    );
    assert_eq!(
        record(&db.pool, other, &report).await?,
        CertificationOutcome::Recorded
    );
    unchanged.commit().await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn the_catalog_row_takes_the_definition_and_the_last_changed_nodes_sort_key() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    let node_id = node(&db.pool).await?;
    let mut without_identity = certified(e1, &[], &[]);
    without_identity.identity = None;
    record(
        &db.pool,
        node_id,
        &[certified(e0, &[e1], &[]), without_identity.clone()],
    )
    .await?;
    let row = || {
        sqlx::query_as::<_, (String, String, String, String, String, Option<Vec<i32>>)>(sql!(
            "SELECT runtime, runtime_version, kernel_version, state_format_name,
                    state_format_version, version_sort_key
             FROM runtime_environments WHERE environment_ref = $1"
        ))
        .bind(e0.to_string())
        .fetch_one(&db.pool)
    };
    assert_eq!(
        row().await?,
        (
            "fc".into(),
            "1.17.0".into(),
            "6.1.155".into(),
            "firecracker-snapshot".into(),
            "12.0.0".into(),
            Some(vec![1, 17, 0])
        )
    );
    // No identity, no catalog row; the edge to it still counts.
    let present: bool = sqlx::query_scalar(sql!(
        "SELECT EXISTS (SELECT 1 FROM runtime_environments WHERE environment_ref = $1)"
    ))
    .bind(e1.to_string())
    .fetch_one(&db.pool)
    .await?;
    assert!(!present);
    assert_eq!(edges(&db.pool, e0).await?, (set(&[e1]), set(&[])));

    let mut rekeyed = certified(e0, &[e1], &[]);
    rekeyed.version_sort_key = None;
    record(&db.pool, node_id, &[rekeyed, without_identity]).await?;
    assert_eq!(row().await?.5, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_change_while_another_holds_the_aggregate_waits_for_a_later_publication() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let (x, y) = (environment(0), environment(1));
    let (a, b, c) = (
        node(&db.pool).await?,
        node(&db.pool).await?,
        node(&db.pool).await?,
    );
    // C certifies X to Y and B vetoes it.
    record(
        &db.pool,
        c,
        &[certified(x, &[y], &[]), certified(y, &[], &[])],
    )
    .await?;
    let vetoes = [certified(x, &[], &[]), certified(y, &[], &[])];
    record(&db.pool, b, &vetoes).await?;
    assert_eq!(edges(&db.pool, x).await?, (set(&[]), set(&[])));

    // A's build vetoes it too, uncommitted, holding the aggregate lock.
    let mut veto = db.pool.begin().await?;
    assert_eq!(
        record_node_certifications(&mut *veto, a, &vetoes).await?,
        CertificationOutcome::Recorded
    );
    // B withdraws meanwhile. It doesn't wait: it writes nothing, so it can't
    // aggregate without A's veto, and its rows stay for the next try. The lock
    // timeout turns a wait into a failure rather than a hang.
    let mut withdrawal = db.pool.begin().await?;
    sqlx::query(sql!("SET LOCAL lock_timeout = '1s'"))
        .execute(&mut *withdrawal)
        .await?;
    assert_eq!(
        record_node_certifications(&mut *withdrawal, b, &[]).await?,
        CertificationOutcome::Deferred
    );
    withdrawal.commit().await?;
    let rows: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM node_environment_certifications WHERE node_id = $1"
    ))
    .bind(b)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(rows, 2);
    veto.commit().await?;
    // B's next publication lands, and counts A's committed veto.
    assert_eq!(
        record(&db.pool, b, &[]).await?,
        CertificationOutcome::Recorded
    );
    assert_eq!(edges(&db.pool, x).await?, (set(&[]), set(&[])));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_retired_environment_keeps_its_certifications() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    let node_id = node(&db.pool).await?;
    let report = [certified(e0, &[e1], &[]), certified(e1, &[], &[])];
    record(&db.pool, node_id, &report).await?;
    retire(&db.pool, e1).await?;
    // Retirement is the operator's; a publication never clears it.
    let mut rekeyed = report.clone();
    rekeyed[1].version_sort_key = Some(VersionSortKey::new(vec![1, 17, 1]).unwrap());
    record(&db.pool, node_id, &rekeyed).await?;
    assert_eq!(
        retired_among(&db.pool, &[e1.to_string()]).await?,
        BTreeSet::from([e1.to_string()])
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn deleting_the_last_vetoing_node_brings_the_edge_back_on_recompute() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (a, b) = (environment(0), environment(1));
    let (v1, v2_first, v2_second) = (
        node(&db.pool).await?,
        node(&db.pool).await?,
        node(&db.pool).await?,
    );
    let v2 = [certified(a, &[b], &[]), certified(b, &[], &[])];
    record(&db.pool, v2_first, &v2).await?;
    // The v1 build knows both ends and certifies no edge: a veto.
    record(
        &db.pool,
        v1,
        &[certified(a, &[], &[]), certified(b, &[], &[])],
    )
    .await?;
    record(&db.pool, v2_second, &v2).await?;
    assert_eq!(edges(&db.pool, a).await?, (set(&[]), set(&[])));

    // The v1 node is drained and deleted. Its rows cascade away, and nothing
    // recomputes: the surviving nodes' reports are unchanged.
    sqlx::query(sql!("DELETE FROM nodes WHERE id = $1"))
        .bind(v1)
        .execute(&db.pool)
        .await?;
    assert_eq!(
        record(&db.pool, v2_first, &v2).await?,
        CertificationOutcome::Unchanged
    );
    assert_eq!(edges(&db.pool, a).await?, (set(&[]), set(&[])));

    // The periodic recompute brings the edge back.
    assert_eq!(
        recompute_all_edges(&Db::from(db.pool.clone())).await?,
        RecomputeOutcome::Recomputed { changed: 1 }
    );
    assert_eq!(edges(&db.pool, a).await?, (set(&[b]), set(&[])));
    assert_eq!(
        recompute_all_edges(&Db::from(db.pool.clone())).await?,
        RecomputeOutcome::Recomputed { changed: 0 }
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_recompute_while_a_publication_holds_the_aggregate_is_deferred() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let (a, b) = (environment(0), environment(1));
    let node_id = node(&db.pool).await?;
    let mut held = db.pool.begin().await?;
    record_node_certifications(
        &mut *held,
        node_id,
        &[certified(a, &[b], &[]), certified(b, &[], &[])],
    )
    .await?;
    assert_eq!(
        recompute_all_edges(&Db::from(db.pool.clone())).await?,
        RecomputeOutcome::Deferred
    );
    held.commit().await?;
    assert_eq!(
        recompute_all_edges(&Db::from(db.pool.clone())).await?,
        RecomputeOutcome::Recomputed { changed: 0 }
    );
    Ok(())
}

async fn certifies_upgrade(
    pool: &PgPool,
    node_id: NodeId,
    source: EnvironmentReference,
    target: EnvironmentReference,
) -> TestResult<bool> {
    let statement = sql!(format!(
        "SELECT {}",
        node_certifies_upgrade("$1::UUID", "$2::TEXT", "$3::TEXT")
    ));
    Ok(
        sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(statement))
            .bind(node_id)
            .bind(source.to_string())
            .bind(target.to_string())
            .fetch_one(pool)
            .await?,
    )
}

#[tokio::test(flavor = "current_thread")]
async fn a_catalog_edge_counts_on_a_node_only_when_its_own_build_certifies_it() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (e0, e1, e2) = (environment(0), environment(1), environment(2));
    let (certifying, abstaining, unreported) = (
        node(&db.pool).await?,
        node(&db.pool).await?,
        node(&db.pool).await?,
    );
    record(
        &db.pool,
        certifying,
        &[certified(e0, &[e1], &[]), certified(e1, &[], &[])],
    )
    .await?;
    // This build doesn't know E1, so it abstains on E0 to E1 and the catalog
    // keeps the edge.
    record(
        &db.pool,
        abstaining,
        &[certified(e0, &[e2], &[]), certified(e2, &[], &[])],
    )
    .await?;
    assert!(edges(&db.pool, e0).await?.0.contains(&e1));

    assert!(certifies_upgrade(&db.pool, certifying, e0, e1).await?);
    assert!(
        !certifies_upgrade(&db.pool, abstaining, e0, e1).await?,
        "the catalog edge doesn't stand for a build that abstained on it"
    );
    assert!(certifies_upgrade(&db.pool, abstaining, e0, e2).await?);
    assert!(
        !certifies_upgrade(&db.pool, certifying, e1, e0).await?,
        "an edge has a direction"
    );
    assert!(
        !certifies_upgrade(&db.pool, certifying, e2, e1).await?,
        "the edge must start at the source, not at another environment the node certifies"
    );
    assert!(
        !certifies_upgrade(&db.pool, unreported, e0, e1).await?,
        "a node with no certifications certifies nothing"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn the_upgrade_predicate_is_never_null_so_it_negates_safely() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = node(&db.pool).await?;
    record(&db.pool, node_id, &[certified(environment(0), &[], &[])]).await?;
    let statement = sql!(format!(
        "SELECT NOT {}",
        node_certifies_upgrade("$1::UUID", "$2::TEXT", "NULL::TEXT")
    ));
    let negated = sqlx::query_scalar::<_, Option<bool>>(sqlx::AssertSqlSafe(statement))
        .bind(node_id)
        .bind(environment(0).to_string())
        .fetch_one(&db.pool)
        .await?;
    assert_eq!(negated, Some(true));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_upgrade_edge_is_certified_only_from_an_unretired_source_that_lists_it() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (source, target, other) = (environment(0), environment(1), environment(2));
    insert(&db.pool, &source.to_string(), false).await?;
    sqlx::query(sql!(
        "UPDATE runtime_environments SET upgrade_edges = ARRAY[$2] WHERE environment_ref = $1"
    ))
    .bind(source.to_string())
    .bind(target.to_string())
    .execute(&db.pool)
    .await?;

    assert_eq!(
        upgrade_edges_certified(&db.pool, &[]).await?,
        Vec::<bool>::new()
    );
    // Answered in the order asked, a certified edge between uncertified ones
    // and repeated.
    assert_eq!(
        upgrade_edges_certified(
            &db.pool,
            &[
                (source, other),
                (source, target),
                // Edges are directed, and the target has no row.
                (target, source),
                (source, target),
            ],
        )
        .await?,
        [false, true, false, true]
    );
    retire(&db.pool, source).await?;
    assert_eq!(
        upgrade_edges_certified(&db.pool, &[(source, target)]).await?,
        [false]
    );
    Ok(())
}

async fn wait_for_pg_blocker(
    pool: &PgPool,
    blocked_pid: i32,
    blocker_pid: i32,
    label: &str,
) -> TestResult {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let blockers: Vec<i32> = sqlx::query_scalar(sql!("SELECT unnest(pg_blocking_pids($1))"))
            .bind(blocked_pid)
            .fetch_all(pool)
            .await?;
        if blockers.contains(&blocker_pid) {
            return Ok(());
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for backend {blocker_pid} to block {blocked_pid} ({label}); saw {blockers:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

async fn set_local_lock_timeout(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<(), sqlx::Error> {
    sqlx::query(sql!("SET LOCAL lock_timeout = '10s'"))
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn join_contending_task<T>(
    mut task: tokio::task::JoinHandle<Result<T, pplx_space_postgres_pool::DbError>>,
    label: &'static str,
) -> Result<T, Box<dyn std::error::Error + Send + Sync>> {
    match tokio::time::timeout(std::time::Duration::from_secs(5), &mut task).await {
        Ok(joined) => Ok(joined??),
        Err(_) => {
            task.abort();
            let _ = task.await;
            Err(format!("timed out joining {label} after blocker released").into())
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn withdrawing_an_earlier_certification_locks_catalog_rows_in_completion_order() -> TestResult
{
    let Some(db) = try_pg_test_db_with_max_connections(8).await? else {
        return Ok(());
    };
    let (env_a, env_b) = (environment(1), environment(2));
    assert!(env_a.to_string() < env_b.to_string());
    let (node_keep, node_withdraw) = (node(&db.pool).await?, node(&db.pool).await?);

    // `node_keep` certifies `env_a -> env_b`, while `node_withdraw` initially
    // certifies both environments without that edge, holding `env_a`'s
    // aggregate `upgrade_edges` empty.
    assert_eq!(
        record(
            &db.pool,
            node_keep,
            &[certified(env_a, &[env_b], &[]), certified(env_b, &[], &[]),],
        )
        .await?,
        CertificationOutcome::Recorded
    );
    assert_eq!(
        record(
            &db.pool,
            node_withdraw,
            &[certified(env_a, &[], &[]), certified(env_b, &[], &[])],
        )
        .await?,
        CertificationOutcome::Recorded
    );
    assert_eq!(edges(&db.pool, env_a).await?, (set(&[]), set(&[])));

    // Order A: a reader mid-way through `unretired_environments_locked`
    // already holds `FOR SHARE` on `env_a` (before reaching `env_b`) when
    // `node_withdraw` drops `env_a` while still reporting `env_b`. Pre-locking
    // the sorted affected union makes `record_node_certifications` wait on
    // `env_a` before touching `env_b`, so the reader finishes locking `env_b`
    // without a `40P01` deadlock.
    let mut reader_tx = db.pool.begin().await?;
    set_local_lock_timeout(&mut reader_tx).await?;
    let reader_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *reader_tx)
        .await?;
    sqlx::query(sql!(
        "SELECT 1 FROM runtime_environments WHERE environment_ref = $1 FOR SHARE"
    ))
    .bind(env_a.to_string())
    .execute(&mut *reader_tx)
    .await?;

    let mut pub_tx = db.pool.begin().await?;
    set_local_lock_timeout(&mut pub_tx).await?;
    let pub_pid: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *pub_tx)
        .await?;
    let withdraw_report = vec![certified(env_b, &[], &[])];
    let pub_task = tokio::spawn(async move {
        let outcome =
            record_node_certifications(&mut *pub_tx, node_withdraw, &withdraw_report).await?;
        pub_tx.commit().await?;
        Ok::<_, pplx_space_postgres_pool::DbError>(outcome)
    });
    wait_for_pg_blocker(
        &db.pool,
        pub_pid,
        reader_pid,
        "Order A publication waiting on env_a share lock",
    )
    .await?;

    let locked_before = unretired_environments_locked(&mut *reader_tx).await?;
    let before_a = locked_before
        .iter()
        .find(|row| row.environment_ref == env_a.to_string())
        .expect("env_a present");
    assert!(before_a.upgrade_edges.is_empty());
    reader_tx.commit().await?;

    assert_eq!(
        join_contending_task(pub_task, "Order A publication task").await?,
        CertificationOutcome::Recorded
    );
    assert_eq!(edges(&db.pool, env_a).await?, (set(&[env_b]), set(&[])));

    // Order B: an uncommitted withdrawal holds `FOR NO KEY UPDATE` on `env_a`
    // and `env_b`; `unretired_environments_locked` waits on that publication
    // transaction and observes the updated edge set once it commits.
    let mut pub_tx_b = db.pool.begin().await?;
    set_local_lock_timeout(&mut pub_tx_b).await?;
    let pub_pid_b: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *pub_tx_b)
        .await?;
    assert_eq!(
        record_node_certifications(
            &mut *pub_tx_b,
            node_withdraw,
            &[certified(env_a, &[], &[]), certified(env_b, &[], &[])],
        )
        .await?,
        CertificationOutcome::Recorded
    );

    let mut reader_tx_b = db.pool.begin().await?;
    set_local_lock_timeout(&mut reader_tx_b).await?;
    let reader_pid_b: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *reader_tx_b)
        .await?;
    let reader_task_b = tokio::spawn(async move {
        let rows = unretired_environments_locked(&mut *reader_tx_b).await?;
        reader_tx_b.commit().await?;
        Ok::<_, pplx_space_postgres_pool::DbError>(rows)
    });
    wait_for_pg_blocker(
        &db.pool,
        reader_pid_b,
        pub_pid_b,
        "Order B completion reader waiting on uncommitted publication",
    )
    .await?;

    pub_tx_b.commit().await?;
    let locked_after = join_contending_task(reader_task_b, "Order B reader task").await?;
    let after_a = locked_after
        .iter()
        .find(|row| row.environment_ref == env_a.to_string())
        .expect("env_a present after re-veto");
    assert!(after_a.upgrade_edges.is_empty());

    // Order C: an insert-only publisher introducing brand-new `env_c` (whose
    // row does not exist yet for `FOR SHARE`) waits on an open
    // `unretired_environments_locked` transaction via the shared/exclusive
    // publication advisory fence rather than slipping past the reader.
    let (env_c, env_d) = (environment(3), environment(4));
    let (node_insert_c, node_insert_d) = (node(&db.pool).await?, node(&db.pool).await?);

    let mut reader_tx_c = db.pool.begin().await?;
    set_local_lock_timeout(&mut reader_tx_c).await?;
    let reader_pid_c: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *reader_tx_c)
        .await?;
    let locked_c = unretired_environments_locked(&mut *reader_tx_c).await?;
    assert!(
        locked_c
            .iter()
            .all(|row| row.environment_ref != env_c.to_string()),
        "env_c is not published yet"
    );

    let mut pub_tx_c = db.pool.begin().await?;
    set_local_lock_timeout(&mut pub_tx_c).await?;
    let pub_pid_c: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *pub_tx_c)
        .await?;
    let insert_c_report = vec![certified(env_c, &[], &[])];
    let pub_task_c = tokio::spawn(async move {
        let outcome =
            record_node_certifications(&mut *pub_tx_c, node_insert_c, &insert_c_report).await?;
        pub_tx_c.commit().await?;
        Ok::<_, pplx_space_postgres_pool::DbError>(outcome)
    });
    wait_for_pg_blocker(
        &db.pool,
        pub_pid_c,
        reader_pid_c,
        "Order C insert-only publication waiting on completion reader fence",
    )
    .await?;
    reader_tx_c.commit().await?;
    assert_eq!(
        join_contending_task(pub_task_c, "Order C publication task").await?,
        CertificationOutcome::Recorded
    );

    // Order D: an uncommitted insert-only publication of brand-new `env_d`
    // holds the exclusive publication fence, forcing
    // `unretired_environments_locked` to wait until commit and then observe
    // `env_d` in its returned catalog snapshot.
    let mut pub_tx_d = db.pool.begin().await?;
    set_local_lock_timeout(&mut pub_tx_d).await?;
    let pub_pid_d: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *pub_tx_d)
        .await?;
    assert_eq!(
        record_node_certifications(&mut *pub_tx_d, node_insert_d, &[certified(env_d, &[], &[])])
            .await?,
        CertificationOutcome::Recorded
    );

    let mut reader_tx_d = db.pool.begin().await?;
    set_local_lock_timeout(&mut reader_tx_d).await?;
    let reader_pid_d: i32 = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&mut *reader_tx_d)
        .await?;
    let reader_task_d = tokio::spawn(async move {
        let rows = unretired_environments_locked(&mut *reader_tx_d).await?;
        reader_tx_d.commit().await?;
        Ok::<_, pplx_space_postgres_pool::DbError>(rows)
    });
    wait_for_pg_blocker(
        &db.pool,
        reader_pid_d,
        pub_pid_d,
        "Order D completion reader waiting on uncommitted insert-only publication",
    )
    .await?;
    pub_tx_d.commit().await?;
    let locked_d = join_contending_task(reader_task_d, "Order D reader task").await?;
    assert!(
        locked_d
            .iter()
            .any(|row| row.environment_ref == env_d.to_string()),
        "reader observes newly inserted env_d once insert-only publication commits"
    );
    Ok(())
}
