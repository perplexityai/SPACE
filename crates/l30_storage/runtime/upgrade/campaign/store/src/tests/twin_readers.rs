//! Which worker nodes hold a template campaign toward a target.

use pplx_space_node_model::NodeRole;
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};

use super::*;

/// `node`'s snapshot is `seed`, lists `usable` as its usable environments,
/// and carries `node_ctl`, a JSON document or none.
async fn snapshot(
    pool: &PgPool,
    node: NodeId,
    seed: SnapshotSeed,
    usable: &[EnvironmentReference],
    node_ctl: Option<&str>,
) -> TestResult {
    upsert_snapshot(pool, node, seed).await?;
    let usable: Vec<String> = usable.iter().map(ToString::to_string).collect();
    sqlx::query(
        "UPDATE node_status_snapshots
         SET usable_environment_refs = $2, node_ctl = $3::jsonb
         WHERE node_id = $1",
    )
    .bind(node)
    .bind(&usable)
    .bind(node_ctl)
    .execute(pool)
    .await?;
    Ok(())
}

const READS: &str = r#"{"reachable": true, "reads_twin_metadata": true}"#;
const PREDATES: &str = r#"{"reachable": true, "reconciliations": []}"#;

/// Every worker of the substrate holds the campaign until its
/// template-manager reports reading twin metadata, whatever environments its
/// snapshot lists or its drain phase: a create can land wherever node-ctl's
/// labels allow, and a draining node can still admit pods. One with a stale
/// or missing snapshot holds it too, and so does having no worker at all. A
/// builder, another substrate's worker and a deleted worker's row don't.
#[tokio::test(flavor = "current_thread")]
async fn every_worker_holds_until_it_reads_twins() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (target, other) = (environment(1), environment(2));
    let count = || async {
        workers_not_reading_twins(&db.pool, "k8s")
            .await
            .map(|readers| readers.holding)
    };
    let none = workers_not_reading_twins(&db.pool, "k8s").await?;
    assert_eq!((none.workers, none.holding), (0, 0));
    assert!(none.holds(), "no worker is no evidence");

    let worker = NodeId::new();
    insert_ready_worker_node(&db.pool, worker).await?;
    assert_eq!(count().await?, 1, "a worker with no snapshot");
    let fresh = SnapshotSeed::default();
    snapshot(&db.pool, worker, fresh, &[target], Some(PREDATES)).await?;
    assert_eq!(count().await?, 1, "a node that predates the report");
    snapshot(&db.pool, worker, fresh, &[target], None).await?;
    assert_eq!(count().await?, 1, "no node-ctl document");
    snapshot(&db.pool, worker, fresh, &[other], Some(PREDATES)).await?;
    assert_eq!(
        count().await?,
        1,
        "its snapshot doesn't list the target yet"
    );
    snapshot(&db.pool, worker, fresh, &[target], Some(READS)).await?;
    assert_eq!(count().await?, 0, "it reads twins");
    snapshot(&db.pool, worker, fresh, &[other], Some(READS)).await?;
    assert_eq!(
        count().await?,
        0,
        "a reader holds nothing, whatever environments it lists"
    );
    snapshot(&db.pool, worker, fresh, &[target], Some(READS)).await?;
    let readers = workers_not_reading_twins(&db.pool, "k8s").await?;
    assert!(!readers.holds());
    assert_eq!((readers.workers, readers.sample.len()), (1, 0));
    let stale = SnapshotSeed {
        stale_in_secs: -1.0,
        ..fresh
    };
    snapshot(&db.pool, worker, stale, &[target], Some(READS)).await?;
    assert_eq!(
        count().await?,
        1,
        "a stale snapshot holds, whatever it says"
    );
    let readers = workers_not_reading_twins(&db.pool, "k8s").await?;
    assert_eq!(readers.sample, vec![worker.as_uuid()], "names the holder");

    snapshot(&db.pool, worker, fresh, &[target], Some(PREDATES)).await?;
    sqlx::query("UPDATE nodes SET drain_phase = 'draining' WHERE id = $1")
        .bind(worker)
        .execute(&db.pool)
        .await?;
    assert_eq!(count().await?, 1, "a draining worker can still admit pods");
    for (column, value) in [
        ("role", "builder"),
        ("managed_by", "space"),
        ("state", "deleted"),
    ] {
        let set = format!("UPDATE nodes SET {column} = $2 WHERE id = $1");
        sqlx::query(sqlx::AssertSqlSafe(set))
            .bind(worker)
            .bind(value)
            .execute(&db.pool)
            .await?;
        assert_eq!(count().await?, 0, "{column} = {value}");
        sqlx::query(
            "UPDATE nodes SET role = 'worker', managed_by = 'k8s', state = 'ready' WHERE id = $1",
        )
        .bind(worker)
        .execute(&db.pool)
        .await?;
        assert_eq!(count().await?, 1);
    }
    Ok(())
}

/// [`worker_twin_statuses`] pairs each non-deleted worker row with its
/// `node_k8s.k8s_node_name` in ascending id order, and
/// [`TwinReaders::from_kubernetes_workers`] drops only confirmed-gone workers
/// while failing closed on unknown presence or zero remaining live workers.
#[tokio::test(flavor = "current_thread")]
async fn kubernetes_worker_statuses_drop_confirmed_gone_and_fail_closed() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let target = environment(1);
    let fresh = SnapshotSeed::default();

    let live_reader = NodeId::from_uuid(uuid::Uuid::from_u128(1));
    let gone_stale = NodeId::from_uuid(uuid::Uuid::from_u128(2));
    let missing_k8s = NodeId::from_uuid(uuid::Uuid::from_u128(3));
    let live_holder = NodeId::from_uuid(uuid::Uuid::from_u128(4));
    // `missing_k8s` and `live_holder` keep the bare rows: `missing_k8s` has
    // no `node_k8s` identity, and `live_holder` gets one with no UID, which
    // `register_k8s_node` can't write. The other two are registered under the
    // names and UIDs the statuses compare.
    for worker in [live_holder, missing_k8s] {
        pplx_space_db_test_fixtures::insert_ready_worker_node(&db.pool, worker).await?;
    }
    sqlx::query(sql!(
        "INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid) VALUES ($1, $2, $3)"
    ))
    .bind(live_holder)
    .bind("node-live-holder")
    .bind(None::<&str>)
    .execute(&db.pool)
    .await?;
    for (worker, name, uid) in [
        (live_reader, "node-live-reader", "uid-live-reader"),
        (gone_stale, "node-gone-stale", "uid-gone-stale"),
    ] {
        register_k8s_node(
            &mut *db.pool.acquire().await?,
            K8sNodeRegistration {
                node_id: worker,
                name,
                uid,
                role: NodeRole::Worker,
                address: Some("127.0.0.1"),
                state: "ready",
                manage_state: true,
                instance_id: None,
            },
            |_| {},
        )
        .await?;
    }
    snapshot(&db.pool, live_reader, fresh, &[target], Some(READS)).await?;
    snapshot(&db.pool, missing_k8s, fresh, &[target], Some(READS)).await?;
    snapshot(&db.pool, live_holder, fresh, &[target], Some(PREDATES)).await?;

    let statuses = worker_twin_statuses(&db.pool, "k8s").await?;
    assert_eq!(
        statuses,
        vec![
            WorkerTwinStatus {
                id: live_reader.as_uuid(),
                k8s_node_name: Some("node-live-reader".to_owned()),
                k8s_node_uid: Some("uid-live-reader".to_owned()),
                reads_twins: true,
            },
            WorkerTwinStatus {
                id: gone_stale.as_uuid(),
                k8s_node_name: Some("node-gone-stale".to_owned()),
                k8s_node_uid: Some("uid-gone-stale".to_owned()),
                reads_twins: false,
            },
            WorkerTwinStatus {
                id: missing_k8s.as_uuid(),
                k8s_node_name: None,
                k8s_node_uid: None,
                reads_twins: true,
            },
            WorkerTwinStatus {
                id: live_holder.as_uuid(),
                k8s_node_name: Some("node-live-holder".to_owned()),
                k8s_node_uid: None,
                reads_twins: false,
            },
        ],
    );

    // Confirmed-gone rows drop out of workers, holding, and sample.
    let reduced = TwinReaders::from_kubernetes_workers([
        (statuses[0].clone(), KubernetesWorkerPresence::Live),
        (statuses[1].clone(), KubernetesWorkerPresence::ConfirmedGone),
    ]);
    assert_eq!(
        reduced,
        TwinReaders {
            workers: 1,
            holding: 0,
            sample: Vec::new(),
        },
    );
    assert!(!reduced.holds());

    // Zero remaining live workers still holds.
    let all_gone = TwinReaders::from_kubernetes_workers([(
        statuses[1].clone(),
        KubernetesWorkerPresence::ConfirmedGone,
    )]);
    assert_eq!((all_gone.workers, all_gone.holding), (0, 0));
    assert!(all_gone.holds());

    // Unknown presence holds even when reads_twins = true, and sample caps at
    // HOLDING_SAMPLE in ascending id order.
    let mut mixed = vec![
        (statuses[0].clone(), KubernetesWorkerPresence::Live),
        (statuses[1].clone(), KubernetesWorkerPresence::ConfirmedGone),
        (statuses[2].clone(), KubernetesWorkerPresence::Unknown),
        (statuses[3].clone(), KubernetesWorkerPresence::Live),
    ];
    for extra in 5..=9u128 {
        mixed.push((
            WorkerTwinStatus {
                id: uuid::Uuid::from_u128(extra),
                k8s_node_name: Some(format!("node-extra-{extra}")),
                k8s_node_uid: Some(format!("uid-extra-{extra}")),
                reads_twins: true,
            },
            KubernetesWorkerPresence::Unknown,
        ));
    }
    let held = TwinReaders::from_kubernetes_workers(mixed);
    assert!(held.holds());
    assert_eq!((held.workers, held.holding), (8, 7));
    assert_eq!(
        held.sample,
        vec![
            missing_k8s.as_uuid(),
            live_holder.as_uuid(),
            uuid::Uuid::from_u128(5),
            uuid::Uuid::from_u128(6),
            uuid::Uuid::from_u128(7),
        ],
    );
    Ok(())
}
