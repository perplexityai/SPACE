//! `sandboxes.activating_client_id` through the pod-tracking writers: each
//! sets the record from the pod's `space.pplx.net/client-id` label when the
//! active execution row moves to a different pod, repairs it from a labeled
//! view of the same pod, and leaves it alone for an unlabeled view of the same
//! pod or a sandbox that's being torn down.

use pplx_space_accounts::ClientId;
use pplx_space_k8s_ids::PodName;
use pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim;
use pplx_space_sandbox_test_fixtures::other_release::LegacyLifecycle;

use super::*;
use pplx_space_substrate::{ObservedPod, RecordedExecution};

fn client(id: &str) -> ClientId {
    ClientId::parse(id).expect("test client id")
}

async fn record(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Option<ClientId>> {
    Ok(
        pplx_space_sandbox_store::attribute_runtime::activating_client(pool, sandbox_id)
            .await?
            .expect("sandbox row"),
    )
}

/// Record `id` as the sandbox's activating client, as the substrate does when
/// it starts tracking a runtime.
async fn set_record(pool: &PgPool, sandbox_id: SandboxId, id: Option<&str>) -> TestResult {
    let client_id = id.map(client);
    let mut tx = pool.begin().await?;
    let changed = pplx_space_sandbox_store::attribute_runtime::set_activating_client(
        &mut *tx,
        sandbox_id,
        client_id.as_ref(),
    )
    .await?;
    tx.commit().await?;
    if !changed {
        return Err(format!("recording {id:?} changed no sandbox row").into());
    }
    Ok(())
}

/// The pod UID the execution at `generation` tracks. The debug read trims the
/// UID and maps a blank one to `None`; `K8sStore::persist_pod_metadata` trims
/// the UID first and stores a blank one as NULL, and this file's direct writer
/// stores `pod-2`.
async fn tracked_pod_uid(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult<Option<String>> {
    let execution = pplx_space_sandbox_store::debug_reads::executions(pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.generation == generation)
        .ok_or_else(|| format!("{sandbox_id} has an execution at generation {generation}"))?;
    Ok(execution.pod_uid.map(String::from))
}

/// One write of the pod metadata: what it shows, the pod UID, its label, and
/// the record it leaves.
type Step<'a> = (
    &'a str,
    Option<&'a str>,
    Option<&'a ClientId>,
    Option<&'a ClientId>,
);

/// The metadata write, step by step on one execution row: each step's pod and
/// label, and the record it leaves.
#[tokio::test]
async fn pod_metadata_sets_the_record_from_the_tracked_pods_label() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "started").await?;
    let generation = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?
        .row
        .generation;
    let alpha = client("alpha");
    let beta = client("beta");

    let steps: [Step<'_>; 5] = [
        (
            "no pod tracked yet writes nothing",
            None,
            Some(&alpha),
            None,
        ),
        (
            "a new labeled pod sets the record",
            Some("pod-1"),
            Some(&alpha),
            Some(&alpha),
        ),
        (
            "an unlabeled view of the same pod keeps it",
            Some("pod-1"),
            None,
            Some(&alpha),
        ),
        (
            "a labeled view of the same pod repairs it",
            Some("pod-1"),
            Some(&beta),
            Some(&beta),
        ),
        ("a new unlabeled pod clears it", Some("pod-2"), None, None),
    ];
    for (case, pod_uid, label, expected) in steps {
        fixture
            .store
            .persist_pod_metadata(sandbox_id, generation, pod_uid, None, label)
            .await?;
        assert_eq!(
            record(&fixture.pool, sandbox_id).await?.as_ref(),
            expected,
            "{case}"
        );
        assert_eq!(
            tracked_pod_uid(&fixture.pool, sandbox_id, generation)
                .await?
                .as_deref(),
            pod_uid,
            "{case}: the pod metadata is written either way"
        );
    }
    Ok(())
}

/// A record that lags behind the pod the row already tracks is repaired by a
/// labeled view of that pod, the write that takes the `sandboxes` lock.
#[tokio::test]
async fn a_labeled_view_repairs_a_lagging_record() -> TestResult {
    let fixture = postgres_store().await?;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "started").await?;
    let generation = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?
        .row
        .generation;
    fixture
        .store
        .persist_pod_metadata(sandbox_id, generation, Some("pod-1"), None, None)
        .await?;
    set_record(&fixture.pool, sandbox_id, Some("stale")).await?;

    fixture
        .store
        .persist_pod_metadata(
            sandbox_id,
            generation,
            Some("pod-1"),
            None,
            Some(&client("alpha")),
        )
        .await?;
    assert_eq!(
        record(&fixture.pool, sandbox_id).await?,
        Some(client("alpha"))
    );
    Ok(())
}

/// Move a `started` row whose active execution is at `generation` to
/// `lifecycle` the way its writer does: a delete's intent, a suspend claim, or
/// the node's published quarantine or failure (the row placed on that node
/// first). `stopping` is stored as it is: no control-plane writer sets it, and
/// the initial public release's transient-lifecycle sweeper names it.
async fn tear_down(
    fixture: &PostgresStore,
    sandbox_id: SandboxId,
    generation: i64,
    lifecycle: &str,
) -> TestResult {
    let pool = &fixture.pool;
    let moved = match lifecycle {
        "deleting" => {
            let mut intent = pool.begin().await?;
            pplx_space_sandbox_store::delete::mark_deleting(&mut *intent, sandbox_id).await?;
            intent.commit().await?;
            true
        }
        "suspending" => {
            let execution = fixture
                .store
                .active_execution_status(sandbox_id)
                .await?
                .ok_or("the tracked execution is active")?;
            let pod_uid = execution
                .pod_uid
                .ok_or("the tracked execution has a pod UID")?;
            matches!(
                fixture
                    .store
                    .claim_suspend_execution(
                        sandbox_id,
                        ExecutionGeneration::new(generation)?,
                        &pod_uid
                    )
                    .await?,
                SuspendExecutionClaim::Claimed
            )
        }
        "quarantined" | "failed" => {
            let node_id = NodeId::new();
            let mut placement = pool.begin().await?;
            pplx_space_sandbox_store::wake::record_pod_node_placement(
                &mut *placement,
                sandbox_id,
                node_id,
            )
            .await?;
            placement.commit().await?;
            if lifecycle == "quarantined" {
                pplx_space_sandbox_store::ingest::mark_published_quarantined(
                    pool,
                    node_id,
                    serde_json::json!([{"sandbox_id": sandbox_id, "from_lifecycle": "started"}]),
                )
                .await?
                .contains(&sandbox_id)
            } else {
                pplx_space_sandbox_store::ingest::mark_published_failed(
                    pool,
                    node_id,
                    serde_json::json!([{"sandbox_id": sandbox_id, "published_lifecycle": "failed"}]),
                )
                .await?
                .iter()
                .any(|(failed, _)| *failed == sandbox_id)
            }
        }
        "stopping" => {
            pplx_space_sandbox_test_fixtures::other_release::legacy_lifecycle(
                pool,
                sandbox_id,
                LegacyLifecycle::Stopping,
            )
            .await?;
            true
        }
        other => return Err(format!("no writer seeds {other}").into()),
    };
    if !moved {
        return Err(format!("the {lifecycle} writer left the row as it was").into());
    }
    Ok(())
}

/// A sandbox in a lifecycle no activation creates a runtime in (a stop, a
/// suspend, a teardown) keeps its record when a tracking observer moves it to
/// a different labeled pod, or a repair observer sees that pod labeled, while
/// the pod metadata itself is still written.
#[tokio::test]
async fn a_torn_down_sandbox_keeps_its_record() -> TestResult {
    let fixture = postgres_store().await?;
    // `cleanup_required` is a node-local cleanup status that no control-plane
    // writer stores in `sandboxes.lifecycle` (`pplx_space_sandbox_store`'s
    // `lifecycle` module), and only a Direct node's census stores `deleted`
    // (`ingest::prune_census_absent_sandboxes`): no Kubernetes row holds
    // either.
    for lifecycle in pplx_space_sandbox_store::attribute_runtime::UNATTRIBUTED_LIFECYCLES
        .into_iter()
        .filter(|lifecycle| !matches!(*lifecycle, "cleanup_required" | "deleted"))
    {
        let sandbox_id = SandboxId::new();
        insert_sandbox(&fixture.pool, sandbox_id, "started").await?;
        let generation = fixture
            .store
            .ensure_active_execution_claim(sandbox_id)
            .await?
            .row
            .generation;
        if lifecycle == "suspending" {
            // A suspend claims a running execution that tracks its pod.
            fixture
                .store
                .persist_pod_metadata(
                    sandbox_id,
                    generation,
                    Some("tracked-pod"),
                    Some("10.80.0.6"),
                    None,
                )
                .await?
                .ok_or("the pod metadata wrote the active execution")?;
        }
        set_record(&fixture.pool, sandbox_id, Some("owner")).await?;
        tear_down(&fixture, sandbox_id, generation, lifecycle).await?;

        fixture
            .store
            .persist_pod_metadata(
                sandbox_id,
                generation,
                Some("other-pod"),
                None,
                Some(&client("intruder")),
            )
            .await?;
        assert_eq!(
            record(&fixture.pool, sandbox_id).await?,
            Some(client("owner")),
            "{lifecycle}"
        );
        assert_eq!(
            tracked_pod_uid(&fixture.pool, sandbox_id, generation)
                .await?
                .as_deref(),
            Some("other-pod"),
            "{lifecycle}: the pod metadata is still written"
        );

        fixture
            .store
            .repair_runtime_attribution(
                sandbox_id,
                generation,
                "other-pod",
                Some(&client("intruder")),
            )
            .await?;
        assert_eq!(
            record(&fixture.pool, sandbox_id).await?,
            Some(client("owner")),
            "{lifecycle}: a repair observer leaves it too"
        );
    }
    Ok(())
}

/// The materialized write and the UID fill both attribute the pod they start
/// tracking, under the `sandboxes` lock they already hold.
#[tokio::test]
async fn materialization_and_uid_fill_attribute_the_new_pod() -> TestResult {
    let fixture = postgres_store().await?;

    let materialized = SandboxId::new();
    insert_sandbox(&fixture.pool, materialized, "started").await?;
    let claim = fixture
        .store
        .ensure_active_execution_claim(materialized)
        .await?;
    let generation = claim.row.generation;
    set_record(&fixture.pool, materialized, Some("previous")).await?;
    let _ = fixture
        .store
        .persist_materialized_pod_metadata_owned(
            materialized,
            (generation, claim.row.updated_at),
            SandboxLifecycle::Started,
            (None, None),
            (Some("materialized-pod"), None, Some(&client("alpha"))),
        )
        .await?;
    assert_eq!(
        record(&fixture.pool, materialized).await?,
        Some(client("alpha")),
        "a materialized pod sets the record"
    );

    let legacy_materialized = SandboxId::new();
    insert_sandbox(&fixture.pool, legacy_materialized, "started").await?;
    let legacy_claim = fixture
        .store
        .ensure_active_execution_claim(legacy_materialized)
        .await?;
    set_record(&fixture.pool, legacy_materialized, Some("previous")).await?;
    let _ = fixture
        .store
        .persist_materialized_pod_metadata(
            legacy_materialized,
            (legacy_claim.row.generation, legacy_claim.row.updated_at),
            SandboxLifecycle::Started,
            Some("legacy-materialized-pod"),
            None,
            Some(&client("alpha")),
        )
        .await?;
    assert_eq!(
        record(&fixture.pool, legacy_materialized).await?,
        Some(client("alpha")),
        "the legacy materialization writer still sets the record"
    );

    let backfilled = SandboxId::new();
    let pod_name = K8sStore::execution_pod_name(backfilled, 1);
    insert_sandbox(&fixture.pool, backfilled, "started").await?;
    set_record(&fixture.pool, backfilled, Some("previous")).await?;
    insert_creating_claim(&fixture.pool, backfilled, 1, &pod_name, "space")
        .await?
        .ok_or("the generation-1 claim inserts")?;
    let identity = ExecutionIdentity {
        pod_name: PodName::parse(&pod_name)?,
        generation: Some(1),
        activation_attempt_id: None,
        recorded: RecordedExecution::Read {
            pod_uid: None,
            route_activation_id: None,
        },
        pod: ObservedPod::Unobserved,
    };
    let beta = client("beta");
    let filled = fixture
        .store
        .backfill_missing_pod_uid(backfilled, &identity, "observed-pod", Some(&beta))
        .await?;
    assert!(filled);
    assert_eq!(
        record(&fixture.pool, backfilled).await?,
        Some(client("beta")),
        "filling the UID of a labeled pod sets the record"
    );
    Ok(())
}

/// A metadata write that waited on the execution-row lock reads the record a
/// concurrent writer committed under that lock, not the one it saw first. Here
/// another transaction moves the row to `pod-2` and records `beta` while the
/// write of `pod-1`, labeled `alpha`, waits; the write must then record
/// `alpha` for `pod-1`, not leave `beta` beside it.
#[tokio::test]
async fn a_write_that_waited_on_the_row_lock_reads_the_committed_record() -> TestResult {
    let fixture = postgres_store_with_max_connections(4).await?;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, "started").await?;
    let generation = fixture
        .store
        .ensure_active_execution_claim(sandbox_id)
        .await?
        .row
        .generation;
    let alpha = client("alpha");
    fixture
        .store
        .persist_pod_metadata(sandbox_id, generation, Some("pod-1"), None, Some(&alpha))
        .await?;
    assert_eq!(
        record(&fixture.pool, sandbox_id).await?,
        Some(alpha.clone())
    );

    // The concurrent writer, holding both locks in the established order.
    let mut writer = fixture.pool.begin().await?;
    pplx_space_sandbox_store::row_locks::lock_id(&mut *writer, sandbox_id)
        .await?
        .ok_or("the sandbox row locks")?;
    let moved = pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
        &mut *writer,
        sandbox_id,
        generation,
        Some("pod-2"),
        None,
    )
    .await?;
    let recorded = pplx_space_sandbox_store::attribute_runtime::set_activating_client(
        &mut *writer,
        sandbox_id,
        Some(&client("beta")),
    )
    .await?;
    if !(moved && recorded) {
        return Err(format!("the concurrent writer wrote nothing: {moved}, {recorded}").into());
    }

    let release = async {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let waiting: bool = sqlx::query_scalar(sql!(
                    "SELECT EXISTS (
                         SELECT 1
                           FROM pg_stat_activity
                          WHERE datname = current_database()
                            AND wait_event_type = 'Lock'
                            AND query LIKE '%sandbox_k8s_executions%FOR UPDATE%'
                     )"
                ))
                .fetch_one(&fixture.pool)
                .await?;
                if waiting {
                    return Ok::<_, sqlx::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await??;
        writer.commit().await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    };
    let write = fixture.store.persist_pod_metadata(
        sandbox_id,
        generation,
        Some("pod-1"),
        None,
        Some(&alpha),
    );
    let (released, written) = tokio::join!(release, write);
    released?;
    written?;

    assert_eq!(
        tracked_pod_uid(&fixture.pool, sandbox_id, generation)
            .await?
            .as_deref(),
        Some("pod-1")
    );
    assert_eq!(record(&fixture.pool, sandbox_id).await?, Some(alpha));
    Ok(())
}

/// With attribution off, filling a pod UID writes only the execution row:
/// the record stays as it was, whatever the pod's label, and the fill takes
/// no `sandboxes` lock, so a held one doesn't block it.
#[tokio::test]
async fn with_attribution_off_the_uid_fill_leaves_the_record_and_its_lock_alone() -> TestResult {
    let fixture = postgres_store_with_max_connections(4).await?;
    let store = K8sStore::new(
        fixture.pool.clone(),
        "space".to_string(),
        pplx_space_substrate::ActivationClientAttribution::Disabled,
    );
    let sandbox_id = SandboxId::new();
    let pod_name = K8sStore::execution_pod_name(sandbox_id, 1);
    insert_sandbox(&fixture.pool, sandbox_id, "started").await?;
    set_record(&fixture.pool, sandbox_id, Some("previous")).await?;
    insert_creating_claim(&fixture.pool, sandbox_id, 1, &pod_name, "space")
        .await?
        .ok_or("the generation-1 claim inserts")?;
    let identity = ExecutionIdentity {
        pod_name: PodName::parse(&pod_name)?,
        generation: Some(1),
        activation_attempt_id: None,
        recorded: RecordedExecution::Read {
            pod_uid: None,
            route_activation_id: None,
        },
        pod: ObservedPod::Unobserved,
    };
    // Another transaction holds the sandbox row lock throughout.
    let mut holder = fixture.pool.begin().await?;
    pplx_space_sandbox_store::row_locks::lock_id(&mut *holder, sandbox_id)
        .await?
        .ok_or("the sandbox row locks")?;

    let beta = client("beta");
    let filled = tokio::time::timeout(
        Duration::from_secs(5),
        store.backfill_missing_pod_uid(sandbox_id, &identity, "observed-pod", Some(&beta)),
    )
    .await
    .expect("the fill doesn't wait on the sandbox row lock")?;
    holder.rollback().await?;

    assert!(filled);
    assert_eq!(
        record(&fixture.pool, sandbox_id).await?,
        Some(client("previous"))
    );
    Ok(())
}
