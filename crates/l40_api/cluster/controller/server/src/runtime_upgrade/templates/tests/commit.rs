//! The twin's commit and the plan's holds: the old index, pools, a moved
//! default, workers that don't read twins, and an occupied slot.

use super::*;

/// While the old `(template_name, hash)` index stands no release can have a
/// twin: the item fails, saying so, and nothing is half made.
#[tokio::test(flavor = "multi_thread")]
async fn the_old_index_fails_the_item_with_its_reason() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let (_, hash) = fixture.release("seed", 1, None).await?;
    sqlx::query(
        "CREATE UNIQUE INDEX idx_template_releases_template_name_hash_unique
             ON template_releases (template_name, hash)",
    )
    .execute(fixture.pool())
    .await?;
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;

    let item = store::test_support::items(fixture.pool(), campaign)
        .await?
        .into_iter()
        .next()
        .ok_or("the campaign has an item")?;
    let (phase, error) = (item.phase, item.last_error);
    assert_eq!(phase, "failed");
    assert!(
        error
            .as_deref()
            .is_some_and(|error| error.contains("unique index still stands")),
        "{error:?}"
    );
    assert_eq!(fixture.twin("seed", &hash).await?, None);
    Ok(())
}

/// A twin wins resolution as soon as it commits, so it commits with its
/// manual pools: when copying them fails, the twin isn't made either.
#[tokio::test(flavor = "multi_thread")]
async fn a_twin_commits_with_its_manual_pools() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let (original, hash) = fixture.release("seed", 1, None).await?;
    fixture.manual_pool(original).await?;
    sqlx::query(
        "CREATE FUNCTION refuse_pool_configs() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN RAISE EXCEPTION 'pool configs refused'; END $$",
    )
    .execute(fixture.pool())
    .await?;
    sqlx::query(
        "CREATE TRIGGER refuse_pool_configs BEFORE INSERT ON kubernetes_pool_configs
             FOR EACH ROW EXECUTE FUNCTION refuse_pool_configs()",
    )
    .execute(fixture.pool())
    .await?;
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;

    let item = store::test_support::items(fixture.pool(), campaign)
        .await?
        .into_iter()
        .next()
        .ok_or("the campaign has an item")?;
    let (phase, error) = (item.phase, item.last_error);
    assert_ne!(phase, "done");
    assert!(
        error
            .as_deref()
            .is_some_and(|error| error.contains("copying the release's pool configs")),
        "{error:?}"
    );
    assert_eq!(fixture.twin("seed", &hash).await?, None);
    Ok(())
}

/// The plan sees the target as the default when an item is leased, but the
/// default can move while the item is in flight. The twin's commit rechecks
/// it under the policy row's share lock: a default write that lands first
/// releases the item, and no twin commits for a target that's no longer the
/// default.
#[tokio::test(flavor = "multi_thread")]
async fn a_default_moved_mid_item_commits_no_twin() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let (release, hash) = fixture.release("seed", 1, None).await?;
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;

    // A default write in flight, holding the policy row: the plan still
    // reads E1, so the item is leased and moved up to the twin's commit.
    let mut write = fixture.pool().begin().await?;
    set_default(
        &mut *write,
        fixture.e0,
        &PolicyChange {
            actor: None,
            reason: PolicyChangeReason::new("roll back").expect("reason"),
        },
    )
    .await?;
    let holder: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *write)
        .await?;
    let reconciler = fixture.reconciler();
    let pool = fixture.pool().clone();
    let ((), committed) = tokio::join!(
        async {
            fixture.tick(&reconciler).await;
            fixture.tick(&reconciler).await;
        },
        async {
            // Commit the default write only once the twin's commit waits on
            // the policy row.
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
            loop {
                // Something waits on the default write's backend: the
                // twin's commit, on the policy row.
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS (
                         SELECT 1 FROM pg_stat_activity
                         WHERE $1 = ANY(pg_blocking_pids(pid))
                     )",
                )
                .bind(holder)
                .fetch_one(&pool)
                .await?;
                if waiting {
                    break;
                }
                if tokio::time::Instant::now() > deadline {
                    return Err("the twin's commit never waited on the policy row".into());
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            write.commit().await?;
            TestResult::Ok(())
        }
    );
    committed?;

    assert_eq!(fixture.twin("seed", &hash).await?, None);
    let item = store::test_support::item(fixture.pool(), campaign, release)
        .await?
        .ok_or("the item is stored")?;
    let (phase, attempts, error) = (item.phase, item.attempts, item.last_error);
    assert_eq!(
        (phase.as_str(), attempts),
        ("pending", 0),
        "released, not charged"
    );
    assert!(
        error
            .as_deref()
            .is_some_and(|error| error.contains("default moved")),
        "{error:?}"
    );
    Ok(())
}

/// A twin-metadata write that fails after the default moved off the target
/// releases the item, as the commit's recheck would have, rather than
/// spending one of its attempts.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_write_after_the_default_moved_releases_the_item() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let (release, hash) = fixture.release("seed", 1, None).await?;
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler_with(Arc::new(HookedObjects {
        inner: Arc::clone(&fixture.objects),
        pool: fixture.pool().clone(),
        template: "seed",
        on_write: OnWrite::MoveDefaultAndFail(fixture.e0),
    }));
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;

    let item = store::test_support::item(fixture.pool(), campaign, release)
        .await?
        .ok_or("the item is stored")?;
    let (phase, attempts, error) = (item.phase, item.attempts, item.last_error);
    assert_eq!(fixture.twin("seed", &hash).await?, None);
    assert_eq!(
        (phase.as_str(), attempts),
        ("pending", 0),
        "released, not charged"
    );
    let error = error.unwrap_or_default();
    assert!(error.contains("the cluster default moved off"), "{error}");
    Ok(())
}

/// A worker that doesn't report twin support, registered after the plan
/// passed and before the twin's commit, releases the item at the commit: no
/// twin commits, the item isn't charged, and the plan then holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_that_doesnt_read_twins_at_commit_releases_the_item() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let (release, hash) = fixture.release("seed", 1, None).await?;
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler_with(Arc::new(HookedObjects {
        inner: Arc::clone(&fixture.objects),
        pool: fixture.pool().clone(),
        template: "seed",
        on_write: OnWrite::AddWorkerThatDoesntReadTwins,
    }));
    fixture.tick(&reconciler).await;

    let item = store::test_support::item(fixture.pool(), campaign, release)
        .await?
        .ok_or("the item is stored")?;
    let (phase, attempts, error) = (item.phase, item.attempts, item.last_error);
    assert_eq!(fixture.twin("seed", &hash).await?, None);
    assert_eq!(
        (phase.as_str(), attempts),
        ("pending", 0),
        "released, not charged"
    );
    let error = error.unwrap_or_default();
    assert!(
        error.contains("don't report reading twin metadata at the twin's commit"),
        "{error}"
    );
    Ok(())
}

/// A worker whose snapshot goes stale while the twin's commit waits on the
/// policy row's lock releases the item: the commit's worker check measures
/// freshness when it runs, not when its transaction began.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_gone_stale_during_the_commits_lock_wait_releases_the_item() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let (release, hash) = fixture.release("seed", 1, None).await?;
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;

    // Hold the policy row without changing it, so the default recheck passes.
    let mut holder = fixture.pool().begin().await?;
    sqlx::query("SELECT 1 FROM runtime_environment_policy WHERE singleton FOR UPDATE")
        .execute(&mut *holder)
        .await?;
    let holder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *holder)
        .await?;
    let reconciler = fixture.reconciler();
    let pool = fixture.pool().clone();
    let ((), released) = tokio::join!(fixture.tick(&reconciler), async {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_stat_activity
                     WHERE $1 = ANY(pg_blocking_pids(pid))
                 )",
            )
            .bind(holder_pid)
            .fetch_one(&pool)
            .await?;
            if waiting {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                return Err("the twin's commit never waited on the policy row".into());
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        // Let the snapshot go stale while the commit waits: after its
        // transaction began, so a check at the transaction's start would
        // still count it fresh, and before the check runs.
        sqlx::query("UPDATE node_status_snapshots SET stale_after = clock_timestamp()")
            .execute(&pool)
            .await?;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        holder.rollback().await?;
        TestResult::Ok(())
    });
    released?;
    // The tick returns once its dispatch has finished.
    reconciler.settle().await;

    assert_eq!(fixture.twin("seed", &hash).await?, None);
    let item = store::test_support::item(fixture.pool(), campaign, release)
        .await?
        .ok_or("the item is stored")?;
    let (phase, attempts, error) = (item.phase, item.attempts, item.last_error);
    assert_eq!(
        (phase.as_str(), attempts),
        ("pending", 0),
        "released, not charged"
    );
    let error = error.unwrap_or_default();
    assert!(
        error.contains("don't report reading twin metadata at the twin's commit"),
        "{error}"
    );
    Ok(())
}

/// A release without storage locations that already holds the build's slot
/// in the target's partition keeps a twin out. The item fails naming that
/// release, not the old `(template_name, hash)` index.
#[tokio::test(flavor = "multi_thread")]
async fn a_storage_less_release_in_the_target_slot_fails_the_item_by_name() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let (_, hash) = fixture.release("seed", 1, None).await?;
    let mut tx = fixture.pool().begin().await?;
    let occupant = pplx_space_template_release_store::registration::insert_release(
        &mut *tx,
        "seed",
        "fc",
        &hash,
        None,
        Some(&serde_json::json!({ "environment": fixture.e1.to_string() })),
    )
    .await?
    .ok_or("the target's slot is free")?
    .id;
    tx.commit().await?;
    fixture.set_default(fixture.e1).await?;
    let campaign = fixture.campaign(CampaignPhase::Rolling, 1).await?;
    let reconciler = fixture.reconciler();
    fixture.tick(&reconciler).await;
    fixture.tick(&reconciler).await;

    let item = store::test_support::items(fixture.pool(), campaign)
        .await?
        .into_iter()
        .find(|item| item.subject_id != occupant)
        .ok_or("the campaign has an item besides the occupant's")?;
    let (phase, error) = (item.phase, item.last_error);
    assert_eq!(phase, "failed");
    let error = error.unwrap_or_default();
    assert!(
        error.contains(&format!("release {occupant} has no storage locations"))
            && !error.contains("unique index"),
        "{error}"
    );
    Ok(())
}

/// The plan holds a campaign whose target isn't the default, or isn't
/// compiled, and scans once its target is the default.
#[tokio::test(flavor = "multi_thread")]
async fn the_plan_scans_only_toward_a_compiled_default() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    let driver = fixture.driver();
    let campaign = |to| Campaign {
        id: CampaignId(Uuid::now_v7()),
        from: fixture.e0,
        to,
        kind: CampaignKind::Templates,
        phase: CampaignPhase::Rolling,
        max_in_flight_per_node: 1,
        max_in_flight_per_cluster: 1,
        failure_budget: 1,
        include_running: false,
        generation: 0,
    };
    assert_eq!(
        driver.plan(&campaign(fixture.e1)).await?,
        Plan::Hold("target_not_default")
    );
    let mut unbooted = fixture.driver();
    unbooted.boots_twins = false;
    fixture.set_default(fixture.e1).await?;
    assert_eq!(
        unbooted.plan(&campaign(fixture.e1)).await?,
        Plan::Hold("twins_not_booted"),
        "a cluster whose pods wouldn't boot a twin's environment makes none"
    );
    fixture.set_default(fixture.e0).await?;
    let unknown = EnvironmentReference::new(pplx_space_content_digest::Digest::sha256([0x5a; 32]));
    fixture.set_default(unknown).await?;
    assert_eq!(
        driver.plan(&campaign(unknown)).await?,
        Plan::Hold("target_not_compiled")
    );
    fixture.set_default(fixture.e1).await?;
    assert!(matches!(
        driver.plan(&campaign(fixture.e1)).await?,
        Plan::Scan(ScanPlan { moves: true, .. })
    ));
    Ok(())
}

/// The plan holds a campaign while a worker has a template-manager that
/// doesn't report reading a twin's own metadata, as a node from before that
/// support doesn't: a twin wins resolution once it commits, so a create there
/// would pull a build it can't read. It scans once every worker reports it,
/// and holds again with no worker registered.
#[tokio::test(flavor = "multi_thread")]
async fn the_plan_holds_until_every_worker_reads_twins() -> TestResult {
    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    let driver = fixture.driver();
    let campaign = Campaign {
        id: CampaignId(Uuid::now_v7()),
        from: fixture.e0,
        to: fixture.e1,
        kind: CampaignKind::Templates,
        phase: CampaignPhase::Rolling,
        max_in_flight_per_node: 1,
        max_in_flight_per_cluster: 1,
        failure_budget: 1,
        include_running: false,
        generation: 0,
    };
    fixture.set_default(fixture.e1).await?;
    let worker = pplx_space_accounts::NodeId::new();
    pplx_space_node_test_fixtures::insert_ready_worker_node(fixture.pool(), worker).await?;
    worker_snapshot(
        fixture.pool(),
        worker,
        &[fixture.e0, fixture.e1],
        r#"{"reachable": true, "reconciliations": []}"#,
    )
    .await?;
    assert_eq!(
        driver.plan(&campaign).await?,
        Plan::Hold("nodes_dont_read_twins"),
        "a worker from before twin metadata"
    );
    worker_snapshot(
        fixture.pool(),
        worker,
        &[fixture.e0, fixture.e1],
        r#"{"reachable": true, "reads_twin_metadata": true}"#,
    )
    .await?;
    assert!(matches!(
        driver.plan(&campaign).await?,
        Plan::Scan(ScanPlan { moves: true, .. })
    ));
    // No worker stays registered: both rows go through the orphaned-nodes sweep's guarded delete.
    for node in [fixture.worker, worker] {
        let mut tx = fixture.pool().begin().await?;
        if !pplx_space_node_registration_store::orphaned_nodes::delete_if_orphan(
            &mut *tx,
            node,
            Some(&pplx_space_node_test_fixtures::ready_worker_node_uid(node)),
        )
        .await?
        {
            return Err(format!("node {node} was not deleted").into());
        }
        tx.commit().await?;
    }
    assert_eq!(
        driver.plan(&campaign).await?,
        Plan::Hold("nodes_dont_read_twins"),
        "no registered worker is no evidence"
    );
    Ok(())
}

/// On Kubernetes, a worker row absent from the node reflector and confirmed
/// `404 NotFound` by a direct `Node` `GET` neither holds [`TemplateDriver::plan`]
/// nor releases [`TemplateDriver::move_release`], while cold reflectors,
/// reflector-lagged live `Node`s, lookup errors, nameless `k8s` rows, and zero
/// remaining live workers all fail closed.
#[tokio::test(flavor = "current_thread")]
async fn confirmed_gone_kubernetes_workers_dont_hold_plan_or_commit_while_unverified_ones_do()
-> TestResult {
    use std::collections::HashMap;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;

    use pplx_space_control_plane::controllers::substrate::KubernetesNodePresence;
    use pplx_space_node_model::NodeRole;
    use pplx_space_node_registration_store::{
        K8sNodeRegistration, orphaned_nodes::delete_if_orphan, register_k8s_node,
    };

    #[derive(Default)]
    struct StubState {
        live: Option<HashSet<String>>,
        direct: HashMap<String, Result<bool, &'static str>>,
        calls: Vec<String>,
    }

    struct StubPresence(Mutex<StubState>);

    impl KubernetesNodePresence for StubPresence {
        fn live_node_names(&self) -> Option<HashSet<String>> {
            self.0.lock().expect("stub mutex").live.clone()
        }

        fn kube_node_exists<'a>(
            &'a self,
            node_name: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>> {
            let mut state = self.0.lock().expect("stub mutex");
            state.calls.push(node_name.to_owned());
            let outcome = state
                .direct
                .get(node_name)
                .cloned()
                .unwrap_or(Ok(false))
                .map_err(str::to_owned);
            Box::pin(async move { outcome })
        }
    }

    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.template("seed").await?;
    let (release, hash) = fixture.release("seed", 1, None).await?;
    fixture.set_default(fixture.e1).await?;

    let gone_worker = pplx_space_accounts::NodeId::new();
    let mut tx = fixture.pool().begin().await?;
    for (node, name, uid, address) in [
        (fixture.worker, "node-live", "uid-live", None),
        (gone_worker, "node-gone", "uid-gone", Some("10.0.0.99")),
    ] {
        register_k8s_node(
            &mut *tx,
            K8sNodeRegistration {
                node_id: node,
                name,
                uid,
                role: NodeRole::Worker,
                address,
                state: "ready",
                manage_state: true,
                instance_id: None,
            },
            |_| {},
        )
        .await?;
    }
    tx.commit().await?;

    let presence = Arc::new(StubPresence(Mutex::new(StubState::default())));
    let driver = fixture
        .driver()
        .with_workers(TwinWorkerReader::with_kubernetes_presence(
            "k8s",
            Arc::clone(&presence) as Arc<dyn KubernetesNodePresence>,
        ));
    let campaign = store::Campaign {
        id: CampaignId(Uuid::now_v7()),
        from: fixture.e0,
        to: fixture.e1,
        kind: CampaignKind::Templates,
        phase: CampaignPhase::Rolling,
        max_in_flight_per_node: 1,
        max_in_flight_per_cluster: 1,
        failure_budget: 1,
        include_running: false,
        generation: 0,
    };

    // Cold reflector: holds plan and releases commit without hitting the API server.
    assert_eq!(
        driver.plan(&campaign).await?,
        Plan::Hold("nodes_dont_read_twins")
    );
    assert!(matches!(
        driver.move_release(&campaign, release).await,
        Err(MoveError::Released(_))
    ));
    assert!(presence.0.lock().expect("stub mutex").calls.is_empty());

    // Reflector-absent worker whose direct GET finds a live Node or errors still holds.
    for outcome in [Ok(true), Err("apiserver unavailable")] {
        {
            let mut state = presence.0.lock().expect("stub mutex");
            state.live = Some(HashSet::from(["node-live".to_owned()]));
            state.direct = HashMap::from([("node-gone".to_owned(), outcome)]);
            state.calls.clear();
        }
        assert_eq!(
            driver.plan(&campaign).await?,
            Plan::Hold("nodes_dont_read_twins"),
            "{outcome:?}"
        );
        assert!(
            matches!(
                driver.move_release(&campaign, release).await,
                Err(MoveError::Released(_))
            ),
            "{outcome:?}"
        );
        assert_eq!(fixture.twin("seed", &hash).await?, None);
    }

    // Confirmed 404 NotFound on the absent worker lets both plan and commit
    // proceed while skipping the reflector-live worker.
    {
        let mut state = presence.0.lock().expect("stub mutex");
        state.direct = HashMap::from([("node-gone".to_owned(), Ok(false))]);
        state.calls.clear();
    }
    assert!(matches!(
        driver.plan(&campaign).await?,
        Plan::Scan(ScanPlan { moves: true, .. })
    ));
    assert!(matches!(
        driver.move_release(&campaign, release).await,
        Ok(Moved::Done)
    ));
    assert!(fixture.twin("seed", &hash).await?.is_some());
    assert_eq!(
        presence.0.lock().expect("stub mutex").calls,
        vec!["node-gone".to_owned()],
        "move_release reuses the ConfirmedGone verdict cached by plan"
    );

    // If a same-name replacement Node registers a new k8s_node_uid after
    // prepare() probed 404 and before read_in_tx() runs, read_in_tx() fails closed.
    let reader = TwinWorkerReader::with_kubernetes_presence(
        "k8s",
        Arc::clone(&presence) as Arc<dyn KubernetesNodePresence>,
    );
    let prepared = reader.prepare(fixture.pool()).await?;
    let mut replace_tx = fixture.pool().begin().await?;
    register_k8s_node(
        &mut *replace_tx,
        K8sNodeRegistration {
            node_id: gone_worker,
            name: "node-gone",
            uid: "uid-gone-replaced",
            role: NodeRole::Worker,
            address: Some("10.0.0.99"),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    replace_tx.commit().await?;
    let mut check_tx = Db::from(fixture.pool().clone()).begin().await?;
    let fenced_readers = prepared.read_in_tx(&mut check_tx).await?;
    assert!(
        fenced_readers.holds(),
        "same-name UID replacement after prepare must fail closed"
    );
    assert_eq!(fenced_readers.sample, vec![gone_worker.as_uuid()]);
    drop(check_tx);

    // A k8s worker without a node_k8s row still holds, even with fresh twin support.
    let nameless = pplx_space_accounts::NodeId::new();
    pplx_space_db_test_fixtures::insert_ready_worker_node(fixture.pool(), nameless).await?;
    worker_snapshot(
        fixture.pool(),
        nameless,
        &[fixture.e0, fixture.e1],
        r#"{"reachable": true, "reads_twin_metadata": true}"#,
    )
    .await?;
    assert_eq!(
        driver.plan(&campaign).await?,
        Plan::Hold("nodes_dont_read_twins")
    );
    let mut tx = fixture.pool().begin().await?;
    register_k8s_node(
        &mut *tx,
        K8sNodeRegistration {
            node_id: nameless,
            name: "node-nameless",
            uid: "uid-nameless",
            role: NodeRole::Worker,
            address: Some("10.0.0.99"),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    if !delete_if_orphan(&mut *tx, nameless, Some("uid-nameless")).await? {
        return Err("nameless worker was not deleted".into());
    }
    tx.commit().await?;

    // If every remaining worker is confirmed gone (0 live workers left), plan still holds.
    let mut tx = fixture.pool().begin().await?;
    if !delete_if_orphan(&mut *tx, fixture.worker, Some("uid-live")).await? {
        return Err("fixture.worker was not deleted".into());
    }
    tx.commit().await?;
    presence.0.lock().expect("stub mutex").live = Some(HashSet::new());
    assert_eq!(
        driver.plan(&campaign).await?,
        Plan::Hold("nodes_dont_read_twins")
    );
    Ok(())
}

/// Cloned `TwinWorkerReader` instances share in-flight lookup coalescing and
/// `ConfirmedGone` caching across concurrent `prepare()` + `read_in_tx()` calls
/// against Postgres, while bypassing the cache on null UIDs, rotated UIDs, and
/// reflector `live_names` hits.
#[tokio::test(flavor = "multi_thread")]
async fn twin_worker_reader_coalesces_concurrent_prepare_waves_and_respects_cache_bypasses()
-> TestResult {
    use std::collections::HashMap;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;

    use pplx_space_control_plane::controllers::substrate::KubernetesNodePresence;
    use pplx_space_node_model::NodeRole;
    use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
    use tokio::sync::watch;

    struct WaveStubState {
        live: HashSet<String>,
        direct: HashMap<String, Result<bool, &'static str>>,
        calls: Vec<String>,
        release: watch::Receiver<bool>,
    }

    struct WavePresence(Mutex<WaveStubState>);

    impl KubernetesNodePresence for WavePresence {
        fn live_node_names(&self) -> Option<HashSet<String>> {
            Some(self.0.lock().expect("wave stub mutex").live.clone())
        }

        fn kube_node_exists<'a>(
            &'a self,
            node_name: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>> {
            let (outcome, mut release) = {
                let mut state = self.0.lock().expect("wave stub mutex");
                state.calls.push(node_name.to_owned());
                let outcome = state
                    .direct
                    .get(node_name)
                    .cloned()
                    .unwrap_or(Ok(false))
                    .map_err(str::to_owned);
                (outcome, state.release.clone())
            };
            Box::pin(async move {
                let _ = release.wait_for(|released| *released).await;
                outcome
            })
        }
    }

    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };

    let mut tx = fixture.pool().begin().await?;
    register_k8s_node(
        &mut *tx,
        K8sNodeRegistration {
            node_id: fixture.worker,
            name: "node-live",
            uid: "uid-live",
            role: NodeRole::Worker,
            address: None,
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;

    let mut absent_ids = Vec::with_capacity(8);
    for idx in 1..=8usize {
        let node_id = pplx_space_accounts::NodeId::new();
        let name = format!("node-absent-{idx:02}");
        let uid = format!("uid-absent-{idx:02}");
        let addr = format!("10.2.0.{}", idx + 1);
        register_k8s_node(
            &mut *tx,
            K8sNodeRegistration {
                node_id,
                name: &name,
                uid: &uid,
                role: NodeRole::Worker,
                address: Some(&addr),
                state: "ready",
                manage_state: true,
                instance_id: None,
            },
            |_| {},
        )
        .await?;
        absent_ids.push(node_id);
    }
    tx.commit().await?;

    let (release_tx, release_rx) = watch::channel(false);
    let presence = Arc::new(WavePresence(Mutex::new(WaveStubState {
        live: HashSet::from(["node-live".to_owned()]),
        direct: HashMap::new(),
        calls: Vec::new(),
        release: release_rx,
    })));
    let reader = TwinWorkerReader::with_kubernetes_presence(
        "k8s",
        Arc::clone(&presence) as Arc<dyn KubernetesNodePresence>,
    );

    // Cold wave: concurrent cloned prepare() calls coalesce to at most 8 direct GETs.
    let mut cold_handles = Vec::with_capacity(8);
    for _ in 0..8 {
        let reader = reader.clone();
        let pool = fixture.pool().clone();
        cold_handles.push(tokio::spawn(async move { reader.prepare(&pool).await }));
    }
    let wait_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let recorded = presence.0.lock().expect("wave stub mutex").calls.len();
        if recorded >= 8 {
            break;
        }
        if let Some(finished_idx) = cold_handles.iter().position(|h| h.is_finished()) {
            let _ = release_tx.send(true);
            let outcome = cold_handles.swap_remove(finished_idx).await?;
            outcome?;
            return Err(format!(
                "prepare() finished early before all 8 GETs were recorded (recorded {recorded})"
            )
            .into());
        }
        if tokio::time::Instant::now() >= wait_deadline {
            let _ = release_tx.send(true);
            return Err(
                format!("timed out waiting for 8 coalesced GETs (recorded {recorded})").into(),
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let _ = release_tx.send(true);
    for handle in cold_handles {
        let prepared = handle.await??;
        let mut check_tx = Db::from(fixture.pool().clone()).begin().await?;
        let readers = prepared.read_in_tx(&mut check_tx).await?;
        assert!(!readers.holds());
        assert_eq!((readers.workers, readers.holding), (1, 0));
    }
    let cold_calls = std::mem::take(&mut presence.0.lock().expect("wave stub mutex").calls);
    assert_eq!(
        cold_calls.len(),
        8,
        "cloned readers must coalesce concurrent cold-wave GETs to one per absent node"
    );

    // Warm wave: cloned prepare() calls hit the shared ConfirmedGone cache with 0 lookups.
    let mut warm_handles = Vec::with_capacity(8);
    for _ in 0..8 {
        let reader = reader.clone();
        let pool = fixture.pool().clone();
        warm_handles.push(tokio::spawn(async move { reader.prepare(&pool).await }));
    }
    for handle in warm_handles {
        let prepared = handle.await??;
        let mut check_tx = Db::from(fixture.pool().clone()).begin().await?;
        let readers = prepared.read_in_tx(&mut check_tx).await?;
        assert!(!readers.holds());
        assert_eq!((readers.workers, readers.holding), (1, 0));
    }
    assert!(
        presence.0.lock().expect("wave stub mutex").calls.is_empty(),
        "second wave must issue 0 kube_node_exists calls"
    );

    // Cache bypass 1: a worker with NULL k8s_node_uid is never cached and probes fresh every call.
    let null_uid_worker = pplx_space_accounts::NodeId::new();
    pplx_space_db_test_fixtures::insert_ready_worker_node(fixture.pool(), null_uid_worker).await?;
    sqlx::query(
        "INSERT INTO node_k8s (node_id, k8s_node_name, k8s_node_uid)
         VALUES ($1, 'node-null-uid', NULL)",
    )
    .bind(null_uid_worker.as_uuid())
    .execute(fixture.pool())
    .await?;
    for _ in 0..2 {
        let prepared = reader.prepare(fixture.pool()).await?;
        let mut check_tx = Db::from(fixture.pool().clone()).begin().await?;
        let readers = prepared.read_in_tx(&mut check_tx).await?;
        assert!(!readers.holds());
    }
    assert_eq!(
        std::mem::take(&mut presence.0.lock().expect("wave stub mutex").calls),
        vec!["node-null-uid".to_owned(), "node-null-uid".to_owned()],
        "NULL k8s_node_uid must bypass the ConfirmedGone cache on every prepare()"
    );

    // Cache bypass 2: same k8s_node_name re-registering with a new k8s_node_uid
    // bypasses the cache, probes fresh, and holds when the replacement is live.
    presence
        .0
        .lock()
        .expect("wave stub mutex")
        .direct
        .insert("node-absent-01".to_owned(), Ok(true));
    let mut rotate_tx = fixture.pool().begin().await?;
    register_k8s_node(
        &mut *rotate_tx,
        K8sNodeRegistration {
            node_id: absent_ids[0],
            name: "node-absent-01",
            uid: "uid-absent-01-rotated",
            role: NodeRole::Worker,
            address: Some("10.2.0.2"),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    rotate_tx.commit().await?;
    let prepared_rotated = reader.prepare(fixture.pool()).await?;
    let mut check_tx = Db::from(fixture.pool().clone()).begin().await?;
    let rotated_readers = prepared_rotated.read_in_tx(&mut check_tx).await?;
    assert!(rotated_readers.holds());
    assert_eq!(rotated_readers.sample, vec![absent_ids[0].as_uuid()]);
    drop(check_tx);
    let mut rotated_calls = std::mem::take(&mut presence.0.lock().expect("wave stub mutex").calls);
    rotated_calls.sort();
    assert_eq!(
        rotated_calls,
        vec!["node-absent-01".to_owned(), "node-null-uid".to_owned()]
    );

    // Cache bypass 3: a cached ConfirmedGone node appearing in live_names with
    // reads_twin_metadata = false holds without issuing a direct lookup for it.
    {
        let mut state = presence.0.lock().expect("wave stub mutex");
        state.direct.insert("node-absent-01".to_owned(), Ok(false));
        state.live.insert("node-absent-02".to_owned());
    }
    let prepared_live = reader.prepare(fixture.pool()).await?;
    let mut check_tx = Db::from(fixture.pool().clone()).begin().await?;
    let live_readers = prepared_live.read_in_tx(&mut check_tx).await?;
    assert!(live_readers.holds());
    assert_eq!(live_readers.sample, vec![absent_ids[1].as_uuid()]);
    let live_calls = std::mem::take(&mut presence.0.lock().expect("wave stub mutex").calls);
    assert!(
        !live_calls.iter().any(|name| name == "node-absent-02"),
        "live_names hit must not issue a direct lookup for node-absent-02"
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn custom_kernel_twins_stay_off_by_default_and_unblock_derived_releases_when_enabled()
-> TestResult {
    use pplx_space_content_digest::Digest;
    use pplx_space_execution_spec::{ArtifactComponentKind, ArtifactComponentMetadata};

    let Some(fixture) = Fixture::new().await? else {
        return Ok(());
    };
    fixture.set_default(fixture.e1).await?;
    fixture.template("base").await?;
    fixture.template("child").await?;
    let (base_release, base_hash) = fixture.release("base", 1, None).await?;
    let (child_release, child_hash) = fixture
        .release("child", 2, Some(("base", &base_hash)))
        .await?;
    let stock_e0 = requirements(&fixture.catalog, fixture.e0);
    let custom_kernel = ArtifactComponentMetadata {
        kind: ArtifactComponentKind::Kernel,
        role: Some("boot".parse()?),
        version: Some("6.1.155-custom".parse()?),
        digest: Some(Digest::sha256([0x5a; 32])),
        format: Some("vmlinux".parse()?),
    };
    let custom_source = ExecutionMetadata::new(
        stock_e0.runtime().clone(),
        stock_e0.guest(),
        stock_e0.state_format().cloned(),
        vec![custom_kernel.clone()],
    )?;
    let mut base_meta = TemplateMetadata::default();
    base_meta.set_execution_metadata(custom_source.clone());
    sqlx::query("UPDATE template_releases SET execution_metadata = $2 WHERE id = $1")
        .bind(base_release)
        .bind(serde_json::to_value(&custom_source)?)
        .execute(fixture.pool())
        .await?;
    fixture.objects.put(
        BUCKET,
        &format!("space/templates/base/{base_hash}/metadata.json"),
        serde_json::to_vec(&base_meta)?,
    );

    fixture.set_default(fixture.e1).await?;
    let campaign = store::Campaign {
        id: CampaignId(Uuid::now_v7()),
        from: fixture.e0,
        to: fixture.e1,
        kind: store::CampaignKind::Templates,
        phase: CampaignPhase::Rolling,
        max_in_flight_per_node: 1,
        max_in_flight_per_cluster: 1,
        failure_budget: 1,
        include_running: false,
        generation: 0,
    };
    let (disabled, enabled) = (
        fixture.driver(),
        fixture.driver().with_custom_kernel_twins(true),
    );
    let (Plan::Scan(off_plan), Plan::Scan(on_plan)) = (
        disabled.plan(&campaign).await?,
        enabled.plan(&campaign).await?,
    ) else {
        return Err("expected scan plans".into());
    };
    assert_ne!(off_plan.inputs, on_plan.inputs);

    let Err(MoveError::Failed(err)) = disabled.move_release(&campaign, child_release).await else {
        return Err("disabled driver must fail closed on a custom-kernel base".into());
    };
    assert!(
        err.contains(crate::runtime_upgrade::CUSTOM_KERNEL_TWINS_ENABLED_ENV),
        "{err}"
    );
    assert_eq!(fixture.twin("base", &base_hash).await?, None);
    assert_eq!(fixture.twin("child", &child_hash).await?, None);

    assert!(matches!(
        enabled.move_release(&campaign, child_release).await,
        Ok(Moved::Done)
    ));
    let (base_twin, _) = fixture.twin("base", &base_hash).await?.ok_or("base twin")?;
    let base_twin_exec: ExecutionMetadata = serde_json::from_value(
        sqlx::query_scalar("SELECT execution_metadata FROM template_releases WHERE id = $1")
            .bind(base_twin)
            .fetch_one(fixture.pool())
            .await?,
    )?;
    assert_eq!(base_twin_exec.environment(), Some(fixture.e1));
    assert_eq!(
        base_twin_exec.components(),
        std::slice::from_ref(&custom_kernel)
    );
    assert!(fixture.twin("child", &child_hash).await?.is_some());
    Ok(())
}
