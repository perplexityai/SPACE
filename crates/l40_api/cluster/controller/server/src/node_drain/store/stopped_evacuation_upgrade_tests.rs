//! Postgres-backed coverage for stopped evacuations meeting unfinished
//! stay-stopped runtime upgrades.

use pplx_space_db_test_fixtures::try_pg_test_db;

use super::super::{Reconciler, ReconcilerConfig, noop::NoopInstanceTerminator};
use super::stopped_evacuation_tests::{
    TestResult, claim, disk_backup_ready, enqueued, forced_draining_node, insert_backup,
    insert_sandbox, marker_of, set_current_artifact,
};
use super::*;

fn upgrade_sink(pool: &PgPool, pin: LocalArtifactId) -> SubstrateSink {
    let sink = SubstrateSink::with_stopped_path(pool.clone(), enqueued(pin));
    *sink.stopped_path().upgrade_pod.lock().unwrap() = TestUpgradePod::Running;
    sink
}

fn refused_sink(pool: &PgPool, pin: LocalArtifactId) -> SubstrateSink {
    let sink = SubstrateSink::with_stopped_path(pool.clone(), enqueued(pin));
    sink.stopped_path()
        .abandon_fault
        .store(1, std::sync::atomic::Ordering::SeqCst);
    sink
}

fn events_of(sink: &SubstrateSink) -> Vec<&'static str> {
    sink.stopped_path().events.lock().unwrap().clone()
}

fn settles_of(sink: &SubstrateSink) -> Vec<SandboxId> {
    sink.stopped_path().settled.lock().unwrap().clone()
}

fn stale_pinned_sink(pool: &PgPool, pin: LocalArtifactId) -> SubstrateSink {
    let node = NodeReportedArtifact {
        pinned_artifact: Some(LocalArtifactId::new()),
        ..SubstrateSink::stopped_pinless_node()
    };
    SubstrateSink::with_stopped_path_node_state(pool.clone(), enqueued(pin), node)
}

fn one_slot_reconciler(sink: SubstrateSink) -> Reconciler<SubstrateSink, NoopInstanceTerminator> {
    Reconciler::new(
        ReconcilerConfig {
            max_per_node: 1,
            max_per_cluster: 1,
            ..ReconcilerConfig::default()
        },
        sink,
        NoopInstanceTerminator,
    )
}

async fn assert_tick(
    rec: &Reconciler<SubstrateSink, NoopInstanceTerminator>,
    node_id: NodeId,
    expected: &[SandboxId],
) -> TestResult {
    let listed = rec.sink.list_evacuatable_sandboxes_on_node(node_id).await?;
    assert_eq!(rec.spawn_evacuations(node_id, &listed).await, 1);
    rec.drain_evacuations(Duration::from_secs(30)).await;
    assert_eq!(
        listed.iter().map(|&(id, _)| id).collect::<Vec<_>>(),
        expected
    );
    Ok(())
}

async fn unfinished_upgrade_execution(pool: &PgPool, sandbox: SandboxId, live: bool) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '1 hour' WHERE id = $1"
    ))
    .bind(sandbox)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
             (sandbox_id, generation, pod_name, pod_namespace, pod_uid, k8s_node_name, state,
              active, activation_attempt_id, activation_attempt_expires_at,
              activation_attempt_target_state, runtime_upgrade_operation_id,
              runtime_upgrade_target_environment_ref, runtime_upgrade_authorization_id)
         VALUES ($1, 3, $2, 'space', 'upgrade-pod-uid', 'worker-a', 'created', TRUE, $3,
                 NOW() + make_interval(secs => $4), 'stopped', $5, $6, 'runtime-environment-test:e1')"
    ))
    .bind(sandbox)
    .bind(format!("space-sbx-{}-g3", sandbox.as_uuid().simple()))
    .bind(uuid::Uuid::now_v7())
    .bind(if live { 3600.0_f64 } else { -60.0_f64 })
    .bind(uuid::Uuid::now_v7())
    .bind(format!("sha256:{}", "e1".repeat(32)))
    .execute(pool)
    .await?;
    Ok(())
}

async fn setup_draining_upgrade(
    pool: &PgPool,
    live: bool,
) -> TestResult<(NodeId, SandboxId, LocalArtifactId)> {
    let node_id = forced_draining_node(pool).await?;
    let sandbox = insert_sandbox(pool, Some(node_id), "stopped").await?;
    unfinished_upgrade_execution(pool, sandbox, live).await?;
    Ok((node_id, sandbox, LocalArtifactId::new()))
}

async fn end_the_lease(pool: &PgPool, sandbox: SandboxId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox)
    .execute(pool)
    .await?;
    Ok(())
}

async fn upgrade_execution_of(
    pool: &PgPool,
    sandbox: SandboxId,
) -> TestResult<Option<(bool, Option<uuid::Uuid>, bool)>> {
    Ok(sqlx::query_as(sql!(
        "SELECT active, activation_attempt_id, activation_attempt_expires_at > NOW()
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND runtime_upgrade_operation_id IS NOT NULL"
    ))
    .bind(sandbox)
    .fetch_optional(pool)
    .await?)
}

async fn upgrade_active(pool: &PgPool, sandbox: SandboxId) -> TestResult<Option<bool>> {
    Ok(upgrade_execution_of(pool, sandbox)
        .await?
        .map(|(a, _, _)| a))
}

fn assert_deferred(outcome: &StoppedEvacuationOutcome) {
    assert!(
        matches!(outcome, StoppedEvacuationOutcome::Deferred { .. }),
        "{outcome:?}"
    );
}

fn assert_awaiting(outcome: &StoppedEvacuationOutcome, expected: LocalArtifactId) {
    assert!(matches!(
        outcome,
        StoppedEvacuationOutcome::AwaitingDurableDisk { local_artifact_id } if *local_artifact_id == expected
    ));
}

fn assert_released(outcome: &StoppedEvacuationOutcome, expected: LocalArtifactId) {
    assert!(matches!(
        outcome,
        StoppedEvacuationOutcome::Released { local_artifact_id } if *local_artifact_id == Some(expected)
    ));
}

fn assert_refused(outcome: &StoppedEvacuationOutcome, expected_newly: bool) {
    assert!(matches!(
        outcome,
        StoppedEvacuationOutcome::UpgradeAbandonRefused { newly_refused, .. } if *newly_refused == expected_newly
    ));
}

async fn ready_disk_backup(pool: &PgPool, sb: SandboxId, pin: LocalArtifactId) -> TestResult {
    insert_backup(pool, sb, pin, ArtifactKind::Disk, "disk", "ready", false).await
}

async fn finish_from_the_mint(
    pool: &PgPool,
    sink: &SubstrateSink,
    sb: SandboxId,
    node: NodeId,
    pin: LocalArtifactId,
) -> TestResult {
    assert_awaiting(&sink.evacuate_stopped_sandbox(sb, node).await?, pin);
    ready_disk_backup(pool, sb, pin).await?;
    assert_released(&sink.evacuate_stopped_sandbox(sb, node).await?, pin);
    assert_eq!(sink.recorded_teardowns(), vec![sb]);
    assert!(disk_backup_ready(pool, sb).await?);
    assert_ne!(upgrade_active(pool, sb).await?, Some(true));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_leftover_upgrade_pod_is_gone_before_the_evacuation_mints() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (ret_node, ret_sb, _) = setup_draining_upgrade(&db.pool, false).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, activation_attempt_id = NULL,
                activation_attempt_expires_at = NULL, activation_attempt_target_state = NULL
          WHERE sandbox_id = $1"
    ))
    .bind(ret_sb)
    .execute(&db.pool)
    .await?;
    assert_eq!(
        list_evacuatable_sandbox_rows(&db.pool, ret_node, ResidencyEvidence::LifecycleOnly, true)
            .await?,
        vec![(ret_sb, SandboxLifecycle::Stopped)]
    );

    let (node_id, sb, pin) = setup_draining_upgrade(&db.pool, false).await?;
    let sink = upgrade_sink(&db.pool, pin);

    // A leftover upgrade pod on an unclaimed evacuation is deleted before minting.
    assert_deferred(&sink.evacuate_stopped_sandbox(sb, node_id).await?);
    assert_eq!(marker_of(&db.pool, sb).await?, None);
    assert_eq!(
        (settles_of(&sink), events_of(&sink)),
        (vec![sb], vec!["del_pod"])
    );
    finish_from_the_mint(&db.pool, &sink, sb, node_id, pin).await?;
    assert_eq!(marker_of(&db.pool, sb).await?.as_deref(), Some("stopped"));
    assert_eq!(events_of(&sink), ["del_pod", "pod_gone", "publish"]);
    assert_eq!(upgrade_active(&db.pool, sb).await?, Some(false));

    // A claimed evacuation deletes its leftover pod before queueing backup, and
    // a resumed durable evacuation waits out its leftover pod before teardown.
    use pplx_space_observability::test_capture::{CapturedEventsLayer, field_value};
    use tracing_subscriber::layer::SubscriberExt;
    let (node1, sb1, pin1) = setup_draining_upgrade(&db.pool, false).await?;
    claim(&db.pool, sb1, node1).await?;
    let sink1 = upgrade_sink(&db.pool, pin1);
    let layer = CapturedEventsLayer::new().with_event_filter(|ev| {
        field_value(ev, "event_type") == Some(SandboxEventType::ArtifactBackupQueued.as_str())
    });
    let queued = layer.events();
    let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(layer));
    assert_deferred(&sink1.evacuate_stopped_sandbox(sb1, node1).await?);
    assert!(settles_of(&sink1).is_empty() && queued.events().is_empty());
    assert_eq!(events_of(&sink1), ["del_pod"]);
    assert_awaiting(&sink1.evacuate_stopped_sandbox(sb1, node1).await?, pin1);
    assert_eq!(queued.events().len(), 1);
    finish_from_the_mint(&db.pool, &sink1, sb1, node1, pin1).await?;
    assert_eq!(queued.events().len(), 1);
    assert_eq!(
        events_of(&sink1),
        ["del_pod", "pod_gone", "publish", "publish"]
    );

    let node2 = forced_draining_node(&db.pool).await?;
    let sb2 = insert_sandbox(&db.pool, Some(node2), "stopped").await?;
    let pin2 = LocalArtifactId::new();
    let sink2 = upgrade_sink(&db.pool, pin2);
    assert_awaiting(&sink2.evacuate_stopped_sandbox(sb2, node2).await?, pin2);
    ready_disk_backup(&db.pool, sb2, pin2).await?;
    unfinished_upgrade_execution(&db.pool, sb2, false).await?;
    assert_deferred(&sink2.evacuate_stopped_sandbox(sb2, node2).await?);
    assert!(
        sink2.recorded_teardowns().is_empty() && upgrade_active(&db.pool, sb2).await? == Some(true)
    );
    assert_released(&sink2.evacuate_stopped_sandbox(sb2, node2).await?, pin2);
    assert_eq!(events_of(&sink2), ["publish", "del_pod", "pod_gone"]);
    assert_eq!(sink2.recorded_teardowns(), vec![sb2]);
    assert_eq!(upgrade_active(&db.pool, sb2).await?, Some(false));
    Ok(())
}

async fn clear_drain(pool: &PgPool, node_id: NodeId) -> TestResult {
    sqlx::query(sql!("UPDATE nodes SET drain_phase = NULL WHERE id = $1"))
        .bind(node_id)
        .execute(pool)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_undrained_node_never_settles_an_expired_upgrade() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node_id, draining, _) = setup_draining_upgrade(pool, false).await?;
    let (undrained_node, undrained, _) = setup_draining_upgrade(pool, false).await?;
    clear_drain(pool, undrained_node).await?;
    let (v2_node, v2_sb, _) = setup_draining_upgrade(pool, false).await?;
    sqlx::query(sql!("UPDATE nodes SET drain_engine = 'v2', drain_status = '{\"generation\": 1, \"deadline_at\": 0}'::JSONB WHERE id = $1"))
        .bind(v2_node)
        .execute(pool)
        .await?;

    let sink = stale_pinned_sink(pool, LocalArtifactId::new());
    let mut resume_only = stale_pinned_sink(pool, LocalArtifactId::new());
    resume_only.evacuate_stopped_residents = false;

    for (case, target, sb, n) in [
        ("undrained node", &sink, undrained, undrained_node),
        ("v2 forced drain", &sink, v2_sb, v2_node),
        ("new claims disabled", &resume_only, draining, node_id),
    ] {
        assert_deferred(&target.evacuate_stopped_sandbox(sb, n).await?);
        assert!(
            settles_of(target).is_empty() && events_of(target).is_empty(),
            "{case}"
        );
        assert_eq!(marker_of(pool, sb).await?, None, "{case}");
    }

    let undrained_exec = upgrade_execution_of(pool, undrained).await?;
    let settled = sink
        .settle_expired_stopped_upgrade(undrained, undrained_node)
        .await?;
    assert_deferred(&settled.unwrap());
    assert_eq!(upgrade_execution_of(pool, undrained).await?, undrained_exec);

    let (claimed_node, claimed_sb, _) = setup_draining_upgrade(pool, false).await?;
    assert_eq!(
        claim(pool, claimed_sb, claimed_node).await?,
        StoppedEvacuationClaim::Claimed
    );
    let claimed_exec = upgrade_execution_of(pool, claimed_sb).await?;
    clear_drain(pool, claimed_node).await?;
    let removed = sink
        .remove_leftover_stopped_upgrade_pod(claimed_sb, claimed_node)
        .await?;
    assert_deferred(&removed.unwrap());
    assert!(settles_of(&sink).is_empty() && events_of(&sink).is_empty());
    assert_eq!(upgrade_execution_of(pool, claimed_sb).await?, claimed_exec);

    let draining_sink = upgrade_sink(pool, LocalArtifactId::new());
    draining_sink
        .evacuate_stopped_sandbox(draining, node_id)
        .await?;
    assert_eq!(settles_of(&draining_sink), [draining]);

    // A row refused on its cluster pin also keeps its expired upgrade untouched.
    let (pin_node, pin_sb, pin) = setup_draining_upgrade(pool, false).await?;
    set_current_artifact(pool, pin_sb, pin, ArtifactKind::Disk).await?;
    let pin_sink = upgrade_sink(pool, pin);
    let out = pin_sink.evacuate_stopped_sandbox(pin_sb, pin_node).await?;
    assert!(
        matches!(out, StoppedEvacuationOutcome::UnattributableArtifact { local_artifact_id } if local_artifact_id == Some(pin))
    );
    assert!(settles_of(&pin_sink).is_empty() && events_of(&pin_sink).is_empty());

    // An undrain during the state read followed by a re-drain before the claim
    // must defer rather than skip node provenance and publish against an old pin.
    let redrain_node = forced_draining_node(pool).await?;
    let redrain_sb = insert_sandbox(pool, Some(redrain_node), "stopped").await?;
    clear_drain(pool, redrain_node).await?;
    let redrain_sink = stale_pinned_sink(pool, LocalArtifactId::new());
    redrain_sink
        .stopped_path()
        .redrain_after_state_read
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert_deferred(
        &redrain_sink
            .evacuate_stopped_sandbox(redrain_sb, redrain_node)
            .await?,
    );
    assert_eq!(marker_of(pool, redrain_sb).await?, None);
    assert!(events_of(&redrain_sink).is_empty());
    let next = redrain_sink
        .evacuate_stopped_sandbox(redrain_sb, redrain_node)
        .await?;
    assert!(matches!(
        next,
        StoppedEvacuationOutcome::UnattributableArtifact { .. }
    ));
    assert!(events_of(&redrain_sink).is_empty() && redrain_sink.recorded_teardowns().is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_upgrade_claimed_before_the_drain_opens_finishes_or_ends_first() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node_id, sb, pin) = setup_draining_upgrade(pool, true).await?;
    let stale_out = stale_pinned_sink(pool, pin)
        .evacuate_stopped_sandbox(sb, node_id)
        .await?;
    assert_deferred(&stale_out);
    let sink = upgrade_sink(pool, pin);

    assert_deferred(&sink.evacuate_stopped_sandbox(sb, node_id).await?);
    assert_eq!(marker_of(pool, sb).await?, None);
    assert!(events_of(&sink).is_empty());

    end_the_lease(pool, sb).await?;
    let expired = leftover_stopped_upgrade(&Db::from(pool.clone()), sb)
        .await?
        .unwrap();
    let stale_reserved = LeftoverStoppedUpgrade {
        activation_attempt_id: SandboxActivationAttemptId::new(),
        lease_live: true,
        ..expired.clone()
    };
    let open = StoppedEvacuationUpgradeGuard::BeforeClaim {
        allow_new_claims: true,
    };
    let res = sink
        .reserve_expired_stopped_upgrade(
            sb,
            node_id,
            open,
            &expired,
            SandboxActivationAttemptId::new(),
        )
        .await?;
    assert_eq!(res, ExpiredUpgradeReservationOutcome::Reserved);
    let skip = sink
        .remove_leftover_upgrade_pod_for_drain(sb, None, &stale_reserved)
        .await;
    assert!(matches!(skip, LeftoverPodRemoval::Skipped) && events_of(&sink).is_empty());
    end_the_lease(pool, sb).await?;

    assert_deferred(&sink.evacuate_stopped_sandbox(sb, node_id).await?);
    assert_eq!(
        (marker_of(pool, sb).await?, events_of(&sink)),
        (None, vec!["del_pod"])
    );

    for fault in [2, 3] {
        sink.stopped_path()
            .abandon_fault
            .store(fault, std::sync::atomic::Ordering::SeqCst);
        sink.evacuate_stopped_sandbox(sb, node_id)
            .await
            .unwrap_err();
        let live = upgrade_execution_of(pool, sb)
            .await?
            .map(|(_, _, live)| live);
        assert_eq!(live, Some(true));
    }

    finish_from_the_mint(pool, &sink, sb, node_id, pin).await?;
    assert_eq!(marker_of(pool, sb).await?.as_deref(), Some("stopped"));
    assert_eq!(
        events_of(&sink),
        [
            "del_pod",
            "pod_gone",
            "abandon_timeout",
            "lookup_failed",
            "publish"
        ]
    );
    assert_eq!(upgrade_active(pool, sb).await?, Some(false));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_live_upgrade_defers_only_its_own_sandbox() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (node_id, l0, pin) = setup_draining_upgrade(&db.pool, true).await?;
    let mut live = vec![l0];
    for idx in 1..4 {
        let sb = insert_sandbox(&db.pool, Some(node_id), "stopped").await?;
        unfinished_upgrade_execution(&db.pool, sb, true).await?;
        sqlx::query(sql!("UPDATE sandboxes SET lifecycle_changed_at = NOW() - make_interval(secs => $2) WHERE id = $1"))
            .bind(sb).bind(3600.0 - f64::from(idx)).execute(&db.pool).await?;
        live.push(sb);
    }
    let held = upgrade_execution_of(&db.pool, l0).await?;
    let healthy = insert_sandbox(&db.pool, Some(node_id), "stopped").await?;
    let rec = one_slot_reconciler(upgrade_sink(&db.pool, pin));
    let sink = &*rec.sink;
    let expired = LIVE_UPGRADE_DEFER_TTL + Duration::from_secs(1);

    let mut order = [live[0], live[1], live[2], live[3], healthy];
    for evict in [false, true, false, true] {
        assert_tick(&rec, node_id, &order).await?;
        order.rotate_left(1);
        if evict {
            sink.upgrade_waits().evict_expired(Instant::now() + expired);
        }
    }
    assert!(events_of(sink).is_empty());
    assert_tick(&rec, node_id, &order).await?;
    ready_disk_backup(&db.pool, healthy, pin).await?;
    assert_tick(&rec, node_id, &order).await?;
    assert_eq!(sink.recorded_teardowns(), vec![healthy]);
    assert!(disk_backup_ready(&db.pool, healthy).await?);
    for &sb in &live {
        assert_eq!(marker_of(&db.pool, sb).await?, None);
    }
    assert_eq!(upgrade_execution_of(&db.pool, l0).await?, held);
    assert_eq!(held.map(|(_, _, live)| live), Some(true));
    assert_eq!(events_of(sink), ["publish"]);

    // A pre-dispatch leftover-pod failure releases its lease and rotates the
    // cursor so a healthy neighbor still publishes under one slot.
    let (n2, failing, pin2) = setup_draining_upgrade(&db.pool, false).await?;
    let neighbour = insert_sandbox(&db.pool, Some(n2), "stopped").await?;
    let s2 = SubstrateSink::with_stopped_path(db.pool.clone(), enqueued(pin2));
    s2.stopped_path()
        .abandon_fault
        .store(3, std::sync::atomic::Ordering::SeqCst);
    let rec2 = one_slot_reconciler(s2);
    assert_tick(&rec2, n2, &[failing, neighbour]).await?;
    assert_eq!(
        upgrade_execution_of(&db.pool, failing)
            .await?
            .map(|(_, _, live)| live),
        Some(false)
    );
    assert_tick(&rec2, n2, &[neighbour, failing]).await?;
    assert_eq!(events_of(&rec2.sink), ["lookup_failed", "publish"]);
    assert_eq!(
        marker_of(&db.pool, neighbour).await?.as_deref(),
        Some("stopped")
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_refused_abandon_needs_an_operator_and_holds_the_node() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (node_id, refused, pin) = setup_draining_upgrade(pool, false).await?;
    let neighbour = insert_sandbox(pool, Some(node_id), "stopped").await?;
    let rec = one_slot_reconciler(refused_sink(pool, pin));
    let sink = &*rec.sink;

    assert_tick(&rec, node_id, &[refused, neighbour]).await?;
    assert_eq!(
        (events_of(sink), marker_of(pool, refused).await?),
        (vec!["refused"], None)
    );

    assert_tick(&rec, node_id, &[neighbour, refused]).await?;
    ready_disk_backup(pool, neighbour, pin).await?;
    assert_tick(&rec, node_id, &[neighbour, refused]).await?;
    assert_eq!(sink.recorded_teardowns(), vec![neighbour]);
    assert!(disk_backup_ready(pool, neighbour).await?);

    sqlx::query(sql!("UPDATE sandboxes SET active_node_id = NULL, target_node_id = NULL, placement = 'unplaced' WHERE id = $1"))
        .bind(neighbour)
        .execute(pool)
        .await?;
    assert_refused(
        &sink.evacuate_stopped_sandbox(refused, node_id).await?,
        false,
    );
    assert_eq!(events_of(sink), ["refused", "publish"]);
    assert!(
        !NodeDrainSink::set_drain_phase(sink, node_id, PHASE_DRAINING, PHASE_DRAINED, None).await?
    );
    for (lc, check_drain, expected) in [
        ("failed", true, true),
        ("stopped", false, false),
        ("failed", false, true),
    ] {
        sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
            .bind(refused)
            .bind(lc)
            .execute(pool)
            .await?;
        let advanced = if check_drain {
            NodeDrainSink::set_drain_phase(sink, node_id, PHASE_DRAINING, PHASE_DRAINED, None)
                .await?
        } else {
            pplx_space_node_registration_store::drained_node::mark_terminating(
                pool,
                node_id,
                ResidencyEvidence::NodeCensusAware,
            )
            .await?
        };
        assert_eq!(advanced, expected, "{lc} drain={check_drain}");
    }

    // An already-claimed evacuation also asks the node once and caches the refusal.
    let (claimed_node, claimed_sb, claimed_pin) = setup_draining_upgrade(pool, false).await?;
    claim(pool, claimed_sb, claimed_node).await?;
    let claimed_sink = refused_sink(pool, claimed_pin);
    for newly in [true, false] {
        assert_refused(
            &claimed_sink
                .evacuate_stopped_sandbox(claimed_sb, claimed_node)
                .await?,
            newly,
        );
    }
    assert_eq!(events_of(&claimed_sink), ["refused"]);
    assert!(settles_of(&claimed_sink).is_empty());
    assert_eq!(
        marker_of(pool, claimed_sb).await?.as_deref(),
        Some("stopped")
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn refused_upgrade_abandons_evict_stale_and_bound_capacity() -> TestResult {
    let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://localhost/space")?;
    let sink = SubstrateSink::with_stopped_path(pool, enqueued(LocalArtifactId::new()));
    let (node_id, other_node) = (NodeId::new(), NodeId::new());
    let record = |id, op, t| {
        let w = StoppedUpgradeWait::AbandonRefused(op, "bad".into(), t);
        sink.upgrade_waits().insert(node_id, id, w);
    };
    let defer = |n, id, t| {
        sink.upgrade_waits()
            .insert(n, id, StoppedUpgradeWait::LiveLease(t))
    };
    let cached = |id, op, t| {
        sink.upgrade_waits()
            .refused_at(node_id, id, op, t)
            .is_some()
    };
    let t0 = Instant::now();
    let (active, active_op) = (SandboxId::new(), uuid::Uuid::now_v7());
    let (idle, idle_op) = (SandboxId::new(), uuid::Uuid::now_v7());
    let runnable = SandboxId::new();
    let live: [SandboxId; 4] = std::array::from_fn(|_| SandboxId::new());
    record(active, active_op, t0);
    record(idle, idle_op, t0);
    live.into_iter().for_each(|id| defer(node_id, id, t0));

    let mut ordered = [live[0], live[1], live[2], live[3], active, runnable, idle]
        .map(|id| (id, SandboxLifecycle::Stopped));
    sink.upgrade_waits()
        .deprioritize(node_id, &mut ordered, t0 + Duration::from_secs(20));
    assert_eq!(ordered[0].0, runnable);

    let t_exp = t0 + REFUSED_UPGRADE_ABANDON_IDLE_TTL;
    assert!(cached(
        active,
        active_op,
        t0 + REFUSED_UPGRADE_ABANDON_IDLE_TTL / 2
    ));
    let mut candidates = [active, idle].map(|id| (id, SandboxLifecycle::Stopped));
    sink.upgrade_waits()
        .deprioritize(node_id, &mut candidates, t_exp);
    assert_eq!(candidates.map(|(id, _)| id), [idle, active]);
    assert!(cached(active, active_op, t_exp) && !cached(idle, idle_op, t_exp));
    assert!(!cached(active, uuid::Uuid::now_v7(), t_exp));

    let (oldest, oldest_op) = (SandboxId::new(), uuid::Uuid::now_v7());
    record(oldest, oldest_op, t0);
    live.into_iter().for_each(|id| defer(node_id, id, t0));
    let t1 = t0 + Duration::from_secs(1);
    (0..MAX_STOPPED_UPGRADE_WAITS).for_each(|_| defer(other_node, SandboxId::new(), t1));
    assert_eq!(
        sink.upgrade_waits().entries.len(),
        MAX_STOPPED_UPGRADE_WAITS
    );
    assert!(cached(oldest, oldest_op, t1));
    defer(node_id, live[3], t1);
    let mut evicted =
        [live[0], live[1], live[2], live[3], runnable].map(|id| (id, SandboxLifecycle::Stopped));
    sink.upgrade_waits()
        .deprioritize(node_id, &mut evicted, t1 + Duration::from_secs(1));
    assert_eq!(evicted[0].0, runnable);
    Ok(())
}
