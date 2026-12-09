use pplx_space_db_test_fixtures::{try_pg_test_db, try_pg_test_db_with_max_connections};
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::Db;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use uuid::Uuid;

use super::*;
use crate::Unproven;
use crate::tests::{
    drain, drain_v2, let_go, online_nodes, rollout, save_targets, set_phase, set_status,
    wait_for_lock_waiters,
};

fn limit(n: u32) -> NonZeroU32 {
    NonZeroU32::new(n).expect("a page holds at least one")
}

/// Put `node`'s item in `phase`, issued at `generation` an hour ago when
/// given, leased when in flight.
async fn set_item(
    pool: &PgPool,
    rollout: RolloutId,
    node: NodeId,
    phase: &str,
    generation: Option<i64>,
    last_error: Option<&str>,
) -> TestResult {
    sqlx::query(sql!(
        "UPDATE firewall_rules_rollout_items
         SET phase = $3,
             lease_token = CASE WHEN $3 = 'in_flight' THEN gen_random_uuid() END,
             lease_expires_at = CASE WHEN $3 = 'in_flight' THEN now() + interval '1 hour' END,
             issued_assignment_generation = $4,
             issued_at = CASE WHEN $4 IS NOT NULL THEN now() - interval '1 hour' END,
             last_error = $5
         WHERE rollout_id = $1 AND node_id = $2"
    ))
    .bind(rollout)
    .bind(node)
    .bind(phase)
    .bind(generation)
    .bind(last_error)
    .execute(pool)
    .await?;
    Ok(())
}

/// Every item of `rollout` in node order, in one page.
async fn items(executor: impl Executor<'_>, rollout: RolloutId) -> TestResult<Vec<RolloutItem>> {
    let page = list_rollout_items(executor, rollout, None, None, limit(100))
        .await?
        .ok_or("no rollout")?;
    assert_eq!(page.next_after, None);
    Ok(page.items)
}

fn sorted(count: usize) -> Vec<NodeId> {
    let mut nodes: Vec<NodeId> = (0..count).map(|_| NodeId::new()).collect();
    nodes.sort_by_key(|node| node.as_uuid());
    nodes
}

/// Catches targets counted from registered nodes rather than the frozen
/// items, a target dropped when its node isn't registered, pending not split
/// by its issuance stamp, a state miscounted, an error rewritten, an item in
/// an unknown phase left out rather than refused, a missing control row read
/// as "not adopted", and a read that locks or writes: every read runs in a
/// read-only transaction, where either fails.
#[tokio::test(flavor = "current_thread")]
async fn progress_counts_the_frozen_targets_by_state() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let rollout = rollout(pool, "canary").await?;
    let nodes = sorted(6);
    let [unissued, issued, in_flight, done, failed, gone] = nodes[..] else {
        unreachable!()
    };
    for node in &nodes[..5] {
        insert_ready_worker_node(pool, *node).await?;
    }
    save_targets(pool, rollout, &nodes).await?;
    let error = Unproven::NoProof { round: 3 }.to_string();
    set_item(pool, rollout, issued, "pending", Some(1), None).await?;
    set_item(pool, rollout, in_flight, "in_flight", None, None).await?;
    set_item(pool, rollout, done, "done", Some(1), None).await?;
    set_item(pool, rollout, failed, "failed", Some(1), Some(&error)).await?;
    // Registered after the start.
    insert_ready_worker_node(pool, NodeId::new()).await?;

    let mut tx = Db::from(pool.clone()).begin_snapshot().await?;
    let status = read_rollout(&mut tx, rollout).await?.ok_or("no rollout")?;
    assert_eq!(
        status.items,
        ItemCounts {
            unissued: 2,
            awaiting_proof: 1,
            in_flight: 1,
            done: 1,
            failed: 1,
            skipped: SkipCounts::default(),
        }
    );
    assert_eq!(status.items.targets(), 6);
    let listed: Vec<_> = items(&mut tx, rollout)
        .await?
        .into_iter()
        .map(|item| {
            let generation = item.issued.map(|issued| issued.assignment_generation);
            (item.node_id, item.phase, generation, item.last_error)
        })
        .collect();
    let expected = [
        (unissued, ItemPhase::Pending, None, None),
        (issued, ItemPhase::Pending, Some(1), None),
        (in_flight, ItemPhase::InFlight, None, None),
        (done, ItemPhase::Done, Some(1), None),
        (failed, ItemPhase::Failed, Some(1), Some(error)),
        (gone, ItemPhase::Pending, None, None),
    ];
    assert_eq!(listed, expected);
    list_rollouts(&mut tx, false, None, limit(10)).await?;
    crate::read_revision_by_id(&mut tx, status.to_revision_id)
        .await?
        .ok_or("no revision")?;
    tx.commit().await?;

    // A phase a later release may write.
    set_item(pool, rollout, unissued, "skipped", None, None).await?;
    let unknown = [
        read_rollout(pool, rollout).await.map(drop),
        list_rollouts(pool, false, None, limit(10)).await.map(drop),
        list_rollout_items(pool, rollout, None, None, limit(10))
            .await
            .map(drop),
    ];
    for read in unknown {
        assert!(
            matches!(read, Err(StoredStateError::Database(_))),
            "{read:?}"
        );
    }
    sqlx::query(sql!("DELETE FROM firewall_rules_control"))
        .execute(pool)
        .await?;
    let missing = read_rollout(pool, rollout).await;
    assert!(
        matches!(missing, Err(StoredStateError::MissingControlRow)),
        "{missing:?}"
    );
    Ok(())
}

/// Catches a page that skips, repeats or reorders a target, a phase filter
/// lost after the first page, a cursor on the last page, a rollout list not
/// newest first, a listed rollout that reads differently than on its own, and
/// a page past the end answered as no rollout.
#[tokio::test(flavor = "current_thread")]
async fn pages_cover_each_target_and_rollout_once() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let completed = rollout(pool, "completed").await?;
    let aborted = rollout(pool, "aborted").await?;
    let canary = rollout(pool, "canary").await?;
    let nodes = sorted(6);
    save_targets(pool, canary, &nodes).await?;
    for &node in &nodes[1..5] {
        set_item(pool, canary, node, "done", Some(1), None).await?;
    }

    for (phase, pages) in [
        (None, vec![&nodes[..3], &nodes[3..]]),
        (Some(ItemPhase::Done), vec![&nodes[1..4], &nodes[4..5]]),
    ] {
        let mut after = None;
        for (index, expected) in pages.iter().enumerate() {
            let page = list_rollout_items(pool, canary, phase, after, limit(3))
                .await?
                .ok_or("no rollout")?;
            let listed: Vec<_> = page.items.iter().map(|item| item.node_id).collect();
            assert_eq!(&listed, expected, "{phase:?} page {index}");
            let cursor = (index + 1 < pages.len()).then(|| expected[expected.len() - 1]);
            assert_eq!(page.next_after, cursor, "{phase:?} page {index}");
            after = page.next_after;
        }
    }
    assert_eq!(
        list_rollout_items(pool, canary, None, Some(nodes[5]), limit(3)).await?,
        Some(ItemPage {
            items: Vec::new(),
            next_after: None,
        })
    );
    let unknown = RolloutId(Uuid::now_v7());
    assert_eq!(
        list_rollout_items(pool, unknown, None, None, limit(3)).await?,
        None
    );

    let mut newest_first = [completed, aborted, canary];
    newest_first.sort_by_key(|id| std::cmp::Reverse(id.0));
    let first = list_rollouts(pool, false, None, limit(2)).await?;
    let second = list_rollouts(pool, false, first.next_after, limit(2)).await?;
    let ids = |page: &RolloutPage| page.rollouts.iter().map(|r| r.id).collect::<Vec<_>>();
    assert_eq!(
        (ids(&first), first.next_after),
        (newest_first[..2].to_vec(), Some(newest_first[1]))
    );
    assert_eq!(
        (ids(&second), second.next_after),
        (newest_first[2..].to_vec(), None)
    );
    for status in first.rollouts.iter().chain(&second.rollouts) {
        assert_eq!(Some(status), read_rollout(pool, status.id).await?.as_ref());
    }
    Ok(())
}

/// Seed `node`'s observation with a pending round and, given `round`, an
/// accepted one first issued `secs_ago` seconds ago. Its report isn't read.
async fn observe(pool: &PgPool, node: NodeId, round: Option<i64>, secs_ago: f64) -> TestResult {
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_node_observations (
             node_id, manager_epoch, pending_round, pending_round_issued_at,
             pending_assignment_generation, accepted_round, accepted_round_issued_at,
             accepted_report
         )
         VALUES ($1, 1, 99, now(), 1, $2,
                 CASE WHEN $2 IS NOT NULL THEN now() - make_interval(secs => $3) END,
                 CASE WHEN $2 IS NOT NULL THEN '{}'::jsonb END)
         ON CONFLICT (node_id) DO UPDATE
         SET accepted_round_issued_at = EXCLUDED.accepted_round_issued_at"
    ))
    .bind(node)
    .bind(round)
    .bind(secs_ago)
    .execute(pool)
    .await?;
    Ok(())
}

/// Catches Done recomputed from evidence age or a moved assignment, an old
/// round shown as within the report window (or the boundary second as within
/// it), evidence read from a pending round, and a moved node not flagged.
#[tokio::test(flavor = "current_thread")]
async fn evidence_and_moves_are_reported_beside_done() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let rollout = rollout(pool, "completed").await?;
    // Proved, never reported, and only asked.
    let [proved, silent, asked] = sorted(3)[..] else {
        unreachable!()
    };
    save_targets(pool, rollout, &[proved, silent, asked]).await?;
    for node in [proved, silent] {
        set_item(pool, rollout, node, "done", Some(1), None).await?;
    }
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_node_assignments (node_id, assignment_generation, revision_id)
         SELECT $2, 1, to_revision_id FROM firewall_rules_rollouts WHERE id = $1"
    ))
    .bind(rollout)
    .bind(proved)
    .execute(pool)
    .await?;
    observe(pool, proved, Some(7), 10.0).await?;
    observe(pool, asked, None, 0.0).await?;

    let [first, never, pending] = &items(pool, rollout).await?[..] else {
        unreachable!()
    };
    let evidence = first.evidence.ok_or("no evidence")?;
    assert_eq!(first.phase, ItemPhase::Done);
    assert_eq!(evidence.accepted_round, 7);
    assert!((10..=11).contains(&evidence.age_seconds), "{evidence:?}");
    assert!(evidence.within_report_window());
    assert_eq!(first.assignment_changed_since_issue(), Some(false));
    let aged = |age_seconds| Evidence {
        age_seconds,
        ..evidence
    };
    assert!(aged(299).within_report_window());
    assert!(!aged(300).within_report_window());
    for item in [never, pending] {
        assert_eq!(
            (
                item.evidence,
                item.current_assignment,
                item.assignment_changed_since_issue()
            ),
            (None, None, None)
        );
    }

    observe(pool, proved, Some(7), 3600.0).await?;
    sqlx::query(sql!(
        "UPDATE firewall_rules_node_assignments SET assignment_generation = 2 WHERE node_id = $1"
    ))
    .bind(proved)
    .execute(pool)
    .await?;
    let item = items(pool, rollout).await?.remove(0);
    let evidence = item.evidence.ok_or("no evidence")?;
    assert_eq!(item.phase, ItemPhase::Done);
    assert!(
        (3600..=3601).contains(&evidence.age_seconds),
        "{evidence:?}"
    );
    assert!(!evidence.within_report_window());
    assert_eq!(item.assignment_changed_since_issue(), Some(true));
    let status = read_rollout(pool, rollout).await?.ok_or("no rollout")?;
    assert_eq!(status.items.done, 2);
    Ok(())
}

/// Catches a view read in several statements. The reader waits on the
/// control row's lock, whose holder then changes the header, an item and the
/// adoption at once: whichever statement waits sees all of it, any earlier
/// one none.
#[tokio::test(flavor = "current_thread")]
async fn a_view_is_one_snapshot() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(3).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let rollout = rollout(pool, "canary").await?;
    save_targets(pool, rollout, &[NodeId::new()]).await?;
    let before = read_rollout(pool, rollout).await?;

    let mut holder = pool.begin().await?;
    sqlx::query(sql!(
        "LOCK TABLE firewall_rules_control IN ACCESS EXCLUSIVE MODE"
    ))
    .execute(&mut *holder)
    .await?;
    let reader = tokio::spawn({
        let pool = pool.clone();
        async move { read_rollout(&pool, rollout).await }
    });
    wait_for_lock_waiters(pool, 1).await?;
    set_phase(&mut *holder, rollout, "completed").await?;
    sqlx::query(sql!(
        "WITH item AS (
             UPDATE firewall_rules_rollout_items SET phase = 'done' WHERE rollout_id = $1)
         UPDATE firewall_rules_control
         SET enrollment_default_revision_id =
             (SELECT to_revision_id FROM firewall_rules_rollouts WHERE id = $1)"
    ))
    .bind(rollout)
    .execute(&mut *holder)
    .await?;
    holder.commit().await?;

    let read = reader.await??;
    let after = read_rollout(pool, rollout).await?;
    assert_ne!(before, after);
    assert!(read == before || read == after, "{read:?}");
    Ok(())
}

/// Catches progress read from any item update (a lease, wait or charge bumps
/// `updated_at`), a term dropped from either read (the header's change, an
/// issuance, a done or a failed item), or its age taken the wrong way round.
#[tokio::test(flavor = "current_thread")]
async fn progress_is_the_latest_header_change_issuance_or_outcome() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // Inserted rather than updated, which the triggers would restamp.
    let rollout = RolloutId(Uuid::now_v7());
    sqlx::query(sql!(
        "WITH revision AS (
             INSERT INTO firewall_rules_revisions (id, ruleset_format_version, ruleset)
             VALUES (gen_random_uuid(), 1, '[]'::jsonb)
             RETURNING id)
         INSERT INTO firewall_rules_rollouts (
             id, to_revision_id, phase, unfinished_slot, reason, created_at, updated_at
         )
         SELECT $1, id, 'rolling', 1, 'test', now() - interval '5 hours',
                now() - interval '5 hours'
         FROM revision"
    ))
    .bind(rollout)
    .execute(pool)
    .await?;
    let item = async |phase: &str, issued_hours: Option<i32>, updated_hours: i32| {
        sqlx::query(sql!(
            "INSERT INTO firewall_rules_rollout_items (
                 rollout_id, node_id, phase, issued_assignment_generation, issued_at, updated_at
             )
             VALUES ($1, gen_random_uuid(), $2, CASE WHEN $3::int IS NOT NULL THEN 1 END,
                     now() - make_interval(hours => $3), now() - make_interval(hours => $4))"
        ))
        .bind(rollout)
        .bind(phase)
        .bind(issued_hours)
        .bind(updated_hours)
        .execute(pool)
        .await
    };
    let ages = async || -> TestResult<[i64; 2]> {
        let read = read_rollout(pool, rollout).await?.ok_or("no rollout")?;
        let listed = list_rollouts(pool, true, None, limit(1)).await?.rollouts;
        let [listed] = &listed[..] else {
            return Err("not listed".into());
        };
        assert_eq!(read.last_progress_at, listed.last_progress_at);
        Ok([read.progress_age_seconds, listed.progress_age_seconds])
    };
    let within = |ages: [i64; 2], hours: i64| {
        let floor = hours * 3600;
        assert!(
            ages.iter().all(|age| (floor..=floor + 60).contains(age)),
            "{ages:?} not {hours} hours"
        );
    };

    // Leased just now, which isn't progress: the header's start is.
    item("pending", None, 0).await?;
    within(ages().await?, 5);
    item("pending", Some(4), 0).await?;
    within(ages().await?, 4);
    item("done", Some(4), 3).await?;
    within(ages().await?, 3);
    item("failed", Some(4), 2).await?;
    within(ages().await?, 2);
    set_phase(pool, rollout, "paused").await?;
    within(ages().await?, 0);
    Ok(())
}

/// Catches a blocker named by another test than leasing's (unreachable,
/// stale, or no status at all; deregistered, or fenced by a v2 drain), a
/// removed node named offline, which says it holds the rollout; a drained,
/// terminating unfenced, or let-go node named removed, though it holds the
/// rollout until it proves or its row is deleted; and one named on an item
/// that isn't pending or of a finished rollout.
#[tokio::test(flavor = "current_thread")]
async fn a_pending_item_whose_node_is_offline_or_removed_names_it() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let rollout = rollout(pool, "rolling").await?;
    let nodes = online_nodes(pool, 12).await?;
    let [
        online,
        unreachable,
        stale,
        no_status,
        in_flight,
        done,
        failed,
        draining,
        drained,
        terminating,
        fenced,
        let_go_node,
    ] = nodes[..]
    else {
        unreachable!()
    };
    let unknown = NodeId::new();
    save_targets(pool, rollout, &[nodes.as_slice(), &[unknown]].concat()).await?;
    set_item(pool, rollout, unreachable, "pending", Some(1), None).await?;
    set_item(pool, rollout, in_flight, "in_flight", None, None).await?;
    set_item(pool, rollout, done, "done", Some(1), None).await?;
    set_item(pool, rollout, failed, "failed", Some(1), None).await?;
    for node in [unreachable, in_flight, done, failed] {
        set_status(pool, node, false, 60.0).await?;
    }
    set_status(pool, stale, true, -1.0).await?;
    sqlx::query(sql!("DELETE FROM node_status_snapshots WHERE node_id = $1"))
        .bind(no_status)
        .execute(pool)
        .await?;
    drain(pool, draining, Some("draining")).await?;
    drain(pool, drained, Some("drained")).await?;
    drain(pool, terminating, Some("terminating")).await?;
    drain_v2(pool, fenced, "terminating", true).await?;
    // Its fenced instance terminated: the drain lets the row go, offline.
    drain_v2(pool, let_go_node, "terminating", true).await?;
    let_go(pool, let_go_node).await?;
    // Removed and offline: removal is named. Drained and offline: it holds.
    for node in [drained, fenced, let_go_node] {
        set_status(pool, node, false, 60.0).await?;
    }

    let blockers: Vec<_> = items(pool, rollout)
        .await?
        .into_iter()
        .map(|item| (item.node_id, item.blocker))
        .collect();
    let offline = Some(Blocker::NodeOffline);
    let removed = Some(Blocker::NodeRemoved);
    let mut expected = vec![
        (online, None),
        (unreachable, offline),
        (stale, offline),
        (no_status, offline),
        (in_flight, None),
        (done, None),
        (failed, None),
        (draining, None),
        (drained, offline),
        (terminating, None),
        (fenced, removed),
        (let_go_node, offline),
        (unknown, removed),
    ];
    expected.sort_by_key(|(node, _)| node.as_uuid());
    assert_eq!(blockers, expected);

    set_phase(pool, rollout, "aborted").await?;
    let blockers: Vec<_> = items(pool, rollout)
        .await?
        .into_iter()
        .filter_map(|item| item.blocker)
        .collect();
    assert_eq!(blockers, []);
    Ok(())
}
