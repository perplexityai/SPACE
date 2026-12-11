//! Completing a rollout against real Postgres, its targets proven through the
//! outcome tests' real path.

use std::sync::Arc;

use pplx_space_db_test_fixtures::SEED_USER_ID;
use pplx_space_node_model::SubstrateKind;
use pplx_space_rollout_queue::HeaderPhase;
use tokio::sync::Barrier;
use tokio::task::JoinHandle;

use super::*;

/// What a saved target is left as before completion runs.
#[derive(Clone, Copy, Debug)]
enum Fate {
    Done,
    /// Issued and released, unproven.
    Issued,
    /// Leased and released, never issued.
    Unissued,
    InFlight,
    Failed,
}

/// A rollout in `phase` whose targets, in node order, are left as `fates`,
/// with their leases.
async fn rollout_with(
    pool: &PgPool,
    phase: &str,
    fates: &[Fate],
) -> TestResult<(RolloutId, Vec<LeasedTarget>)> {
    let rollout = rollout(pool, phase).await?;
    let nodes = online_nodes(pool, fates.len()).await?;
    save_targets(pool, rollout, &nodes).await?;
    let leased = lease(pool, rollout, 10).await?;
    assert_eq!(nodes_of(&leased), nodes);
    for (target, fate) in leased.iter().zip(fates) {
        if !matches!(fate, Fate::Unissued) {
            issued(pool, target).await?;
        }
    }
    make_checks_due(pool, rollout).await?;
    for (target, fate) in leased.iter().zip(fates) {
        match fate {
            Fate::Done => {
                let question = opened(pool, target).await?;
                answer(
                    pool,
                    rollout,
                    target.node_id,
                    question,
                    Census::Complete,
                    &PROOF,
                )
                .await?;
                let done = checked(pool, target).await?;
                assert!(matches!(done, Check::Done { .. }), "{done:?}");
            }
            Fate::Issued | Fate::Unissued => assert!(requeue(pool, target, &RELEASE).await?),
            Fate::InFlight => {}
            Fate::Failed => assert!(fail_target(pool, target, "unproven").await?),
        }
    }
    Ok((rollout, leased))
}

async fn completion(pool: &PgPool, rollout: RolloutId) -> Result<Completion, StoredStateError> {
    completion_with(pool, rollout, &mut Queue::Wake).await
}

async fn completion_with(
    pool: &PgPool,
    rollout: RolloutId,
    wakeup: &mut impl MoveWakeup,
) -> Result<Completion, StoredStateError> {
    let mut conn = pool.acquire().await.map_err(DbError::from)?;
    complete_rollout(&mut conn, rollout, None, None, wakeup).await
}

fn spawn_completion(
    pool: &PgPool,
    rollout: RolloutId,
) -> JoinHandle<Result<Completion, StoredStateError>> {
    let pool = pool.clone();
    tokio::spawn(async move { completion(&pool, rollout).await })
}

/// `node`'s assignment and its trigger's generation.
async fn moved(pool: &PgPool, node: NodeId) -> TestResult<(Option<(i64, Uuid)>, Option<i64>)> {
    let assignment = sqlx::query_as(sql!(
        "SELECT assignment_generation, revision_id
         FROM firewall_rules_node_assignments WHERE node_id = $1"
    ))
    .bind(node)
    .fetch_optional(pool)
    .await?;
    let trigger = sqlx::query_scalar(sql!(
        "SELECT generation FROM node_reconcile_triggers WHERE node_id = $1"
    ))
    .bind(node)
    .fetch_optional(pool)
    .await?;
    Ok((assignment, trigger))
}

/// The real wakeup, met twice at its barrier before it queues: the
/// completion holds its locks in between.
struct Paused(Arc<Barrier>);

impl MoveWakeup for Paused {
    async fn wake_all<C>(&mut self, tx: &mut C, nodes: &[NodeId]) -> Result<u64, DbError>
    where
        for<'a> &'a mut C: Executor<'a>,
    {
        self.0.wait().await;
        self.0.wait().await;
        Queue::Wake.wake_all(tx, nodes).await
    }
}

async fn adopted(pool: &PgPool) -> TestResult<Option<RevisionId>> {
    Ok(read_adopted(pool).await?.map(|(id, _)| id))
}

/// The default and every header, then every item and delivery record, as
/// text.
async fn snapshot(pool: &PgPool) -> TestResult<(String, String)> {
    Ok(sqlx::query_as(sql!(
        "SELECT
             jsonb_build_array(
                 (SELECT jsonb_agg(to_jsonb(c)) FROM firewall_rules_control c),
                 (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.id) FROM firewall_rules_rollouts r))::text,
             jsonb_build_array(
                 (SELECT jsonb_agg(to_jsonb(i) ORDER BY i.rollout_id, i.node_id)
                  FROM firewall_rules_rollout_items i),
                 (SELECT jsonb_agg(to_jsonb(a) ORDER BY a.node_id)
                  FROM firewall_rules_node_assignments a),
                 (SELECT jsonb_agg(to_jsonb(o) ORDER BY o.node_id)
                  FROM firewall_rules_node_observations o),
                 (SELECT jsonb_agg(to_jsonb(t) ORDER BY t.node_id) FROM node_reconcile_triggers t),
                 (SELECT jsonb_agg(to_jsonb(q)) FROM node_reconcile_queue q))::text"
    ))
    .fetch_one(pool)
    .await?)
}

/// `rollout`'s phase, slot, whether it's finished, generation and updater.
async fn header(
    pool: &PgPool,
    rollout: RolloutId,
) -> TestResult<(String, Option<i16>, bool, i64, Option<Uuid>)> {
    Ok(sqlx::query_as(sql!(
        "SELECT phase, unfinished_slot, finished_at IS NOT NULL, generation, updated_by_user_id
         FROM firewall_rules_rollouts WHERE id = $1"
    ))
    .bind(rollout)
    .fetch_one(pool)
    .await?)
}

/// Record an operator as `rollout`'s last updater, as a start or promotion
/// does.
async fn updated_by_operator(pool: &PgPool, rollout: RolloutId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE firewall_rules_rollouts SET updated_by_user_id = $2 WHERE id = $1"
    ))
    .bind(rollout)
    .bind(SEED_USER_ID)
    .execute(pool)
    .await?;
    Ok(())
}

/// Whether another transaction holds the control row against a share lock.
async fn control_locked(pool: &PgPool) -> TestResult<bool> {
    match sqlx::query(sql!(
        "SELECT 1 FROM firewall_rules_control FOR SHARE NOWAIT"
    ))
    .execute(pool)
    .await
    {
        Ok(_) => Ok(false),
        Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("55P03") => Ok(true),
        Err(error) => Err(error.into()),
    }
}

/// Break the invariant that the control row exists.
async fn delete_control(pool: &PgPool) -> TestResult {
    sqlx::query(sql!("DELETE FROM firewall_rules_control"))
        .execute(pool)
        .await?;
    Ok(())
}

/// Drives a first push, then one against the revision it adopted. Catches a
/// completion that doesn't adopt, adopts another revision or reports another
/// previous default; leaves the header unfinished, writes it twice or
/// attributes it to an operator; writes an item or delivery state; or
/// completes a completed rollout again.
#[tokio::test(flavor = "current_thread")]
async fn completion_adopts_the_revision_and_finishes_the_rollout() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let mut previous = AdoptedRevision::NoRevision;
    for _ in 0..2 {
        let (rollout, _) = rollout_with(&db.pool, "rolling", &[Fate::Done]).await?;
        let revision = RevisionId(revision_of(&db.pool, rollout).await?);
        assert!(all_targets_done(&db.pool, rollout, None, None).await?);
        updated_by_operator(&db.pool, rollout).await?;
        let (_, delivery) = snapshot(&db.pool).await?;
        let (.., generation, _) = header(&db.pool, rollout).await?;

        assert_eq!(
            completion(&db.pool, rollout).await?,
            Completion::Completed {
                revision,
                previous,
                skipped_offline: 0,
                skipped_dormant: 0,
            }
        );
        assert_eq!(
            header(&db.pool, rollout).await?,
            ("completed".to_owned(), None, true, generation + 1, None)
        );
        assert_eq!(snapshot(&db.pool).await?.1, delivery);
        assert_eq!(unfinished_rollout(&db.pool).await?, None);
        assert_eq!(adopted(&db.pool).await?, Some(revision));
        assert_eq!(skipped(&db.pool, rollout).await?, 0);

        let completed = snapshot(&db.pool).await?;
        assert_eq!(
            completion(&db.pool, rollout).await?,
            Completion::NotComplete
        );
        assert_eq!(snapshot(&db.pool).await?, completed);
        previous = AdoptedRevision::Revision(revision);
        // Not a live worker, so the next completion moves nothing.
        sqlx::query(sql!("UPDATE nodes SET state = 'deleted'"))
            .execute(&db.pool)
            .await?;
    }
    Ok(())
}

/// Delete `node`'s registration; its snapshot and trigger go with it.
async fn deregister(pool: &PgPool, node: NodeId) -> TestResult {
    sqlx::query(sql!("DELETE FROM nodes WHERE id = $1"))
        .bind(node)
        .execute(pool)
        .await?;
    Ok(())
}

/// `node`'s item in `rollout`: its phase, last error and whether it's issued.
async fn item(
    pool: &PgPool,
    rollout: RolloutId,
    node: NodeId,
) -> TestResult<(String, Option<String>, bool)> {
    Ok(sqlx::query_as(sql!(
        "SELECT phase, last_error, issued_at IS NOT NULL
         FROM firewall_rules_rollout_items
         WHERE rollout_id = $1 AND node_id = $2"
    ))
    .bind(rollout)
    .bind(node)
    .fetch_one(pool)
    .await?)
}

/// The targets `rollout`'s status read reports completion skipped.
async fn skipped(pool: &PgPool, rollout: RolloutId) -> TestResult<u64> {
    Ok(read_rollout(pool, rollout)
        .await?
        .ok_or("no rollout")?
        .skipped())
}

/// What happens to the last target's node before completion runs.
#[derive(Clone, Copy, Debug)]
enum Node {
    Registered,
    Draining,
    Drained,
    /// A v1 drain's terminating, which never fences.
    Terminating,
    /// A v2 drain's terminating, before its fence.
    Unfenced,
    /// A v2 drain's terminating, its instance fenced.
    Fenced,
    /// Fenced, then let go once its instance terminated: the row stays.
    LetGo,
    /// Drained, then its drain cancelled.
    Undrained,
    Deleted,
    /// Deleted, then registered again under its ID, not yet polled.
    Returned,
}

impl Node {
    async fn apply(self, pool: &PgPool, node: NodeId) -> TestResult {
        match self {
            Self::Registered => {}
            Self::Draining => drain(pool, node, Some("draining")).await?,
            Self::Drained => drain(pool, node, Some("drained")).await?,
            Self::Terminating => drain(pool, node, Some("terminating")).await?,
            Self::Unfenced => drain_v2(pool, node, "terminating", false).await?,
            Self::Fenced => drain_v2(pool, node, "terminating", true).await?,
            Self::LetGo => {
                drain_v2(pool, node, "terminating", true).await?;
                let_go(pool, node).await?;
            }
            Self::Undrained => {
                drain(pool, node, Some("drained")).await?;
                drain(pool, node, None).await?;
            }
            Self::Deleted => deregister(pool, node).await?,
            Self::Returned => {
                deregister(pool, node).await?;
                insert_ready_worker_node(pool, node).await?;
            }
        }
        Ok(())
    }
}

/// Catches the regression where a pending target whose node is removed
/// (deregistered, or its instance fenced by a v2 drain), issued or not, holds the rollout
/// open until an abort, as a target issued to a node its drain had already
/// terminated did; a completion that leaves the skipped target no reason or
/// the wrong one, or rewrites the done one; a status read that doesn't count
/// it as skipped once completed, or counts it before; a skipped target that
/// returns and whose Fetch keeps it on the previous default; a fenced one
/// never issued that completion leaves on the previous default or another
/// revision (as an aborted first push leaves its nodes), or unwoken; and an issued one
/// moved again, or not woken while its trigger was held at issuance, which
/// leaves its delivery unasked once no check follows.
#[tokio::test(flavor = "current_thread")]
async fn completion_skips_pending_targets_on_removed_nodes() -> TestResult {
    use crate::complete::{SKIPPED_REMOVED, SKIPPED_UNREGISTERED};
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    adopt(&db.pool, 1, "[]").await?;
    // Whether an unissued target starts on a revision other than the
    // previous default.
    let rows = [
        (Fate::Unissued, Node::Deleted, SKIPPED_UNREGISTERED, false),
        (Fate::Issued, Node::Deleted, SKIPPED_UNREGISTERED, false),
        (Fate::Unissued, Node::Fenced, SKIPPED_REMOVED, false),
        (Fate::Unissued, Node::Fenced, SKIPPED_REMOVED, true),
        (Fate::Issued, Node::Fenced, SKIPPED_REMOVED, false),
    ];
    for (row, (fate, node, reason, other)) in rows.into_iter().enumerate() {
        let previous = adopted(&db.pool).await?.ok_or("nothing adopted")?;
        let (rollout, leased) = rollout_with(&db.pool, "rolling", &[Fate::Done, fate]).await?;
        let (done, skipped_node) = (leased[0].node_id, leased[1].node_id);
        let issued = matches!(fate, Fate::Issued);
        if other {
            assign(&db.pool, skipped_node, 1).await?;
        } else if !issued {
            sqlx::query(sql!(
                "INSERT INTO firewall_rules_node_assignments
                     (node_id, assignment_generation, revision_id)
                 VALUES ($1, 1, $2)"
            ))
            .bind(skipped_node)
            .bind(previous)
            .execute(&db.pool)
            .await?;
        }
        node.apply(&db.pool, skipped_node).await?;
        if issued {
            // Held, so its issuance's wakeup asked nothing.
            sqlx::query(sql!(
                "UPDATE node_reconcile_triggers
                 SET attempts = 1, reasons = '{}', next_attempt_at = now() + interval '1 hour'
                 WHERE node_id = $1"
            ))
            .bind(skipped_node)
            .execute(&db.pool)
            .await?;
        }
        let assigned = moved(&db.pool, skipped_node).await?;
        let revision = RevisionId(revision_of(&db.pool, rollout).await?);
        let proven = item(&db.pool, rollout, done).await?;
        assert_eq!(skipped(&db.pool, rollout).await?, 0, "{fate:?} {node:?}");

        assert!(
            all_targets_done(&db.pool, rollout, None, None).await?,
            "{fate:?} {node:?}"
        );
        assert_eq!(
            completion(&db.pool, rollout).await?,
            Completion::Completed {
                revision,
                previous: AdoptedRevision::Revision(previous),
                skipped_offline: 0,
                skipped_dormant: 0,
            },
            "{fate:?} {node:?}"
        );
        assert_eq!(adopted(&db.pool).await?, Some(revision));
        assert_eq!(item(&db.pool, rollout, done).await?, proven);
        assert_eq!(
            item(&db.pool, rollout, skipped_node).await?,
            ("pending".to_owned(), Some(reason.to_owned()), issued),
            "{fate:?} {node:?}"
        );
        assert_eq!(skipped(&db.pool, rollout).await?, 1, "{fate:?} {node:?}");
        let after = moved(&db.pool, skipped_node).await?;
        match (fate, node) {
            (_, Node::Deleted) => assert_eq!(after, assigned, "{fate:?} {node:?}"),
            (Fate::Unissued, _) => assert!(
                matches!(after, (Some((2, r)), Some(_)) if r == revision.0),
                "{fate:?} {node:?} {after:?}"
            ),
            _ => {
                assert_eq!(after.0, assigned.0, "{fate:?} {node:?}");
                let revived = sqlx::query_scalar::<_, bool>(sql!(
                    "SELECT attempts = 0 AND next_attempt_at <= now()
                            AND 'firewall_rules_changed' = ANY(reasons::text[])
                     FROM node_reconcile_triggers WHERE node_id = $1"
                ))
                .bind(skipped_node)
                .fetch_one(&db.pool)
                .await?;
                assert!(revived, "{fate:?} {node:?}");
            }
        }

        if row == 0 {
            insert_ready_worker_node(&db.pool, skipped_node).await?;
            assert!(assign_default(&Db::from(db.pool.clone()), skipped_node).await?);
            assert!(
                matches!(moved(&db.pool, skipped_node).await?, (Some((2, r)), _) if r == revision.0)
            );
            // Its return proves nothing it applied.
            assert_eq!(skipped(&db.pool, rollout).await?, 1);
        }
    }
    Ok(())
}

/// Catches a removed predicate read once, at issuance or at the first
/// completion attempt: a target issued while its node terminates unfenced
/// holds completion, and is skipped once a v2 drain fences its instance.
#[tokio::test(flavor = "current_thread")]
async fn an_unfenced_terminating_target_is_skipped_once_fenced() -> TestResult {
    use crate::complete::SKIPPED_REMOVED;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let (rollout, leased) = rollout_with(&db.pool, "rolling", &[Fate::Done, Fate::Issued]).await?;
    let node = leased[1].node_id;
    Node::Unfenced.apply(&db.pool, node).await?;
    assert!(!all_targets_done(&db.pool, rollout, None, None).await?);
    assert_eq!(
        completion(&db.pool, rollout).await?,
        Completion::NotComplete
    );

    Node::Fenced.apply(&db.pool, node).await?;
    assert!(all_targets_done(&db.pool, rollout, None, None).await?);
    assert!(matches!(
        completion(&db.pool, rollout).await?,
        Completion::Completed { .. }
    ));
    assert_eq!(
        item(&db.pool, rollout, node).await?,
        ("pending".to_owned(), Some(SKIPPED_REMOVED.to_owned()), true)
    );
    Ok(())
}

/// Catches a completion with a target open, or failed (there's no failure
/// budget), with no targets (an empty set drains), or of a canary with its
/// target done; one that skips a removed node's in-flight or failed target,
/// or the target of a node that can still return to service (draining,
/// drained, terminating under v1, or under v2 before its fence), completes
/// with no done target, or still skips a node registered again, let go with
/// its row kept, or whose drain was cancelled; a refusal that writes anything; an aborted rollout's unissued
/// targets counted as skipped; and a missing control row taken for no
/// default.
#[tokio::test(flavor = "current_thread")]
async fn an_unproven_rollout_completes_nothing() -> TestResult {
    use Fate::{Done, Failed, InFlight, Issued, Unissued};
    use Node::{
        Deleted, Drained, Draining, Fenced, LetGo, Registered, Returned, Terminating, Undrained,
        Unfenced,
    };
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // Whether every saved target is done: a canary's are, but it waits.
    let rows: [(&str, &[Fate], Node, bool); 21] = [
        ("rolling", &[Done, Issued], Registered, false),
        ("rolling", &[Done, InFlight], Registered, false),
        ("rolling", &[Done, Failed], Registered, false),
        ("rolling", &[], Registered, false),
        ("canary", &[Done], Registered, true),
        ("rolling", &[Done, Issued], Draining, false),
        ("rolling", &[Done, Unissued], Undrained, false),
        ("rolling", &[Done, Issued], Drained, false),
        ("rolling", &[Done, Unissued], Drained, false),
        ("rolling", &[Done, Issued], Terminating, false),
        ("rolling", &[Done, Unissued], Terminating, false),
        ("rolling", &[Done, Issued], Unfenced, false),
        ("rolling", &[Done, Unissued], Unfenced, false),
        ("rolling", &[Done, Issued], LetGo, false),
        ("rolling", &[Done, Unissued], LetGo, false),
        ("rolling", &[Done, InFlight], Fenced, false),
        ("rolling", &[Done, Failed], Fenced, false),
        ("rolling", &[Done, InFlight], Deleted, false),
        ("rolling", &[Done, Failed], Deleted, false),
        ("rolling", &[Unissued], Deleted, false),
        ("rolling", &[Done, Unissued], Returned, false),
    ];
    for (phase, fates, node, done) in rows {
        let (rollout, leased) = rollout_with(&db.pool, phase, fates).await?;
        if let Some(last) = leased.last() {
            node.apply(&db.pool, last.node_id).await?;
        }
        assert_eq!(
            all_targets_done(&db.pool, rollout, None, None).await?,
            done,
            "{phase} {fates:?} {node:?}"
        );
        let before = snapshot(&db.pool).await?;
        assert_eq!(
            completion(&db.pool, rollout).await?,
            Completion::NotComplete,
            "{phase} {fates:?} {node:?}"
        );
        assert_eq!(
            snapshot(&db.pool).await?,
            before,
            "{phase} {fates:?} {node:?}"
        );
        // Frees the slot for the next row.
        set_phase(&db.pool, rollout, "aborted").await?;
        assert_eq!(skipped(&db.pool, rollout).await?, 0, "{fates:?} {node:?}");
    }

    let (rollout, _) = rollout_with(&db.pool, "rolling", &[Done]).await?;
    delete_control(&db.pool).await?;
    let missing = completion(&db.pool, rollout).await;
    assert!(
        matches!(missing, Err(StoredStateError::MissingControlRow)),
        "{missing:?}"
    );
    Ok(())
}

/// Catches a completion that doesn't lock the control row, locks it after the
/// rollout row, or doesn't recheck the phase under the rollout row's lock, so
/// it completes a rollout paused while it waited.
#[tokio::test(flavor = "current_thread")]
async fn completion_locks_control_then_the_header_and_rechecks_the_phase() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    // Completable but for the pause.
    let (rollout, _) = rollout_with(&db.pool, "rolling", &[Fate::Done]).await?;

    let mut pausing = hold_header(&Db::from(db.pool.clone()), rollout).await?;
    let completing = spawn_completion(&db.pool, rollout);
    wait_for_lock_waiters(&db.pool, 1).await?;
    assert!(control_locked(&db.pool).await?);
    set_phase(&mut pausing, rollout, "paused").await?;
    pausing.commit().await?;
    assert_eq!(completing.await??, Completion::NotComplete);
    assert_eq!(
        unfinished_rollout(&db.pool).await?,
        Some((rollout, HeaderPhase::Paused))
    );
    assert_eq!(adopted(&db.pool).await?, None);
    Ok(())
}

/// Catches a completion that reads the items from a snapshot taken before it
/// waited for the rollout row, which misses the last check's done.
#[tokio::test(flavor = "current_thread")]
async fn completion_after_the_last_check_sees_it_done() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(5).await? else {
        return Ok(());
    };
    let (rollout, leased) = rollout_with(&db.pool, "rolling", &[Fate::InFlight]).await?;
    let target = &leased[0];
    let question = opened(&db.pool, target).await?;
    answer(
        &db.pool,
        rollout,
        target.node_id,
        question,
        Census::Complete,
        &PROOF,
    )
    .await?;
    let revision = RevisionId(revision_of(&db.pool, rollout).await?);

    // The check queues on the rollout row first, then completion behind it.
    let holder = hold_header(&Db::from(db.pool.clone()), rollout).await?;
    let checking = spawn_check(&db.pool, target);
    wait_for_lock_waiters(&db.pool, 1).await?;
    let completing = spawn_completion(&db.pool, rollout);
    wait_for_lock_waiters(&db.pool, 2).await?;
    holder.commit().await?;
    let check = checking.await??;
    assert!(matches!(check, Check::Done { .. }), "{check:?}");
    assert_eq!(
        completing.await??,
        Completion::Completed {
            revision,
            previous: AdoptedRevision::NoRevision,
            skipped_offline: 0,
            skipped_dormant: 0,
        }
    );
    Ok(())
}

/// Catches a completion that leaves another live worker unassigned or on the
/// previous default, moves it at the same generation or unwoken, or commits
/// on a short wake; one that moves or wakes a worker already on a re-rolled
/// default, another revision or a node that isn't a live worker; and a save
/// that overwrites a target.
#[tokio::test(flavor = "current_thread")]
async fn completion_moves_every_other_live_worker_to_the_new_default() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // The first adoption: nothing is saved anywhere but the target.
    let (first, _) = rollout_with(pool, "rolling", &[Fate::Done]).await?;
    let r1 = revision_of(pool, first).await?;
    let nodes = online_nodes(pool, 4).await?;
    let [joined, cluster, deleted, direct] = nodes[..] else {
        panic!("{nodes:?}");
    };
    for (node, statement) in [
        (
            cluster,
            sql!("UPDATE nodes SET role = 'cluster' WHERE id = $1"),
        ),
        (
            deleted,
            sql!("UPDATE nodes SET state = 'deleted' WHERE id = $1"),
        ),
    ] {
        sqlx::query(statement).bind(node).execute(pool).await?;
    }
    sqlx::query(sql!("UPDATE nodes SET managed_by = $2 WHERE id = $1"))
        .bind(direct)
        .bind(SubstrateKind::Space)
        .execute(pool)
        .await?;
    let target = sqlx::query_scalar::<_, NodeId>(sql!(
        "SELECT node_id FROM firewall_rules_rollout_items WHERE rollout_id = $1"
    ))
    .bind(first)
    .fetch_one(pool)
    .await?;
    let before = snapshot(pool).await?;
    let failed = completion_with(pool, first, &mut Queue::Reports(0)).await;
    assert!(
        matches!(failed, Err(StoredStateError::Database(_))),
        "{failed:?}"
    );
    assert_eq!(snapshot(pool).await?, before);
    assert_eq!(
        completion(pool, first).await?,
        Completion::Completed {
            revision: RevisionId(r1),
            previous: AdoptedRevision::NoRevision,
            skipped_offline: 0,
            skipped_dormant: 0,
        }
    );
    assert!(matches!(moved(pool, joined).await?, (Some((1, r)), Some(_)) if r == r1));
    for node in [cluster, deleted, direct] {
        assert_eq!(moved(pool, node).await?, (None, None), "{node}");
    }

    // The second: each worker on the first default moves, however it got
    // there; one on another revision stays.
    let fetched = online_nodes(pool, 1).await?[0];
    assert!(assign_default(&Db::from(pool.clone()), fetched).await?);
    let other = online_nodes(pool, 1).await?[0];
    assign(pool, other, 3).await?;
    let (second, leased) = rollout_with(pool, "rolling", &[Fate::Done]).await?;
    let r2 = revision_of(pool, second).await?;
    let issued = moved(pool, leased[0].node_id).await?;
    assert!(assign_default(&Db::from(pool.clone()), leased[0].node_id).await?);
    assert_eq!(moved(pool, leased[0].node_id).await?, issued);
    let mut before = Vec::new();
    for node in [joined, target, fetched, other] {
        before.push((node, moved(pool, node).await?));
    }
    assert_eq!(
        completion(pool, second).await?,
        Completion::Completed {
            revision: RevisionId(r2),
            previous: AdoptedRevision::Revision(RevisionId(r1)),
            skipped_offline: 0,
            skipped_dormant: 0,
        }
    );
    for (node, (assignment, trigger)) in before {
        let after = moved(pool, node).await?;
        match assignment {
            Some((generation, revision)) if revision == r1 => {
                assert_eq!(after.0, Some((generation + 1, r2)), "{node}");
                assert_ne!(after.1, trigger, "{node} wasn't woken");
            }
            _ => assert_eq!(after, (assignment, trigger), "{node}"),
        }
    }

    // A rollback re-rolling the adopted default: its target and a worker that
    // fetched it are already on it, and stay unbumped and unwoken.
    let (third, leased) = rollout_with(pool, "rolling", &[Fate::Done]).await?;
    let r3 = revision_of(pool, third).await?;
    sqlx::query(sql!(
        "UPDATE firewall_rules_control SET enrollment_default_revision_id = $1"
    ))
    .bind(r3)
    .execute(pool)
    .await?;
    let on_it = online_nodes(pool, 1).await?[0];
    assert!(assign_default(&Db::from(pool.clone()), on_it).await?);
    let unassigned = online_nodes(pool, 1).await?[0];
    let mut before = Vec::new();
    for node in [leased[0].node_id, on_it] {
        before.push((node, moved(pool, node).await?));
    }
    assert!(matches!(
        completion(pool, third).await?,
        Completion::Completed { .. }
    ));
    for (node, assignment) in before {
        assert_eq!(moved(pool, node).await?, assignment, "{node}");
    }
    assert!(matches!(moved(pool, unassigned).await?, (Some((1, r)), Some(_)) if r == r3));
    Ok(())
}

/// Catches a Fetch's save that reads the default before the control lock or
/// without it: a worker that registers while completion commits, too late
/// for completion to see, would keep the old default.
#[tokio::test(flavor = "current_thread")]
async fn a_save_waiting_on_completion_takes_the_new_default() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(5).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    adopt(pool, 1, "[]").await?;
    let (rollout, _) = rollout_with(pool, "rolling", &[Fate::Done]).await?;
    let revision = revision_of(pool, rollout).await?;
    // Something to wake, so the completion pauses in its wakeup.
    online_nodes(pool, 1).await?;
    let barrier = Arc::new(Barrier::new(2));
    let mut paused = Paused(barrier.clone());
    let completing = {
        let pool = pool.clone();
        tokio::spawn(async move { completion_with(&pool, rollout, &mut paused).await })
    };
    tokio::time::timeout(Duration::from_secs(10), barrier.wait()).await?;
    let joined = online_nodes(pool, 1).await?[0];
    let saving = {
        let db = Db::from(pool.clone());
        tokio::spawn(async move { assign_default(&db, joined).await })
    };
    wait_for_lock_waiters(pool, 1).await?;
    barrier.wait().await;
    assert!(matches!(completing.await??, Completion::Completed { .. }));
    assert!(saving.await??);
    assert_eq!(moved(pool, joined).await?.0, Some((1, revision)));
    Ok(())
}

/// The cutoff the offline-skip tests pass.
const CUTOFF: Duration = Duration::from_secs(600);

/// Whether completion's unlocked read and completion itself, both with
/// `cutoff`, agree that `rollout` completes; its offline skips if it did.
async fn completes_with(
    pool: &PgPool,
    rollout: RolloutId,
    cutoff: Option<Duration>,
) -> TestResult<Option<u64>> {
    Ok(completes_seeing(pool, rollout, cutoff, None)
        .await?
        .map(|(offline, _)| offline))
}

/// Make `node` unreachable, its status stale for `secs` seconds.
async fn offline_for(pool: &PgPool, node: NodeId, secs: f64) -> TestResult {
    set_status(pool, node, false, -secs).await
}

/// How a target's node looks offline in [`offline_targets`].
#[derive(Clone, Copy, Debug)]
enum Offline {
    /// Its status went stale this many seconds ago.
    StaleFor(f64),
    /// It never published a status and registered this many seconds ago.
    NeverPublished(f64),
    /// It reports itself unreachable, with a status fresh for another
    /// minute, and registered long ago.
    UnreachableFresh,
}

impl Offline {
    async fn apply(self, pool: &PgPool, node: NodeId) -> TestResult {
        let registered_secs = match self {
            Self::StaleFor(secs) => return offline_for(pool, node, secs).await,
            Self::NeverPublished(secs) => {
                sqlx::query(sql!("DELETE FROM node_status_snapshots WHERE node_id = $1"))
                    .bind(node)
                    .execute(pool)
                    .await?;
                secs
            }
            Self::UnreachableFresh => {
                set_status(pool, node, false, 60.0).await?;
                86_400.0
            }
        };
        sqlx::query(sql!(
            "UPDATE nodes SET created_at = now() - make_interval(secs => $2) WHERE id = $1"
        ))
        .bind(node)
        .bind(registered_secs)
        .execute(pool)
        .await?;
        Ok(())
    }
}

/// Catches the regression where a registered, unfenced node that stays
/// offline holds a rolling rollout's completion until an operator aborts;
/// a skip with skipping off, short of the cutoff, from the wrong start (a
/// status that's fresh, or a registration that's recent), or of a target
/// already issued, which went dark after it was issued the revision; a
/// completion's unlocked read that disagrees with it; and a skipped target
/// left without its reason, unmoved, unwoken or not counted as skipped.
#[tokio::test(flavor = "current_thread")]
async fn completion_skips_unissued_targets_offline_past_the_cutoff() -> TestResult {
    use crate::complete::SKIPPED_OFFLINE;
    let cases = [
        (Fate::Unissued, Offline::StaleFor(700.0), true),
        (Fate::Unissued, Offline::StaleFor(500.0), false),
        (Fate::Unissued, Offline::NeverPublished(700.0), true),
        (Fate::Unissued, Offline::NeverPublished(500.0), false),
        (Fate::Unissued, Offline::UnreachableFresh, false),
        (Fate::Issued, Offline::StaleFor(700.0), false),
        (Fate::Issued, Offline::NeverPublished(700.0), false),
    ];
    for (fate, offline, skips) in cases {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let previous = adopt(&db.pool, 1, "[]").await?;
        let (rollout, leased) = rollout_with(&db.pool, "rolling", &[Fate::Done, fate]).await?;
        let node = leased[1].node_id;
        if matches!(fate, Fate::Unissued) {
            sqlx::query(sql!(
                "INSERT INTO firewall_rules_node_assignments
                     (node_id, assignment_generation, revision_id)
                 VALUES ($1, 1, $2)"
            ))
            .bind(node)
            .bind(previous)
            .execute(&db.pool)
            .await?;
        }
        offline.apply(&db.pool, node).await?;
        let revision = revision_of(&db.pool, rollout).await?;
        let before = item(&db.pool, rollout, node).await?;

        assert_eq!(
            completes_with(&db.pool, rollout, None).await?,
            None,
            "{fate:?} {offline:?}"
        );
        let completed = completes_with(&db.pool, rollout, Some(CUTOFF)).await?;
        if !skips {
            assert_eq!(completed, None, "{fate:?} {offline:?}");
            assert_eq!(item(&db.pool, rollout, node).await?, before);
            assert_eq!(adopted(&db.pool).await?, Some(previous));
            continue;
        }
        assert_eq!(completed, Some(1), "{fate:?} {offline:?}");
        assert_eq!(adopted(&db.pool).await?, Some(RevisionId(revision)));
        assert_eq!(
            item(&db.pool, rollout, node).await?,
            (
                "pending".to_owned(),
                Some(SKIPPED_OFFLINE.to_owned()),
                false
            ),
            "{fate:?} {offline:?}"
        );
        assert_eq!(skipped(&db.pool, rollout).await?, 1, "{fate:?} {offline:?}");
        assert!(
            matches!(moved(&db.pool, node).await?, (Some((2, r)), Some(_)) if r == revision),
            "{fate:?} {offline:?}"
        );
    }
    Ok(())
}

/// Catches a skipped target labelled, and counted, as skipped offline when
/// only removal could have skipped it (skipping off, or the target issued)
/// and its fence cleared between completion's read of the targets and its
/// labelling, as a new instance registering under the node's ID clears it.
#[tokio::test(flavor = "current_thread")]
async fn a_fence_cleared_mid_completion_is_never_an_offline_skip() -> TestResult {
    use crate::complete::SKIPPED_REMOVED;
    for (fate, cutoff) in [(Fate::Issued, Some(CUTOFF)), (Fate::Unissued, None)] {
        let Some(db) = try_pg_test_db().await? else {
            return Ok(());
        };
        adopt(&db.pool, 1, "[]").await?;
        let (rollout, leased) = rollout_with(&db.pool, "rolling", &[Fate::Done, fate]).await?;
        let node = leased[1].node_id;
        offline_for(&db.pool, node, 700.0).await?;
        Node::Fenced.apply(&db.pool, node).await?;
        // Let the fence go once completion writes its header, after it has
        // judged and labelled the targets: judging them again would find the
        // node unfenced.
        for statement in [
            sql!(
                "CREATE FUNCTION let_fences_go() RETURNS trigger LANGUAGE plpgsql AS $$
                 BEGIN
                     UPDATE nodes
                     SET drain_phase = NULL, drain_engine = NULL, drain_status = NULL
                     WHERE (drain_status->>'terminate_instance') IS NOT NULL;
                     RETURN NULL;
                 END $$"
            ),
            sql!(
                "CREATE TRIGGER let_fences_go AFTER UPDATE ON firewall_rules_rollouts
                     FOR EACH ROW WHEN (NEW.phase = 'completed')
                     EXECUTE FUNCTION let_fences_go()"
            ),
        ] {
            sqlx::query(statement).execute(&db.pool).await?;
        }

        assert_eq!(
            completes_with(&db.pool, rollout, cutoff).await?,
            Some(0),
            "{fate:?} {cutoff:?}"
        );
        assert_eq!(
            item(&db.pool, rollout, node).await?.1.as_deref(),
            Some(SKIPPED_REMOVED),
            "{fate:?} {cutoff:?}"
        );
        let let_go = sqlx::query_scalar::<_, bool>(sql!(
            "SELECT drain_status IS NULL FROM nodes WHERE id = $1"
        ))
        .bind(node)
        .fetch_one(&db.pool)
        .await?;
        assert!(let_go, "the trigger let the fence go");
    }
    Ok(())
}

/// Catches a budget that lets more than a tenth of the targets be skipped as
/// offline, counts a removed node's skip against it, or skips some of them
/// when it holds; and reasons mixed up between an offline, a fenced and a
/// deregistered node.
#[tokio::test(flavor = "current_thread")]
async fn the_budget_holds_every_offline_skip_past_a_tenth() -> TestResult {
    use crate::complete::{SKIPPED_OFFLINE, SKIPPED_REMOVED, SKIPPED_UNREGISTERED};
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    adopt(&db.pool, 1, "[]").await?;
    let mut fates = [Fate::Done; 10];
    fates[7..].fill(Fate::Unissued);
    let (rollout, leased) = rollout_with(&db.pool, "rolling", &fates).await?;
    let (fenced, deleted, offline) = (leased[7].node_id, leased[8].node_id, leased[9].node_id);
    for node in [fenced, deleted, offline] {
        offline_for(&db.pool, node, 700.0).await?;
    }
    // Three of ten is past a tenth: none is skipped.
    assert_eq!(completes_with(&db.pool, rollout, Some(CUTOFF)).await?, None);
    Node::Fenced.apply(&db.pool, fenced).await?;
    // Two still are.
    assert_eq!(completes_with(&db.pool, rollout, Some(CUTOFF)).await?, None);

    Node::Deleted.apply(&db.pool, deleted).await?;
    assert_eq!(
        completes_with(&db.pool, rollout, Some(CUTOFF)).await?,
        Some(1)
    );
    for (node, reason) in [
        (fenced, SKIPPED_REMOVED),
        (deleted, SKIPPED_UNREGISTERED),
        (offline, SKIPPED_OFFLINE),
    ] {
        assert_eq!(
            item(&db.pool, rollout, node).await?,
            ("pending".to_owned(), Some(reason.to_owned()), false),
            "{reason}"
        );
    }
    assert_eq!(skipped(&db.pool, rollout).await?, 3);
    Ok(())
}

/// Catches an outage floor that lets completion skip offline targets while
/// fewer than half the rollout's registered, unfenced targets are online, as
/// in a status outage, or that refuses at exactly half; and one that leaves
/// done targets' nodes out of the count.
#[tokio::test(flavor = "current_thread")]
async fn an_apparent_outage_holds_every_offline_skip() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    adopt(&db.pool, 1, "[]").await?;
    let mut fates = [Fate::Done; 6];
    fates[5] = Fate::Unissued;
    let (rollout, leased) = rollout_with(&db.pool, "rolling", &fates).await?;
    offline_for(&db.pool, leased[5].node_id, 700.0).await?;
    // Done targets' nodes gone dark too, short of the cutoff: two of six
    // online, a third.
    for target in &leased[..3] {
        offline_for(&db.pool, target.node_id, 10.0).await?;
    }
    assert_eq!(completes_with(&db.pool, rollout, Some(CUTOFF)).await?, None);

    // Three of six: exactly half.
    set_status(&db.pool, leased[2].node_id, true, 60.0).await?;
    assert_eq!(
        completes_with(&db.pool, rollout, Some(CUTOFF)).await?,
        Some(1)
    );
    Ok(())
}

/// The live Node names of every node but `gone`, and one that's no target,
/// as the controller's Node cache lists them.
async fn live_but(pool: &PgPool, gone: &[NodeId]) -> TestResult<Vec<String>> {
    let mut names = sqlx::query_scalar::<_, String>(sql!(
        "SELECT k8s_node_name FROM node_k8s WHERE NOT node_id = ANY($1)"
    ))
    .bind(gone)
    .fetch_all(pool)
    .await?;
    names.push("ip-not-a-target".to_owned());
    Ok(names)
}

/// Backdate `rollout`'s start by `secs` seconds.
async fn started_ago(pool: &PgPool, rollout: RolloutId, secs: f64) -> TestResult {
    sqlx::query(sql!(
        "UPDATE firewall_rules_rollouts
         SET created_at = now() - make_interval(secs => $2)
         WHERE id = $1"
    ))
    .bind(rollout)
    .bind(secs)
    .execute(pool)
    .await?;
    Ok(())
}

/// What completion did with `live` and `cutoff`: its offline and dormant
/// skips, `None` if it didn't complete. Its unlocked read agrees.
async fn completes_seeing(
    pool: &PgPool,
    rollout: RolloutId,
    cutoff: Option<Duration>,
    live: Option<&[String]>,
) -> TestResult<Option<(u64, u64)>> {
    let ready = all_targets_done(pool, rollout, cutoff, live).await?;
    let mut conn = pool.acquire().await.map_err(DbError::from)?;
    let completion = complete_rollout(&mut conn, rollout, cutoff, live, &mut Queue::Wake).await?;
    let skips = match completion {
        Completion::Completed {
            skipped_offline,
            skipped_dormant,
            ..
        } => Some((skipped_offline, skipped_dormant)),
        Completion::NotComplete => None,
    };
    assert_eq!(ready, skips.is_some(), "{completion:?}");
    Ok(skips)
}

/// A month, far past the cutoff.
const LONG_GONE: f64 = 30.0 * 86_400.0;

/// Catches the regression where registrations of workers gone before the
/// rollout started, their Nodes deleted since, hold completion once they
/// outnumber the offline budget and the outage floor, as a cluster's replaced
/// workers' do; a dormant skip without its reason, count, move or wake; and
/// one with skipping off or the Node list unknown or empty.
#[tokio::test(flavor = "current_thread")]
async fn targets_gone_before_the_start_do_not_hold_completion() -> TestResult {
    use crate::complete::SKIPPED_DORMANT;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    adopt(pool, 1, "[]").await?;
    let mut fates = [Fate::Done; 10];
    fates[4..].fill(Fate::Unissued);
    let (rollout, leased) = rollout_with(pool, "rolling", &fates).await?;
    let gone: Vec<NodeId> = leased[4..].iter().map(|target| target.node_id).collect();
    for &node in &gone[1..] {
        offline_for(pool, node, LONG_GONE).await?;
    }
    // One that never published, registered long ago.
    Offline::NeverPublished(LONG_GONE)
        .apply(pool, gone[0])
        .await?;
    let live = live_but(pool, &gone).await?;
    for (cutoff, live) in [
        (None, Some(&live[..])),
        (Some(CUTOFF), None),
        (Some(CUTOFF), Some(&[][..])),
    ] {
        assert_eq!(
            completes_seeing(pool, rollout, cutoff, live).await?,
            None,
            "{cutoff:?} {live:?}"
        );
    }
    let revision = revision_of(pool, rollout).await?;
    assert_eq!(
        completes_seeing(pool, rollout, Some(CUTOFF), Some(&live)).await?,
        Some((0, 6))
    );
    assert_eq!(skipped(pool, rollout).await?, 6);
    for &node in &gone {
        assert_eq!(
            item(pool, rollout, node).await?,
            (
                "pending".to_owned(),
                Some(SKIPPED_DORMANT.to_owned()),
                false
            )
        );
        assert!(matches!(
            moved(pool, node).await?,
            (Some((_, r)), Some(_)) if r == revision
        ));
    }
    Ok(())
}

/// How a long-offline target's node escapes dormancy.
#[derive(Clone, Copy, Debug)]
enum NotDormant {
    /// Its Node is still listed, as under a partition or a status outage, or
    /// as a new instance reusing the name.
    Listed,
    /// It went offline after the rollout started.
    WentDarkAfterTheStart,
    /// Offline short of the cutoff before the start.
    ShortOfTheCutoff,
    /// Issued: it went dark after it was issued the revision.
    Issued,
    /// Registered through the admin API, never in the Node list.
    Direct,
    /// Kubernetes-managed with no `node_k8s` row, so absence from the list
    /// can't be judged.
    NoNodeName,
}

/// Catches a dormant skip that a real outage can trigger: a long-gone target
/// whose Node is still listed, or one that went offline after the start,
/// short of the cutoff, issued, not Kubernetes-managed or without a
/// `node_k8s` row, each with six of ten targets offline, past the budget and
/// under the floor, so each holds completion.
async fn assert_not_dormant(case: NotDormant) -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    adopt(pool, 1, "[]").await?;
    let mut fates = [Fate::Done; 10];
    let fate = match case {
        NotDormant::Issued => Fate::Issued,
        _ => Fate::Unissued,
    };
    fates[4..].fill(fate);
    let (rollout, leased) = rollout_with(pool, "rolling", &fates).await?;
    let gone: Vec<NodeId> = leased[4..].iter().map(|target| target.node_id).collect();
    let offline = match case {
        NotDormant::WentDarkAfterTheStart => {
            started_ago(pool, rollout, 86_400.0).await?;
            700.0
        }
        NotDormant::ShortOfTheCutoff => 500.0,
        _ => LONG_GONE,
    };
    for &node in &gone {
        offline_for(pool, node, offline).await?;
        if let NotDormant::Direct = case {
            sqlx::query(sql!("UPDATE nodes SET managed_by = $2 WHERE id = $1"))
                .bind(node)
                .bind(SubstrateKind::Space)
                .execute(pool)
                .await?;
        }
    }
    let live = match case {
        NotDormant::Listed => live_but(pool, &[]).await?,
        _ => live_but(pool, &gone).await?,
    };
    if let NotDormant::NoNodeName = case {
        sqlx::query(sql!("DELETE FROM node_k8s WHERE node_id = ANY($1)"))
            .bind(&gone)
            .execute(pool)
            .await?;
    }
    assert_eq!(
        completes_seeing(pool, rollout, Some(CUTOFF), Some(&live)).await?,
        None,
        "{case:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn listed_targets_are_not_dormant() -> TestResult {
    assert_not_dormant(NotDormant::Listed).await
}

#[tokio::test(flavor = "current_thread")]
async fn targets_that_went_dark_after_the_start_are_not_dormant() -> TestResult {
    assert_not_dormant(NotDormant::WentDarkAfterTheStart).await
}

#[tokio::test(flavor = "current_thread")]
async fn targets_offline_short_of_the_cutoff_are_not_dormant() -> TestResult {
    assert_not_dormant(NotDormant::ShortOfTheCutoff).await
}

#[tokio::test(flavor = "current_thread")]
async fn issued_targets_are_not_dormant() -> TestResult {
    assert_not_dormant(NotDormant::Issued).await
}

#[tokio::test(flavor = "current_thread")]
async fn direct_targets_are_not_dormant() -> TestResult {
    assert_not_dormant(NotDormant::Direct).await
}

#[tokio::test(flavor = "current_thread")]
async fn targets_without_a_node_name_are_not_dormant() -> TestResult {
    assert_not_dormant(NotDormant::NoNodeName).await
}

/// Catches guards that count dormant targets, or skip them as anything but
/// dormant: with four dormant, and a fenced one long gone labelled removed,
/// the budget and the floor judge the other five, one offline past the
/// cutoff since the start.
#[tokio::test(flavor = "current_thread")]
async fn the_guards_judge_only_targets_that_arent_dormant() -> TestResult {
    use crate::complete::{SKIPPED_DORMANT, SKIPPED_OFFLINE, SKIPPED_REMOVED};
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    adopt(pool, 1, "[]").await?;
    let mut fates = [Fate::Done; 10];
    fates[4..].fill(Fate::Unissued);
    let (rollout, leased) = rollout_with(pool, "rolling", &fates).await?;
    started_ago(pool, rollout, 86_400.0).await?;
    let nodes: Vec<NodeId> = leased.iter().map(|target| target.node_id).collect();
    for &node in &nodes[4..9] {
        offline_for(pool, node, LONG_GONE).await?;
    }
    Node::Fenced.apply(pool, nodes[8]).await?;
    offline_for(pool, nodes[9], 700.0).await?;
    let live = live_but(pool, &nodes[4..9]).await?;
    // Two of the four done ones dark short of the cutoff: two of five
    // online, under the floor, until one returns.
    for &node in &nodes[..2] {
        offline_for(pool, node, 10.0).await?;
    }
    assert_eq!(
        completes_seeing(pool, rollout, Some(CUTOFF), Some(&live)).await?,
        None
    );
    set_status(pool, nodes[1], true, 60.0).await?;
    assert_eq!(
        completes_seeing(pool, rollout, Some(CUTOFF), Some(&live)).await?,
        Some((1, 4))
    );
    for (node, reason) in [
        (nodes[4], SKIPPED_DORMANT),
        (nodes[8], SKIPPED_REMOVED),
        (nodes[9], SKIPPED_OFFLINE),
    ] {
        assert_eq!(item(pool, rollout, node).await?.1.as_deref(), Some(reason));
    }
    Ok(())
}

/// Catches a completion that trusts an earlier read of its targets: the
/// statement that labels them judges them itself, so a dormant target whose
/// node is back online by then holds completion, with nothing labelled, and
/// one still offline is labelled; and drain's recheck, which holds it first
/// in a full completion.
#[tokio::test(flavor = "current_thread")]
async fn a_dormant_target_back_online_holds_completion() -> TestResult {
    use crate::complete::label_skipped_alone;
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    adopt(pool, 1, "[]").await?;
    let (rollout, leased) = rollout_with(pool, "rolling", &[Fate::Done, Fate::Unissued]).await?;
    let node = leased[1].node_id;
    offline_for(pool, node, LONG_GONE).await?;
    let live = live_but(pool, &[node]).await?;
    let mut conn = pool.acquire().await.map_err(DbError::from)?;
    assert_eq!(
        label_skipped_alone(&mut conn, rollout, Some(CUTOFF), Some(&live)).await?,
        Some((0, 1))
    );
    assert!(all_targets_done(pool, rollout, Some(CUTOFF), Some(&live)).await?);
    set_status(pool, node, true, 60.0).await?;
    assert_eq!(
        label_skipped_alone(&mut conn, rollout, Some(CUTOFF), Some(&live)).await?,
        None
    );
    let before = snapshot(pool).await?;
    assert_eq!(
        complete_rollout(
            &mut conn,
            rollout,
            Some(CUTOFF),
            Some(&live),
            &mut Queue::Wake
        )
        .await?,
        Completion::NotComplete
    );
    assert_eq!(snapshot(pool).await?, before);
    assert_eq!(item(pool, rollout, node).await?.1, None);
    Ok(())
}
