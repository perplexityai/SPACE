//! An operator's pause, resume, promotion and abort, against canaries the
//! check proved done or left unproven.

use pplx_space_accounts::UserId;

use super::*;
use crate::test_support::supersede;

const PROOF: [SlotOutcome; 1] = [SlotOutcome::Verified];

/// The migrations' seeded user, as the operator.
const OPERATOR: Uuid = pplx_space_db_test_fixtures::SEED_USER_ID;

fn at(expected_generation: u64) -> PhaseChange {
    PhaseChange {
        actor: Some(UserId::from_uuid(OPERATOR)),
        expected_generation,
    }
}

/// A canary whose check proved it done on round 1, and its node, beside a
/// saved target it hasn't issued.
async fn done_canary(pool: &PgPool) -> TestResult<(RolloutId, NodeId)> {
    let (rollout, target) = proved_canary(pool).await?;
    assert!(matches!(checked(pool, &target).await?, Check::Done { .. }));
    save_targets(pool, rollout, &online_nodes(pool, 1).await?).await?;
    Ok((rollout, target.node_id))
}

/// A canary in flight whose fresh proof is accepted but not yet checked.
async fn proved_canary(pool: &PgPool) -> TestResult<(RolloutId, LeasedTarget)> {
    let (rollout, target, _) = issued_target(pool, "canary").await?;
    make_checks_due(pool, rollout).await?;
    let question = opened(pool, &target).await?;
    let proof = report(pool, rollout, question, Census::Complete, &PROOF).await?;
    accepted(pool, target.node_id, &proof).await?;
    Ok((rollout, target))
}

/// The header's phase, generation, slot and last writer.
async fn header(
    pool: &PgPool,
    rollout: RolloutId,
) -> TestResult<(String, i64, Option<i16>, Option<Uuid>)> {
    Ok(sqlx::query_as(sql!(
        "SELECT phase, generation, unfinished_slot, updated_by_user_id
         FROM firewall_rules_rollouts WHERE id = $1"
    ))
    .bind(rollout)
    .fetch_one(pool)
    .await?)
}

/// The whole header row, to show a refusal wrote nothing.
async fn header_row(pool: &PgPool, rollout: RolloutId) -> TestResult<String> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT to_jsonb(r)::text FROM firewall_rules_rollouts r WHERE id = $1"
    ))
    .bind(rollout)
    .fetch_one(pool)
    .await?)
}

async fn generation(pool: &PgPool, rollout: RolloutId) -> TestResult<u64> {
    Ok(header(pool, rollout).await?.1.cast_unsigned())
}

async fn pause(pool: &PgPool, rollout: RolloutId, generation: u64) -> PhaseResult {
    pause_rollout(&Db::from(pool.clone()), rollout, &at(generation)).await
}

async fn resume(pool: &PgPool, rollout: RolloutId, generation: u64) -> PhaseResult {
    resume_rollout(&Db::from(pool.clone()), rollout, &at(generation)).await
}

async fn promote(pool: &PgPool, rollout: RolloutId, generation: u64) -> PhaseResult {
    promote_rollout(&Db::from(pool.clone()), rollout, &at(generation)).await
}

async fn abort(pool: &PgPool, rollout: RolloutId, generation: u64) -> PhaseResult {
    abort_with(pool, rollout, generation, Queue::Wake).await
}

async fn abort_with(
    pool: &PgPool,
    rollout: RolloutId,
    generation: u64,
    mut queue: Queue,
) -> PhaseResult {
    abort_rollout(
        &Db::from(pool.clone()),
        rollout,
        &at(generation),
        &mut queue,
    )
    .await
}

type PhaseResult = Result<PhaseChanged, ChangePhaseError>;

fn spawn_promote(
    pool: &PgPool,
    rollout: RolloutId,
    generation: u64,
) -> tokio::task::JoinHandle<PhaseResult> {
    let pool = pool.clone();
    tokio::spawn(async move { promote(&pool, rollout, generation).await })
}

/// The refusal a change answered, with the header it reports.
fn refusal(result: PhaseResult) -> (PhaseRefusal, HeaderPhase, u64) {
    match result {
        Err(ChangePhaseError::Refused {
            refusal,
            phase,
            generation,
        }) => (refusal, phase, generation),
        other => panic!("not a refusal: {other:?}"),
    }
}

fn changed(phase: HeaderPhase, generation: u64) -> PhaseChanged {
    PhaseChanged { phase, generation }
}

/// Catches a resume that promotes a canary whose item is done, or that
/// returns a rolling rollout to canary once it has issued past its canary; a
/// resume of canary or rolling, or one that reports a stale generation before
/// the phase; a promotion that judges the canary's proof again, which nothing
/// refreshes once the item is done, or that can't be repeated after a pause;
/// a resume that restarts a done item's check; and a change that drops the
/// slot or keeps an earlier actor.
#[tokio::test(flavor = "current_thread")]
async fn resume_never_promotes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (rollout, node) = done_canary(pool).await?;
    let g = generation(pool, rollout).await?;

    assert_eq!(
        pause(pool, rollout, g).await?,
        changed(HeaderPhase::Paused, g + 1)
    );
    assert_eq!(
        refusal(resume(pool, rollout, g).await),
        (
            PhaseRefusal::Stale { expected: g },
            HeaderPhase::Paused,
            g + 1
        )
    );
    assert_eq!(
        resume(pool, rollout, g + 1).await?,
        changed(HeaderPhase::Canary, g + 2)
    );
    assert_eq!(
        refusal(resume(pool, rollout, g).await),
        (PhaseRefusal::NotResumable, HeaderPhase::Canary, g + 2)
    );

    // Proved days ago, and still promoted; paused right after, back to canary,
    // and promoted again.
    let days = |days: u64| Duration::from_secs(days * 24 * 60 * 60);
    age(pool, AGE_ISSUE, node, days(4)).await?;
    age(pool, AGE_ANSWER, node, days(3)).await?;
    assert_eq!(
        promote(pool, rollout, g + 2).await?,
        changed(HeaderPhase::Rolling, g + 3)
    );
    assert_eq!(
        refusal(resume(pool, rollout, g).await),
        (PhaseRefusal::NotResumable, HeaderPhase::Rolling, g + 3)
    );
    pause(pool, rollout, g + 3).await?;
    assert_eq!(
        resume(pool, rollout, g + 4).await?,
        changed(HeaderPhase::Canary, g + 5)
    );
    // A done item's check isn't restarted.
    let restamped = sqlx::query_scalar::<_, bool>(sql!(
        "SELECT issued_at > now() - interval '1 day'
         FROM firewall_rules_rollout_items WHERE node_id = $1"
    ))
    .bind(node)
    .fetch_one(pool)
    .await?;
    assert!(!restamped);
    assert_eq!(
        promote(pool, rollout, g + 5).await?,
        changed(HeaderPhase::Rolling, g + 6)
    );

    // Rolling issued a second target.
    let next = online_nodes(pool, 1).await?;
    save_targets(pool, rollout, &next).await?;
    issue(pool, rollout, next[0], 1, None).await?;
    assert_eq!(
        pause(pool, rollout, g + 6).await?,
        changed(HeaderPhase::Paused, g + 7)
    );
    assert_eq!(
        resume(pool, rollout, g + 7).await?,
        changed(HeaderPhase::Rolling, g + 8)
    );
    assert_eq!(
        header(pool, rollout).await?,
        (
            "rolling".to_owned(),
            (g + 8).cast_signed(),
            Some(1),
            Some(OPERATOR)
        )
    );
    // Each change records its own actor, none included.
    let anonymous = PhaseChange {
        actor: None,
        expected_generation: g + 8,
    };
    pause_rollout(&Db::from(pool.clone()), rollout, &anonymous).await?;
    assert_eq!(header(pool, rollout).await?.3, None);
    Ok(())
}

/// Catches a stale generation reported before the phase, which would hide
/// what the header is now, or a finished or paused rollout's refusal reported
/// as another, or a canary's refusal reported before a stale generation; a
/// promotion of a canary with no issued item or one not done, or whose node
/// is assigned another revision; an abort of a finished rollout, or at a
/// stale generation; and a refusal that writes.
#[tokio::test(flavor = "current_thread")]
async fn promotion_refuses_in_order_and_writes_nothing() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let missing = RolloutId(Uuid::now_v7());
    assert!(matches!(
        promote(pool, missing, 0).await,
        Err(ChangePhaseError::NotFound)
    ));
    assert!(matches!(
        pause(pool, missing, 0).await,
        Err(ChangePhaseError::NotFound)
    ));
    assert!(matches!(
        abort(pool, missing, 0).await,
        Err(ChangePhaseError::NotFound)
    ));
    let phases = [
        ("rolling", PhaseRefusal::NotCanary, HeaderPhase::Rolling),
        ("paused", PhaseRefusal::NotCanary, HeaderPhase::Paused),
        ("completed", PhaseRefusal::Finished, HeaderPhase::Completed),
        ("aborted", PhaseRefusal::Finished, HeaderPhase::Aborted),
    ];
    for (stored, expected, phase) in phases {
        let (rollout, _) = done_canary(pool).await?;
        set_phase(pool, rollout, stored).await?;
        let before = header_row(pool, rollout).await?;
        let g = generation(pool, rollout).await?;
        assert_eq!(
            refusal(promote(pool, rollout, g + 7).await),
            (expected, phase, g)
        );
        // Pause and resume refuse a finished rollout, and pause a paused one.
        let refused = match phase {
            HeaderPhase::Paused => Some(PhaseRefusal::AlreadyPaused),
            phase if phase.finished() => Some(PhaseRefusal::Finished),
            _ => None,
        };
        if let Some(refused) = refused {
            assert_eq!(
                refusal(pause(pool, rollout, g + 7).await),
                (refused, phase, g)
            );
        }
        if phase.finished() {
            assert_eq!(
                refusal(resume(pool, rollout, g + 7).await),
                (PhaseRefusal::Finished, phase, g)
            );
        }
        let refused = if phase.finished() {
            PhaseRefusal::Finished
        } else {
            PhaseRefusal::Stale { expected: g + 7 }
        };
        assert_eq!(
            refusal(abort(pool, rollout, g + 7).await),
            (refused, phase, g)
        );
        assert_eq!(header_row(pool, rollout).await?, before);
        set_phase(pool, rollout, "aborted").await?;
    }

    let (rollout, node) = done_canary(pool).await?;
    let g = generation(pool, rollout).await?;
    // The node's assignment names another revision at the same generation.
    let other = super::rollout(pool, "completed").await?;
    sqlx::query(sql!(
        "UPDATE firewall_rules_node_assignments
         SET revision_id = (SELECT to_revision_id FROM firewall_rules_rollouts WHERE id = $2)
         WHERE node_id = $1"
    ))
    .bind(node)
    .bind(other)
    .execute(pool)
    .await?;
    let before = header_row(pool, rollout).await?;
    assert_eq!(
        refusal(promote(pool, rollout, g).await),
        (PhaseRefusal::Superseded, HeaderPhase::Canary, g)
    );
    assert_eq!(header_row(pool, rollout).await?, before);
    set_phase(pool, rollout, "aborted").await?;

    let unissued = super::rollout(pool, "canary").await?;
    save_targets(pool, unissued, &online_nodes(pool, 1).await?).await?;
    refuses_undone(pool, unissued).await?;
    set_phase(pool, unissued, "aborted").await?;
    // Its proof is accepted, but the check hasn't judged it done.
    let (in_flight, _) = proved_canary(pool).await?;
    refuses_undone(pool, in_flight).await
}

async fn refuses_undone(pool: &PgPool, rollout: RolloutId) -> TestResult {
    let before = header_row(pool, rollout).await?;
    let g = generation(pool, rollout).await?;
    // Stale before the canary's own refusal, as before the phase's.
    assert_eq!(
        refusal(promote(pool, rollout, g + 1).await).0,
        PhaseRefusal::Stale { expected: g + 1 }
    );
    assert_eq!(
        refusal(promote(pool, rollout, g).await),
        (PhaseRefusal::CanaryNotDone, HeaderPhase::Canary, g)
    );
    assert_eq!(header_row(pool, rollout).await?, before);
    Ok(())
}

/// Catches an abort refused from an unfinished phase, as pause refuses a
/// paused one, so a stuck rollout would hold the slot every push needs; one
/// that answers or writes another phase, generation or actor; and one that,
/// with no adopted default to move its node to, errors or changes anything
/// else: the default, the node's assignment or wakeup, its pending round, or
/// the item and its live lease.
#[tokio::test(flavor = "current_thread")]
async fn with_no_default_an_abort_ends_an_unfinished_rollout_and_leaves_its_work_alone()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for phase in ["canary", "rolling", "paused"] {
        // The schema frees the slot with the phase, so each new header shows
        // a push can start once the last one is aborted.
        let (rollout, target, _) = issued_target(pool, "canary").await?;
        opened(pool, &target).await?;
        set_phase(pool, rollout, phase).await?;
        let node = target.node_id;
        let before = (state(pool, rollout, node).await?, read_adopted(pool).await?);
        let g = generation(pool, rollout).await?;
        assert_eq!(
            abort(pool, rollout, g).await?,
            changed(HeaderPhase::Aborted, g + 1),
            "{phase}"
        );
        assert_eq!(
            header(pool, rollout).await?,
            (
                "aborted".to_owned(),
                (g + 1).cast_signed(),
                None,
                Some(OPERATOR)
            ),
            "{phase}"
        );
        assert_eq!(
            (state(pool, rollout, node).await?, read_adopted(pool).await?),
            before,
            "{phase}"
        );
    }
    Ok(())
}

/// `node`'s assignment as Fetch serves it.
async fn fetched(pool: &PgPool, node: NodeId) -> TestResult<Option<(u64, Uuid)>> {
    let mut conn = pool.acquire().await?;
    Ok(fetch_instructions(&mut *conn, node)
        .await?
        .assignment
        .map(|assignment| (assignment.generation, assignment.revision_id.0)))
}

/// Catches an abort that leaves a worker on the candidate it issued, fetched
/// or not, or moves it at the same generation, which node-manager refuses;
/// one that doesn't wake each moved worker, or wakes a node that isn't one,
/// which the trigger queue refuses; one that moves a node a later write
/// superseded, or one it never issued to, even one an earlier rollout of the
/// same revision, as a rollback's is, left on what it issued; one that moves
/// it anywhere but the adopted default; one that commits when its wakeup
/// didn't queue every node; and one that writes an item.
#[tokio::test(flavor = "current_thread")]
async fn an_abort_moves_each_node_still_on_its_candidate_to_the_default() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let default = adopt(pool, 1, "[]").await?.0;
    let rollout = super::rollout(pool, "rolling").await?;
    let nodes = online_nodes(pool, 4).await?;
    save_targets(pool, rollout, &nodes).await?;
    let leased = lease(pool, rollout, 4).await?;
    // Fetched and reported, superseded, issued only by an earlier rollout,
    // and no longer a worker.
    let [reported, superseded, unissued, other] = &leased[..] else {
        panic!("{leased:?}");
    };
    for target in [reported, superseded, other] {
        issued(pool, target).await?;
    }
    let question = opened(pool, reported).await?;
    let proof = report(pool, rollout, question, Census::Complete, &PROOF).await?;
    accepted(pool, reported.node_id, &proof).await?;
    supersede(pool, superseded.node_id).await?;
    sqlx::query(sql!(
        "WITH earlier AS (
             INSERT INTO firewall_rules_rollouts (id, to_revision_id, phase, reason, finished_at)
             SELECT gen_random_uuid(), to_revision_id, 'completed', 'earlier', now()
             FROM firewall_rules_rollouts WHERE id = $1
             RETURNING id, to_revision_id),
         item AS (
             INSERT INTO firewall_rules_rollout_items (
                 rollout_id, node_id, phase, issued_assignment_generation, issued_at
             )
             SELECT id, $2, 'done', 1, now() FROM earlier)
         INSERT INTO firewall_rules_node_assignments (node_id, assignment_generation, revision_id)
         SELECT $2, 1, to_revision_id FROM earlier"
    ))
    .bind(rollout)
    .bind(unissued.node_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!("UPDATE nodes SET role = 'cluster' WHERE id = $1"))
        .bind(other.node_id)
        .execute(pool)
        .await?;
    let mut before = Vec::new();
    for &node in &nodes {
        before.push(state(pool, rollout, node).await?);
    }
    let g = generation(pool, rollout).await?;

    let header = header_row(pool, rollout).await?;
    let failed = abort_with(pool, rollout, g, Queue::Reports(0)).await;
    assert!(
        matches!(failed, Err(ChangePhaseError::Database(_))),
        "{failed:?}"
    );
    assert_eq!(header_row(pool, rollout).await?, header);
    for (&node, before) in nodes.iter().zip(&before) {
        assert_eq!(&state(pool, rollout, node).await?, before);
    }

    assert_eq!(
        abort(pool, rollout, g).await?,
        changed(HeaderPhase::Aborted, g + 1)
    );
    for ((&node, (before, item)), moved) in
        nodes.iter().zip(&before).zip([true, false, false, true])
    {
        let (after, item_after) = state(pool, rollout, node).await?;
        assert_eq!(&item_after, item, "an abort wrote {node}'s item");
        let woken = moved && node != other.node_id;
        assert_eq!(
            after.trigger.as_ref().map(|trigger| trigger.1),
            before
                .trigger
                .as_ref()
                .map(|trigger| trigger.1 + i64::from(woken)),
            "{node}"
        );
        let expected = if moved {
            let (generation, _) = before.assignment.expect("an issued assignment");
            Some((generation.cast_unsigned() + 1, default))
        } else {
            before
                .assignment
                .map(|(generation, revision)| (generation.cast_unsigned(), revision))
        };
        assert_eq!(fetched(pool, node).await?, expected, "{node}");
    }
    Ok(())
}

/// Lock `node`'s observation row in an open transaction, so its writers
/// queue behind it in the order they arrive.
async fn hold_observation(
    pool: &PgPool,
    node: NodeId,
) -> TestResult<sqlx::Transaction<'static, sqlx::Postgres>> {
    let mut holder = pool.begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM firewall_rules_node_observations WHERE node_id = $1 FOR UPDATE"
    ))
    .bind(node)
    .execute(&mut *holder)
    .await?;
    Ok(holder)
}

/// Catches a promotion that reads the canary's item or assignment before it
/// waits for the lock a writer that came first holds, or takes no such lock:
/// it would refuse a canary the check just proved, or promote one whose node
/// was just reassigned.
#[tokio::test(flavor = "current_thread")]
async fn promotion_judges_what_a_writer_ahead_of_it_committed() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(5).await? else {
        return Ok(());
    };
    let pool = &db.pool;

    // The check holds the header shared while it waits for the evidence.
    let (rollout, target) = proved_canary(pool).await?;
    let g = generation(pool, rollout).await?;
    let holder = hold_observation(pool, target.node_id).await?;
    let checking = spawn_check(pool, &target);
    wait_for_lock_waiters(pool, 1).await?;
    let promoting = spawn_promote(pool, rollout, g);
    wait_for_lock_waiters(pool, 2).await?;
    holder.commit().await?;
    let done = tokio::time::timeout(WAIT, checking).await???;
    assert!(matches!(done, Check::Done { .. }), "{done:?}");
    assert_eq!(
        tokio::time::timeout(WAIT, promoting).await???,
        changed(HeaderPhase::Rolling, g + 1)
    );
    set_phase(pool, rollout, "aborted").await?;

    let (rollout, node) = done_canary(pool).await?;
    let g = generation(pool, rollout).await?;
    let mut superseding = pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE firewall_rules_node_assignments
         SET assignment_generation = assignment_generation + 1 WHERE node_id = $1"
    ))
    .bind(node)
    .execute(&mut *superseding)
    .await?;
    let promoting = spawn_promote(pool, rollout, g);
    wait_for_lock_waiters(pool, 1).await?;
    superseding.commit().await?;
    assert_eq!(
        refusal(tokio::time::timeout(WAIT, promoting).await??),
        (PhaseRefusal::Superseded, HeaderPhase::Canary, g)
    );
    Ok(())
}

/// Catches a pause or promotion that reads the header before it waits for
/// its lock: the later one would write over the earlier one's change, a pause
/// at the generation it read before the promotion, or a promotion over a
/// pause.
#[tokio::test(flavor = "current_thread")]
async fn pause_and_promotion_serialize_on_the_header() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(5).await? else {
        return Ok(());
    };
    let pool = &db.pool;
    for promotion_first in [true, false] {
        let (rollout, _) = done_canary(pool).await?;
        let g = generation(pool, rollout).await?;
        let holder = hold_header(&Db::from(pool.clone()), rollout).await?;
        let spawn_pause = || {
            let pool = pool.clone();
            tokio::spawn(async move { pause(&pool, rollout, g).await })
        };
        let (promoting, pausing) = if promotion_first {
            let promoting = spawn_promote(pool, rollout, g);
            wait_for_lock_waiters(pool, 1).await?;
            (promoting, spawn_pause())
        } else {
            let pausing = spawn_pause();
            wait_for_lock_waiters(pool, 1).await?;
            (spawn_promote(pool, rollout, g), pausing)
        };
        wait_for_lock_waiters(pool, 2).await?;
        holder.commit().await?;
        let promoted = tokio::time::timeout(WAIT, promoting).await??;
        let paused = tokio::time::timeout(WAIT, pausing).await??;
        if promotion_first {
            assert_eq!(promoted?, changed(HeaderPhase::Rolling, g + 1));
            assert_eq!(
                refusal(paused),
                (
                    PhaseRefusal::Stale { expected: g },
                    HeaderPhase::Rolling,
                    g + 1
                )
            );
        } else {
            assert_eq!(paused?, changed(HeaderPhase::Paused, g + 1));
            assert_eq!(
                refusal(promoted),
                (PhaseRefusal::NotCanary, HeaderPhase::Paused, g + 1)
            );
        }
        set_phase(pool, rollout, "aborted").await?;
    }
    Ok(())
}

/// Catches a resume that leaves the pause's time on an unproven item's
/// attempt deadline: its last attempt would fail on the round that expired
/// while paused, without asking again.
#[tokio::test(flavor = "current_thread")]
async fn resume_restarts_an_unproven_check() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let (rollout, target, _) = issued_target(pool, "canary").await?;
    let node = target.node_id;
    assert!(requeue(pool, &target, &RELEASE).await?);
    let target = due(pool, rollout).await?;
    let Check::Asked(asked) = checked(pool, &target).await? else {
        panic!("the canary wasn't asked");
    };
    let g = generation(pool, rollout).await?;
    pause(pool, rollout, g).await?;
    // Paused past the deadline, with one attempt left.
    age(pool, AGE_ROUND, node, REPORT_MAX_AGE).await?;
    age(pool, AGE_ISSUE, node, POLICY.attempt_deadline).await?;
    sqlx::query(sql!(
        "UPDATE firewall_rules_rollout_items SET attempts = $2 WHERE node_id = $1"
    ))
    .bind(node)
    .bind((MAX_ATTEMPTS - 1).cast_signed())
    .execute(pool)
    .await?;
    resume(pool, rollout, g + 1).await?;

    let target = due(pool, rollout).await?;
    let check = checked(pool, &target).await?;
    let Check::Asked(again) = check else {
        panic!("the pause spent the last attempt: {check:?}");
    };
    assert_eq!(again.round, asked.round + 1);
    assert_eq!(
        schedule(pool, rollout, node).await?,
        ("pending".to_owned(), (MAX_ATTEMPTS - 1).cast_signed(), true)
    );
    Ok(())
}
