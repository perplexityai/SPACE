//! An operator's phase changes: pause, resume, promote and abort.
//!
//! Each locks the rollout row first, refuses a change its phase doesn't
//! allow, then a stale generation, and writes nothing on a refusal. Refusals
//! carry the header as locked, so a caller whose response was lost learns
//! whether its change landed.
//!
//! Promotion trusts Done: the check judged the canary's proof when it wrote
//! the item done, and promotion doesn't read or age that answer again. It
//! confirms only that the canary node is still assigned what its item issued.
//!
//! Resume is never a promotion: a paused rollout returns to rolling only once
//! more than one item has been issued, which only rolling issues, and to
//! canary otherwise, whatever its items' outcomes. A rollout paused right
//! after promotion so returns to canary, and is promoted again on the same
//! done canary.
//!
//! Resume restarts the check of each issued item not yet done or failed, as
//! if issued then: a pause stops its checks but not the clock its attempt
//! deadline and proof run on. Only rounds asked after the resume prove it.
//!
//! Abort is final. It moves each node still assigned what the rollout issued
//! to the adopted default, one generation up, and wakes those that are
//! workers; with no default there's nothing to move them to, and they keep
//! the candidate. Items and rounds stay as they are: a moved node's report
//! about the candidate no longer matches its assignment, so it's refused. A
//! lease still live on the rollout can no longer issue, check or renew, and
//! holds its node until it is requeued, failed or lapses.
//!
//! Locks, in order: the rollout row, for update, which checks, issuance,
//! claims and renewals take before any other row, so they serialize with
//! these changes. Then resume's restarted items, for update in node order;
//! promotion's issued items and the canary node's assignment row, each
//! shared, in the order the check takes them; or abort's moved assignment
//! rows, then its woken nodes' `nodes` rows (key share) and their wakeups in
//! node order. Abort reads the control row unlocked: only completion writes
//! the default, and it locks this rollout row after the control row. Report
//! acceptance shares only the assignment lock. Requeues, failures and
//! redrives write items without the rollout row; a redrive's rows aren't
//! locked in node order, so one that deadlocks with a resume fails one of
//! the two, to be retried.

use pplx_space_accounts::{NodeId, UserId};
use pplx_space_node_model::NodeRole;
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_rollout_queue::{HeaderPhase, Locked, OperatorStore, Refusal};
use pplx_space_sql_locator::sql;

use crate::fetch::non_negative;
use crate::lease::NO_FAILURE_BUDGET;
use crate::{ItemPhase, RolloutId, end_db_transaction, header_phase, rollout_phase};

/// Who asks for a phase change, and the generation (`If-Match`) they read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PhaseChange {
    pub actor: Option<UserId>,
    pub expected_generation: u64,
}

/// What a phase change left.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PhaseChanged {
    pub phase: HeaderPhase,
    pub generation: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum ChangePhaseError {
    #[error("no such rollout")]
    NotFound,
    /// Nothing was written; `phase` and `generation` are the header as locked.
    #[error("{refusal}; the rollout is {} at generation {generation}", rollout_phase(*.phase))]
    Refused {
        refusal: PhaseRefusal,
        phase: HeaderPhase,
        generation: u64,
    },
    #[error(transparent)]
    Database(#[from] DbError),
}

/// Why a phase change wrote nothing.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum PhaseRefusal {
    #[error("the rollout is finished")]
    Finished,
    #[error("the rollout is already paused")]
    AlreadyPaused,
    #[error("only a paused rollout resumes")]
    NotResumable,
    #[error("only a canary is promoted")]
    NotCanary,
    #[error("the rollout isn't at generation {expected}")]
    Stale { expected: u64 },
    #[error("the canary isn't done")]
    CanaryNotDone,
    #[error("the canary node is no longer assigned what its item issued")]
    Superseded,
}

/// Pause a canary or rolling rollout, with the shared queue's
/// [`pause`](pplx_space_rollout_queue::pause). Issuance and checks refuse
/// under the rollout lock unless it is canary or rolling, so nothing is
/// leased, issued or checked while paused: a lease in flight can only be
/// renewed, requeued, failed or redriven.
pub async fn pause_rollout(
    db: &Db,
    rollout_id: RolloutId,
    change: &PhaseChange,
) -> Result<PhaseChanged, ChangePhaseError> {
    let mut tx = begin(db).await?;
    let mut operating = Operating::new(&mut tx, rollout_id, change.actor);
    let paused = pplx_space_rollout_queue::pause(&mut operating, Some(change.expected_generation))
        .await
        .map(|generation| PhaseChanged {
            phase: HeaderPhase::Paused,
            generation,
        });
    let paused = match paused {
        Ok(paused) => Ok(paused),
        Err(OperatorError::Failed(error)) => Err(error),
        Err(OperatorError::Refused(refusal)) => Err(operating.shared_refusal(refusal)),
    };
    end_db_transaction(tx, paused).await
}

/// Resume a paused rollout: to rolling once more than one item has been
/// issued, to canary otherwise, restarting the checks of issued items not yet
/// done or failed. Never a promotion; it judges no outcome and retries
/// nothing.
pub async fn resume_rollout(
    db: &Db,
    rollout_id: RolloutId,
    change: &PhaseChange,
) -> Result<PhaseChanged, ChangePhaseError> {
    let mut tx = begin(db).await?;
    let resumed = resume(&mut tx, rollout_id, change).await;
    end_db_transaction(tx, resumed).await
}

async fn resume(
    tx: &mut Tx<'_>,
    rollout_id: RolloutId,
    change: &PhaseChange,
) -> Result<PhaseChanged, ChangePhaseError> {
    let mut operating = Operating::new(tx, rollout_id, change.actor);
    let header = operating.lock_header().await?;
    match header.phase {
        phase if phase.finished() => return Err(header.refuse(PhaseRefusal::Finished)),
        HeaderPhase::Paused => {}
        _ => return Err(header.refuse(PhaseRefusal::NotResumable)),
    }
    header.check_generation(change.expected_generation)?;
    // Issuance takes the rollout row first, so the answer holds until commit.
    // A second issued row is enough to tell.
    let issued_more_than_one = sqlx::query_scalar::<_, bool>(sql!(
        "SELECT EXISTS (
             SELECT 1
             FROM firewall_rules_rollout_items
             WHERE rollout_id = $1
               AND issued_at IS NOT NULL
             OFFSET 1)"
    ))
    .bind(rollout_id)
    .fetch_one((&mut *operating.tx).into_sqlx())
    .await
    .map_err(DbError::from)?;
    // A canary issues one item; more were issued only after promotion.
    let phase = if issued_more_than_one {
        HeaderPhase::Rolling
    } else {
        HeaderPhase::Canary
    };
    // Restamped rather than credited the paused time, which nothing records.
    sqlx::query(sql!(
        "WITH clock AS (SELECT clock_timestamp() AS reading),
              restarted AS (
                  SELECT node_id
                  FROM firewall_rules_rollout_items
                  WHERE rollout_id = $1
                    AND issued_at IS NOT NULL
                    AND phase IN ($2, $3)
                  ORDER BY node_id
                  FOR UPDATE)
         UPDATE firewall_rules_rollout_items i
         SET issued_at = greatest(i.issued_at, clock.reading)
         FROM clock, restarted
         WHERE i.rollout_id = $1
           AND i.node_id = restarted.node_id"
    ))
    .bind(rollout_id)
    .bind(ItemPhase::Pending.as_str())
    .bind(ItemPhase::InFlight.as_str())
    .execute((&mut *operating.tx).into_sqlx())
    .await
    .map_err(DbError::from)?;
    let generation = operating.write(phase).await?;
    Ok(PhaseChanged { phase, generation })
}

/// Promote a canary to rolling once its one issued item is done and its node
/// is still assigned what that item issued. Done is trusted: the proof isn't
/// judged again.
pub async fn promote_rollout(
    db: &Db,
    rollout_id: RolloutId,
    change: &PhaseChange,
) -> Result<PhaseChanged, ChangePhaseError> {
    let mut tx = begin(db).await?;
    let promoted = promote(&mut tx, rollout_id, change).await;
    end_db_transaction(tx, promoted).await
}

async fn promote(
    tx: &mut Tx<'_>,
    rollout_id: RolloutId,
    change: &PhaseChange,
) -> Result<PhaseChanged, ChangePhaseError> {
    let mut operating = Operating::new(tx, rollout_id, change.actor);
    let header = operating.lock_header().await?;
    match header.phase {
        phase if phase.finished() => return Err(header.refuse(PhaseRefusal::Finished)),
        HeaderPhase::Canary => {}
        _ => return Err(header.refuse(PhaseRefusal::NotCanary)),
    }
    header.check_generation(change.expected_generation)?;
    if let Err(refusal) = check_canary(operating.tx, rollout_id, &header).await? {
        return Err(header.refuse(refusal));
    }
    let generation = operating.write(HeaderPhase::Rolling).await?;
    Ok(PhaseChanged {
        phase: HeaderPhase::Rolling,
        generation,
    })
}

/// Whether the canary's one issued item is done and its node still assigned
/// what it issued.
async fn check_canary(
    tx: &mut Tx<'_>,
    rollout_id: RolloutId,
    header: &Header,
) -> Result<Result<(), PhaseRefusal>, DbError> {
    // Shared: a requeue, failure, redrive or handling stamp waits, and nothing
    // else writes an item without the rollout row.
    let issued = sqlx::query_as::<_, (NodeId, bool, Option<i64>)>(sql!(
        "SELECT node_id, phase = $2, issued_assignment_generation
         FROM firewall_rules_rollout_items
         WHERE rollout_id = $1
           AND issued_at IS NOT NULL
         FOR SHARE"
    ))
    .bind(rollout_id)
    .bind(ItemPhase::Done.as_str())
    .fetch_all((&mut *tx).into_sqlx())
    .await?;
    // The schema sets the generation with the issuance time.
    let [(node, true, Some(generation))] = issued[..] else {
        return Ok(Err(PhaseRefusal::CanaryNotDone));
    };
    // Shared, as the check takes it: no reassignment commits before this does.
    let current = sqlx::query_scalar::<_, bool>(sql!(
        "SELECT assignment_generation = $2 AND revision_id = $3
         FROM firewall_rules_node_assignments
         WHERE node_id = $1
         FOR SHARE"
    ))
    .bind(node)
    .bind(generation)
    .bind(header.revision)
    .fetch_optional((&mut *tx).into_sqlx())
    .await?;
    Ok(if current == Some(true) {
        Ok(())
    } else {
        Err(PhaseRefusal::Superseded)
    })
}

/// The wakeups an abort or a completion queues for the workers it moved, on
/// its transaction.
pub trait MoveWakeup {
    /// Queue each of `nodes`' wakeups on `tx`, the mover's open transaction,
    /// returning how many it queued; any other number than all is an error.
    fn wake_all<C>(
        &mut self,
        tx: &mut C,
        nodes: &[NodeId],
    ) -> impl Future<Output = Result<u64, DbError>> + Send
    where
        for<'a> &'a mut C: Executor<'a>;
}

/// Abort a canary, rolling or paused rollout: finished, with its slot free
/// for the next push, and each node still assigned what it issued moved to
/// the adopted default and woken through `wakeup`. Not the shared queue's
/// abort, whose in-flight count nothing would read: an abort answers as the
/// other changes do.
pub async fn abort_rollout(
    db: &Db,
    rollout_id: RolloutId,
    change: &PhaseChange,
    wakeup: &mut impl MoveWakeup,
) -> Result<PhaseChanged, ChangePhaseError> {
    let mut tx = begin(db).await?;
    let aborted = abort(&mut tx, rollout_id, change, wakeup).await;
    end_db_transaction(tx, aborted).await
}

async fn abort(
    tx: &mut Tx<'_>,
    rollout_id: RolloutId,
    change: &PhaseChange,
    wakeup: &mut impl MoveWakeup,
) -> Result<PhaseChanged, ChangePhaseError> {
    let mut operating = Operating::new(tx, rollout_id, change.actor);
    let header = operating.lock_header().await?;
    if header.phase.finished() {
        return Err(header.refuse(PhaseRefusal::Finished));
    }
    header.check_generation(change.expected_generation)?;
    let generation = operating.write(HeaderPhase::Aborted).await?;
    revert(operating.tx, rollout_id, header.revision, wakeup).await?;
    Ok(PhaseChanged {
        phase: HeaderPhase::Aborted,
        generation,
    })
}

/// Move each node still assigned what `rollout_id` issued to the adopted
/// default, one generation up, so node-manager takes it, and wake the workers
/// among them. A node that isn't a worker now fetches the default if it
/// returns as one.
async fn revert(
    tx: &mut Tx<'_>,
    rollout_id: RolloutId,
    revision: uuid::Uuid,
    wakeup: &mut impl MoveWakeup,
) -> Result<(), DbError> {
    // Unlocked items are safe: only issuance stamps one, under the rollout
    // row this abort holds. Completion, the only other writer of many
    // assignment rows, holds the same rollout row first, so their order
    // doesn't matter.
    let moved = sqlx::query_scalar::<_, NodeId>(sql!(
        "UPDATE firewall_rules_node_assignments a
         SET assignment_generation = a.assignment_generation + 1,
             revision_id = c.enrollment_default_revision_id
         FROM firewall_rules_rollout_items i, firewall_rules_control c
         WHERE i.rollout_id = $1
           AND a.node_id = i.node_id
           AND a.assignment_generation = i.issued_assignment_generation
           AND a.revision_id = $2
           AND c.singleton
           AND c.enrollment_default_revision_id IS NOT NULL
         RETURNING a.node_id"
    ))
    .bind(rollout_id)
    .bind(revision)
    .fetch_all((&mut *tx).into_sqlx())
    .await?;
    wake_moved(&mut *tx, &moved, wakeup).await
}

/// Wake the workers among `moved` through `wakeup`, in node order, after
/// their assignment rows. The caller must pass its open transaction.
pub(crate) async fn wake_moved<C>(
    tx: &mut C,
    moved: &[NodeId],
    wakeup: &mut impl MoveWakeup,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if moved.is_empty() {
        return Ok(());
    }
    // Key share: a woken node can't be deleted before this commits.
    let workers = sqlx::query_scalar::<_, NodeId>(sql!(
        "SELECT id
         FROM nodes
         WHERE id = ANY($1)
           AND role = $2
         ORDER BY id
         FOR KEY SHARE"
    ))
    .bind(moved)
    .bind(NodeRole::Worker.as_str())
    .fetch_all((&mut *tx).into_sqlx())
    .await?;
    let woken = wakeup.wake_all(&mut *tx, &workers).await?;
    if woken != workers.len() as u64 {
        return Err(DbError::from(sqlx::Error::Protocol(format!(
            "firewall rules wakeup woke {woken} nodes, not {}",
            workers.len()
        ))));
    }
    Ok(())
}

/// Lock waits must read what the lock's holder committed, whatever the
/// role's default isolation.
pub(crate) async fn begin(db: &Db) -> Result<Tx<'static>, DbError> {
    let mut tx = db.begin().await?;
    sqlx::query(sql!("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"))
        .execute((&mut tx).into_sqlx())
        .await?;
    Ok(tx)
}

/// The rollout row as locked.
#[derive(Clone, Copy, Debug)]
struct Header {
    phase: HeaderPhase,
    generation: u64,
    revision: uuid::Uuid,
}

impl Header {
    fn refuse(self, refusal: PhaseRefusal) -> ChangePhaseError {
        ChangePhaseError::Refused {
            refusal,
            phase: self.phase,
            generation: self.generation,
        }
    }

    fn check_generation(self, expected: u64) -> Result<(), ChangePhaseError> {
        if self.generation == expected {
            return Ok(());
        }
        Err(self.refuse(PhaseRefusal::Stale { expected }))
    }
}

/// The shared verbs' steps on this rollout, in `tx`.
struct Operating<'c, 't> {
    tx: &'c mut Tx<'t>,
    rollout_id: RolloutId,
    actor: Option<UserId>,
    /// Set by the lock, for refusals.
    header: Option<Header>,
}

/// [`Operating`]'s error: the shared verbs' refusal, answered with the
/// header [`Operating::shared_refusal`] locked.
enum OperatorError {
    Refused(Refusal),
    Failed(ChangePhaseError),
}

impl From<Refusal> for OperatorError {
    fn from(refusal: Refusal) -> Self {
        Self::Refused(refusal)
    }
}

impl From<ChangePhaseError> for OperatorError {
    fn from(error: ChangePhaseError) -> Self {
        Self::Failed(error)
    }
}

impl<'c, 't> Operating<'c, 't> {
    fn new(tx: &'c mut Tx<'t>, rollout_id: RolloutId, actor: Option<UserId>) -> Self {
        Self {
            tx,
            rollout_id,
            actor,
            header: None,
        }
    }

    async fn lock_header(&mut self) -> Result<Header, ChangePhaseError> {
        let header = sqlx::query_as::<_, (String, i64, uuid::Uuid)>(sql!(
            "SELECT phase, generation, to_revision_id
             FROM firewall_rules_rollouts
             WHERE id = $1
             FOR UPDATE"
        ))
        .bind(self.rollout_id)
        .fetch_optional((&mut *self.tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
        let Some((phase, generation, revision)) = header else {
            return Err(ChangePhaseError::NotFound);
        };
        let header = Header {
            phase: header_phase(&phase)?,
            generation: non_negative(generation).map_err(DbError::from)?,
            revision,
        };
        self.header = Some(header);
        Ok(header)
    }

    /// Write `phase` as this operator's change, returning the generation the
    /// schema's trigger raised.
    async fn write(&mut self, phase: HeaderPhase) -> Result<u64, ChangePhaseError> {
        let generation = sqlx::query_scalar::<_, i64>(sql!(
            "UPDATE firewall_rules_rollouts
             SET phase = $2,
                 unfinished_slot = CASE WHEN $4 THEN NULL ELSE 1 END,
                 finished_at = CASE WHEN $4 THEN clock_timestamp() END,
                 updated_by_user_id = $3
             WHERE id = $1
             RETURNING generation"
        ))
        .bind(self.rollout_id)
        .bind(rollout_phase(phase))
        .bind(self.actor)
        .bind(phase.finished())
        .fetch_one((&mut *self.tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
        Ok(non_negative(generation).map_err(DbError::from)?)
    }

    /// The shared verb's `refusal`, with the header it locked.
    fn shared_refusal(&self, refusal: Refusal) -> ChangePhaseError {
        let refusal = match refusal {
            Refusal::NotFound => return ChangePhaseError::NotFound,
            Refusal::Finished(_) => PhaseRefusal::Finished,
            Refusal::AlreadyPaused => PhaseRefusal::AlreadyPaused,
            Refusal::NotResumable(_) => PhaseRefusal::NotResumable,
            Refusal::Stale { expected, .. } => PhaseRefusal::Stale { expected },
            Refusal::AtFailureBudget { .. } => {
                return unsupported("a failure budget refusal");
            }
        };
        match self.header {
            Some(header) => header.refuse(refusal),
            None => unsupported("a refusal before the rollout row was locked"),
        }
    }
}

/// A step or outcome firewall rollouts don't have.
fn unsupported(what: &str) -> ChangePhaseError {
    DbError::from(sqlx::Error::Protocol(format!(
        "firewall rules rollouts don't support {what}"
    )))
    .into()
}

impl OperatorStore for Operating<'_, '_> {
    type Error = OperatorError;

    async fn lock(&mut self) -> Result<Option<Locked>, OperatorError> {
        let header = match self.lock_header().await {
            Ok(header) => header,
            Err(ChangePhaseError::NotFound) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        Ok(Some(Locked {
            phase: header.phase,
            generation: header.generation,
            failure_budget: NO_FAILURE_BUDGET,
        }))
    }

    /// Only the shared resume reads it, which would promote on a done item.
    async fn progress(&mut self) -> Result<(bool, u64), OperatorError> {
        Err(unsupported("the shared resume").into())
    }

    /// Not supported for firewall rollouts; nothing calls it.
    async fn retry_failed(&mut self) -> Result<u64, OperatorError> {
        Err(unsupported("retrying failed items").into())
    }

    /// Not supported for firewall rollouts; nothing calls it.
    async fn in_flight(&mut self) -> Result<u64, OperatorError> {
        Err(unsupported("counting in-flight items").into())
    }

    async fn write_phase(&mut self, phase: HeaderPhase) -> Result<u64, OperatorError> {
        Ok(self.write(phase).await?)
    }
}
