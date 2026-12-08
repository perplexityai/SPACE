//! Starting a rollout: saving the exact reviewed revision and the fixed set
//! of nodes that should receive it. A start adopts nothing and writes no
//! assignment, observation, lease or wakeup.
//!
//! Adoption is [`complete_rollout`](crate::complete_rollout)'s job: only after
//! verification, it locks the control row before the rollout row, then adopts
//! the revision, finishes the rollout and releases the slot in one transaction.
//!
//! Firewall writers lock the `firewall_rules_control` row first, and a start
//! reads its targets after it. A per-node enrollment writer must lock it
//! `FOR SHARE` or stronger, so a node is either in a start's targets or
//! enrolled after the start commits; [`assign_default`](crate::assign_default)
//! does. A worker that registers while a start runs is a target only if its
//! registration committed before the start read them. A start locks no
//! existing header or item, and leasing, renewal and the operator verbs never
//! take the control row, so none waits on a start in a cycle.
//!
//! A lost response is an unknown outcome: there's no receipt or retry, and a
//! repeated start is refused by the slot while the first is unfinished.
//!
//! [`start_rollback`] starts the same rollout of a former default, a revision
//! a completed rollout adopted, through the same steps. Its rollout references
//! that revision's row rather than saving a copy, so completing it adopts the
//! revision's original id again.

use std::borrow::Cow;
use std::fmt;

use pplx_space_accounts::{NodeId, UserId};
use pplx_space_firewall_rules_model::{Enrollment, FirewallRuleRevision, RuleRevisionDiff, diff};
use pplx_space_firewall_rules_protocol::{DecodeError, decode_revision, encode_revision};
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_rollout_queue::HeaderPhase;
use pplx_space_sql_locator::sql;

use crate::read::{StoredStateError, read_revision};
use crate::{ItemPhase, RevisionId, RolloutId, end_db_transaction, rollout_phase};

#[cfg(test)]
mod tests;

/// The enrollment default a start expects, or the one it found. Neither is a
/// wildcard: [`Self::NoRevision`] matches only an unset default.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdoptedRevision {
    NoRevision,
    Revision(RevisionId),
}

impl fmt::Display for AdoptedRevision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoRevision => f.write_str("no revision"),
            Self::Revision(id) => write!(f, "revision {id}"),
        }
    }
}

impl From<Option<RevisionId>> for AdoptedRevision {
    fn from(id: Option<RevisionId>) -> Self {
        id.map_or(Self::NoRevision, Self::Revision)
    }
}

/// An operator's request to roll a revision out.
#[derive(Clone, Debug)]
pub struct StartRollout {
    /// The trusted operator, recorded as the header's creator and updater.
    pub actor: UserId,
    /// Why: 1 to [`REASON_MAX_CHARS`] characters with no NUL.
    pub reason: String,
    /// The complete candidate. It must pass the protocol's strict decoder.
    pub revision: FirewallRuleRevision,
    /// The default the operator reviewed the candidate against.
    pub expected_adopted: AdoptedRevision,
}

/// An operator's request to roll back to a former default.
#[derive(Clone, Debug)]
pub struct StartRollback {
    /// The trusted operator, recorded as the header's creator and updater.
    pub actor: UserId,
    /// Why: 1 to [`REASON_MAX_CHARS`] characters with no NUL.
    pub reason: String,
    /// A revision a completed rollout adopted, or `None` for the default from
    /// before the latest rollout. After a completed rollback, an unnamed one
    /// so targets the default that rollback replaced.
    pub target: Option<RevisionId>,
    /// The default the operator reviewed the rollback against.
    pub expected_adopted: AdoptedRevision,
}

/// The most characters a reason may hold, matching the schema's `CHECK`.
pub const REASON_MAX_CHARS: usize = 1024;

/// Whether `reason` holds 1 to [`REASON_MAX_CHARS`] characters and no NUL,
/// as a start's must, and as the admin API asks of an operator's phase change.
pub fn valid_reason(reason: &str) -> bool {
    (1..=REASON_MAX_CHARS).contains(&reason.chars().count()) && !reason.contains('\0')
}

/// A committed start. Its rollout proves nothing yet, and one with no
/// targets never will: completing it isn't evidence for adoption.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StartedRollout {
    pub revision_id: RevisionId,
    pub rollout_id: RolloutId,
    /// The header's generation as committed, for later `If-Match`.
    pub generation: u64,
    pub review: Review,
}

/// The change the start makes once adopted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Review {
    /// Nothing is adopted, so every candidate rule is new. There's no base,
    /// not even an empty one.
    FirstPush,
    /// The candidate against the default read under the start's lock.
    Against {
        base: RevisionId,
        diff: RuleRevisionDiff,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum StartError {
    #[error(transparent)]
    Invalid(DecodeError),
    #[error("the reason must be 1 to {REASON_MAX_CHARS} characters with no NUL")]
    InvalidReason,
    /// The default isn't the one expected; nothing was written.
    #[error("the adopted firewall default is {adopted}, not the expected one")]
    Stale { adopted: AdoptedRevision },
    /// The unfinished rollout, read under the control lock.
    #[error("firewall rules rollout {0} is already in progress")]
    RolloutInProgress(RolloutId),
    /// A writer that skipped the control lock took the slot first.
    #[error("another firewall rules rollout took the unfinished slot")]
    SlotTaken,
    #[error("node {0} can't enforce the candidate firewall revision")]
    Unqualified(NodeId),
    /// A rollout without targets would hold the only slot until an operator
    /// aborts it.
    #[error("there is no live Kubernetes worker to target")]
    NoLiveWorkers,
    /// A rollback named a revision that isn't stored.
    #[error("no firewall revision {0}")]
    UnknownRevision(RevisionId),
    /// A rollback named a revision no completed rollout adopted.
    #[error("firewall revision {0} was never adopted, so it isn't a former default")]
    NeverAdopted(RevisionId),
    /// An unnamed rollback found nothing adopted before the latest rollout.
    #[error(
        "no firewall revision was adopted before the latest rollout, so there's no former \
         default to roll back to"
    )]
    NoFormerDefault,
    #[error(
        "starting a firewall rules rollout is disabled: no enrollment predicate or target \
         qualification is approved"
    )]
    NotEnabled,
    #[error(transparent)]
    Stored(#[from] StoredStateError),
}

impl From<DbError> for StartError {
    fn from(error: DbError) -> Self {
        Self::Stored(error.into())
    }
}

impl StartError {
    /// Only the slot key means another rollout holds the slot.
    fn from_header_insert(error: sqlx::Error) -> Self {
        if let sqlx::Error::Database(db) = &error
            && db.is_unique_violation()
            && db.constraint() == Some("firewall_rules_rollouts_unfinished_slot_key")
        {
            return Self::SlotTaken;
        }
        DbError::from(error).into()
    }
}

/// Who a start targets and whether they can enforce its candidate.
trait Targets {
    /// Every enrolled node, offline ones included, read once under the
    /// control lock.
    async fn enrolled(&mut self, tx: &mut Tx<'_>) -> Result<Vec<NodeId>, StartError>;

    /// Refuse unless every node can enforce the whole candidate, rules
    /// unchanged from the default included. No I/O: the control lock is held.
    fn qualify(&self, candidate: &FirewallRuleRevision, nodes: &[NodeId])
    -> Result<(), StartError>;
}

/// The targets with the enrollment switch off: refused, with no fallback,
/// before anything is written.
struct Unapproved;

impl Targets for Unapproved {
    async fn enrolled(&mut self, _tx: &mut Tx<'_>) -> Result<Vec<NodeId>, StartError> {
        Err(StartError::NotEnabled)
    }

    // Unreachable for now: `enrolled` refuses first.
    fn qualify(&self, _: &FirewallRuleRevision, _: &[NodeId]) -> Result<(), StartError> {
        Err(StartError::NotEnabled)
    }
}

/// Every live Kubernetes worker, offline ones included: an offline target
/// holds the rollout's slot until it proves, its `nodes` row is deleted
/// before it's issued, or an operator aborts the rollout (`:abort`).
struct EveryLiveWorker;

impl Targets for EveryLiveWorker {
    async fn enrolled(&mut self, tx: &mut Tx<'_>) -> Result<Vec<NodeId>, StartError> {
        let workers = pplx_space_node_registration_store::live_workers(&mut *tx).await?;
        if workers.is_empty() {
            return Err(StartError::NoLiveWorkers);
        }
        Ok(workers)
    }

    /// Every worker qualifies. The switch is Kind-only, for test rollouts
    /// whose candidate the operator chooses; enrollment outside Kind needs a
    /// qualification contract first.
    fn qualify(&self, _: &FirewallRuleRevision, _: &[NodeId]) -> Result<(), StartError> {
        Ok(())
    }
}

/// Start rolling `start.revision` out as a canary, if the adopted default is
/// `start.expected_adopted` and no rollout is unfinished. Commits before it
/// returns; on any error nothing is written. Opens a transaction on `db`.
///
/// The transaction must run at `READ COMMITTED`, Postgres's default;
/// `db.begin()` sets no isolation level of its own. Under `REPEATABLE READ`
/// or `SERIALIZABLE` its snapshot can predate the control lock, so a read
/// after the lock would miss what the lock's previous holder committed: the
/// slot check could miss a rollout it started, and the targets a node it
/// enrolled.
///
/// The targets are every live Kubernetes worker while `enrollment` enrolls
/// them; otherwise every start is [`StartError::NotEnabled`].
pub async fn start_rollout(
    db: &Db,
    start: &StartRollout,
    enrollment: Enrollment,
) -> Result<StartedRollout, StartError> {
    match enrollment {
        Enrollment::Unapproved => start_with(db, start, &mut Unapproved).await,
        Enrollment::EveryWorker => start_with(db, start, &mut EveryLiveWorker).await,
    }
}

async fn start_with(
    db: &Db,
    start: &StartRollout,
    targets: &mut impl Targets,
) -> Result<StartedRollout, StartError> {
    // Refused before any lock, so a bad request isn't reported as disabled.
    if !valid_reason(&start.reason) {
        return Err(StartError::InvalidReason);
    }
    // A revision built in code may break nft's limits, which only the
    // decoder checks.
    let document = encode_revision(&start.revision);
    let candidate = decode_revision(&document).map_err(StartError::Invalid)?;
    let push = Candidate::Push {
        revision: &candidate,
        document: &document,
    };
    let mut tx = db.begin().await?;
    let started = start_in(
        &mut tx,
        start.actor,
        &start.reason,
        start.expected_adopted,
        push,
        targets,
    )
    .await;
    end_db_transaction(tx, started).await
}

/// Start rolling `rollback.target`, or the former default it derives, out as
/// [`start_rollout`] rolls out a push, under the same precondition, lock,
/// targets and qualification, `enrollment` choosing the targets as it does for
/// a push. Commits before it returns; on any error nothing is written. The
/// transaction must run at `READ COMMITTED`, as a start's.
pub async fn start_rollback(
    db: &Db,
    rollback: &StartRollback,
    enrollment: Enrollment,
) -> Result<StartedRollout, StartError> {
    match enrollment {
        Enrollment::Unapproved => rollback_with(db, rollback, &mut Unapproved).await,
        Enrollment::EveryWorker => rollback_with(db, rollback, &mut EveryLiveWorker).await,
    }
}

async fn rollback_with(
    db: &Db,
    rollback: &StartRollback,
    targets: &mut impl Targets,
) -> Result<StartedRollout, StartError> {
    if !valid_reason(&rollback.reason) {
        return Err(StartError::InvalidReason);
    }
    let mut tx = db.begin().await?;
    let started = start_in(
        &mut tx,
        rollback.actor,
        &rollback.reason,
        rollback.expected_adopted,
        Candidate::FormerDefault(rollback.target),
        targets,
    )
    .await;
    end_db_transaction(tx, started).await
}

/// What a start rolls out.
enum Candidate<'a> {
    /// A push's validated candidate, saved as a new revision.
    Push {
        revision: &'a FirewallRuleRevision,
        document: &'a str,
    },
    /// A rollback's named former default, or `None` to derive it.
    FormerDefault(Option<RevisionId>),
}

async fn start_in(
    tx: &mut Tx<'_>,
    actor: UserId,
    reason: &str,
    expected_adopted: AdoptedRevision,
    candidate: Candidate<'_>,
    targets: &mut impl Targets,
) -> Result<StartedRollout, StartError> {
    let adopted = lock_control(&mut *tx)
        .await
        .map_err(DbError::from)?
        .ok_or(StoredStateError::MissingControlRow)?;
    let adopted = AdoptedRevision::from(adopted);
    if adopted != expected_adopted {
        return Err(StartError::Stale { adopted });
    }
    // The schema keeps the slot exactly while canary, rolling or paused.
    if let Some(in_progress) = sqlx::query_scalar::<_, RolloutId>(sql!(
        "SELECT id FROM firewall_rules_rollouts WHERE unfinished_slot IS NOT NULL"
    ))
    .fetch_optional((&mut *tx).into_sqlx())
    .await
    .map_err(DbError::from)?
    {
        return Err(StartError::RolloutInProgress(in_progress));
    }
    // A rollback's revision is already saved, so there's no document to save.
    let (revision_id, document, candidate) = match candidate {
        Candidate::Push { revision, document } => (
            RevisionId(uuid::Uuid::now_v7()),
            Some(document),
            Cow::Borrowed(revision),
        ),
        Candidate::FormerDefault(named) => {
            let id = former_default(&mut *tx, named).await?;
            let revision = read_revision((&mut *tx).into_sqlx(), id).await?;
            (id, None, Cow::Owned(revision))
        }
    };
    let review = match adopted {
        AdoptedRevision::NoRevision => Review::FirstPush,
        AdoptedRevision::Revision(base) => Review::Against {
            base,
            diff: diff(
                &read_revision((&mut *tx).into_sqlx(), base).await?,
                &candidate,
            ),
        },
    };

    let nodes = targets.enrolled(&mut *tx).await?;
    targets.qualify(&candidate, &nodes)?;

    if let Some(document) = document {
        sqlx::query(sql!(
            "INSERT INTO firewall_rules_revisions (id, ruleset_format_version, ruleset)
             VALUES ($1, ($2::jsonb ->> 'schema_version')::bigint, $2::jsonb -> 'rules')"
        ))
        .bind(revision_id)
        .bind(document)
        .execute((&mut *tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
    }
    let rollout_id = RolloutId(uuid::Uuid::now_v7());
    let generation = sqlx::query_scalar::<_, i64>(sql!(
        "INSERT INTO firewall_rules_rollouts (
             id, to_revision_id, phase, unfinished_slot, reason,
             created_by_user_id, updated_by_user_id
         )
         VALUES ($1, $2, $3, 1, $4, $5, $5)
         RETURNING generation"
    ))
    .bind(rollout_id)
    .bind(revision_id)
    .bind(rollout_phase(HeaderPhase::Canary))
    .bind(reason)
    .bind(actor)
    .fetch_one((&mut *tx).into_sqlx())
    .await
    .map_err(StartError::from_header_insert)?;
    // Attempts, lease, issuance and schedule keep their empty defaults.
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_rollout_items (rollout_id, node_id, phase)
         SELECT $1, node, $3 FROM unnest($2::uuid[]) AS node"
    ))
    .bind(rollout_id)
    .bind(nodes.iter().map(|node| node.as_uuid()).collect::<Vec<_>>())
    .bind(ItemPhase::Pending.as_str())
    .execute((&mut *tx).into_sqlx())
    .await
    .map_err(DbError::from)?;
    // The schema keeps it non-negative; report a violation rather than guess.
    let generation = u64::try_from(generation).map_err(|_| {
        DbError::from(sqlx::Error::Decode(
            format!("firewall rules rollout {rollout_id} has a negative generation").into(),
        ))
    })?;
    Ok(StartedRollout {
        revision_id,
        rollout_id,
        generation,
        review,
    })
}

/// The former default a rollback targets: `named` if a completed rollout
/// adopted it, otherwise what the last completion before the latest rollout
/// adopted, the default from before that rollout. Read under the control
/// lock with no rollout unfinished, so no writer can change the history.
async fn former_default(
    tx: &mut Tx<'_>,
    named: Option<RevisionId>,
) -> Result<RevisionId, StartError> {
    let completed = rollout_phase(HeaderPhase::Completed);
    let Some(named) = named else {
        // Finish order on the database clock, not id order: ids come from
        // each API host's clock, which may lag another's.
        return sqlx::query_scalar::<_, RevisionId>(sql!(
            "SELECT c.to_revision_id
             FROM firewall_rules_rollouts c
             WHERE c.phase = $1
               AND (c.finished_at, c.id) < (
                   SELECT finished_at, id
                   FROM firewall_rules_rollouts
                   WHERE finished_at IS NOT NULL
                   ORDER BY finished_at DESC, id DESC
                   LIMIT 1)
             ORDER BY c.finished_at DESC, c.id DESC
             LIMIT 1"
        ))
        .bind(completed)
        .fetch_optional((&mut *tx).into_sqlx())
        .await
        .map_err(DbError::from)?
        .ok_or(StartError::NoFormerDefault);
    };
    let adopted = sqlx::query_scalar::<_, bool>(sql!(
        "SELECT EXISTS (
                    SELECT 1
                    FROM firewall_rules_rollouts
                    WHERE to_revision_id = r.id
                      AND phase = $2)
         FROM firewall_rules_revisions r
         WHERE r.id = $1"
    ))
    .bind(named)
    .bind(completed)
    .fetch_optional((&mut *tx).into_sqlx())
    .await
    .map_err(DbError::from)?;
    match adopted {
        None => Err(StartError::UnknownRevision(named)),
        Some(false) => Err(StartError::NeverAdopted(named)),
        Some(true) => Ok(named),
    }
}

/// Lock the control row and read the default. `None` when the row is
/// missing, an invariant break, never seeded here. The caller must pass its
/// open transaction; the lock lasts until it ends.
pub(crate) async fn lock_control<C>(tx: &mut C) -> Result<Option<Option<RevisionId>>, sqlx::Error>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query_scalar::<_, Option<RevisionId>>(sql!(
        "SELECT enrollment_default_revision_id
         FROM firewall_rules_control
         WHERE singleton
         FOR UPDATE"
    ))
    .fetch_optional(tx.into_sqlx())
    .await
}

/// [`lock_control`], shared, for a writer that only needs the default to hold
/// until it commits.
pub(crate) async fn lock_control_shared<C>(
    tx: &mut C,
) -> Result<Option<Option<RevisionId>>, sqlx::Error>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query_scalar::<_, Option<RevisionId>>(sql!(
        "SELECT enrollment_default_revision_id
         FROM firewall_rules_control
         WHERE singleton
         FOR SHARE"
    ))
    .fetch_optional(tx.into_sqlx())
    .await
}
