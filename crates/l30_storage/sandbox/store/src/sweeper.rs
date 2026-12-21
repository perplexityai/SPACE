//! Guarded writes the cluster controller's transient-lifecycle sweeper makes
//! to `sandboxes`: aging wedged rows out, converging or reverting an
//! abandoned restore, repairing a stale `failed` row, and the compensations
//! that put a sweep's own write back. Also its aged-transient candidate
//! select ([`list_aged_transient`]), which reads the node drain's
//! [`EvacuationRestoreTarget`] marker, its command-ready-pending and
//! unrestorable-`restoring` candidate selects ([`list_command_ready_pending`],
//! [`list_unrestorable_restoring`]), and the revert's guarded row lock
//! ([`lock_placement_changed_at`]).
//!
//! The sweeper keeps everything around them: the execution row locks, the
//! plain sandbox row lock it takes through [`row_locks`](crate::row_locks),
//! the transactions, every decision about a listed row, and the execution and
//! port-exposure writes beside the revert.
//! Every function runs on the executor its caller passes, so it composes into
//! the caller's transaction when there is one; [`unplace_reverted_restore`]
//! requires that transaction, since its predicate is the id alone, and
//! [`lock_placement_changed_at`] takes it, since its lock has to outlive the
//! statement.
//!
//! A sweep write that returns a write token (`RETURNING`
//! `LIFECYCLE_WRITE_TOKEN`) is undone only by the compensation bound to that
//! token, so an undo never reaches past its own transition.
//!
//! One guard fragment, `unrestorable_restoring_guards`, is interpolated by
//! two statements: the unrestorable-`restoring` candidate select
//! ([`list_unrestorable_restoring`]) and the fail CAS that re-checks it
//! ([`fail_unrestorable_restoring`]). The others, `evacuation_guards`
//! among them, are interpolated only here too.
//!
//! The [`list_aged_transient_query`], [`list_unrestorable_restoring_query`]
//! and [`fail_unrestorable_restoring_query`] builders are public only because
//! the sweeper's Postgres tests run them directly. Those tests reach
//! `LIST_COMMAND_READY_PENDING_SQL`, `HEAL_COMMAND_READY_PENDING_SQL`,
//! `REAP_COMMAND_READY_PENDING_SQL`, `REPAIR_FAILED_ACTIVE_EXECUTION_SQL` and
//! the `fail_candidate_query`, `converge_restoring_query`,
//! `revert_to_suspended_query` and `undo_revert_to_suspended_query` builders
//! through `test_support::sweeper`, under the `test-support` feature.
//! Production code calls the function here that binds each one.

use pplx_space_durations::PositiveDuration;
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};

use std::fmt;
use std::str::FromStr;
use std::sync::LazyLock;

use pplx_space_k8s_ids::PodUid;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxLifecycleParseError};
use pplx_space_sandbox_portability::{
    fresh_ready_capture_exists, inflight_suspend_upload_exists,
    recoverable_suspend_snapshot_exists, restore_pinnable_pre_claim_capture_exists,
    restore_retry_pinnable_revert_snapshot_exists, restore_retry_source_agreed,
    restore_retry_source_capture_exists, restore_retry_source_snapshot_exists,
    restore_retry_suspended_revert_agreed, restore_retry_suspended_revert_capture_exists,
};
use pplx_space_sandbox_routability::{
    routable_execution_or_non_k8s, routable_k8s_execution_exists,
};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;

use crate::runtime_upgrade_dispatches::{GuardedWriteHandle, guard_tx::GuardTxOps};

/// SQL expression naming the lifecycle write a sweep just made.
///
/// A trigger bumps `lifecycle_changed_at` on every lifecycle change, so the
/// value a CAS returns identifies *that* write. A compensating CAS binds it,
/// which is what stops an undo from reaching past its own transition and
/// reverting a later, legitimate one that happens to have landed on the same
/// lifecycle. Formatted as text, at the microsecond precision the column
/// holds, so callers carry it as an opaque token.
const LIFECYCLE_WRITE_TOKEN: &str = "to_char(lifecycle_changed_at, 'YYYY-MM-DD HH24:MI:SS.US')";

/// Saturating seconds-as-`i64` for SQL binds; any value above `i64::MAX`
/// is "never" in human terms.
fn secs_bind(age: PositiveDuration) -> i64 {
    i64::try_from(age.get().as_secs()).unwrap_or(i64::MAX)
}

/// The binds [`restoring_episode_overdue`] reads.
#[derive(Debug, Clone, Copy)]
struct EpisodeDeadlineBinds {
    /// A nullable `BIGINT` bind of the deadline in seconds; NULL turns the
    /// deadline off.
    pub deadline: &'static str,
    /// A bind of `SubstrateKind::Kubernetes`.
    pub kubernetes: &'static str,
}

/// The revert CASes' binds ([`revert_to_suspended_query`]).
const REVERT_EPISODE_DEADLINE: EpisodeDeadlineBinds = EpisodeDeadlineBinds {
    deadline: "$5",
    kubernetes: "$6",
};

/// Whether a `restoring` row's episode outlived the restoring-episode
/// deadline while its active execution has no pod IP, so that no retry can
/// keep it alive.
///
/// A client retry re-claims an expired restore lease, renews it, and gives
/// the wake a fresh activation attempt on the same pending pod, so a client
/// that retries faster than the lease and owner guards' windows keeps a
/// failed restore's pod, and the node slot it holds, forever. The deadline
/// keys on `lifecycle_changed_at`, which a retry can't move: the user claim
/// leaves it alone on a `restoring -> restoring` re-drive, and the lifecycle
/// trigger stamps it only when the lifecycle changes.
///
/// It stops short of a restore whose pod is up. A restore pod gets its IP
/// only once its node has loaded the snapshot and resumed the VM, so an active
/// execution with a pod IP means that load finished; what is left is the
/// wake's own completion, and only the ordinary guards may let that row go.
/// The check reads the IP the execution holds now: one whose pod was replaced
/// has none again, and its new pod starts the load over. It also requires the
/// revert's own snapshot proof
/// ([`restore_retry_suspended_revert_capture_exists`] and
/// [`restore_retry_source_capture_exists`], or
/// [`restore_retry_pinnable_revert_snapshot_exists`]): the deadline exists to
/// revert, and a row that can't be reverted keeps the owner guards rather than
/// being listed for a fail its owner guards then refuse every tick.
///
/// Only a Kubernetes row has a pod IP to wait for. Any other substrate's
/// `restoring` row has no Kubernetes execution at all, which would read as
/// one without a pod IP and override a live restore lease.
///
/// Reverting under a live owner is safe for the same reason as reverting a
/// gone one: the wake's own writes are `restoring`-guarded, and the revert's
/// pod fence refuses a pod that was replaced, or whose object changed, after
/// the candidate was observed. A pod that comes up between that re-check and
/// the CAS is still deleted, which wastes its load but loses nothing: the row
/// never reached `started`, so no request reached its VM, and the snapshot
/// the revert proved is the one the next restore selects.
///
/// The revert CAS's caller also takes the active execution's row lock, which
/// the pod-IP writers take, so the no-IP read here is current when it
/// commits, and it defers rather than waits when a writer holds it (the
/// sweeper's `SubstrateSweepSink::revert_to_suspended`).
///
/// It renders one parenthesized condition on the row named `sandboxes`, so
/// the calling statement must not alias that table.
fn restoring_episode_overdue(binds: EpisodeDeadlineBinds) -> String {
    let EpisodeDeadlineBinds {
        deadline,
        kubernetes,
    } = binds;
    let revert_agreed = restore_retry_suspended_revert_agreed("sandboxes", false);
    let source_agreed = restore_retry_source_agreed("sandboxes");
    format!(
        "({deadline}::BIGINT IS NOT NULL
                     AND sandboxes.managed_by = {kubernetes}
                     AND sandboxes.lifecycle_changed_at <
                        NOW() - make_interval(secs => {deadline}::BIGINT)
                     AND NOT EXISTS (
                         SELECT 1
                           FROM sandbox_k8s_executions ip
                          WHERE ip.sandbox_id = sandboxes.id
                            AND ip.active
                            AND ip.pod_ip IS NOT NULL
                     )
                     AND {revert_agreed}
                     AND {source_agreed})"
    )
}

/// The guards that spare a `restoring` row while a restore may still own it:
/// its restore lease is live or ended less than a full age window ago, or its
/// wake's activation attempt is ([`activation_owner_guard`]). `age_param`
/// names the statement's age-threshold bind.
///
/// Legacy writers may refresh `lifecycle_changed_at` and clear the lease, so
/// the lifecycle-age guard remains authoritative for them. Newer writers
/// freeze that source boundary and retain expiry; requiring the same full
/// window after expiry means a renewal gap never makes an active retry
/// immediately reapable.
///
/// With `episode_deadline`, an overdue episode ([`restoring_episode_overdue`])
/// passes the lease and activation-attempt guards, while an unsettled
/// `sandbox_runtime_upgrade_dispatches` row still spares the sandbox so an
/// in-flight restore-upgrade cannot be reverted or failed before settlement.
///
/// It renders a conjunct that starts with a newline and `AND`, on the row
/// named `sandboxes`, so the calling statement must not alias that table.
fn restoring_ownership_guards(
    age_param: &str,
    episode_deadline: Option<EpisodeDeadlineBinds>,
) -> String {
    let owned = restoring_unowned(age_param);
    let ownership = match episode_deadline {
        None => owned,
        Some(binds) => format!("(({owned}) OR {})", restoring_episode_overdue(binds)),
    };
    format!(
        "\n                AND {ownership}
                AND (
                    SELECT 1
                      FROM sandbox_runtime_upgrade_dispatches d
                     WHERE d.sandbox_id = sandboxes.id
                       AND d.settled_at IS NULL
                ) IS NULL
                AND NOT EXISTS (
                    SELECT 1
                      FROM sandbox_migration_claims mc
                     WHERE mc.active_sandbox_id = sandboxes.id
                )"
    )
}

/// Whether no restore may still own a `restoring` row: the condition
/// [`restoring_ownership_guards`] requires without an overdue episode.
///
/// It renders an unparenthesized conjunction (the lease clause `AND` the
/// owner guard): parenthesize it before applying `NOT` or `OR`. It reads the
/// row named `sandboxes`, so the calling statement must not alias that table.
fn restoring_unowned(age_param: &str) -> String {
    let owner_guard = activation_owner_guard(age_param);
    format!(
        "(sandboxes.restore_lease_expires_at IS NULL
                     OR sandboxes.restore_lease_expires_at <
                        NOW() - make_interval(secs => {age_param}::BIGINT)){owner_guard}"
    )
}

/// Spare a row whose active execution's activation-attempt lease is live, or
/// ended less than a full age window ago. `age_param` names the statement's
/// age-threshold bind.
///
/// That lease is the owner of every activation-owned lifecycle
/// ([`is_activation_owned`]): the create, start, resume, wake or restore
/// driving the row, or a start running on a `pausing` or `checkpointing`
/// row. Its TTL outlives any single API-to-node call but not
/// necessarily a whole activation, which makes several in a row, so expiry
/// alone doesn't prove the request is gone; a full age window after it does,
/// the way the restore lease is treated. An owner that finds its row already
/// failed rolls the create back and deletes the sandbox, and a wake that finds
/// it converged or reverted has lost its own transition. A lease with no
/// expiry counts as live, so an unexpected shape spares the row rather than
/// exposing it.
///
/// The expiry is read whether or not an attempt still holds it. An owner that
/// gives up an activation it never dispatched clears its attempt but cuts the
/// expiry to the time it gave up (`give_up_activation_attempt_best_effort`),
/// and the row it leaves behind still waits out the window from then. An
/// execution with neither an attempt nor an expiry (one whose activation
/// finished, or that never took an attempt) has nothing to wait for.
///
/// Every CAS that applies this takes the sandbox row lock first
/// ([`row_locks::lock_id`](crate::row_locks::lock_id)); the candidate select
/// only lists, so it needn't.
///
/// It renders a conjunct that starts with a newline and `AND`, on the row
/// named `sandboxes`, so the calling statement must not alias that table.
fn activation_owner_guard(age_param: &str) -> String {
    format!(
        "
                AND NOT EXISTS (
                    SELECT 1
                      FROM sandbox_k8s_executions owner
                     WHERE owner.sandbox_id = sandboxes.id
                       AND owner.active
                       AND (owner.activation_attempt_expires_at >=
                               NOW() - make_interval(secs => {age_param}::BIGINT)
                            OR (owner.activation_attempt_id IS NOT NULL
                                AND owner.activation_attempt_expires_at IS NULL))
                )"
    )
}

/// Whether a row in `lifecycle` can be owned by a request holding an
/// activation-attempt lease on the active execution: the create, start,
/// resume, or wake or restore bringing the sandbox up, or a start that runs
/// while the row is still `pausing` or `checkpointing` (start materializes an
/// execution from either). The sweep doesn't act on such a row while that
/// lease may still be its owner's; see "Owner check" in the sweeper's module docs.
pub const fn is_activation_owned(lifecycle: SandboxLifecycle) -> bool {
    matches!(
        lifecycle,
        SandboxLifecycle::Creating
            | SandboxLifecycle::Starting
            | SandboxLifecycle::Resuming
            | SandboxLifecycle::Restoring
            | SandboxLifecycle::Pausing
            | SandboxLifecycle::Checkpointing
    )
}

/// Shared evacuation-aware guards layered on top of the plain age predicate.
/// Used identically by [`list_aged_transient_query`] (the probe-first
/// select) and `fail_candidate_query` (the per-row fail CAS), so
/// a row can never be failed under a guard the select did not apply:
///
/// 1. `(evacuation_restore_target IS NULL OR lifecycle = 'suspending')` exempts
///    node-drain's in-flight evacuation **restore** — a marked `restoring` row
///    legitimately polls the rebuilt pod for up to the evacuate-timeout (the
///    same order of magnitude as this sweep's default age) and has its own
///    re-drive path ([`crate::evacuation_restores::pending`] + `restore_in_flight`),
///    so the backstop must not race it. The clear-trigger only keeps the marker
///    on `suspending`/`suspended`/`restoring`, and `suspended` isn't sweepable,
///    so `restoring` is the only lifecycle this exemption actually spares. A
///    marked `suspending` row is deliberately *not* spared by this clause —
///    guard 2 handles the only `suspending` case worth sparing.
///
/// 2. The `suspending` arm carries one extra guard the other transient
///    lifecycles do not: an evacuation-marked row with recoverable published
///    state is owned by node-drain redrive. For new rows that is a persisted
///    `current_local_artifact_id`, even before backup enqueue; for nullable
///    rollout-skew rows it is a current-cycle `creating` or `ready` snapshot.
///    Aging either form to `failed` would clear the marker before redrive can
///    continue. A marked suspend with no recoverable state still ages out.
///
/// 3. Every activation-owned lifecycle ([`is_activation_owned`]) spares a
///    row while its owner may still be alive; see [`activation_owner_guard`].
///
/// `episode_deadline` names the binds of the restoring-episode deadline for a
/// `restoring` row's select, which waives its lease and owner guards once the
/// episode is overdue (see [`restoring_ownership_guards`]). The fail CAS
/// passes `None`: an overdue episode is reverted, never failed, under a live
/// owner.
///
/// It renders a conjunct that starts with `AND`, on the row named
/// `sandboxes`, so the calling statement must not alias that table, and it
/// reads the age threshold from `$3`.
fn evacuation_guards(
    lifecycle: SandboxLifecycle,
    episode_deadline: Option<EpisodeDeadlineBinds>,
) -> String {
    let recoverable_snapshot_guard = if lifecycle == SandboxLifecycle::Suspending {
        let recoverable = recoverable_suspend_snapshot_exists("sandboxes");
        format!(
            "\n                AND NOT (\n                    sandboxes.evacuation_restore_target IS NOT NULL\n                    AND {recoverable}\n                )"
        )
    } else {
        String::new()
    };
    let ownership_guards = if lifecycle == SandboxLifecycle::Restoring {
        restoring_ownership_guards("$3", episode_deadline)
    } else {
        let owner_guard = if is_activation_owned(lifecycle) {
            activation_owner_guard("$3")
        } else {
            String::new()
        };
        format!(
            "{owner_guard}
                AND (
                    SELECT 1
                      FROM sandbox_runtime_upgrade_dispatches d
                     WHERE d.sandbox_id = sandboxes.id
                       AND d.settled_at IS NULL
                ) IS NULL
                AND NOT EXISTS (
                    SELECT 1
                      FROM sandbox_migration_claims mc
                     WHERE mc.active_sandbox_id = sandboxes.id
                )"
        )
    };
    format!(
        "AND (sandboxes.evacuation_restore_target IS NULL OR sandboxes.lifecycle = 'suspending')
            AND sandboxes.lifecycle_changed_at < NOW() - make_interval(secs => $3::BIGINT){recoverable_snapshot_guard}{ownership_guards}"
    )
}

/// The `sandboxes.evacuation_restore_target` marker: the lifecycle a node
/// drain's evacuation leaves a sandbox in once it has moved it off its node.
/// A suspend evacuation records the pre-evacuation lifecycle, `started` or
/// `paused`, and a stopped resident's re-placement records `stopped`
/// ([`crate::drain`]). These are the values the column's CHECK admits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EvacuationRestoreTarget {
    Started,
    Paused,
    Stopped,
}

impl EvacuationRestoreTarget {
    /// The stored string, which [`FromStr`] accepts back.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Paused => "paused",
            Self::Stopped => "stopped",
        }
    }

    /// The lifecycle the marker names.
    pub const fn lifecycle(self) -> SandboxLifecycle {
        match self {
            Self::Started => SandboxLifecycle::Started,
            Self::Paused => SandboxLifecycle::Paused,
            Self::Stopped => SandboxLifecycle::Stopped,
        }
    }
}

impl fmt::Display for EvacuationRestoreTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A stored marker that isn't an [`EvacuationRestoreTarget`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EvacuationRestoreTargetParseError {
    /// Not a lifecycle at all. Displays as [`SandboxLifecycle`]'s own parse
    /// error.
    #[error(transparent)]
    UnknownLifecycle(#[from] SandboxLifecycleParseError),
    /// A lifecycle the marker never holds.
    #[error("sandbox lifecycle '{0}' is not an evacuation restore target")]
    NotATarget(SandboxLifecycle),
}

/// Parses as [`SandboxLifecycle`] does, exactly and without trimming or case
/// folding, then keeps the three lifecycles the marker holds.
impl FromStr for EvacuationRestoreTarget {
    type Err = EvacuationRestoreTargetParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.parse::<SandboxLifecycle>()? {
            SandboxLifecycle::Started => Ok(Self::Started),
            SandboxLifecycle::Paused => Ok(Self::Paused),
            SandboxLifecycle::Stopped => Ok(Self::Stopped),
            other => Err(EvacuationRestoreTargetParseError::NotATarget(other)),
        }
    }
}

/// The candidate select's binds ([`list_aged_transient_query`]) for
/// [`restoring_episode_overdue`].
const LIST_EPISODE_DEADLINE: EpisodeDeadlineBinds = EpisodeDeadlineBinds {
    deadline: "$6",
    kubernetes: "$5",
};

/// Snapshot fact for the candidate select, chosen per lifecycle to match
/// `sandbox_portability`'s guidance:
///
/// * `restoring` — the same pre-restore source window used by restore retry
///   selection. A failed restore branch can publish a later artifact; the
///   sweeper must treat the pre-restore source as recoverable without treating
///   that late branch as a safe suspended restore source.
/// * every other lifecycle — placement-freshness
///   ([`fresh_ready_capture_exists`]). The fact is diagnostic only there: the
///   decision table never reverts a non-`restoring` row, because a backup
///   matched by the never-cleared-on-wake artifact pointer is the previous
///   suspend cycle's bytes (see the sweeper's `classify::decide`).
fn ready_snapshot_predicate(lifecycle: SandboxLifecycle) -> String {
    if lifecycle == SandboxLifecycle::Restoring {
        let source_snapshot = restore_retry_source_capture_exists("sandboxes");
        let pinnable_pre_claim = restore_pinnable_pre_claim_capture_exists("sandboxes");
        let k8s_source = restore_retry_source_snapshot_exists("sandboxes");
        format!(
            "({source_snapshot} OR {pinnable_pre_claim} OR (sandboxes.managed_by = $5 AND {k8s_source}))"
        )
    } else {
        fresh_ready_capture_exists("sandboxes")
    }
}

/// Build the candidate select for `lifecycle`: aged rows listed **without**
/// flipping anything. Bind order: `$1` = `managed_by`, `$2` = lifecycle
/// string, `$3` = age threshold seconds (`BIGINT`), `$4` = batch limit, `$5` =
/// `SubstrateKind::Kubernetes` (the routability fragment's substrate), `$6` =
/// the restoring-episode deadline in seconds (`BIGINT`, NULL when off).
///
/// A `restoring` row whose episode is overdue (`restoring_episode_overdue`)
/// is listed whatever its restore lease and activation attempt say. It
/// reports `episode_overdue` when those would have spared it.
///
/// Carries everything classification needs: the row's actual age, the
/// evacuation wake target, the per-lifecycle ready-snapshot fact
/// (`ready_snapshot_predicate` — both branches keep the artifact-identity
/// guard for rows that carry `current_local_artifact_id`, so only an
/// exact-artifact backup counts), and the node from the row's **active
/// execution** (`sandbox_k8s_executions`), not `sandboxes.active_node_id`,
/// which is NULL for this population.
///
/// It also carries that execution's `(pod_name, pod_uid)`, which becomes the
/// retire's pod-identity fence. Capturing it here — before the probe, before
/// the act-phase CAS — is what makes it evidence: a fence read at retire time
/// would describe whatever replaced the pod, which is precisely the thing the
/// fence has to refuse.
///
/// Ordered by `random()`, not oldest-first: deferred/inconclusive candidates
/// stay in the set across ticks, so a strict oldest-first `LIMIT` would let a
/// batch of unreachable rows permanently starve the resolvable ones behind
/// them. Same rationale as the sweeper's command-ready-pending list.
///
/// Extracted as a builder so the production query string is the exact one
/// exercised by the Postgres-backed tests, with no drift between them.
pub fn list_aged_transient_query(lifecycle: SandboxLifecycle) -> String {
    let guards = evacuation_guards(lifecycle, Some(LIST_EPISODE_DEADLINE));
    // Reported only when the deadline is what let the row through, so the
    // outcome it labels is a revert that overrode a live owner.
    let episode_overdue = if lifecycle == SandboxLifecycle::Restoring {
        let overdue = restoring_episode_overdue(LIST_EPISODE_DEADLINE);
        let unowned = restoring_unowned("$3");
        format!("({overdue} AND NOT ({unowned}))")
    } else {
        // Referenced either way, so every lifecycle's select takes the same
        // binds.
        "($6::BIGINT IS NULL AND FALSE)".to_owned()
    };
    let ready_snapshot = ready_snapshot_predicate(lifecycle);
    // The same routability contract the node published-state handler gates
    // its own `restoring -> started` convergence on: `started` in the K8s
    // substrate promises an active running execution with a pod IP, so the
    // converge arm needs this fact to avoid asserting it blindly.
    let routable_execution = routable_execution_or_non_k8s("sandboxes", "$5");
    format!(
        "SELECT sandboxes.id,
                EXTRACT(EPOCH FROM (NOW() - sandboxes.lifecycle_changed_at))::BIGINT AS age_secs,
                sandboxes.evacuation_restore_target,
                ({ready_snapshot}) AS ready_snapshot,
                sandboxes.preserve_local_artifact_on_restore_failure AS fork_restore,
                e.k8s_node_name,
                e.pod_name,
                e.activation_attempt_id,
                NULLIF(BTRIM(e.pod_uid), '') AS pod_uid,
                e.route_activation_id,
                e.generation,
                ({routable_execution}) AS routable_execution,
                COALESCE(
                    e.activation_attempt_expires_at <
                        NOW() - make_interval(secs => $3::BIGINT),
                    FALSE
                ) AS activation_abandoned,
                {episode_overdue} AS episode_overdue
           FROM sandboxes
           LEFT JOIN sandbox_k8s_executions e
             ON e.sandbox_id = sandboxes.id AND e.active
          WHERE sandboxes.managed_by = $1
            AND sandboxes.lifecycle = $2
            {guards}
          ORDER BY random()
          LIMIT $4"
    )
}

/// One row of [`list_aged_transient_query`]. Columns are read by name, so
/// reordering the `SELECT` list cannot shift values into the wrong fields.
pub struct AgedTransientRow {
    pub id: SandboxId,
    pub age_secs: i64,
    /// `None` when the row carries no marker. An `Err` is a stored value
    /// that doesn't parse, which the column's CHECK rules out; it fails
    /// neither the row nor the select, and the caller decides what it means.
    pub evacuation_restore_target:
        Option<Result<EvacuationRestoreTarget, EvacuationRestoreTargetParseError>>,
    pub ready_snapshot: bool,
    pub fork_restore: bool,
    pub k8s_node_name: Option<String>,
    pub routable_execution: bool,
    pub activation_abandoned: bool,
    pub episode_overdue: bool,
    pub pod_name: Option<String>,
    pub activation_attempt_id: Option<SandboxActivationAttemptId>,
    pub generation: Option<i64>,
    pub pod_uid: Option<PodUid>,
    pub route_activation_id: Option<SandboxActivationAttemptId>,
}

impl<'r> sqlx::FromRow<'r, sqlx::postgres::PgRow> for AgedTransientRow {
    fn from_row(row: &'r sqlx::postgres::PgRow) -> Result<Self, sqlx::Error> {
        use sqlx::Row;
        let evacuation_restore_target: Option<String> = row.try_get("evacuation_restore_target")?;
        Ok(Self {
            id: row.try_get("id")?,
            age_secs: row.try_get("age_secs")?,
            evacuation_restore_target: evacuation_restore_target.map(|raw| raw.parse()),
            ready_snapshot: row.try_get("ready_snapshot")?,
            fork_restore: row.try_get("fork_restore")?,
            k8s_node_name: row.try_get("k8s_node_name")?,
            routable_execution: row.try_get("routable_execution")?,
            activation_abandoned: row.try_get("activation_abandoned")?,
            episode_overdue: row.try_get("episode_overdue")?,
            pod_name: row.try_get("pod_name")?,
            activation_attempt_id: row.try_get("activation_attempt_id")?,
            generation: row.try_get("generation")?,
            pod_uid: row.try_get("pod_uid")?,
            route_activation_id: row.try_get("route_activation_id")?,
        })
    }
}

/// List up to `limit` aged `lifecycle` rows of the `managed_by` substrate
/// ([`list_aged_transient_query`]), changing nothing. A
/// `restoring_episode_deadline` of `None` turns the deadline off.
pub async fn list_aged_transient(
    executor: impl Executor<'_>,
    managed_by: &str,
    lifecycle: SandboxLifecycle,
    age: PositiveDuration,
    limit: i64,
    restoring_episode_deadline: Option<PositiveDuration>,
) -> Result<Vec<AgedTransientRow>, DbError> {
    let query = list_aged_transient_query(lifecycle);
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(sql!(query.as_str())))
        .bind(managed_by)
        .bind(lifecycle.to_string())
        .bind(secs_bind(age))
        .bind(limit)
        .bind(SubstrateKind::Kubernetes)
        .bind(restoring_episode_deadline.map(secs_bind))
        .fetch_all(executor.into_sqlx())
        .await?)
}

/// Candidate query for the command-ready-pending reaper. Bind order: `$1` =
/// `managed_by`, `$2` = age threshold seconds (`BIGINT`), `$3` = batch limit.
/// `lifecycle_changed_at` is the age clock because the create preserve path
/// sets the marker in the same write that flips the row to `started`.
///
/// Ordered by `random()`, not oldest-first: a probe outcome of `Unreachable`
/// leaves the row unchanged, so a strict oldest-first `LIMIT` would re-select
/// the same front rows every tick and let a batch of stuck/unreachable rows
/// permanently starve the ready/wedged candidates behind them. Random sampling
/// gives every candidate a fair shot each tick — healed/reaped rows leave the
/// set, and no fixed front-of-queue can monopolize the batch. The matching set
/// (aged, never-retried preserved creates) is small, so the random sort is
/// cheap.
pub(crate) const LIST_COMMAND_READY_PENDING_SQL: &str = sql!(
    "SELECT
         s.id,
         EXTRACT(EPOCH FROM (NOW() - s.lifecycle_changed_at))::BIGINT AS age_secs,
         e.pod_name,
         e.activation_attempt_id,
         NULLIF(BTRIM(e.pod_uid), '') AS pod_uid,
         e.route_activation_id,
         e.generation
     FROM sandboxes s
     LEFT JOIN sandbox_k8s_executions e
       ON e.sandbox_id = s.id AND e.active
     WHERE s.managed_by = $1
       AND s.lifecycle = 'started'
       AND s.command_ready_pending = true
       AND s.lifecycle_changed_at < NOW() - make_interval(secs => $2)
     ORDER BY random()
     LIMIT $3"
);

/// One row of `LIST_COMMAND_READY_PENDING_SQL`: a `started` row whose
/// `command_ready_pending` marker outlived the age, with its active
/// execution's pod identity when it has one.
#[derive(sqlx::FromRow)]
pub struct CommandReadyPendingRow {
    pub id: SandboxId,
    pub age_secs: i64,
    pub pod_name: Option<String>,
    pub activation_attempt_id: Option<SandboxActivationAttemptId>,
    pub generation: Option<i64>,
    pub pod_uid: Option<PodUid>,
    pub route_activation_id: Option<SandboxActivationAttemptId>,
}

/// List up to `limit` `started` rows of the `managed_by` substrate whose
/// `command_ready_pending` marker is older than `age` on the database clock
/// (`LIST_COMMAND_READY_PENDING_SQL`), changing nothing.
pub async fn list_command_ready_pending(
    executor: impl Executor<'_>,
    managed_by: &str,
    age: PositiveDuration,
    limit: i64,
) -> Result<Vec<CommandReadyPendingRow>, DbError> {
    Ok(sqlx::query_as(LIST_COMMAND_READY_PENDING_SQL)
        .bind(managed_by)
        .bind(secs_bind(age))
        .bind(limit)
        .fetch_all(executor.into_sqlx())
        .await?)
}

/// Lock the sandbox's row `FOR UPDATE` when it belongs to the `managed_by`
/// substrate, and return its `placement_changed_at`: the outer `None` when no
/// such row exists. The lock lasts until the caller's transaction ends.
///
/// The revert to `suspended` takes it before the active execution's lock, so
/// its execution check can't race a new claim, and reads the placement clock
/// the revert's CAS clears while holding it. The caller must pass its open
/// transaction.
pub async fn lock_placement_changed_at<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    managed_by: &str,
) -> Result<Option<Option<OffsetDateTime>>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar(sql!(
        "SELECT placement_changed_at
           FROM sandboxes
          WHERE id = $1
            AND managed_by = $2
            FOR UPDATE"
    ))
    .bind(sandbox_id)
    .bind(managed_by)
    .fetch_optional(tx.into_sqlx())
    .await?)
}

/// Heal query: clear the marker on a probe-confirmed-ready row. Bind order:
/// `$1` = sandbox id, `$2` = `managed_by`. Lifecycle is left untouched.
pub(crate) const HEAL_COMMAND_READY_PENDING_SQL: &str = sql!(
    "UPDATE sandboxes
     SET command_ready_pending = false
     WHERE id = $1
       AND managed_by = $2
       AND command_ready_pending = true"
);

/// Clear `command_ready_pending` on a `started` row the sweeper's guest probe
/// found command-ready (`HEAL_COMMAND_READY_PENDING_SQL`).
///
/// Writes an **observed projection**: the probe's answer. No lifecycle
/// predicate of its own; it re-checks only that the marker is still set.
pub async fn heal_command_ready_pending(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    managed_by: &str,
) -> Result<(), DbError> {
    sqlx::query(HEAL_COMMAND_READY_PENDING_SQL)
        .bind(sandbox_id)
        .bind(managed_by)
        .execute(executor.into_sqlx())
        .await?;
    Ok(())
}

/// Reap CAS: flip a wedged `started` + marker row to `failed`. Bind order:
/// `$1` = sandbox id, `$2` = `managed_by`. It returns the reap's write token:
/// the `LIFECYCLE_WRITE_TOKEN` expression, spelled out because a `sql!`
/// literal cannot interpolate it. Keep the two identical, or the reap's undo
/// never matches. No row means a concurrent heal or transition dropped it out
/// of the predicate. The `sandboxes_lifecycle_changed_at` and
/// `sandboxes_clear_command_ready_pending` triggers fire on the resulting
/// `started` -> `failed` change, so no follow-up write is needed.
pub(crate) const REAP_COMMAND_READY_PENDING_SQL: &str = sql!(
    "UPDATE sandboxes
     SET lifecycle = 'failed'
     WHERE id = $1
       AND managed_by = $2
       AND lifecycle = 'started'
       AND command_ready_pending = true
     RETURNING to_char(lifecycle_changed_at, 'YYYY-MM-DD HH24:MI:SS.US')"
);

/// Fail a `started` row whose `command_ready_pending` marker outlived the
/// reaper's age and whose guest probe found it wedged
/// (`REAP_COMMAND_READY_PENDING_SQL`). Returns the reap's write token
/// (`LIFECYCLE_WRITE_TOKEN`), or `None` when a heal or another transition
/// got there first.
///
/// Writes an **inference**: the sweeper concluding the preserved create will
/// never become ready. The age the caller listed it under is not re-checked
/// here; the `started` and marker predicates are the whole guard.
pub async fn reap_command_ready_pending(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    managed_by: &str,
) -> Result<Option<String>, DbError> {
    Ok(
        sqlx::query_scalar::<_, String>(REAP_COMMAND_READY_PENDING_SQL)
            .bind(sandbox_id)
            .bind(managed_by)
            .fetch_optional(executor.into_sqlx())
            .await?,
    )
}

/// Put a reaped row back, bound to the reap's own write. Restores the marker
/// explicitly: the trigger that cleared it on the way to `failed` does not put
/// it back, and without it the row leaves the reaper for good.
fn undo_reap_command_ready_pending_query() -> String {
    format!(
        "UPDATE sandboxes
            SET lifecycle = 'started',
                command_ready_pending = TRUE
          WHERE id = $1
            AND managed_by = $2
            AND lifecycle = 'failed'
            AND {LIFECYCLE_WRITE_TOKEN} = $3
          RETURNING id"
    )
}

/// Undo [`reap_command_ready_pending`] when the retire it was meant to enable
/// was refused, bound to the reap's `write_token`. Returns whether the row
/// went back to `started` with its marker.
///
/// Writes an **operation step**: the reap's compensation. A row that left
/// `failed`, or was failed again by another write, holds a different token
/// and is left alone.
pub async fn undo_reap_command_ready_pending(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    managed_by: &str,
    write_token: &str,
) -> Result<bool, DbError> {
    let restored = sqlx::query_scalar::<_, SandboxId>(sqlx::AssertSqlSafe(sql!(
        undo_reap_command_ready_pending_query()
    )))
    .bind(sandbox_id)
    .bind(managed_by)
    .bind(write_token)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(restored.is_some())
}

/// What the fail CAS re-checks beyond the candidate select's guards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailGuard {
    /// Only the candidate select's guards.
    Aged,
    /// Also that no activation-completion receipt can still finish the row:
    /// its active execution isn't both routable and holding an attempt. The
    /// sweep fails an alive abandoned create unless a receipt can still move
    /// it to `started`, which takes a routable execution and the attempt the
    /// receipt matches on. So a pod IP committed between the select and the
    /// CAS (a read of the pod records one) makes the CAS claim nothing while
    /// an attempt is held, and an attempt claimed in between does too while
    /// the execution is routable. An owner that gave its activation up holds
    /// no attempt, so a routable row it left behind still fails. The pod-IP
    /// write doesn't take the sandbox row lock, so one that lands after the
    /// CAS, before the retire, isn't caught: the retire's pod fence checks the
    /// pod's identity, not its IP.
    NoPendingReceipt,
}

/// Build the per-row fail CAS for `lifecycle`. Bind order: `$1` =
/// `managed_by`, `$2` = lifecycle string, `$3` = age threshold seconds
/// (`BIGINT`), `$4` = sandbox id. The returned write token
/// (`LIFECYCLE_WRITE_TOKEN`) reports whether this call claimed the row; the
/// predicate repeats every guard the candidate select applied (see
/// `evacuation_guards`) plus the age window, so a row that exited the
/// transient lifecycle between select and act is left alone.
///
/// The shared guards require a full age window after the last restore lease
/// expiry. The lifecycle clock protects legacy NULL-lease writers; retained
/// expiry is the independent activity clock for newer writers.
///
/// [`FailGuard::NoPendingReceipt`] also requires that the row's active
/// execution isn't both routable (`running` with a pod IP) and holding an
/// activation attempt, the state in which a completion receipt can still move
/// it to `started`.
pub(crate) fn fail_candidate_query(lifecycle: SandboxLifecycle, guard: FailGuard) -> String {
    let guards = evacuation_guards(lifecycle, None);
    let routable_guard = match guard {
        FailGuard::Aged => String::new(),
        FailGuard::NoPendingReceipt => format!(
            "\n            AND NOT ({} AND EXISTS (\
             \n                SELECT 1\
             \n                  FROM sandbox_k8s_executions held\
             \n                 WHERE held.sandbox_id = sandboxes.id\
             \n                   AND held.active\
             \n                   AND held.activation_attempt_id IS NOT NULL\
             \n            ))",
            routable_k8s_execution_exists("sandboxes")
        ),
    };
    format!(
        "UPDATE sandboxes
            SET lifecycle = 'failed'
          WHERE managed_by = $1
            AND lifecycle = $2
            {guards}{routable_guard}
            AND id = $4
          RETURNING {LIFECYCLE_WRITE_TOKEN}"
    )
}

/// Fail an aged `lifecycle` row the sweeper's decision gave up on
/// (`fail_candidate_query`). Returns the fail's write token
/// (`LIFECYCLE_WRITE_TOKEN`), or `None` when the row left the predicate
/// between the select and this CAS.
///
/// Writes an **inference**: the sweeper's age limit concluding that the
/// transition is wedged. It re-checks every guard the candidate select applied
/// and the age window itself. For an activation-owned `lifecycle`
/// ([`is_activation_owned`]) the caller runs it in a transaction that already
/// holds the sandbox row lock, so the owner guard sees any attempt claimed
/// while it waited; for the others it runs on the pool.
pub async fn fail_aged_candidate(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    managed_by: &str,
    lifecycle: SandboxLifecycle,
    age: PositiveDuration,
    guard: FailGuard,
) -> Result<Option<String>, DbError> {
    let query = fail_candidate_query(lifecycle, guard);
    Ok(
        sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql!(query.as_str())))
            .bind(managed_by)
            .bind(lifecycle.to_string())
            .bind(secs_bind(age))
            .bind(sandbox_id)
            .fetch_optional(executor.into_sqlx())
            .await?,
    )
}

/// Put an aged-out row back, bound to the fail CAS's own write.
fn undo_fail_aged_candidate_query() -> String {
    format!(
        "UPDATE sandboxes
            SET lifecycle = $3
          WHERE id = $1
            AND managed_by = $2
            AND lifecycle = 'failed'
            AND {LIFECYCLE_WRITE_TOKEN} = $4
          RETURNING id"
    )
}

/// Undo the sweeper's fail of an aged `lifecycle` row when the retire it was
/// meant to enable was refused, bound to the fail's `write_token`. Returns
/// whether the row went back to `lifecycle`.
///
/// Writes an **operation step**: the fail's compensation. Only the token
/// guards which write it undoes; the caller supplies the lifecycle the fail
/// started from.
///
/// It puts back only the lifecycle. A fail from `suspending` or `restoring`
/// fired triggers that cleared the evacuation marker and its restore backoff
/// and, from `restoring`, also the restore lease and
/// `preserve_local_artifact_on_restore_failure`; none of that comes back. The
/// sweeper therefore never undoes a fail from either lifecycle (its
/// `Reconciler::fail_candidate`) and leaves such a row `failed`.
pub async fn undo_fail_aged_candidate(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    managed_by: &str,
    lifecycle: SandboxLifecycle,
    write_token: &str,
) -> Result<bool, DbError> {
    let restored = sqlx::query_scalar::<_, SandboxId>(sqlx::AssertSqlSafe(sql!(
        undo_fail_aged_candidate_query()
    )))
    .bind(sandbox_id)
    .bind(managed_by)
    .bind(lifecycle.to_string())
    .bind(write_token)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(restored.is_some())
}

/// Lease-guarded converge CAS: flip an aged, probe-verified-alive `restoring`
/// row to its wake target. Bind order: `$1` = `managed_by`, `$2` = age
/// threshold seconds (`BIGINT`), `$3` = sandbox id, `$4` = target lifecycle
/// (`'started'` or `'paused'`), `$5` = `SubstrateKind::Kubernetes` (the
/// routability fragment's substrate).
///
/// The restore-lease guard mirrors the user-restore claim's semantics. An
/// unexpired lease means a restore attempt is still actively driving the row.
/// A recently expired lease may only be a renewal gap, so the row must remain
/// quiet for the complete age threshold before convergence. The
/// `sandboxes_clear_restore_lease` and
/// `sandboxes_clear_evacuation_restore_target` triggers clear the lease and
/// marker on the resulting transition out of `restoring`.
///
/// The routability predicate is re-checked **inside** the CAS, not only in
/// the act phase, because the act-phase proof (candidate-select fact or
/// kube-verified hydration) is stale the moment a concurrent wake replaces
/// the active execution — `replace_active_execution_claim_if_generation`
/// retires the routable row and inserts a fresh `creating` generation with no
/// `pod_ip` while the sandbox row is still `restoring` (reachable once the
/// restore lease has expired, since the lease TTL is far below the sweep age
/// threshold). The wake target is a contract that a routable execution exists
/// *at flip time*; if the execution changed underneath, the CAS claims
/// nothing and the in-flight wake keeps ownership of the row.
///
/// It also repeats the select's `activation_owner_guard`. Materialization
/// sets the restore lease and the wake's activation attempt to the same
/// ownership window, so the two usually end together, but the restore-lease
/// clause above lets a row whose restore lease was cleared through, and the
/// attempt is still the wake's. Converging under a live wake would make its
/// own `restoring -> started` CAS lose.
pub(crate) fn converge_restoring_query() -> String {
    let routable_execution = routable_execution_or_non_k8s("sandboxes", "$5");
    let owner_guard = activation_owner_guard("$2");
    format!(
        "UPDATE sandboxes
        SET lifecycle = $4
      WHERE managed_by = $1
        AND lifecycle = 'restoring'
        AND lifecycle_changed_at < NOW() - make_interval(secs => $2::BIGINT)
        AND (restore_lease_expires_at IS NULL
             OR restore_lease_expires_at < NOW() - make_interval(secs => $2::BIGINT))
        AND {routable_execution}{owner_guard}
        AND (
            SELECT 1
              FROM sandbox_runtime_upgrade_dispatches d
             WHERE d.sandbox_id = sandboxes.id
               AND d.settled_at IS NULL
        ) IS NULL
        AND NOT EXISTS (
            SELECT 1
              FROM sandbox_migration_claims mc
             WHERE mc.active_sandbox_id = sandboxes.id
        )
        AND id = $3
      RETURNING id"
    )
}

/// Converge an aged `restoring` row whose restore the sweeper's probe found
/// alive to its wake `target` (`converge_restoring_query`). Returns whether
/// the row converged.
///
/// Writes an **inference**: the sweeper concluding that an abandoned restore
/// finished. The caller runs it in a transaction that already holds the
/// sandbox row lock, so the owner guard sees any attempt claimed while it
/// waited. The caller must pass its open transaction.
pub async fn converge_restoring<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    managed_by: &str,
    target: SandboxLifecycle,
    age: PositiveDuration,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let claimed =
        sqlx::query_scalar::<_, SandboxId>(sqlx::AssertSqlSafe(sql!(converge_restoring_query())))
            .bind(managed_by)
            .bind(secs_bind(age))
            .bind(sandbox_id)
            .bind(target.as_str())
            .bind(SubstrateKind::Kubernetes)
            .fetch_optional(tx.into_sqlx())
            .await?;
    Ok(claimed.is_some())
}

/// Build the revert-to-suspended CAS. Bind order: `$1` = `managed_by`, `$2` =
/// lifecycle string, `$3` = age threshold seconds (`BIGINT`), `$4` = sandbox
/// id, `$5` = the restoring-episode deadline in seconds (`BIGINT`, NULL when
/// off), `$6` = `SubstrateKind::Kubernetes`.
///
/// Re-checks the snapshot predicate inside the CAS (not just at select time)
/// because `suspended` is a contract: a restore path trusts that a suspended
/// row has a restorable snapshot behind it. If the snapshot disappeared
/// between select and act (retention sweep, storage delete) the CAS claims
/// nothing and the row defers to the next tick.
///
/// Three guards beyond the select's, so classification drift can never widen
/// revert eligibility at the SQL level:
///
/// * `lifecycle = 'restoring'` — hard pin (in addition to the `$2` bind).
///   Only `restoring` rows have a provably-current snapshot; for every other
///   transient lifecycle the artifact pointer (never cleared on wake) matches
///   the *previous* cycle's backup, and reverting would silently restore
///   pre-wake bytes (see the sweeper's `classify::decide`).
/// * the restore-lease guard, mirroring the converge CAS: an unexpired or
///   recently expired lease means a restore attempt may still own the row;
///   reclaim waits one complete age window after expiry.
/// * the suspended-revert-safe restore snapshot predicate, so a late artifact
///   published by a failed restore branch can't become the snapshot a later
///   suspended restore selects.
///
/// It also clears `placement_changed_at` (see the sweeper's
/// `SweepSink::revert_to_suspended`), and repeats the select's
/// `activation_owner_guard`, for the same reason as
/// [`converge_restoring_query`]: a row whose restore lease was cleared may
/// still have a live wake's activation attempt. An overdue episode
/// (`restoring_episode_overdue`) waives the lease and owner guards, as in the
/// select; the converge CAS never does, since only a restore that reached a
/// pod IP can converge.
pub(crate) fn revert_to_suspended_query() -> String {
    let ready_snapshot = restore_retry_suspended_revert_capture_exists("sandboxes");
    let pinnable_revert_snapshot = restore_retry_pinnable_revert_snapshot_exists("sandboxes");
    let k8s_agreed = restore_retry_suspended_revert_agreed("sandboxes", false);
    let ownership_guards = restoring_ownership_guards("$3", Some(REVERT_EPISODE_DEADLINE));
    format!(
        "UPDATE sandboxes
            SET lifecycle = 'suspended',
                placement_changed_at = NULL
          WHERE managed_by = $1
            AND lifecycle = $2
            AND lifecycle = 'restoring'
            AND lifecycle_changed_at < NOW() - make_interval(secs => $3::BIGINT)
            AND (($1 <> $6 AND ({ready_snapshot} OR {pinnable_revert_snapshot}))
                 OR ($1 = $6 AND {k8s_agreed})){ownership_guards}
            AND id = $4
          RETURNING {LIFECYCLE_WRITE_TOKEN}"
    )
}

/// [`revert_to_suspended_query`] with abandoned-restore retirement disabled:
/// the same guards, moving only the lifecycle. The execution, placement and
/// placement clock stay, and the cleanup that follows retires the execution
/// under the candidate's fence, refusing a pod that came up since.
fn revert_to_suspended_lifecycle_only_query() -> String {
    let ready_snapshot = restore_retry_suspended_revert_capture_exists("sandboxes");
    let pinnable_revert_snapshot = restore_retry_pinnable_revert_snapshot_exists("sandboxes");
    let k8s_agreed = restore_retry_suspended_revert_agreed("sandboxes", true);
    let ownership_guards = restoring_ownership_guards("$3", Some(REVERT_EPISODE_DEADLINE));
    format!(
        "UPDATE sandboxes
            SET lifecycle = 'suspended'
          WHERE managed_by = $1
            AND lifecycle = $2
            AND lifecycle = 'restoring'
            AND lifecycle_changed_at < NOW() - make_interval(secs => $3::BIGINT)
            AND (($1 <> $6 AND ({ready_snapshot} OR {pinnable_revert_snapshot}))
                 OR ($1 = $6 AND {k8s_agreed})){ownership_guards}
            AND id = $4
          RETURNING {LIFECYCLE_WRITE_TOKEN}"
    )
}

/// Revert an abandoned `restoring` row to `suspended` and clear its
/// `placement_changed_at` (`revert_to_suspended_query`), the form used when
/// the caller retires the restore's execution in the same transaction.
/// Returns the revert's write token (`LIFECYCLE_WRITE_TOKEN`), or `None`
/// when the row no longer qualifies.
///
/// Writes an **inference**: the sweeper concluding the restore is abandoned
/// and its pre-restore snapshot is what the row should rest on.
/// `restoring_episode_deadline` (`None` turns it off) lets an overdue episode
/// through the lease and owner guards (`restoring_episode_overdue`).
///
/// The caller holds the sandbox row lock, and the active execution's lock
/// when there is one, before this runs. In the same transaction it then
/// retires the execution its candidate observed and, once that retire
/// matches, calls [`unplace_reverted_restore`]; for a candidate that observed
/// no execution it only checks that none is active. It rolls the revert back
/// when the execution is not the one its candidate observed, or when the
/// candidate has no usable record of it. The caller must pass its open
/// transaction.
pub async fn revert_to_suspended<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    managed_by: &str,
    lifecycle: SandboxLifecycle,
    age: PositiveDuration,
    restoring_episode_deadline: Option<PositiveDuration>,
) -> Result<Option<String>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(
        sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql!(revert_to_suspended_query())))
            .bind(managed_by)
            .bind(lifecycle.to_string())
            .bind(secs_bind(age))
            .bind(sandbox_id)
            .bind(restoring_episode_deadline.map(secs_bind))
            .bind(SubstrateKind::Kubernetes)
            .fetch_optional(tx.into_sqlx())
            .await?,
    )
}

/// [`revert_to_suspended`] moving only the lifecycle
/// (`revert_to_suspended_lifecycle_only_query`), the form used when the
/// caller leaves the execution for its cleanup to retire under the
/// candidate's fence. The same guards and binds, the same write token.
///
/// Writes an **inference**, as [`revert_to_suspended`] does. The caller takes
/// the same locks first. The caller must pass its open transaction.
pub async fn revert_to_suspended_lifecycle_only<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    managed_by: &str,
    lifecycle: SandboxLifecycle,
    age: PositiveDuration,
    restoring_episode_deadline: Option<PositiveDuration>,
) -> Result<Option<String>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql!(
        revert_to_suspended_lifecycle_only_query()
    )))
    .bind(managed_by)
    .bind(lifecycle.to_string())
    .bind(secs_bind(age))
    .bind(sandbox_id)
    .bind(restoring_episode_deadline.map(secs_bind))
    .bind(SubstrateKind::Kubernetes)
    .fetch_optional(tx.into_sqlx())
    .await?)
}

/// Unplace a row [`revert_to_suspended`] just reverted, once its caller has
/// retired the restore's execution: the retired execution no longer places
/// the row, and a `suspended` row left reading as placed is one nothing
/// revisits.
///
/// Writes an **inference**, the revert's consequence for placement. It has no
/// predicate beyond the id, no lifecycle guard of its own: it relies on the
/// revert CAS and the execution retire before it in the caller's transaction,
/// under the sandbox row lock the caller took first. The caller must pass
/// its open transaction.
pub async fn unplace_reverted_restore<C>(tx: &mut C, sandbox_id: SandboxId) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "UPDATE sandboxes
                SET placement = 'unplaced',
                    active_node_id = NULL
              WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// Put a reverted row back, bound to the revert's own write.
///
/// Restores the `placement_changed_at` a retiring revert cleared (a clock
/// still set, by a lifecycle-only revert or a pod bind since, is kept), and
/// `preserve_local_artifact_on_restore_failure` alongside the lifecycle:
/// leaving `restoring` fired `sandboxes_clear_restore_lease`, which clears
/// it, and a fork restore that came back without its preservation
/// contract could discard the local artifact it was supposed to keep. The
/// lease itself is deliberately *not* restored — another actor may hold one by
/// now.
pub(crate) fn undo_revert_to_suspended_query() -> String {
    format!(
        "UPDATE sandboxes
            SET lifecycle = $3,
                preserve_local_artifact_on_restore_failure = $5,
                placement_changed_at = COALESCE(placement_changed_at, $6)
          WHERE id = $1
            AND managed_by = $2
            AND lifecycle = 'suspended'
            AND {LIFECYCLE_WRITE_TOKEN} = $4
          RETURNING id"
    )
}

/// Undo either revert form when the cleanup it was meant to enable was
/// refused, bound to the revert's `write_token`
/// (`undo_revert_to_suspended_query`). Returns whether the row went back to
/// `lifecycle`.
///
/// Writes an **operation step**: the revert's compensation.
/// `preserve_local_artifact` and `prior_placement_changed_at` are what the
/// row held before the revert. A restore that started and genuinely suspended
/// again in the meantime holds a different token, and is left alone.
pub async fn undo_revert_to_suspended(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    managed_by: &str,
    lifecycle: SandboxLifecycle,
    write_token: &str,
    preserve_local_artifact: bool,
    prior_placement_changed_at: Option<OffsetDateTime>,
) -> Result<bool, DbError> {
    let restored = sqlx::query_scalar::<_, SandboxId>(sqlx::AssertSqlSafe(sql!(
        undo_revert_to_suspended_query()
    )))
    .bind(sandbox_id)
    .bind(managed_by)
    .bind(lifecycle.to_string())
    .bind(write_token)
    .bind(preserve_local_artifact)
    .bind(prior_placement_changed_at)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(restored.is_some())
}

/// Shared predicate for the unrestorable-`restoring` sweep: a markerless
/// `restoring` row that the restore planner **provably cannot restore from
/// anywhere** — the exact wedge the aged-transient sweep cannot reach,
/// because every doomed wake's restore-lease claim holds an active lease, so
/// the fail CAS defers while the attempt is owned. This query diagnoses the
/// missing-source shape directly instead of waiting for ordinary age-based
/// recovery after the lease expires.
///
/// The predicate mirrors `suspend_restore_plan`'s source resolution, clause
/// for clause, so a row matches iff the planner's next attempt is guaranteed
/// to fail:
///
/// * unplaced (`active_node_id`/`target_node_id` NULL) and **no execution row
///   carries a node name** — `restore_source_node_name`'s fallback scans all
///   of `sandbox_k8s_executions` (not just the active row) for a non-NULL
///   `k8s_node_name`, so the sweep only matches when that scan comes up
///   empty too;
/// * no **active** execution — a restore attempt that already created its
///   claim/pod is in flight and owns the row, even before a node is assigned;
/// * no snapshot in the restore-retry source window
///   ([`restore_retry_source_capture_exists`] or
///   [`restore_pinnable_pre_claim_capture_exists`]);
/// * no in-flight suspend upload (`inflight_suspend_upload_exists`) — the
///   race guard `mark_sandbox_lost` uses: a `creating` snapshot may finalize
///   `ready` moments later and make the row restorable;
/// * evacuation-markerless — node-drain re-drives marked rows.
///
/// **Age clock: `placement_changed_at`, never `lifecycle_changed_at`.** Legacy
/// retries may already have reset `lifecycle_changed_at`, while
/// `placement_changed_at` was last written by the suspend that unplaced the
/// row. New restore preflight avoids claiming a source-less attempt, but this
/// phase still has to clean up rows created before that contract or by a
/// source disappearing between checks. The window only needs to outlast
/// suspend→backup-enqueue latency (seconds) — a freshly suspended row is
/// additionally shielded by the execution-history and inflight-upload clauses
/// above. `placement_changed_at IS NOT NULL` is required: a
/// `restoring` row has necessarily been placed before, so a NULL there is
/// schema drift the sweep defers on rather than acts on.
///
/// **Deliberately no restore-lease guard** (unlike the sweeper's other CASes
/// on a `restoring` row: the aged fail, the converge and the revert all apply
/// one, and the revert waives it only for an overdue episode): legacy wedged
/// rows can carry a lease even though no restore source exists, so a lease
/// guard would defer them forever. Omitting it is safe *because of* the
/// source clauses: a lease-holding attempt that could actually make progress
/// would have an active execution or an eligible source, both of which drop
/// the row out of this predicate atomically in the fail CAS.
///
/// It renders conjuncts that start with `AND`, on the row named `sandboxes`
/// (so the calling statement must not alias that table), and reads `$2` as
/// the minimum placement age in seconds (`BIGINT`) and `$4` as the Kubernetes
/// substrate (`SubstrateKind::Kubernetes`), which the calling statement must
/// bind there.
fn unrestorable_restoring_guards() -> String {
    let source_snapshot = restore_retry_source_capture_exists("sandboxes");
    let pinnable_pre_claim = restore_pinnable_pre_claim_capture_exists("sandboxes");
    let k8s_source = restore_retry_source_snapshot_exists("sandboxes");
    let inflight_upload = inflight_suspend_upload_exists("sandboxes");
    format!(
        "AND sandboxes.lifecycle = 'restoring'
            AND sandboxes.evacuation_restore_target IS NULL
            AND sandboxes.active_node_id IS NULL
            AND sandboxes.target_node_id IS NULL
            AND NOT EXISTS (
                SELECT 1
                  FROM sandbox_k8s_executions e
                 WHERE e.sandbox_id = sandboxes.id
                   AND e.active
            )
            AND NOT EXISTS (
                SELECT 1
                  FROM sandbox_k8s_executions ske
                 WHERE ske.sandbox_id = sandboxes.id
                   AND ske.k8s_node_name IS NOT NULL
            )
            AND NOT {source_snapshot}
            AND NOT {pinnable_pre_claim}
            AND NOT (sandboxes.managed_by = $4 AND {k8s_source})
            AND NOT {inflight_upload}
            AND (
                SELECT 1
                  FROM sandbox_runtime_upgrade_dispatches d
                 WHERE d.sandbox_id = sandboxes.id
                   AND d.settled_at IS NULL
            ) IS NULL
            AND NOT EXISTS (
                SELECT 1
                  FROM sandbox_migration_claims mc
                 WHERE mc.active_sandbox_id = sandboxes.id
            )
            AND sandboxes.placement_changed_at IS NOT NULL
            AND sandboxes.placement_changed_at < NOW() - make_interval(secs => $2::BIGINT)"
    )
}

/// Candidate select for the unrestorable-`restoring` sweep. Bind order:
/// `$1` = `managed_by`, `$2` = min placement age seconds (`BIGINT`), `$3` =
/// batch limit, `$4` = `SubstrateKind::Kubernetes`. Lists without flipping; the
/// reported age is time since the last placement change (the stable clock — see
/// `unrestorable_restoring_guards`).
pub fn list_unrestorable_restoring_query() -> String {
    let guards = unrestorable_restoring_guards();
    format!(
        "SELECT sandboxes.id,
                EXTRACT(EPOCH FROM (NOW() - sandboxes.placement_changed_at))::BIGINT AS age_secs
           FROM sandboxes
          WHERE sandboxes.managed_by = $1
            {guards}
          ORDER BY random()
          LIMIT $3"
    )
}

/// One row of [`list_unrestorable_restoring_query`].
#[derive(Debug, sqlx::FromRow)]
pub struct UnrestorableRestoringRow {
    pub id: SandboxId,
    /// Seconds since the row's last placement change, on the database clock.
    pub age_secs: i64,
}

/// List up to `limit` `restoring` rows of the `managed_by` substrate that no
/// restore can ever succeed for and whose placement last changed more than
/// `min_placement_age` ago ([`list_unrestorable_restoring_query`]), changing
/// nothing. It applies no restore-lease guard, on purpose; see
/// `unrestorable_restoring_guards`, which [`fail_unrestorable_restoring`]
/// re-checks whole.
pub async fn list_unrestorable_restoring(
    executor: impl Executor<'_>,
    managed_by: &str,
    min_placement_age: PositiveDuration,
    limit: i64,
) -> Result<Vec<UnrestorableRestoringRow>, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| sql!(list_unrestorable_restoring_query()));
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(managed_by)
        .bind(secs_bind(min_placement_age))
        .bind(limit)
        .bind(SubstrateKind::Kubernetes)
        .fetch_all(executor.into_sqlx())
        .await?)
}

/// Per-row fail CAS for the unrestorable-`restoring` sweep. Bind order:
/// `$1` = `managed_by`, `$2` = min placement age seconds (`BIGINT`), `$3` =
/// sandbox id, `$4` = `SubstrateKind::Kubernetes`. Repeats every guard the
/// select applied — atomically, in the UPDATE's own WHERE — so a source that
/// appeared between select and act (snapshot finalized `ready`, upload
/// enqueued, restore claim created an active execution, a node adopted the
/// sandbox) makes this claim nothing.
pub fn fail_unrestorable_restoring_query() -> String {
    let guards = unrestorable_restoring_guards();
    format!(
        "UPDATE sandboxes
            SET lifecycle = 'failed'
          WHERE managed_by = $1
            {guards}
            AND id = $3
          RETURNING id"
    )
}

/// Fail a `restoring` row no restore can ever succeed for
/// ([`fail_unrestorable_restoring_query`]). Returns whether the row failed.
///
/// Writes an **inference**: the sweeper concluding, from the absence of any
/// restore source, that the row is unrestorable. It has no restore-lease
/// guard, on purpose (`unrestorable_restoring_guards`), so it locks the row
/// in a separate statement before re-checking unsettled dispatches under a
/// fresh `READ COMMITTED` snapshot.
pub async fn fail_unrestorable_restoring(
    mut executor: impl GuardedWriteHandle,
    sandbox_id: SandboxId,
    managed_by: &str,
    min_placement_age: PositiveDuration,
) -> Result<bool, DbError> {
    static EXISTS_QUERY: LazyLock<String> = LazyLock::new(|| {
        let guards = unrestorable_restoring_guards();
        sql!(format!(
            "SELECT EXISTS (
                 SELECT 1
                   FROM sandboxes
                  WHERE managed_by = $1
                    {guards}
                    AND id = $3
             )"
        ))
    });
    static QUERY: LazyLock<String> = LazyLock::new(|| sql!(fail_unrestorable_restoring_query()));
    // Pool callers skip opening a transaction when the row is already
    // ineligible or guarded by a committed unsettled dispatch.
    if !executor.is_in_tx()
        && !executor
            .fetch_exists_auto(
                sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(EXISTS_QUERY.as_str()))
                    .bind(managed_by)
                    .bind(secs_bind(min_placement_age))
                    .bind(sandbox_id)
                    .bind(SubstrateKind::Kubernetes),
            )
            .await?
    {
        return Ok(false);
    }
    let mut tx = executor.begin_guard_tx().await?;
    let locked: Option<i32> = sqlx::query_scalar(sql!(
        "SELECT 1
           FROM sandboxes
          WHERE managed_by = $1
            AND lifecycle = 'restoring'
            AND evacuation_restore_target IS NULL
            AND active_node_id IS NULL
            AND target_node_id IS NULL
            AND placement_changed_at IS NOT NULL
            AND placement_changed_at < NOW() - make_interval(secs => $2::BIGINT)
            AND id = $3
            FOR NO KEY UPDATE"
    ))
    .bind(managed_by)
    .bind(secs_bind(min_placement_age))
    .bind(sandbox_id)
    .fetch_optional(tx.as_sqlx())
    .await?;
    if locked.is_none() {
        tx.finish().await?;
        return Ok(false);
    }
    let claimed = sqlx::query_scalar::<_, SandboxId>(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(managed_by)
        .bind(secs_bind(min_placement_age))
        .bind(sandbox_id)
        .bind(SubstrateKind::Kubernetes)
        .fetch_optional(tx.as_sqlx())
        .await?;
    tx.finish().await?;
    Ok(claimed.is_some())
}

/// Whether the org's `restoring` sandbox is one no restore can ever succeed
/// for, by the same guards as the unrestorable-`restoring` sweep. Bind order:
/// `$1` = sandbox id, `$2` = min placement age seconds (`BIGINT`), `$3` =
/// org id, `$4` = `SubstrateKind::Kubernetes`.
pub fn restoring_unrestorable_query() -> String {
    let guards = unrestorable_restoring_guards();
    format!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes
              WHERE sandboxes.id = $1
                AND sandboxes.org_id = $3
                {guards}
         )"
    )
}

/// Observe whether the org's sandbox is a `restoring` row no restore can
/// ever succeed for, its placement unchanged for `min_placement_age`
/// ([`restoring_unrestorable_query`]): the answer the unrestorable sweep
/// acts on, for a reader that must not wait on a restore that will not
/// come. Like the sweep, it applies no restore-lease guard. Changes nothing.
pub async fn restoring_unrestorable(
    executor: impl Executor<'_>,
    org_id: pplx_space_accounts::OrgId,
    sandbox_id: SandboxId,
    min_placement_age: PositiveDuration,
) -> Result<bool, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| sql!(restoring_unrestorable_query()));
    Ok(
        sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(QUERY.as_str()))
            .bind(sandbox_id)
            .bind(secs_bind(min_placement_age))
            .bind(org_id)
            .bind(SubstrateKind::Kubernetes)
            .fetch_one(executor.into_sqlx())
            .await?,
    )
}

/// Repair only the observed stale-lifecycle split-brain: placement already
/// says the sandbox is on a node, and the active execution's node reported the
/// runtime as started. This path does not reconstruct placement metadata.
///
/// It never repairs a sandbox whose first activation never finished (the
/// execution never reached `running` and still holds an activation attempt,
/// or was given up by its last owner: no attempt, but a give-up expiry; see
/// [`crate::k8s_executions::list_failed_active_executions`]). The sweep fails a create in that
/// state on purpose when it never became routable; putting it back to
/// `started` would hand out a sandbox its create request never returned, and
/// for any activation a `started` row with no pod IP to reach it at. This
/// refusal doesn't cover an execution with no lease at all, whatever its
/// state, so such a row is repaired like any other.
///
/// A repaired start drops a `disk` artifact pin, as the API's own post-start
/// write does (`maybe_mark_started_after_start`): a node that completes a
/// cold start drops its row's pin, and a cluster pin left naming the stopped
/// rootfs would make a later forced drain refuse the sandbox as
/// unattributable. A `full` pin is kept, as there.
///
/// Bind order: `$1` = sandbox id, `$2` = [`SubstrateKind::Kubernetes`] (see
/// the sweeper's `failed_active_execution_scope`).
pub(crate) const REPAIR_FAILED_ACTIVE_EXECUTION_SQL: &str = sql!(
    "UPDATE sandboxes s
     SET lifecycle = 'started',
         current_local_artifact_id = CASE
             WHEN s.current_local_artifact_kind = 'disk' THEN NULL
             ELSE s.current_local_artifact_id
         END,
         current_local_artifact_kind = CASE
             WHEN s.current_local_artifact_kind = 'disk' THEN NULL
             ELSE s.current_local_artifact_kind
         END,
         current_local_artifact_origin = CASE
             WHEN s.current_local_artifact_kind = 'disk' THEN NULL
             ELSE s.current_local_artifact_origin
         END
   WHERE s.id = $1
     AND s.managed_by = $2
     AND s.lifecycle = 'failed'
     AND s.placement = 'on_node'
     AND EXISTS (
         SELECT 1
           FROM sandbox_k8s_executions e
          WHERE e.sandbox_id = s.id
            AND e.active
            AND NOT (
                e.state IN ('creating', 'created')
                AND (e.activation_attempt_id IS NOT NULL
                     OR e.activation_attempt_expires_at IS NOT NULL)
            )
     )
     AND (
         SELECT 1
           FROM sandbox_runtime_upgrade_dispatches d
          WHERE d.sandbox_id = s.id
            AND d.settled_at IS NULL
     ) IS NULL
   RETURNING s.id"
);

/// Put a `failed` row whose active execution is still running back to
/// `started` (`REPAIR_FAILED_ACTIVE_EXECUTION_SQL`). Returns whether the row
/// was repaired.
///
/// Writes an **inference**: the sweeper's repair of a stale `failed`
/// lifecycle. The node's report that the runtime is started is the caller's
/// evidence and is not re-checked here; the `WHERE` re-checks the substrate,
/// `failed`, `on_node` and the unfinished-first-activation refusal, and takes
/// no row lock first.
pub async fn repair_failed_active_execution(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    managed_by: SubstrateKind,
) -> Result<bool, DbError> {
    let claimed = sqlx::query_scalar::<_, SandboxId>(REPAIR_FAILED_ACTIVE_EXECUTION_SQL)
        .bind(sandbox_id)
        .bind(managed_by)
        .fetch_optional(executor.into_sqlx())
        .await?;
    Ok(claimed.is_some())
}
