//! Capture order, computed once per row.
//!
//! The order fragments compare snapshots by [`capture_rank`] and
//! [`capture_registered_at`]. Inlining those expressions at every
//! comparison nests them: a newer-capture check computes the rank of each
//! newer row, each rank computes the first registration of every row it
//! compares, and a gate that combines several checks repeats the lot. The
//! statement grows multiplicatively, and Postgres plans and runs every copy.
//!
//! Here the sandbox's full snapshots become one relation, `capture_order`,
//! that carries each row's first registration and rank as columns, computed
//! once per row. A fragment over it is a single sublink: its text grows with
//! the number of comparisons, not their product. The relation keeps the
//! columns of `snapshots` the order fragments and their callers' conditions
//! read, under the same names.
//!
//! The fragments reserve the aliases `capture_backups`, `capture_generations`,
//! `capture_order`, `capture_execution`, `f`, `b`, `rank_later`, `rank_before`,
//! `rank_prior`, `rank_ready`, `rank_ssl`, `dom_before`, `me`, `dom`, `newer`, `era`,
//! `unordered`, `pinnable_later`, `pinnable_ssl`, `post_claim`, `pin_exec`,
//! `tie`, `tie_ssl`, `pre_placement`, `pre_placement_ssl`, `registered`,
//! `evidence`, `attempt` and `ranked`. A caller's
//! sandbox and snapshot aliases must be other names, or the fragment's own
//! alias shadows them.

use std::sync::LazyLock;

use pplx_space_snapshot_model::ArtifactOrigin;

use crate::capture_eligibility::restore_retry_source_capture_window_on_cte;
use crate::{restore_retry_source_capture_window, snapshot_is_current_local_artifact};

/// The ranks a [`with_capture_order`] relation carries.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ranks {
    /// `rank`: [`capture_rank`].
    Plain,
    /// `rank` and `retry_rank`: [`capture_rank_in_retry_window`].
    WithRetry,
}

/// What [`newest`] compares.
pub(crate) struct Newest<'a> {
    /// The `capture_order` rank column, `rank` or `retry_rank`.
    pub(crate) rank: &'a str,
    /// Which rows `newer` may make the snapshot stale.
    pub(crate) newer: &'a str,
    /// Which rows `dom` may outrank either.
    pub(crate) outranking: &'a str,
}

/// Newest among full snapshots: [`no_newer_full_capture`].
pub(crate) const FULL_CAPTURES: Newest<'static> = Newest {
    rank: "rank",
    newer: "TRUE",
    outranking: "TRUE",
};

/// An outranking `dom` row that counts against a pin: one whose state isn't
/// `'failed'` (`'creating'`, `'ready'`, or `'deleting'`).
pub(crate) const LIVE_CAPTURE: &str = "dom.state <> 'failed'";

/// A `capture_order` row aliased `newer` that's a suspend capture, or from
/// before origins were recorded.
pub(crate) fn newer_suspend_capture() -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    format!("COALESCE(newer.artifact_origin, '{suspend}') = '{suspend}'")
}

/// Newest among suspend captures: [`no_newer_suspend_capture`].
pub(crate) fn suspend_captures() -> Newest<'static> {
    static NEWER: LazyLock<String> = LazyLock::new(newer_suspend_capture);
    Newest {
        rank: "rank",
        newer: &NEWER,
        outranking: "TRUE",
    }
}

/// Inside a [`with_capture_order`] sublink: the sandbox's history is
/// unordered ([`restore_order_unordered`]).
pub(crate) fn unordered_capture_order() -> String {
    let unranked = unranked_capture("rank", "TRUE");
    format!(
        "(EXISTS (SELECT 1 FROM capture_order era WHERE era.generation IS NOT NULL)
          AND {unranked})"
    )
}

/// The `WITH` clause that defines `capture_order` for the sandbox aliased as
/// `sandbox_alias`: its full snapshots, in any state, with
///
/// - `registered_at`: [`capture_registered_at`]. The earliest `timestamp` of
///   the row's artifact (`local_artifact_id`, `artifact_kind`, with a NULL
///   kind matching only NULL), or the row's own without an id;
/// - `artifact_generation`: the lowest generation a backup of the row's
///   artifact records, NULL without an id;
/// - `execution_created_at`: when the sandbox's execution of the row's
///   generation started, NULL when it has none (generations are unique per
///   sandbox);
/// - `rank`, and for [`Ranks::WithRetry`] `retry_rank`, with
///   `retry_artifact_generation`: `artifact_generation` among the backups
///   registered before the restore claim.
///
/// The CTEs are `MATERIALIZED`, so each row's values are computed once per
/// evaluation of the enclosing sublink, however many comparisons read them.
pub(crate) fn with_capture_order(sandbox_alias: &str, ranks: Ranks) -> String {
    with_capture_order_where(sandbox_alias, ranks, None)
}

/// [`with_capture_order`] restricted to full snapshots registered before the
/// current `restoring` claim ([`registered_before_restore_claim`]), so a
/// post-claim snapshot published by a failed restore branch can't hide or
/// re-rank the pre-claim captures an operator could pin.
pub(crate) fn with_pre_claim_capture_order(sandbox_alias: &str) -> String {
    let before_claim = registered_before_restore_claim(sandbox_alias, "f");
    with_capture_order_where(sandbox_alias, Ranks::Plain, Some(&before_claim))
}

// Both orderings evaluate these columns over the same capture_artifact
// window before filtering candidates or comparing generations.
fn capture_backups(sandbox_alias: &str, ranks: Ranks, snapshot_filter: Option<&str>) -> String {
    let extra_where = snapshot_filter
        .map(|filter| format!("\n                    AND {filter}"))
        .unwrap_or_default();
    let retry_generation = match ranks {
        Ranks::Plain => String::new(),
        Ranks::WithRetry => {
            let claimed = registered_before_restore_claim(sandbox_alias, "f");
            format!(
                ",\n                        CASE WHEN f.local_artifact_id IS NOT NULL\n                             THEN MIN(f.generation) FILTER (WHERE {claimed}) OVER capture_artifact\n                        END AS retry_artifact_generation"
            )
        }
    };
    format!(
        "SELECT f.id, f.state, f.generation, f.artifact_origin,
                        f.local_artifact_id, f.artifact_kind, f.timestamp,
                        CASE WHEN f.local_artifact_id IS NULL THEN f.timestamp
                             ELSE MIN(f.timestamp) OVER capture_artifact
                        END AS registered_at,
                        CASE WHEN f.local_artifact_id IS NOT NULL
                             THEN MIN(f.generation) OVER capture_artifact
                        END AS artifact_generation{retry_generation},
                        (SELECT capture_execution.created_at
                           FROM sandbox_k8s_executions capture_execution
                          WHERE capture_execution.sandbox_id = {sandbox_alias}.id
                            AND capture_execution.generation = f.generation) AS execution_created_at
                   FROM snapshots f
                  WHERE f.sandbox_id = {sandbox_alias}.id
                    AND f.type = 'full'{extra_where}"
    )
}

fn with_capture_order_where(
    sandbox_alias: &str,
    ranks: Ranks,
    snapshot_filter: Option<&str>,
) -> String {
    let backups = capture_backups(sandbox_alias, ranks, snapshot_filter);
    let rank = rank_expression("TRUE", "b.artifact_generation", "TRUE", "TRUE", "TRUE");
    let retry_rank = match ranks {
        Ranks::Plain => String::new(),
        Ranks::WithRetry => {
            let rank = rank_expression(
                &restore_retry_source_capture_window_on_cte(sandbox_alias, "rank_later"),
                "b.retry_artifact_generation",
                &registered_before_restore_claim(sandbox_alias, "rank_before"),
                &registered_before_restore_claim(sandbox_alias, "rank_prior"),
                &restore_retry_source_capture_window_on_cte(sandbox_alias, "rank_ready"),
            );
            format!(",\n                        {rank} AS retry_rank")
        }
    };
    format!(
        "WITH capture_backups AS MATERIALIZED (
                 {backups}
                 WINDOW capture_artifact AS (PARTITION BY f.local_artifact_id, f.artifact_kind)
             ),
             capture_generations AS MATERIALIZED (
                 SELECT * FROM capture_backups WHERE generation IS NOT NULL
             ),
             capture_order AS MATERIALIZED (
                 SELECT b.*,
                        {rank} AS rank{retry_rank}
                   FROM capture_backups b
             )"
    )
}

/// Within `capture_backups` / `capture_order`, `later_alias` carries a capture
/// generation whose execution started after `row_alias`'s capture first
/// registered, counting only `before_condition` rows as prior generation
/// evidence when the sandbox records no execution row for `later_alias`.
fn later_execution_follows_in_backups(
    later_alias: &str,
    row_alias: &str,
    before_alias: &str,
    before_condition: &str,
) -> String {
    format!(
        "CASE WHEN {later_alias}.execution_created_at IS NOT NULL
              THEN {later_alias}.execution_created_at > {row_alias}.registered_at
              ELSE {later_alias}.registered_at > {row_alias}.registered_at
                   AND NOT EXISTS (
                       SELECT 1
                         FROM capture_generations {before_alias}
                        WHERE {before_alias}.generation >= {later_alias}.generation
                          AND {before_condition}
                          AND {before_alias}.registered_at <= {row_alias}.registered_at
                   )
         END"
    )
}

/// The rank of the `capture_backups` row aliased `b`, counting as a later
/// execution's capture only rows `rank_later` for which `later_condition`
/// holds, inheriting the generation in the column `artifact_generation`,
/// and letting only `before_condition` / `prior_condition` / `ready_condition`
/// rows participate. [`capture_rank`] states the rule.
///
/// `rank_later` and `rank_prior` read `capture_generations`, the
/// `capture_backups` rows with a generation, which are the only rows their
/// generation comparisons can match: a row without a generation is not
/// compared with every row of a long history that records few or none.
fn rank_expression(
    later_condition: &str,
    artifact_generation: &str,
    before_condition: &str,
    prior_condition: &str,
    ready_condition: &str,
) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let follows =
        later_execution_follows_in_backups("rank_later", "b", "rank_before", before_condition);
    format!(
        "COALESCE(b.generation, {artifact_generation}, CASE WHEN EXISTS (
                     SELECT 1
                       FROM capture_generations rank_later
                      WHERE rank_later.generation IS NOT NULL
                        AND {later_condition}
                        AND {follows}
                        AND (NOT EXISTS (
                                 SELECT 1
                                   FROM capture_generations rank_prior
                                  WHERE rank_prior.generation < rank_later.generation
                                    AND {prior_condition}
                             )
                             OR EXISTS (
                                 SELECT 1
                                   FROM capture_backups rank_ready
                                   JOIN snapshot_storage_locations rank_ssl
                                     ON rank_ssl.snapshot_id = rank_ready.id
                                    AND rank_ssl.orphaned_at IS NULL
                                  WHERE rank_ready.state = 'ready'
                                    AND COALESCE(rank_ready.artifact_origin, '{suspend}') = '{suspend}'
                                    AND {ready_condition}
                                    AND (rank_ready.id = rank_later.id
                                         OR (rank_later.local_artifact_id IS NOT NULL
                                             AND rank_ready.local_artifact_id = rank_later.local_artifact_id
                                             AND rank_ready.artifact_kind IS NOT DISTINCT FROM rank_later.artifact_kind))
                             ))
                 ) THEN 0 END)"
    )
}

/// Some `capture_order` row `dom` for which `condition` holds records a higher
/// generation than `rank`. Never TRUE for a NULL rank, and never NULL.
///
/// Stated as a comparison with the highest such generation rather than an
/// `EXISTS`: with an uncorrelated `condition` the `MAX` is computed once per
/// evaluation of `capture_order`, where an `EXISTS` probed `capture_order` again for every row
/// [`newest`] tests, which made a long history quadratic.
pub(crate) fn outranked(rank: &str, condition: &str) -> String {
    format!(
        "COALESCE({rank} < (
             SELECT MAX(dom.generation)
               FROM capture_order dom
              WHERE dom.generation IS NOT NULL
                AND {condition}
         ), FALSE)"
    )
}

/// [`outranked`] for a pin candidate `row_alias`: a `dom` row for which
/// `condition` holds either records a higher generation than `{row_alias}.rank`,
/// or — when `{row_alias}.rank` is NULL — comes from a later execution taken
/// after `{row_alias}`, so an in-flight upload of a later execution still holds
/// pinning back even when an earlier generation keeps `{row_alias}.rank` NULL.
pub(crate) fn outranked_or_followed_by_execution(row_alias: &str, condition: &str) -> String {
    let follows = later_execution_follows_in_backups("dom", row_alias, "dom_before", "TRUE");
    format!(
        "EXISTS (
             SELECT 1
               FROM capture_order dom
              WHERE dom.generation IS NOT NULL
                AND {condition}
                AND (dom.generation > {row_alias}.rank
                     OR ({row_alias}.rank IS NULL
                         AND {follows}))
         )"
    )
}

/// The `capture_order` row aliased `snapshot` is newest: no row `dom`
/// outranks it, and no row `newer` registered after it that nothing
/// outranks. [`no_newer_full_capture`] states the rule.
pub(crate) fn newest(snapshot: &str, order: &Newest<'_>) -> String {
    let rank = order.rank;
    let outranked_self = outranked(&format!("{snapshot}.{rank}"), order.outranking);
    let outranked_newer = outranked(&format!("newer.{rank}"), order.outranking);
    format!(
        "(NOT {outranked_self}
          AND NOT EXISTS (
              SELECT 1
                FROM capture_order newer
               WHERE newer.registered_at > {snapshot}.registered_at
                 AND {newer}
                 AND NOT {outranked_newer}
          ))",
        newer = order.newer
    )
}

/// An `EXISTS` over `capture_order`: a suspend capture without a generation,
/// for which `condition` holds, has no rank in the column `rank`. Only a
/// suspend capture counts: an unpinned restore loads nothing else, and a
/// node never registers a named snapshot or a stop's backup with a
/// generation, so one of those would leave every history it joins unordered.
pub(crate) fn unranked_capture(rank: &str, condition: &str) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    format!(
        "EXISTS (
             SELECT 1
               FROM capture_order unordered
              WHERE unordered.generation IS NULL
                AND unordered.{rank} IS NULL
                AND COALESCE(unordered.artifact_origin, '{suspend}') = '{suspend}'
                AND {condition}
         )"
    )
}

/// Evaluates `predicate` over the `capture_order` row aliased `me` that is
/// the snapshot aliased `snapshot_alias`, a full snapshot of the sandbox
/// aliased `sandbox_alias`: one sublink for the whole predicate.
pub(crate) fn for_snapshot(
    sandbox_alias: &str,
    ranks: Ranks,
    snapshot_alias: &str,
    predicate: &str,
) -> String {
    let order = with_capture_order(sandbox_alias, ranks);
    format!(
        "EXISTS (
             {order}
             SELECT 1
               FROM capture_order me
              WHERE me.id = {snapshot_alias}.id
                AND {predicate}
         )"
    )
}

/// Capture-generation counterpart of [`crate::no_newer_full_snapshot`]: no
/// full snapshot of `sandbox_alias` outranks `snapshot_alias` by capture
/// generation, and no un-outranked full snapshot first registered after it.
pub fn no_newer_full_capture(sandbox_alias: &str, snapshot_alias: &str) -> String {
    let newest = newest("me", &FULL_CAPTURES);
    for_snapshot(sandbox_alias, Ranks::Plain, snapshot_alias, &newest)
}

/// [`no_newer_full_capture`] among suspend captures: a newer full snapshot of
/// another origin, a named snapshot's or a stop's backup, doesn't make the
/// snapshot aliased as `snapshot_alias` stale unless it outranks it by capture
/// generation, since a later registration of the same execution's named
/// snapshot was taken before the suspend. For the restore selector, which
/// restores an unpinned row only from suspend captures.
pub fn no_newer_suspend_capture(sandbox_alias: &str, snapshot_alias: &str) -> String {
    let newest = newest("me", &suspend_captures());
    for_snapshot(sandbox_alias, Ranks::Plain, snapshot_alias, &newest)
}

/// All full backups for one suspend restore. `outranked` and `newest_suspend`
/// let the selector apply [`full_snapshot_outranked_by_generation`] and
/// [`no_newer_suspend_capture`] without rebuilding the order per candidate.
pub fn suspend_restore_history(sandbox_alias: &str) -> String {
    restore_history(sandbox_alias, Ranks::Plain)
}

/// [`suspend_restore_history`] ranked and compared in the retry window.
/// Here `newest_suspend` applies [`crate::restore_retry_source_capture_is_current`].
/// Keep the unrestricted `full_rank` for unfinished uploads.
pub fn retry_restore_history(sandbox_alias: &str) -> String {
    restore_history(sandbox_alias, Ranks::WithRetry)
}

// The selector ranks every backup. Filtering capture_generations helps an
// all-NULL history, but in a mixed one each missing generation can still
// rescan the recorded half. Share the registration and inheritance rules
// with the other predicates, then infer ranks across the whole set.
//
// Reduce capture_rank's "some later execution" to one strict time bound:
// for generation g without an execution, the first registration at g or
// higher must follow the row. The descending frame includes all peers at g,
// including the witness itself. With an execution, only its start matters.
// The latest of these bounds across eligible witnesses suffices for every row.
fn restore_capture_order(sandbox_alias: &str, ranks: Ranks) -> String {
    let backups = capture_backups(sandbox_alias, ranks, None);
    let suspend = ArtifactOrigin::Suspend.as_str();
    // Prior generations count even outside the placement window, but a
    // retry's later capture and its ready witness must both be in it.
    let (retry_window, retry_bounds, retry_rank) = match ranks {
        Ranks::Plain => (String::new(), String::new(), ""),
        Ranks::WithRetry => {
            let window = restore_retry_source_capture_window_on_cte(sandbox_alias, "registered");
            let claimed = registered_before_restore_claim(sandbox_alias, "b");
            // in_retry_window implies the pre-claim filter, so each non-NULL
            // witness generation contributes to retry_first_generation. It
            // equals that minimum exactly when no pre-claim generation is lower.
            (
                format!(", {window} AS in_retry_window"),
                format!(
                    ", MIN(generation) FILTER (WHERE {claimed}) OVER () AS retry_first_generation,
                       MIN(registered_at) FILTER (WHERE {claimed}) OVER generations AS retry_first_seen,
                       BOOL_OR(ready_suspend AND in_retry_window) OVER artifact AS retry_ready"
                ),
                ", COALESCE(generation, retry_artifact_generation, CASE WHEN
                       MAX(COALESCE(execution_created_at, retry_first_seen)) FILTER (
                           WHERE generation IS NOT NULL AND in_retry_window
                             AND (generation = retry_first_generation OR retry_ready)
                       ) OVER () > registered_at THEN 0 END) AS retry_rank",
            )
        }
    };
    // Materialize the retry window and live-location probe once. Keep rows
    // without an artifact id in singleton partitions: only their own ready
    // backup can witness them. Only mixed histories need to probe locations,
    // and only on artifacts that can supply a generation. Qualify witnesses
    // first, then compare their bound with each capture's registration.
    format!(
        "WITH capture_backups AS MATERIALIZED (
             SELECT registered.*,
                    BOOL_OR(generation IS NULL) OVER ()
                    AND COALESCE(generation, artifact_generation) IS NOT NULL
                    AND state = 'ready' AND COALESCE(artifact_origin, '{suspend}') = '{suspend}'
                    AND EXISTS (SELECT 1 FROM snapshot_storage_locations rank_ssl
                                 WHERE rank_ssl.snapshot_id = registered.id
                                   AND rank_ssl.orphaned_at IS NULL) AS ready_suspend{retry_window}
               FROM ({backups}
                 WINDOW capture_artifact AS (PARTITION BY f.local_artifact_id, f.artifact_kind)
               ) registered
         ), evidence AS (
             SELECT b.*,
                    MIN(generation) OVER () AS first_generation,
                    MIN(registered_at) OVER generations AS first_seen,
                    BOOL_OR(ready_suspend) OVER artifact AS artifact_ready{retry_bounds}
               FROM capture_backups b
             WINDOW generations AS (ORDER BY generation DESC NULLS LAST RANGE UNBOUNDED PRECEDING),
                    artifact AS (PARTITION BY local_artifact_id, artifact_kind,
                                              CASE WHEN local_artifact_id IS NULL THEN id END)
         ), capture_order AS (
             SELECT evidence.*,
                    COALESCE(generation, artifact_generation, CASE WHEN
                        MAX(COALESCE(execution_created_at, first_seen)) FILTER (
                            WHERE generation IS NOT NULL
                              AND (generation = first_generation OR artifact_ready)
                        ) OVER () > registered_at THEN 0 END) AS rank{retry_rank}
               FROM evidence
         )"
    )
}

fn restore_history(sandbox_alias: &str, ranks: Ranks) -> String {
    let order = restore_capture_order(sandbox_alias, ranks);
    let (rank, window) = match ranks {
        Ranks::Plain => ("rank", "TRUE"),
        Ranks::WithRetry => ("retry_rank", "me.in_retry_window"),
    };
    // The two comparisons in `newest`, in order: only an actual generation
    // can outrank a non-NULL rank, then only an un-outranked suspend can
    // supersede by registration. A failed retry of the same artifact cannot
    // register strictly later: all its attempts share registered_at.
    let suspend = newer_suspend_capture();
    format!(
        "{order},
         ranked AS (
             SELECT me.id, me.state, me.timestamp, me.generation, me.registered_at,
                    me.local_artifact_id, me.artifact_kind, me.artifact_origin,
                    me.rank AS full_rank, me.{rank} AS rank, {window} AS in_window,
                    (MAX(me.generation) FILTER (WHERE {window}) OVER () > me.{rank}) IS TRUE AS outranked
               FROM capture_order me
         )
         SELECT newer.*,
                BOOL_OR(in_window AND generation IS NOT NULL) OVER ()
                    AND BOOL_OR(in_window AND rank IS NULL AND {suspend}) OVER () AS unordered,
                in_window AND NOT outranked AND {suspend}
                    AND registered_at = MAX(registered_at) FILTER (
                        WHERE in_window AND NOT outranked AND {suspend}
                    ) OVER () AS newest_suspend
           FROM ranked newer"
    )
}

/// Returns a timestamp SQL expression: when the capture of the snapshot
/// aliased as `snapshot_alias` first registered. That's the earliest
/// registration of any backup row of its artifact (`local_artifact_id`,
/// `artifact_kind`), in any state, or the row's own for a row with no
/// artifact id. A re-upload of a capture registers late, but its capture
/// registered when its first backup did. Never NULL.
pub fn capture_registered_at(snapshot_alias: &str) -> String {
    format!(
        "COALESCE((\n\
             SELECT MIN(first_backup.timestamp)\n\
               FROM snapshots first_backup\n\
              WHERE first_backup.sandbox_id = {snapshot_alias}.sandbox_id\n\
                AND first_backup.type = {snapshot_alias}.type\n\
                AND first_backup.local_artifact_id = {snapshot_alias}.local_artifact_id\n\
                AND first_backup.artifact_kind IS NOT DISTINCT FROM {snapshot_alias}.artifact_kind\n\
         ), {snapshot_alias}.timestamp)"
    )
}

/// Returns a `BIGINT` SQL expression: the capture rank of the full snapshot
/// aliased as `snapshot_alias`. A row with a generation ranks by its
/// `generation`, and so does a backup without one of an artifact another
/// backup records one for: the same capture. Any other row without a
/// generation ranks 0, below every generation, when a full snapshot of the
/// sandbox with a generation is a later execution's capture taken after this
/// one, and either no full snapshot records a lower generation (so this capture
/// precedes every recorded generation) or that later capture already has a
/// `ready` suspend backup with a live storage location (so it supersedes both
/// this capture and every lower generation):
///
/// - the sandbox's execution of that generation started after this capture
///   first registered, so it couldn't have taken a capture before this one;
/// - or, when the sandbox has no execution of that generation (Direct keeps
///   no execution history), that capture first registered after this one did
///   and records a higher generation than every capture with a generation
///   first registered before it.
///
/// Otherwise NULL: in a history where no capture has a generation, and for a
/// capture without one that remains incomparable with a lower recorded
/// generation ([`restore_order_unordered`]).
pub fn capture_rank(snapshot_alias: &str) -> String {
    capture_rank_where(snapshot_alias, "TRUE", None)
}

/// [`capture_rank`] for a restore retry, as the retry's pre-claim source
/// window ([`restore_retry_source_capture_window`]) sees it: only a later
/// execution's capture in the window can rank a capture without a generation
/// below the ones with one, and only backups registered before the claim lend
/// an artifact generation or block a later capture from ranking another.
pub fn capture_rank_in_retry_window(sandbox_alias: &str, snapshot_alias: &str) -> String {
    let window = restore_retry_source_capture_window(sandbox_alias, "rank_later");
    capture_rank_where(snapshot_alias, &window, Some(sandbox_alias))
}

/// [`capture_rank`], counting as a later execution's capture only rows
/// `rank_later` for which `later_condition` holds. With `claimed_by`, other
/// rows' generations must predate that sandbox's restore claim and any ready
/// suspend backup superseding lower generations must fall inside its retry
/// source window.
pub(crate) fn capture_rank_where(
    snapshot_alias: &str,
    later_condition: &str,
    claimed_by: Option<&str>,
) -> String {
    capture_rank_where_with_ready(snapshot_alias, later_condition, "TRUE", false, claimed_by)
}

pub(crate) fn capture_rank_where_with_ready(
    snapshot_alias: &str,
    later_condition: &str,
    extra_ready_condition: &str,
    require_ready_witness: bool,
    claimed_by: Option<&str>,
) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let later = capture_registered_at("rank_later");
    let before = capture_registered_at("rank_before");
    let this = capture_registered_at(snapshot_alias);
    let claimed = |alias: &str| {
        claimed_by.map_or_else(
            || "TRUE".to_owned(),
            |sandbox| registered_before_restore_claim(sandbox, alias),
        )
    };
    let same_artifact_claimed = claimed("same_artifact");
    let before_claimed = claimed("rank_before");
    let prior_claimed = claimed("rank_prior");
    let ready_condition = claimed_by.map_or_else(
        || extra_ready_condition.to_owned(),
        |sandbox| {
            format!(
                "{} AND {extra_ready_condition}",
                restore_retry_source_capture_window(sandbox, "rank_ready")
            )
        },
    );
    let no_prior_branch = if require_ready_witness {
        String::new()
    } else {
        format!(
            "NOT EXISTS (SELECT 1 FROM snapshots rank_prior \
                         WHERE rank_prior.sandbox_id = {snapshot_alias}.sandbox_id \
                           AND rank_prior.type = 'full' \
                           AND rank_prior.generation < rank_later.generation \
                           AND {prior_claimed}) OR "
        )
    };
    format!(
        "COALESCE({snapshot_alias}.generation, (\
             SELECT MIN(same_artifact.generation) FROM snapshots same_artifact \
             WHERE same_artifact.sandbox_id = {snapshot_alias}.sandbox_id \
               AND same_artifact.type = {snapshot_alias}.type \
               AND same_artifact.local_artifact_id = {snapshot_alias}.local_artifact_id \
               AND same_artifact.artifact_kind IS NOT DISTINCT FROM {snapshot_alias}.artifact_kind \
               AND same_artifact.generation IS NOT NULL AND {same_artifact_claimed}), \
         CASE WHEN EXISTS (\
             SELECT 1 FROM snapshots rank_later \
             WHERE rank_later.sandbox_id = {snapshot_alias}.sandbox_id \
               AND rank_later.type = 'full' AND rank_later.generation IS NOT NULL \
               AND {later_condition} \
               AND CASE WHEN EXISTS (\
                        SELECT 1 FROM sandbox_k8s_executions rank_execution \
                        WHERE rank_execution.sandbox_id = {snapshot_alias}.sandbox_id \
                          AND rank_execution.generation = rank_later.generation) \
                    THEN NOT EXISTS (\
                        SELECT 1 FROM sandbox_k8s_executions rank_execution \
                        WHERE rank_execution.sandbox_id = {snapshot_alias}.sandbox_id \
                          AND rank_execution.generation = rank_later.generation \
                          AND rank_execution.created_at <= {this}) \
                    ELSE {later} > {this} AND NOT EXISTS (\
                        SELECT 1 FROM snapshots rank_before \
                        WHERE rank_before.sandbox_id = {snapshot_alias}.sandbox_id \
                          AND rank_before.type = 'full' \
                          AND rank_before.generation >= rank_later.generation \
                          AND {before_claimed} AND {before} <= {this}) END \
               AND ({no_prior_branch}EXISTS (\
                        SELECT 1 FROM snapshots rank_ready \
                        JOIN snapshot_storage_locations rank_ssl \
                          ON rank_ssl.snapshot_id = rank_ready.id AND rank_ssl.orphaned_at IS NULL \
                        WHERE rank_ready.sandbox_id = {snapshot_alias}.sandbox_id \
                          AND rank_ready.type = 'full' AND rank_ready.state = 'ready' \
                          AND COALESCE(rank_ready.artifact_origin, '{suspend}') = '{suspend}' \
                          AND {ready_condition} \
                          AND (rank_ready.id = rank_later.id \
                               OR (rank_later.local_artifact_id IS NOT NULL \
                                   AND rank_ready.local_artifact_id = rank_later.local_artifact_id \
                                   AND rank_ready.artifact_kind IS NOT DISTINCT FROM rank_later.artifact_kind))))) \
         THEN 0 END)"
    )
}

/// Returns an `EXISTS(...)` SQL fragment: the sandbox aliased as
/// `sandbox_alias` has a full snapshot with a generation, and a suspend
/// capture, in any state, that records none and that nothing ranks
/// ([`capture_rank`] is NULL). An unpinned restore refuses such a history
/// explicitly instead of guessing, and the gates and retention treat it as
/// having no single source.
pub fn restore_order_unordered(sandbox_alias: &str) -> String {
    restore_order_unordered_where(sandbox_alias, Ranks::Plain, "rank", "TRUE", "TRUE")
}

/// [`restore_order_unordered`] within a restore retry's pre-claim source
/// window ([`restore_retry_source_capture_window`]): a row the failed
/// branch registered after the claim can't make the retry's source ambiguous.
pub fn restore_order_unordered_in_retry_window(sandbox_alias: &str) -> String {
    let window = restore_retry_source_capture_window_on_cte(sandbox_alias, "unordered");
    let era_window = restore_retry_source_capture_window(sandbox_alias, "era");
    restore_order_unordered_where(
        sandbox_alias,
        Ranks::WithRetry,
        "retry_rank",
        &window,
        &era_window,
    )
}

fn restore_order_unordered_where(
    sandbox_alias: &str,
    ranks: Ranks,
    rank: &str,
    condition: &str,
    era_condition: &str,
) -> String {
    let order = with_capture_order(sandbox_alias, ranks);
    let unranked = unranked_capture(rank, condition);
    format!(
        "(EXISTS (\n\
             SELECT 1\n\
               FROM snapshots era\n\
              WHERE era.sandbox_id = {sandbox_alias}.id\n\
                AND era.type = 'full'\n\
                AND era.generation IS NOT NULL\n\
                AND {era_condition}\n\
         )\n\
         AND EXISTS (\n\
             {order}\n\
             SELECT 1 WHERE {unranked}\n\
         ))"
    )
}

/// Returns an `EXISTS(...)` SQL fragment: some full snapshot of the sandbox
/// aliased as `sandbox_alias`, in any state, records a higher capture
/// `generation` than the [`capture_rank`] of the snapshot aliased as
/// `snapshot_alias`. Never TRUE when that snapshot has no rank.
pub fn full_snapshot_outranked_by_generation(sandbox_alias: &str, snapshot_alias: &str) -> String {
    let outranked = outranked("me.rank", "TRUE");
    for_snapshot(sandbox_alias, Ranks::Plain, snapshot_alias, &outranked)
}

/// Capture-generation counterpart of
/// [`crate::no_newer_full_snapshot_ignoring_failed_retry`]: ignores a failed
/// retry backup of the same artifact and origin.
pub fn no_newer_full_capture_ignoring_failed_retry(
    sandbox_alias: &str,
    snapshot_alias: &str,
) -> String {
    let newer = not_failed_retry_of("me");
    let newest = newest(
        "me",
        &Newest {
            rank: "rank",
            newer: &newer,
            outranking: "TRUE",
        },
    );
    for_snapshot(sandbox_alias, Ranks::Plain, snapshot_alias, &newest)
}

/// The `capture_order` row aliased `newer` isn't a failed retry of the
/// artifact of the row aliased `snapshot`.
pub(crate) fn not_failed_retry_of(snapshot: &str) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    format!(
        "NOT (\n\
             {snapshot}.local_artifact_id IS NOT NULL\n\
             AND newer.state = 'failed'\n\
             AND newer.local_artifact_id IS NOT DISTINCT FROM {snapshot}.local_artifact_id\n\
             AND newer.artifact_kind IS NOT DISTINCT FROM {snapshot}.artifact_kind\n\
             AND COALESCE(newer.artifact_origin, '{suspend}') =\n\
                 COALESCE({snapshot}.artifact_origin, '{suspend}')\n\
         )"
    )
}

/// Whether a fresh restore claim must wait for the database clock. Pass
/// the sampled claim time, not a volatile expression. A retry of the pin,
/// even a failed one, must precede the cutoff by its own timestamp, not
/// the artifact's first registration. Without a pin every full attempt counts.
pub fn fresh_restore_claim_blocked_by_clock(sandbox: &str, cutoff: &str) -> String {
    let pinned = snapshot_is_current_local_artifact(sandbox, "attempt");
    format!(
        "(COALESCE({sandbox}.placement_changed_at >= {cutoff}, FALSE)
          OR EXISTS (
              SELECT 1 FROM snapshots attempt
               WHERE attempt.sandbox_id = {sandbox}.id
                 AND attempt.type = 'full'
                 AND attempt.timestamp >= {cutoff}
                 AND ({sandbox}.current_local_artifact_id IS NULL OR {pinned})
          ))"
    )
}

/// Returns a boolean SQL fragment: the snapshot aliased as `snapshot_alias`
/// registered before the restore of the sandbox aliased as `sandbox_alias`
/// claimed it, the one bound a retry applies to its pinned artifact.
pub fn registered_before_restore_claim(sandbox_alias: &str, snapshot_alias: &str) -> String {
    format!(
        "({sandbox_alias}.lifecycle_changed_at IS NULL\n\
          OR {snapshot_alias}.timestamp < {sandbox_alias}.lifecycle_changed_at)"
    )
}

/// Returns an `EXISTS(...)` SQL fragment: the pinned artifact of the
/// sandbox aliased as `sandbox_alias` has a full snapshot, in any state,
/// registered before the restore claim.
pub fn restore_pin_predates_claim(sandbox_alias: &str) -> String {
    format!(
        "EXISTS (\n\
             SELECT 1\n\
               FROM snapshots claimed_pin\n\
              WHERE claimed_pin.sandbox_id = {sandbox_alias}.id\n\
                AND claimed_pin.type = 'full'\n\
                AND {}\n\
                AND {}\n\
         )",
        snapshot_is_current_local_artifact(sandbox_alias, "claimed_pin"),
        registered_before_restore_claim(sandbox_alias, "claimed_pin")
    )
}
