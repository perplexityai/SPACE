//! Capture-ordered retention shielding, restore-retry window eligibility,
//! suspend finalization and pinning predicates, and source-release durability.

use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin};

use crate::capture_order::{
    self, FULL_CAPTURES, LIVE_CAPTURE, Newest, Ranks, capture_rank_where,
    capture_rank_where_with_ready, newer_suspend_capture, not_failed_retry_of, suspend_captures,
    unordered_capture_order, unranked_capture,
};
use crate::{
    SuspendRevertEligibility, capture_rank, capture_registered_at,
    current_suspend_origin_marker_snapshot_ready_with_guards,
    full_snapshot_outranked_by_generation, inflight_suspend_upload_from_node_exists,
    no_newer_full_capture, no_newer_full_capture_ignoring_failed_retry,
    registered_before_restore_claim, restore_order_unordered, restore_pin_predates_claim,
    snapshot_is_current_local_artifact, suspend_revert_eligibility,
};

/// Returns a self-contained `EXISTS(...)` SQL fragment evaluating to TRUE iff
/// the sandbox row aliased as `sandbox_alias` has a `state='ready'` full
/// snapshot of its **current** artifact registered in
/// `snapshot_storage_locations`.
pub(crate) fn matching_ready_backup_exists(sandbox_alias: &str) -> String {
    matching_ready_backup_of_type_exists(sandbox_alias, "full")
}

/// The kind-parameterized body behind [`matching_ready_backup_exists`] and
/// [`crate::current_disk_artifact_backup_ready`]. `snapshot_type` is an
/// in-crate literal, never caller data.
pub(crate) fn matching_ready_backup_of_type_exists(
    sandbox_alias: &str,
    snapshot_type: &str,
) -> String {
    let pinned = snapshot_is_current_local_artifact(sandbox_alias, "sn");
    format!(
        "EXISTS (SELECT 1 FROM snapshots sn \
         JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id \
         WHERE sn.sandbox_id = {sandbox_alias}.id AND ssl.orphaned_at IS NULL \
         AND {pinned} AND sn.type = '{snapshot_type}' AND sn.state = 'ready')"
    )
}

/// Composes the exact-artifact-identity branch with the nullable rollout-skew
/// `legacy` branch, keyed on whether the row has an artifact identity yet.
/// Only safe for callers that read the result positively (see
/// [`crate::inflight_suspend_upload_exists`] when negating).
pub(crate) fn artifact_identity_or_legacy(
    sandbox_alias: &str,
    exact: &str,
    legacy: &str,
) -> String {
    format!(
        "(({sandbox_alias}.current_local_artifact_id IS NOT NULL AND {exact}) \
          OR ({sandbox_alias}.current_local_artifact_id IS NULL AND {legacy}))"
    )
}

/// Capture-ordered counterpart of [`crate::fresh_ready_snapshot_exists`]:
/// markerless rows compare [`capture_registered_at`] against
/// `placement_changed_at`, exclude captures outranked by generation, and refuse
/// unordered histories ([`restore_order_unordered`]).
pub fn fresh_ready_capture_exists(sandbox_alias: &str) -> String {
    let exact = matching_ready_backup_exists(sandbox_alias);
    let captured = capture_registered_at("sn");
    let outranked = full_snapshot_outranked_by_generation(sandbox_alias, "sn");
    let unordered = restore_order_unordered(sandbox_alias);
    let suspend = ArtifactOrigin::Suspend.as_str();
    let legacy = format!(
        "(NOT {unordered} AND EXISTS (\
             SELECT 1 FROM snapshots sn \
             JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id \
             WHERE sn.sandbox_id = {sandbox_alias}.id AND ssl.orphaned_at IS NULL \
               AND sn.type = 'full' AND sn.state = 'ready' \
               AND (sn.artifact_origin IS NULL OR sn.artifact_origin = '{suspend}') \
               AND ({sandbox_alias}.placement_changed_at IS NULL \
                    OR {captured} >= {sandbox_alias}.placement_changed_at) \
               AND NOT {outranked}))"
    );
    artifact_identity_or_legacy(sandbox_alias, &exact, &legacy)
}

/// Capture-ordered counterpart of [`crate::snapshot_is_live_restore_source`]:
/// shields pinned artifacts, unordered histories' unranked anchors (plus the
/// sole rank-giver or ready witness keeping unstamped suspend captures ordered),
/// first-backup registration anchors, generation carriers, `restoring`
/// pre-claim windows, and the capture-ordered markerless winner.
pub fn snapshot_is_live_capture_restore_source(
    sandbox_alias: &str,
    snapshot_alias: &str,
) -> String {
    let marked = snapshot_is_current_local_artifact(sandbox_alias, snapshot_alias);
    let retry_window = restore_retry_source_capture_window(sandbox_alias, snapshot_alias);
    let source_window = restore_retry_source_capture_window(sandbox_alias, "source");
    let pre_claim = registered_before_restore_claim(sandbox_alias, snapshot_alias);
    let restoring = SandboxLifecycle::Restoring.as_str();
    let rank = capture_rank(snapshot_alias);
    let captured = capture_registered_at(snapshot_alias);
    let shadow_rank = capture_rank("shadow");
    let shadow_captured = capture_registered_at("shadow");
    let frozen_rank = capture_rank("frozen_by");
    let this_ranks_frozen = capture_rank_where(
        "frozen_by",
        &format!("rank_later.id = {snapshot_alias}.id"),
        None,
    );
    let later_ranks_frozen = capture_rank_where(
        "frozen_by",
        &format!(
            "rank_later.state <> 'deleting' \
             AND (rank_later.timestamp, rank_later.id) > ({snapshot_alias}.timestamp, {snapshot_alias}.id)"
        ),
        None,
    );
    let this_ready_ranks_frozen = capture_rank_where_with_ready(
        "frozen_by",
        "rank_later.state <> 'deleting'",
        &format!("rank_ready.id = {snapshot_alias}.id"),
        true,
        None,
    );
    let later_ready_ranks_frozen = capture_rank_where_with_ready(
        "frozen_by",
        "rank_later.state <> 'deleting'",
        &format!(
            "rank_ready.id <> {snapshot_alias}.id \
             AND (rank_ready.timestamp, rank_ready.id) > ({snapshot_alias}.timestamp, {snapshot_alias}.id)"
        ),
        false,
        None,
    );
    let suspend = ArtifactOrigin::Suspend.as_str();
    format!(
        "({marked} \
          OR ({snapshot_alias}.type = 'full' \
              AND EXISTS (SELECT 1 FROM snapshots frozen_era \
                          WHERE frozen_era.sandbox_id = {sandbox_alias}.id \
                            AND frozen_era.type = 'full' AND frozen_era.generation IS NOT NULL) \
              AND EXISTS (SELECT 1 FROM snapshots frozen_by \
                          WHERE frozen_by.sandbox_id = {sandbox_alias}.id \
                            AND frozen_by.type = 'full' AND frozen_by.generation IS NULL \
                            AND COALESCE(frozen_by.artifact_origin, '{suspend}') = '{suspend}' \
                            AND (({frozen_rank} IS NULL \
                                  AND (frozen_by.timestamp >= {snapshot_alias}.timestamp \
                                       OR ({snapshot_alias}.generation IS NOT NULL \
                                           AND NOT EXISTS (\
                                               SELECT 1 FROM snapshots later_era \
                                               WHERE later_era.sandbox_id = {sandbox_alias}.id \
                                                 AND later_era.type = 'full' \
                                                 AND later_era.state <> 'deleting' \
                                                 AND later_era.generation <= {snapshot_alias}.generation \
                                                 AND (later_era.timestamp, later_era.id) \
                                                     > ({snapshot_alias}.timestamp, {snapshot_alias}.id))))) \
                                 OR (EXISTS (\
                                         SELECT 1 FROM snapshots other_era \
                                         WHERE other_era.sandbox_id = {sandbox_alias}.id \
                                           AND other_era.type = 'full' \
                                           AND other_era.state <> 'deleting' \
                                           AND other_era.generation IS NOT NULL \
                                           AND other_era.id <> {snapshot_alias}.id) \
                                     AND (({snapshot_alias}.generation IS NOT NULL \
                                           AND {this_ranks_frozen} IS NOT NULL \
                                           AND {later_ranks_frozen} IS NULL) \
                                          OR ({snapshot_alias}.state = 'ready' \
                                              AND {this_ready_ranks_frozen} IS NOT NULL \
                                              AND {later_ready_ranks_frozen} IS NULL)))))) \
          OR ({snapshot_alias}.type = 'full' AND {snapshot_alias}.local_artifact_id IS NOT NULL \
              AND NOT EXISTS (\
                  SELECT 1 FROM snapshots anchor \
                  WHERE anchor.sandbox_id = {sandbox_alias}.id AND anchor.type = 'full' \
                    AND anchor.local_artifact_id = {snapshot_alias}.local_artifact_id \
                    AND anchor.artifact_kind IS NOT DISTINCT FROM {snapshot_alias}.artifact_kind \
                    AND (anchor.timestamp, anchor.id) < ({snapshot_alias}.timestamp, {snapshot_alias}.id)) \
              AND EXISTS (\
                  SELECT 1 FROM snapshots anchor \
                  WHERE anchor.sandbox_id = {sandbox_alias}.id AND anchor.type = 'full' \
                    AND anchor.local_artifact_id = {snapshot_alias}.local_artifact_id \
                    AND anchor.artifact_kind IS NOT DISTINCT FROM {snapshot_alias}.artifact_kind \
                    AND anchor.id <> {snapshot_alias}.id) \
              AND (COALESCE({rank} = 0, FALSE) \
                   OR NOT EXISTS (\
                       SELECT 1 FROM snapshots shadow \
                       JOIN snapshot_storage_locations shadow_location \
                         ON shadow_location.snapshot_id = shadow.id \
                        AND shadow_location.orphaned_at IS NULL \
                       WHERE shadow.sandbox_id = {sandbox_alias}.id \
                         AND shadow.type = 'full' AND shadow.state = 'ready' \
                         AND shadow.generation IS NOT NULL AND shadow.generation > {rank}))) \
          OR ({snapshot_alias}.type = 'full' AND {snapshot_alias}.local_artifact_id IS NOT NULL \
              AND {snapshot_alias}.generation IS NOT NULL \
              AND NOT EXISTS (\
                  SELECT 1 FROM snapshots anchor \
                  WHERE anchor.sandbox_id = {sandbox_alias}.id AND anchor.type = 'full' \
                    AND anchor.local_artifact_id = {snapshot_alias}.local_artifact_id \
                    AND anchor.artifact_kind IS NOT DISTINCT FROM {snapshot_alias}.artifact_kind \
                    AND anchor.generation IS NOT NULL \
                    AND (anchor.timestamp, anchor.id) < ({snapshot_alias}.timestamp, {snapshot_alias}.id)) \
              AND EXISTS (\
                  SELECT 1 FROM snapshots anchor \
                  WHERE anchor.sandbox_id = {sandbox_alias}.id AND anchor.type = 'full' \
                    AND anchor.local_artifact_id = {snapshot_alias}.local_artifact_id \
                    AND anchor.artifact_kind IS NOT DISTINCT FROM {snapshot_alias}.artifact_kind \
                    AND anchor.generation IS NULL)) \
          OR ({sandbox_alias}.lifecycle = '{restoring}' \
              AND ({retry_window} \
                   OR ({snapshot_alias}.type = 'full' AND {pre_claim}) \
                   OR ({snapshot_alias}.local_artifact_id IS NOT NULL \
                       AND EXISTS (\
                           SELECT 1 FROM snapshots source \
                           WHERE source.sandbox_id = {sandbox_alias}.id AND source.type = 'full' \
                             AND source.local_artifact_id = {snapshot_alias}.local_artifact_id \
                             AND source.artifact_kind = {snapshot_alias}.artifact_kind \
                             AND {source_window})))) \
          OR ({sandbox_alias}.current_local_artifact_id IS NULL \
              AND {snapshot_alias}.type = 'full' \
              AND COALESCE({snapshot_alias}.artifact_origin, '{suspend}') = '{suspend}' \
              AND NOT EXISTS (\
                  SELECT 1 FROM snapshots shadow \
                  JOIN snapshot_storage_locations shadow_location \
                    ON shadow_location.snapshot_id = shadow.id \
                   AND shadow_location.orphaned_at IS NULL \
                  WHERE shadow.sandbox_id = {sandbox_alias}.id \
                    AND shadow.type = 'full' AND shadow.state = 'ready' \
                    AND COALESCE(shadow.artifact_origin, '{suspend}') = '{suspend}' \
                    AND (shadow.generation > {rank} \
                         OR ({shadow_rank} IS NOT DISTINCT FROM {rank} \
                             AND ({shadow_captured} > {captured} \
                                  OR ({shadow_captured} = {captured} \
                                      AND NOT ({snapshot_alias}.local_artifact_id IS NOT NULL \
                                               AND shadow.local_artifact_id IS NOT DISTINCT FROM {snapshot_alias}.local_artifact_id \
                                               AND shadow.artifact_kind IS NOT DISTINCT FROM {snapshot_alias}.artifact_kind) \
                                      AND ((shadow.local_artifact_id IS NOT NULL \
                                            AND ({snapshot_alias}.local_artifact_id IS NULL \
                                                 OR shadow.local_artifact_id > {snapshot_alias}.local_artifact_id)) \
                                           OR (shadow.local_artifact_id IS NOT DISTINCT FROM {snapshot_alias}.local_artifact_id \
                                               AND (shadow.timestamp, shadow.id) \
                                                   > ({snapshot_alias}.timestamp, {snapshot_alias}.id))))))))))"
    )
}

/// Capture-ordered counterpart of
/// [`crate::quarantine_recovery_suspend_snapshot_current`]: compares
/// [`capture_registered_at`] against `last_command_at` and `last_access_at`, and
/// uses [`no_newer_full_capture_ignoring_failed_retry`].
pub fn quarantine_recovery_suspend_capture_current(
    sandbox_alias: &str,
    snapshot_alias: &str,
) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let captured = capture_registered_at(snapshot_alias);
    let no_newer = no_newer_full_capture_ignoring_failed_retry(sandbox_alias, snapshot_alias);
    format!(
        "{snapshot_alias}.type = 'full' AND {snapshot_alias}.state = 'ready' \
         AND ({snapshot_alias}.artifact_origin IS NULL OR {snapshot_alias}.artifact_origin = '{suspend}') \
         AND ({sandbox_alias}.last_command_at IS NULL OR {captured} >= {sandbox_alias}.last_command_at) \
         AND ({sandbox_alias}.last_access_at IS NULL OR {captured} >= {sandbox_alias}.last_access_at) \
         AND {no_newer}"
    )
}

/// Capture-ordered counterpart of
/// [`crate::pre_quarantine_suspend_snapshot_current`]: refuses unordered
/// histories ([`restore_order_unordered`]).
pub fn pre_quarantine_suspend_capture_current(
    sandbox_alias: &str,
    snapshot_alias: &str,
    quarantine_entered_at: &str,
) -> String {
    let current = quarantine_recovery_suspend_capture_current(sandbox_alias, snapshot_alias);
    let unordered = restore_order_unordered(sandbox_alias);
    format!(
        "{current} AND {snapshot_alias}.timestamp <= {quarantine_entered_at} AND NOT {unordered}"
    )
}

/// Capture-ordered counterpart of [`crate::exact_marker_snapshot_backup_current`].
pub fn exact_marker_capture_backup_current(sandbox_alias: &str) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let current = quarantine_recovery_suspend_capture_current(sandbox_alias, "sn");
    format!(
        "EXISTS (SELECT 1 FROM snapshots sn \
         JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id \
         WHERE sn.sandbox_id = {sandbox_alias}.id AND ssl.orphaned_at IS NULL \
           AND sn.local_artifact_id = {sandbox_alias}.current_local_artifact_id \
           AND sn.artifact_kind = {sandbox_alias}.current_local_artifact_kind \
           AND {sandbox_alias}.current_local_artifact_origin = '{suspend}' AND {current})"
    )
}

/// Capture-ordered counterpart of [`crate::latest_full_snapshot_ready`]:
/// markerless rows order by [`no_newer_full_capture`] and refuse unordered
/// histories ([`restore_order_unordered`]).
pub fn latest_full_capture_ready(sandbox_alias: &str) -> String {
    let no_newer = no_newer_full_capture(sandbox_alias, "sn");
    let exact = matching_ready_backup_exists(sandbox_alias);
    let unordered = restore_order_unordered(sandbox_alias);
    let legacy = format!(
        "(NOT {unordered} AND EXISTS (\
             SELECT 1 FROM snapshots sn \
             JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id \
             WHERE sn.sandbox_id = {sandbox_alias}.id AND ssl.orphaned_at IS NULL \
               AND sn.type = 'full' AND sn.state = 'ready' AND {no_newer}))"
    );
    artifact_identity_or_legacy(sandbox_alias, &exact, &legacy)
}

fn restore_retry_source_capture_window_with_captured(
    sandbox_alias: &str,
    snapshot_alias: &str,
    captured: &str,
) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let pin_pre_claim = restore_pin_predates_claim(sandbox_alias);
    let post_pin_matches = snapshot_is_current_local_artifact(sandbox_alias, "post_pin");
    let post_pin_before_claim = registered_before_restore_claim(sandbox_alias, "post_pin");
    format!(
        "(({sandbox_alias}.lifecycle_changed_at IS NULL \
           OR {snapshot_alias}.timestamp < {sandbox_alias}.lifecycle_changed_at) \
          AND ({sandbox_alias}.placement_changed_at IS NULL \
               OR {sandbox_alias}.lifecycle_changed_at IS NULL \
               OR {sandbox_alias}.placement_changed_at >= {sandbox_alias}.lifecycle_changed_at \
               OR {captured} >= {sandbox_alias}.placement_changed_at) \
          AND COALESCE({snapshot_alias}.artifact_origin, '{suspend}') = '{suspend}' \
          AND ({sandbox_alias}.current_local_artifact_id IS NULL \
               OR (NOT ({pin_pre_claim}) \
                   AND {sandbox_alias}.lifecycle_changed_at IS NOT NULL \
                   AND EXISTS (\
                       SELECT 1 \
                         FROM snapshots post_pin \
                         JOIN sandbox_k8s_executions post_exec \
                           ON post_exec.sandbox_id = {sandbox_alias}.id \
                          AND post_exec.generation = post_pin.generation \
                        WHERE post_pin.sandbox_id = {sandbox_alias}.id \
                          AND {post_pin_matches} \
                          AND NOT ({post_pin_before_claim}) \
                          AND post_exec.created_at >= {sandbox_alias}.lifecycle_changed_at\
                   )) \
               OR ({snapshot_alias}.local_artifact_id IS NOT NULL \
                   AND {snapshot_alias}.artifact_kind = 'full')))"
    )
}

/// Capture-ordered counterpart of [`crate::restore_retry_source_snapshot_window`]:
/// admits only suspend captures (or legacy rows without a recorded origin) in
/// the pre-claim retry source window. Compares `placement_changed_at` against
/// [`capture_registered_at`] (keeping `timestamp < lifecycle_changed_at`) so
/// post-relocation re-uploads of pre-relocation captures stay fenced, and
/// keeps pre-claim markerless snapshots eligible when `current_local_artifact_id`
/// is proved to belong to a post-claim execution (failing closed for pre-claim
/// pins whose first backup registers late).
pub fn restore_retry_source_capture_window(sandbox_alias: &str, snapshot_alias: &str) -> String {
    let captured = capture_registered_at(snapshot_alias);
    restore_retry_source_capture_window_with_captured(sandbox_alias, snapshot_alias, &captured)
}

/// [`restore_retry_source_capture_window`] over a `capture_order` /
/// `capture_backups` CTE alias, which already projects `registered_at` (the
/// value of [`capture_registered_at`]) and omits `sandbox_id` / `type`.
pub(crate) fn restore_retry_source_capture_window_on_cte(
    sandbox_alias: &str,
    cte_alias: &str,
) -> String {
    let captured = format!("{cte_alias}.registered_at");
    restore_retry_source_capture_window_with_captured(sandbox_alias, cte_alias, &captured)
}

/// Capture-ordered counterpart of
/// [`crate::restore_retry_source_snapshot_is_current`]: ranks within
/// [`restore_retry_source_capture_window`] via `Ranks::WithRetry`.
pub fn restore_retry_source_capture_is_current(
    sandbox_alias: &str,
    snapshot_alias: &str,
) -> String {
    let source_window = restore_retry_source_capture_window(sandbox_alias, snapshot_alias);
    let newer = format!(
        "{} AND {}",
        restore_retry_source_capture_window_on_cte(sandbox_alias, "newer"),
        not_failed_retry_of("me")
    );
    let outranking = restore_retry_source_capture_window_on_cte(sandbox_alias, "dom");
    let newest = capture_order::newest(
        "me",
        &Newest {
            rank: "retry_rank",
            newer: &newer,
            outranking: &outranking,
        },
    );
    let current =
        capture_order::for_snapshot(sandbox_alias, Ranks::WithRetry, snapshot_alias, &newest);
    format!("({source_window} AND {current})")
}

fn unordered_retry_capture_order(s: &str) -> String {
    let win = restore_retry_source_capture_window_on_cte(s, "unordered");
    let era = restore_retry_source_capture_window_on_cte(s, "era");
    let unranked = unranked_capture("retry_rank", &win);
    format!(
        "(EXISTS (SELECT 1 FROM capture_order era WHERE era.generation IS NOT NULL AND {era}) AND {unranked})"
    )
}

fn retry_source_in_order(s: &str, unord_retry: &str, pin_pre: &str, agreed: bool) -> String {
    let c_win = restore_retry_source_capture_window_on_cte(s, "me");
    let dom = restore_retry_source_capture_window_on_cte(s, "dom");
    let n_win = restore_retry_source_capture_window_on_cte(s, "newer");
    let newer = format!("{n_win} AND {}", not_failed_retry_of("me"));
    let spec = Newest {
        rank: "retry_rank",
        newer: &newer,
        outranking: &dom,
    };
    let newest = capture_order::newest("me", &spec);
    let pinned = snapshot_is_current_local_artifact(s, "me");
    let win = registered_before_restore_claim(s, "me");
    let (k8s, tie) = if agreed {
        let snap = crate::restore_retry_source_snapshot_is_current(s, "me");
        let s_win = crate::restore_retry_source_snapshot_window(s, "k8s_tie");
        let k8s_win = k8s_ready_winner(s, "me", &format!("AND {s_win}"));
        let p_win = restore_retry_source_capture_window_on_cte(s, "cap_peer");
        let no_tie = no_capture_tie("me", "retry_rank", &p_win);
        (
            format!(" AND {snap} AND {k8s_win}"),
            format!(" AND {no_tie}"),
        )
    } else {
        (String::new(), String::new())
    };
    format!(
        "EXISTS (SELECT 1 FROM capture_order me JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = me.id AND ssl.orphaned_at IS NULL WHERE me.state = 'ready'{k8s} AND CASE WHEN {pin_pre} THEN {pinned} AND {win} ELSE ({c_win} AND {newest} AND ({pinned} OR (NOT {unord_retry}{tie}))) OR ({pinned} AND {win}) END)"
    )
}

/// Capture-ordered counterpart of [`crate::restore_retry_source_snapshot_exists`]:
/// honors [`restore_pin_predates_claim`] and refuses unordered retry windows
/// ([`crate::restore_order_unordered_in_retry_window`]).
pub fn restore_retry_source_capture_exists(sandbox_alias: &str) -> String {
    let order = capture_order::with_capture_order(sandbox_alias, Ranks::WithRetry);
    let unord = unordered_retry_capture_order(sandbox_alias);
    let pin_pre = restore_pin_predates_claim(sandbox_alias);
    let body = retry_source_in_order(sandbox_alias, &unord, &pin_pre, false);
    format!("EXISTS ({order} SELECT 1 WHERE {body})")
}

fn suspended_revert_in_order(
    s: &str,
    unord: &str,
    pin_pre: &str,
    exact_extra: &str,
    legacy_extra: &str,
) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let exact = format!(
        "EXISTS (SELECT 1 FROM capture_order sn JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id WHERE ssl.orphaned_at IS NULL AND sn.local_artifact_id = {s}.current_local_artifact_id AND sn.artifact_kind = {s}.current_local_artifact_kind AND sn.state = 'ready' AND ({s}.lifecycle_changed_at IS NULL OR {pin_pre}){exact_extra})"
    );
    let no_cap = capture_order::newest("me", &FULL_CAPTURES);
    let legacy = format!(
        "(NOT {unord} AND EXISTS (SELECT 1 FROM capture_order me JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = me.id AND ssl.orphaned_at IS NULL WHERE me.state = 'ready' AND COALESCE(me.artifact_origin, '{suspend}') = '{suspend}' AND ({s}.lifecycle_changed_at IS NULL OR me.registered_at < {s}.lifecycle_changed_at) AND ({s}.placement_changed_at IS NULL OR {s}.lifecycle_changed_at IS NULL OR {s}.placement_changed_at >= {s}.lifecycle_changed_at OR me.registered_at >= {s}.placement_changed_at) AND {no_cap}{legacy_extra}))"
    );
    artifact_identity_or_legacy(s, &exact, &legacy)
}

fn suspended_revert_capture_exists(s: &str, exact_extra: &str, legacy_extra: &str) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let pin_pre = restore_pin_predates_claim(s);
    let exact = format!(
        "EXISTS (SELECT 1 FROM snapshots sn JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id WHERE sn.sandbox_id = {s}.id AND ssl.orphaned_at IS NULL AND sn.local_artifact_id = {s}.current_local_artifact_id AND sn.artifact_kind = {s}.current_local_artifact_kind AND sn.type = 'full' AND sn.state = 'ready' AND ({s}.lifecycle_changed_at IS NULL OR {pin_pre}){exact_extra})"
    );
    let order = capture_order::with_capture_order(s, Ranks::Plain);
    let unord = unordered_capture_order();
    let no_cap = capture_order::newest("me", &FULL_CAPTURES);
    let legacy = format!(
        "EXISTS ({order} SELECT 1 FROM capture_order me JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = me.id AND ssl.orphaned_at IS NULL WHERE NOT {unord} AND me.state = 'ready' AND COALESCE(me.artifact_origin, '{suspend}') = '{suspend}' AND ({s}.lifecycle_changed_at IS NULL OR me.registered_at < {s}.lifecycle_changed_at) AND ({s}.placement_changed_at IS NULL OR {s}.lifecycle_changed_at IS NULL OR {s}.placement_changed_at >= {s}.lifecycle_changed_at OR me.registered_at >= {s}.placement_changed_at) AND {no_cap}{legacy_extra})"
    );
    artifact_identity_or_legacy(s, &exact, &legacy)
}

/// Capture-ordered counterpart of
/// [`crate::restore_retry_suspended_revert_snapshot_exists`].
pub fn restore_retry_suspended_revert_capture_exists(sandbox_alias: &str) -> String {
    suspended_revert_capture_exists(sandbox_alias, "", "")
}

fn pinned_k8s_extra(s: &str) -> String {
    let full = ArtifactKind::Full.as_str();
    let same = same_artifact("sn", "newer");
    let k8s_win = k8s_ready_winner(
        s,
        "sn",
        &format!("AND k8s_tie.local_artifact_id IS NOT NULL AND k8s_tie.artifact_kind = '{full}'"),
    );
    format!(
        " AND sn.artifact_kind = '{full}' AND NOT EXISTS (SELECT 1 FROM snapshots newer WHERE newer.sandbox_id = {s}.id AND newer.type = 'full' AND newer.local_artifact_id IS NOT NULL AND newer.artifact_kind = '{full}' AND newer.timestamp > sn.timestamp AND NOT (newer.state = 'failed' AND {same})) AND {k8s_win}"
    )
}

fn same_artifact(me: &str, peer: &str) -> String {
    let s = ArtifactOrigin::Suspend.as_str();
    format!(
        "({me}.local_artifact_id IS NOT NULL AND {peer}.local_artifact_id IS NOT DISTINCT FROM {me}.local_artifact_id AND {peer}.artifact_kind IS NOT DISTINCT FROM {me}.artifact_kind AND COALESCE({peer}.artifact_origin, '{s}') = COALESCE({me}.artifact_origin, '{s}'))"
    )
}

fn k8s_ready_winner(s: &str, me: &str, extra: &str) -> String {
    let same = same_artifact(me, "k8s_tie");
    format!(
        "NOT EXISTS (SELECT 1 FROM snapshots k8s_tie JOIN snapshot_storage_locations k8s_ssl ON k8s_ssl.snapshot_id = k8s_tie.id AND k8s_ssl.orphaned_at IS NULL WHERE k8s_tie.sandbox_id = {s}.id AND k8s_tie.type = 'full' AND k8s_tie.state = 'ready' AND k8s_tie.id <> {me}.id AND k8s_tie.timestamp >= {me}.timestamp {extra} AND NOT {same})"
    )
}

fn no_capture_tie(me: &str, rank_col: &str, peer_filter: &str) -> String {
    capture_tie_probe(me, rank_col, peer_filter, "")
}

/// [`no_capture_tie`] for a `me` that its other conditions already narrow to
/// the newest capture. `OFFSET 0` keeps the probe a subplan PostgreSQL runs
/// only for the rows that pass them: pulled up into an anti-join, it can run
/// for every row of a long history without generations, probing
/// `snapshot_storage_locations` once for each pair of rows. It changes no
/// result.
fn no_capture_tie_of_newest(me: &str, rank_col: &str, peer_filter: &str) -> String {
    capture_tie_probe(me, rank_col, peer_filter, " OFFSET 0")
}

fn capture_tie_probe(me: &str, rank_col: &str, peer_filter: &str, fence: &str) -> String {
    let same = same_artifact(me, "cap_peer");
    format!(
        "NOT EXISTS (SELECT 1 FROM capture_order cap_peer JOIN snapshot_storage_locations cap_peer_ssl ON cap_peer_ssl.snapshot_id = cap_peer.id AND cap_peer_ssl.orphaned_at IS NULL WHERE cap_peer.state = 'ready' AND {peer_filter} AND cap_peer.id <> {me}.id AND NOT {same} AND cap_peer.{rank_col} IS NOT DISTINCT FROM {me}.{rank_col} AND cap_peer.registered_at = {me}.registered_at AND ({me}.local_artifact_id IS NULL OR cap_peer.local_artifact_id > {me}.local_artifact_id){fence})"
    )
}

/// Mixed-reader counterpart of [`restore_retry_source_capture_exists`].
pub fn restore_retry_source_agreed(s: &str) -> String {
    let order = capture_order::with_capture_order(s, Ranks::WithRetry);
    let unord = unordered_retry_capture_order(s);
    let pin_pre = restore_pin_predates_claim(s);
    let body = retry_source_in_order(s, &unord, &pin_pre, true);
    format!("EXISTS ({order} SELECT 1 WHERE {body})")
}

/// Mixed-reader counterpart of [`restore_retry_suspended_revert_capture_exists`].
///
/// `retain_placement` adds placement-freshness parity (`=`) for revert paths
/// that leave an active execution in place and keep `placement_changed_at`
/// ahead of the pre-restore capture: both `PlacementFresh` readers may select
/// `me` (`true = true`) or both may refuse while that placement clock stands
/// (`false = false`), blocking only mixed-reader disagreement.
pub fn restore_retry_suspended_revert_agreed(s: &str, retain_placement: bool) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let pin_k8s = pinned_k8s_extra(s);
    let no_snap = crate::no_newer_full_snapshot(s, "me");
    let k8s_win = k8s_ready_winner(s, "me", "");
    let peer = format!("COALESCE(cap_peer.artifact_origin, '{suspend}') = '{suspend}'");
    let no_tie = no_capture_tie_of_newest("me", "rank", &peer);
    let pf = if retain_placement {
        let k8s_pf = k8s_placement_fresh_exists(s);
        format!(
            " AND ({s}.placement_changed_at IS NULL OR (me.registered_at >= {s}.placement_changed_at) = {k8s_pf})"
        )
    } else {
        String::new()
    };
    suspended_revert_capture_exists(
        s,
        &pin_k8s,
        &format!(" AND {no_snap} AND {k8s_win} AND {no_tie}{pf}"),
    )
}

fn k8s_placement_fresh_exists(s: &str) -> String {
    format!(
        "EXISTS (SELECT 1 FROM snapshots pf_sn JOIN snapshot_storage_locations pf_ssl ON pf_ssl.snapshot_id = pf_sn.id AND pf_ssl.orphaned_at IS NULL WHERE pf_sn.sandbox_id = {s}.id AND pf_sn.type = 'full' AND pf_sn.state = 'ready' AND ({s}.placement_changed_at IS NULL OR pf_sn.timestamp >= {s}.placement_changed_at))"
    )
}

fn pf_winner_in_order(s: &str, unord: &str, extra: &str) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let outranked = capture_order::outranked("me.rank", "TRUE");
    let k8s_win = k8s_ready_winner(s, "me", "");
    let peer = format!("COALESCE(cap_peer.artifact_origin, '{suspend}') = '{suspend}'");
    let no_tie = no_capture_tie("me", "rank", &peer);
    format!(
        "(NOT {unord} AND EXISTS (SELECT 1 FROM capture_order me JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = me.id AND ssl.orphaned_at IS NULL WHERE me.state = 'ready' AND COALESCE(me.artifact_origin, '{suspend}') = '{suspend}' AND NOT {outranked} AND {k8s_win} AND {no_tie} AND NOT EXISTS (SELECT 1 FROM capture_order cap_later JOIN snapshot_storage_locations cap_later_ssl ON cap_later_ssl.snapshot_id = cap_later.id AND cap_later_ssl.orphaned_at IS NULL WHERE cap_later.state = 'ready' AND COALESCE(cap_later.artifact_origin, '{suspend}') = '{suspend}' AND (cap_later.rank > me.rank OR (cap_later.rank IS NOT DISTINCT FROM me.rank AND cap_later.registered_at > me.registered_at))){extra}))"
    )
}

/// Mixed-reader counterpart of [`restore_revert_forfeits_source_window`].
///
/// `retain_placement` keeps the restore window only when leaving
/// `placement_changed_at` set makes timestamp-ordered and capture-ordered
/// `PlacementFresh` readers disagree (`<>`), not when both refuse a
/// pre-placement capture behind an unretired execution (`false = false`).
pub fn restore_revert_forfeits_window_agreed(s: &str, retain_placement: bool) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let order = capture_order::with_capture_order(s, Ranks::WithRetry);
    let unord = unordered_capture_order();
    let unord_retry = unordered_retry_capture_order(s);
    let pin_pre = restore_pin_predates_claim(s);
    let k8s_pf = k8s_placement_fresh_exists(s);
    let retry_ok = retry_source_in_order(s, "flags.unord_retry", "flags.pin_pre", true);
    let no_snap =
        "NOT EXISTS (SELECT 1 FROM capture_order newer WHERE newer.timestamp > me.timestamp)";
    let k8s_win = k8s_ready_winner(s, "me", "");
    let peer = format!("COALESCE(cap_peer.artifact_origin, '{suspend}') = '{suspend}'");
    let no_tie = no_capture_tie_of_newest("me", "rank", &peer);
    let (pf_agree, pf_pre_fresh, bp_pf) = if retain_placement {
        (
            format!(
                " AND ({s}.placement_changed_at IS NULL OR (me.registered_at >= {s}.placement_changed_at) = flags.k8s_pf)"
            ),
            format!(
                "({s}.placement_changed_at IS NULL OR me.registered_at >= {s}.placement_changed_at)"
            ),
            format!(
                " AND ({s}.placement_changed_at IS NULL OR (me.registered_at >= {s}.placement_changed_at) = flags.k8s_pf)"
            ),
        )
    } else {
        (
            String::new(),
            format!(
                "({s}.placement_changed_at IS NULL OR {s}.lifecycle_changed_at IS NULL OR {s}.placement_changed_at >= {s}.lifecycle_changed_at OR me.registered_at >= {s}.placement_changed_at)"
            ),
            format!(
                " AND ({s}.placement_changed_at IS NULL OR ({s}.lifecycle_changed_at IS NOT NULL AND {s}.placement_changed_at >= {s}.lifecycle_changed_at) OR (me.registered_at >= {s}.placement_changed_at) = flags.k8s_pf)"
            ),
        )
    };
    let pin_k8s = pinned_k8s_extra(s);
    let agreed_retry = suspended_revert_in_order(
        s,
        "flags.unord",
        "flags.pin_pre",
        &pin_k8s,
        &format!(" AND {no_snap} AND {k8s_win} AND {no_tie}{pf_agree}"),
    );
    let agreed_pf = pf_winner_in_order(
        s,
        "flags.unord",
        &format!(
            " AND ({s}.lifecycle_changed_at IS NULL OR me.registered_at < {s}.lifecycle_changed_at) AND {pf_pre_fresh}"
        ),
    );
    let agreed = format!(
        "CASE WHEN rflags.retry_ok OR {s}.current_local_artifact_id IS NOT NULL THEN {agreed_retry} ELSE {agreed_pf} END"
    );
    let s_susp = crate::restore_retry_suspended_revert_snapshot_exists(s);
    let c_susp = suspended_revert_in_order(s, "flags.unord", "flags.pin_pre", "", "");
    let s_retry = crate::restore_retry_source_snapshot_exists(s);
    let c_retry = retry_source_in_order(s, "flags.unord_retry", "flags.pin_pre", false);
    let pin = crate::restore_pinnable_pre_claim_capture_exists(s);
    let pre_c = restore_retry_source_capture_window_on_cte(s, "pre_sn");
    let pre_s = crate::restore_retry_source_snapshot_window(s, "pre_sn");
    let post_pre = registered_before_restore_claim(s, "post_sn");
    let prior_pre = registered_before_restore_claim(s, "prior_attempt");
    let both_pick = pf_winner_in_order(s, "flags.unord", &bp_pf);
    let nr_no_snap = crate::no_newer_full_snapshot(s, "nr_sn");
    let cm_out = capture_order::outranked("cm.rank", "TRUE");
    format!(
        "({s}.evacuation_restore_target IS NULL AND EXISTS ({order} SELECT 1 FROM (SELECT {unord} AS unord, {unord_retry} AS unord_retry, {pin_pre} AS pin_pre, {k8s_pf} AS k8s_pf) flags CROSS JOIN LATERAL (SELECT {retry_ok} AS retry_ok) rflags WHERE NOT ({agreed}) AND ({s_susp} OR {c_susp} OR {pin} OR (NOT flags.pin_pre AND EXISTS (SELECT 1 FROM capture_order pre_sn WHERE ({pre_c} OR {pre_s})) AND (({s}.current_local_artifact_id IS NULL AND {s}.placement_changed_at IS NOT NULL AND {s}.lifecycle_changed_at IS NOT NULL AND {s}.placement_changed_at >= {s}.lifecycle_changed_at) OR EXISTS (SELECT 1 FROM capture_order post_sn WHERE NOT {post_pre} AND NOT EXISTS (SELECT 1 FROM capture_order prior_attempt WHERE post_sn.local_artifact_id IS NOT NULL AND prior_attempt.local_artifact_id = post_sn.local_artifact_id AND prior_attempt.artifact_kind = post_sn.artifact_kind AND COALESCE(prior_attempt.artifact_origin, '{suspend}') = COALESCE(post_sn.artifact_origin, '{suspend}') AND {prior_pre})))) OR ({s}.current_local_artifact_id IS NULL AND NOT {both_pick} AND (flags.k8s_pf OR EXISTS (SELECT 1 FROM capture_order nr_sn JOIN snapshot_storage_locations nr_ssl ON nr_ssl.snapshot_id = nr_sn.id AND nr_ssl.orphaned_at IS NULL WHERE nr_sn.state = 'ready' AND {nr_no_snap}) OR EXISTS (SELECT 1 FROM capture_order cm JOIN snapshot_storage_locations cm_ssl ON cm_ssl.snapshot_id = cm.id AND cm_ssl.orphaned_at IS NULL WHERE cm.state = 'ready' AND COALESCE(cm.artifact_origin, '{suspend}') = '{suspend}' AND NOT {cm_out}))) OR ({s}.current_local_artifact_id IS NULL AND ({s_retry} OR {c_retry})))))"
    )
}

fn unpinned_agreed(s: &str, prefix: &str) -> String {
    let no_snap = crate::no_newer_full_snapshot(s, "me");
    let k8s_win = k8s_ready_winner(s, "me", "");
    let cap = unpinned_restore_capture_exists(s, &format!("{prefix}{no_snap} AND {k8s_win}"));
    format!("({s}.current_local_artifact_id IS NOT NULL OR {cap})")
}

/// Mixed-reader markerless restore-source agreement for adopting a remote snapshot.
pub fn unpinned_latest_restore_source_agreed(s: &str) -> String {
    unpinned_agreed(s, "")
}

/// Mixed-reader markerless restore-source agreement for a current-suspend capture.
pub fn unpinned_current_suspend_restore_source_agreed(s: &str) -> String {
    let p = format!("me.registered_at >= {s}.lifecycle_changed_at AND ");
    unpinned_agreed(s, &p)
}

fn agreed_suspend_capture_exists(s: &str, freshness: &str) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let order = capture_order::with_capture_order(s, Ranks::Plain);
    let other_cap = capture_registered_at("sn2");
    let extra = format!(
        " AND {freshness} AND NOT EXISTS (SELECT 1 FROM snapshots sn2 JOIN snapshot_storage_locations ssl2 ON ssl2.snapshot_id = sn2.id AND ssl2.orphaned_at IS NULL WHERE sn2.sandbox_id = {s}.id AND sn2.type = 'full' AND sn2.state = 'ready' AND sn2.artifact_origin IS NOT NULL AND sn2.artifact_origin <> '{suspend}' AND {other_cap} >= me.registered_at)"
    );
    let body = pf_winner_in_order(s, &unordered_capture_order(), &extra);
    format!("EXISTS ({order} SELECT 1 WHERE {body})")
}

fn fresh_agreed(s: &str, reg: &str) -> String {
    let pf = k8s_placement_fresh_exists(s);
    format!("({s}.placement_changed_at IS NULL OR ({reg} >= {s}.placement_changed_at AND {pf}))")
}

/// Mixed-reader markerless counterpart of [`newest_suspend_capture_current`].
pub fn newest_suspend_capture_agreed(s: &str, retain_placement: bool) -> String {
    let p = format!(" AND {}", fresh_agreed(s, "me.registered_at"));
    let p = if retain_placement { p.as_str() } else { "" };
    let f = format!(
        "me.registered_at >= GREATEST({s}.lifecycle_changed_at, COALESCE({s}.last_command_at, {s}.lifecycle_changed_at), COALESCE({s}.last_access_at, {s}.lifecycle_changed_at)){p}"
    );
    agreed_suspend_capture_exists(s, &f)
}

/// Mixed-reader markerless counterpart of [`newest_suspend_capture_activity_current`].
pub fn newest_suspend_activity_capture_agreed(s: &str) -> String {
    let f = format!(
        "({s}.last_command_at IS NULL OR me.registered_at >= {s}.last_command_at) AND ({s}.last_access_at IS NULL OR me.registered_at >= {s}.last_access_at)"
    );
    agreed_suspend_capture_exists(s, &f)
}

/// Eligibility of a pre-quarantine recovery snapshot `sn` for an unpinned
/// sandbox `s` (`{s}.current_local_artifact_id IS NULL`): a stamped `'full'`
/// artifact pins `{s}` on recovery finalization so
/// [`pre_quarantine_suspend_capture_current`] suffices, while a markerless
/// snapshot stays unpinned and must also win the unmigrated `timestamp DESC`
/// reader (`finalize_suspended` clears `placement_changed_at`).
pub fn pre_quarantine_suspend_capture_agreed(s: &str, sn: &str, entered_at: &str) -> String {
    let full = ArtifactKind::Full.as_str();
    let suspend = ArtifactOrigin::Suspend.as_str();
    let peer = format!("COALESCE(cap_peer.artifact_origin, '{suspend}') = '{suspend}'");
    let tie = no_capture_tie("me", "rank", &peer);
    let no_tie = capture_order::for_snapshot(s, Ranks::Plain, sn, &tie);
    let cap = pre_quarantine_suspend_capture_current(s, sn, entered_at);
    let snap = crate::pre_quarantine_suspend_snapshot_current(s, sn, entered_at);
    let kw = k8s_ready_winner(s, sn, "");
    format!(
        "({cap} AND (({sn}.local_artifact_id IS NOT NULL AND {sn}.artifact_kind = '{full}') \
                     OR ({sn}.local_artifact_id IS NULL AND {snap} AND {kw} AND {no_tie})))"
    )
}

/// Returns a SQL fragment evaluating to TRUE iff reverting a non-evacuation
/// `restoring` row aliased as `sandbox_alias` to `suspended` would forfeit the
/// pre-claim source window that still protects its restore retry.
pub fn restore_revert_forfeits_source_window(sandbox_alias: &str) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let pin_pre_claim = restore_pin_predates_claim(sandbox_alias);
    let suspended_safe = restore_retry_suspended_revert_capture_exists(sandbox_alias);
    let retry_ready = restore_retry_source_capture_exists(sandbox_alias);
    let pre_window = restore_retry_source_capture_window(sandbox_alias, "pre_claim");
    let post_before_claim = registered_before_restore_claim(sandbox_alias, "post_claim");
    let prior_before_claim = registered_before_restore_claim(sandbox_alias, "prior_attempt");
    format!(
        "({sandbox_alias}.evacuation_restore_target IS NULL \
          AND NOT {pin_pre_claim} AND NOT {suspended_safe} \
          AND (({sandbox_alias}.current_local_artifact_id IS NULL AND {retry_ready}) \
               OR (EXISTS (SELECT 1 FROM snapshots pre_claim \
                           WHERE pre_claim.sandbox_id = {sandbox_alias}.id \
                             AND pre_claim.type = 'full' AND {pre_window}) \
                   AND (({sandbox_alias}.current_local_artifact_id IS NULL \
                         AND {sandbox_alias}.placement_changed_at IS NOT NULL \
                         AND {sandbox_alias}.lifecycle_changed_at IS NOT NULL \
                         AND {sandbox_alias}.placement_changed_at >= {sandbox_alias}.lifecycle_changed_at) \
                        OR EXISTS (SELECT 1 FROM snapshots post_claim \
                                   WHERE post_claim.sandbox_id = {sandbox_alias}.id \
                                     AND post_claim.type = 'full' AND NOT {post_before_claim} \
                                     AND NOT EXISTS (\
                                         SELECT 1 FROM snapshots prior_attempt \
                                         WHERE prior_attempt.sandbox_id = post_claim.sandbox_id \
                                           AND prior_attempt.type = 'full' \
                                           AND post_claim.local_artifact_id IS NOT NULL \
                                           AND prior_attempt.local_artifact_id = post_claim.local_artifact_id \
                                           AND prior_attempt.artifact_kind = post_claim.artifact_kind \
                                           AND COALESCE(prior_attempt.artifact_origin, '{suspend}') =\
                                               COALESCE(post_claim.artifact_origin, '{suspend}') \
                                           AND {prior_before_claim}))))))"
    )
}

/// Returns a self-contained boolean SQL fragment: once the sandbox aliased as
/// `sandbox_alias` is unpinned with its placement cleared, the restore loads
/// a capture of its current suspend.
pub fn current_suspend_capture_is_restore_source(sandbox_alias: &str) -> String {
    let of_this_suspend = format!("me.registered_at >= {sandbox_alias}.lifecycle_changed_at");
    let loaded = unpinned_restore_capture_exists(sandbox_alias, &of_this_suspend);
    format!("({sandbox_alias}.current_local_artifact_id IS NOT NULL OR {loaded})")
}

/// Returns a self-contained boolean SQL fragment: unpinning the sandbox
/// aliased as `sandbox_alias` leaves its restore loading the capture it's
/// pinned to.
pub fn pinned_capture_is_restore_source(sandbox_alias: &str) -> String {
    let pinned = snapshot_is_current_local_artifact(sandbox_alias, "me");
    let loaded = unpinned_restore_capture_exists(sandbox_alias, &pinned);
    format!("({sandbox_alias}.current_local_artifact_id IS NULL OR {loaded})")
}

/// The `tie` probe ends in `OFFSET 0` for the reason [`no_capture_tie_of_newest`]'s
/// does: it runs only for a newest `me`, not for every row of the history.
fn unpinned_restore_capture_in_order(unord: &str, condition: &str) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let newest = capture_order::newest("me", &suspend_captures());
    format!(
        "(NOT {unord} AND EXISTS (SELECT 1 FROM capture_order me \
         WHERE me.state = 'ready' \
           AND COALESCE(me.artifact_origin, '{suspend}') = '{suspend}' \
           AND {condition} \
           AND EXISTS (SELECT 1 FROM snapshot_storage_locations ssl \
                       WHERE ssl.snapshot_id = me.id AND ssl.orphaned_at IS NULL) \
           AND {newest} \
           AND NOT EXISTS (\
               SELECT 1 FROM capture_order tie \
               WHERE tie.state = 'ready' \
                 AND COALESCE(tie.artifact_origin, '{suspend}') = '{suspend}' \
                 AND tie.rank IS NOT DISTINCT FROM me.rank \
                 AND tie.registered_at = me.registered_at \
                 AND tie.local_artifact_id IS NOT NULL \
                 AND (me.local_artifact_id IS NULL \
                      OR tie.local_artifact_id > me.local_artifact_id) \
                 AND EXISTS (SELECT 1 FROM snapshot_storage_locations tie_ssl \
                             WHERE tie_ssl.snapshot_id = tie.id AND tie_ssl.orphaned_at IS NULL) \
               OFFSET 0)))"
    )
}

/// Requires `newest` so omitting or clearing a pin holds across both
/// placement-fresh and newest-full (off-node/evacuation) unpinned restores.
fn unpinned_restore_capture_exists(sandbox_alias: &str, condition: &str) -> String {
    let order = capture_order::with_capture_order(sandbox_alias, Ranks::Plain);
    let body = unpinned_restore_capture_in_order(&unordered_capture_order(), condition);
    format!("EXISTS ({order} SELECT 1 WHERE {body})")
}

fn marker_capture_ready_with_guards(sandbox_alias: &str, extra: &str) -> String {
    let captured = capture_registered_at("sn");
    let guards = format!("AND {captured} >= {sandbox_alias}.lifecycle_changed_at {extra}");
    current_suspend_origin_marker_snapshot_ready_with_guards(sandbox_alias, &guards)
}

/// Capture-ordered counterpart of [`crate::started_suspend_revert_eligibility`].
pub fn started_suspend_capture_revert_eligibility(sandbox_alias: &str) -> SuspendRevertEligibility {
    let marker_current = marker_capture_ready_with_guards(sandbox_alias, "");
    let newest_current = newest_suspend_capture_current(sandbox_alias);
    suspend_revert_eligibility(sandbox_alias, marker_current, newest_current)
}

/// [`started_suspend_capture_revert_eligibility`] for finalizing a node-local
/// suspend the node reports: its markerless arm doesn't refuse an unordered
/// history ([`restore_order_unordered`]).
pub fn started_suspend_finalize_eligibility(sandbox_alias: &str) -> SuspendRevertEligibility {
    let marker_current = marker_capture_ready_with_guards(sandbox_alias, "");
    let newest_current = newest_suspend_capture_published(sandbox_alias);
    suspend_revert_eligibility(sandbox_alias, marker_current, newest_current)
}

/// Capture-ordered counterpart of
/// [`crate::missing_suspending_pod_revert_eligibility`].
pub fn missing_suspending_pod_capture_revert_eligibility(
    sandbox_alias: &str,
) -> SuspendRevertEligibility {
    let captured = capture_registered_at("sn");
    let marker_guards = format!(
        "AND sn.source_node_id = {sandbox_alias}.active_node_id \
         AND ({sandbox_alias}.last_command_at IS NULL OR {captured} >= {sandbox_alias}.last_command_at) \
         AND ({sandbox_alias}.last_access_at IS NULL OR {captured} >= {sandbox_alias}.last_access_at)"
    );
    let marker_current = marker_capture_ready_with_guards(sandbox_alias, &marker_guards);
    let newest_current = newest_suspend_capture_current_from_active_node(sandbox_alias);
    suspend_revert_eligibility(sandbox_alias, marker_current, newest_current)
}

/// Capture-ordered counterpart of [`crate::orphan_recovery_revert_eligibility`].
pub fn orphan_recovery_capture_revert_eligibility(sandbox_alias: &str) -> SuspendRevertEligibility {
    let marker_current = exact_marker_capture_backup_current(sandbox_alias);
    let newest_current = newest_suspend_capture_current(sandbox_alias);
    suspend_revert_eligibility(sandbox_alias, marker_current, newest_current)
}

/// Capture-ordered counterpart of [`crate::failed_repair_revert_eligibility`].
pub fn failed_repair_capture_revert_eligibility(sandbox_alias: &str) -> SuspendRevertEligibility {
    let marker_current = exact_marker_capture_backup_current(sandbox_alias);
    let newest_current = newest_suspend_capture_activity_current(sandbox_alias);
    suspend_revert_eligibility(sandbox_alias, marker_current, newest_current)
}

/// Capture-ordered counterpart of [`crate::newest_full_snapshot_unambiguous`].
pub fn newest_full_capture_unambiguous(sandbox_alias: &str) -> String {
    let newest = no_newer_full_capture_ignoring_failed_retry(sandbox_alias, "source");
    let unordered = restore_order_unordered(sandbox_alias);
    let (tied_cap, src_cap) = (
        capture_registered_at("tied"),
        capture_registered_at("source"),
    );
    let (tied_rank, source_rank) = (capture_rank("tied"), capture_rank("source"));
    format!(
        "(NOT {unordered} AND EXISTS (\
             SELECT 1 FROM snapshots source JOIN snapshot_storage_locations source_storage \
               ON source_storage.snapshot_id = source.id AND source_storage.orphaned_at IS NULL \
             WHERE source.sandbox_id = {sandbox_alias}.id \
               AND source.type = 'full' AND source.state = 'ready' AND {newest} \
               AND NOT EXISTS (\
                   SELECT 1 FROM snapshots tied WHERE tied.sandbox_id = {sandbox_alias}.id \
                     AND tied.type = 'full' AND tied.state = 'ready' AND tied.id <> source.id \
                     AND {tied_cap} = {src_cap} AND {tied_rank} IS NOT DISTINCT FROM {source_rank} \
                     AND NOT (source.local_artifact_id IS NOT NULL \
                              AND tied.local_artifact_id IS NOT DISTINCT FROM source.local_artifact_id \
                              AND tied.artifact_kind IS NOT DISTINCT FROM source.artifact_kind))))"
    )
}

/// Capture-ordered counterpart of
/// [`crate::newest_suspend_snapshot_activity_current`].
pub fn newest_suspend_capture_activity_current(sandbox_alias: &str) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let outranked = full_snapshot_outranked_by_generation(sandbox_alias, "sn");
    let unordered = restore_order_unordered(sandbox_alias);
    let (captured, other_captured) = (capture_registered_at("sn"), capture_registered_at("sn2"));
    format!(
        "(NOT {unordered} AND EXISTS (\
             SELECT 1 FROM snapshots sn \
             JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id \
             WHERE sn.sandbox_id = {sandbox_alias}.id AND ssl.orphaned_at IS NULL \
               AND sn.type = 'full' AND sn.state = 'ready' \
               AND (sn.artifact_origin IS NULL OR sn.artifact_origin = '{suspend}') \
               AND ({sandbox_alias}.last_command_at IS NULL OR {captured} >= {sandbox_alias}.last_command_at) \
               AND ({sandbox_alias}.last_access_at IS NULL OR {captured} >= {sandbox_alias}.last_access_at) \
               AND NOT {outranked} \
               AND NOT EXISTS (\
                   SELECT 1 FROM snapshots sn2 \
                   JOIN snapshot_storage_locations ssl2 ON ssl2.snapshot_id = sn2.id \
                   WHERE sn2.sandbox_id = {sandbox_alias}.id AND ssl2.orphaned_at IS NULL \
                     AND sn2.type = 'full' AND sn2.state = 'ready' \
                     AND sn2.artifact_origin IS NOT NULL AND sn2.artifact_origin <> '{suspend}' \
                     AND {other_captured} >= {captured})))"
    )
}

/// Returns a boolean SQL fragment: the snapshot aliased as `snapshot_alias` is
/// the capture the sandbox aliased as `sandbox_alias` is being suspended with,
/// proven by the active execution's capture generation, so the row can be
/// pinned to its artifact. Uses [`no_newer_full_capture`] so an unstamped live
/// `CreateSnapshot` registered after a reverted suspend blocks pinning the
/// superseded suspend capture. Never NULL.
pub fn suspend_snapshot_is_current_capture(sandbox_alias: &str, snapshot_alias: &str) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let captured = capture_registered_at(snapshot_alias);
    let no_newer = no_newer_full_capture(sandbox_alias, snapshot_alias);
    let (rank, tie_rank) = (capture_rank(snapshot_alias), capture_rank("capture_tie"));
    let tie_captured = capture_registered_at("capture_tie");
    // A tie registered with this capture, so no earlier than the lifecycle
    // change this capture must follow, and was taken no earlier than it
    // registered. The `timestamp` bound skips older rows before their
    // registration is computed; it changes no result.
    format!(
        "({snapshot_alias}.type = 'full' AND {snapshot_alias}.state = 'ready' \
          AND {snapshot_alias}.local_artifact_id IS NOT NULL \
          AND {snapshot_alias}.artifact_kind IS NOT DISTINCT FROM 'full' \
          AND {snapshot_alias}.artifact_origin IS NOT DISTINCT FROM '{suspend}' \
          AND EXISTS (SELECT 1 FROM snapshot_storage_locations capture_ssl \
                      WHERE capture_ssl.snapshot_id = {snapshot_alias}.id \
                        AND capture_ssl.orphaned_at IS NULL) \
          AND {captured} >= {sandbox_alias}.lifecycle_changed_at \
          AND EXISTS (SELECT 1 FROM sandbox_k8s_executions capture_execution \
                      WHERE capture_execution.sandbox_id = {sandbox_alias}.id \
                        AND capture_execution.active \
                        AND capture_execution.generation = {snapshot_alias}.generation) \
          AND {no_newer} \
          AND NOT EXISTS (\
              SELECT 1 FROM snapshots capture_tie \
              WHERE capture_tie.sandbox_id = {sandbox_alias}.id \
                AND capture_tie.type = 'full' \
                AND COALESCE(capture_tie.artifact_origin, '{suspend}') = '{suspend}' \
                AND capture_tie.local_artifact_id IS DISTINCT FROM {snapshot_alias}.local_artifact_id \
                AND capture_tie.timestamp >= {sandbox_alias}.lifecycle_changed_at \
                AND {tie_captured} = {captured} \
                AND {tie_rank} IS NOT DISTINCT FROM {rank}))"
    )
}

/// Returns a boolean SQL fragment: the snapshot aliased as `snapshot_alias` is
/// a `ready` full backup with a live location of the full suspend artifact
/// `artifact_expr` that node `node_expr` reports holding for `sandbox_alias`,
/// uploaded from that node, and still the sandbox's latest capture. Callers
/// pass non-null `artifact_expr` and `node_expr` expressions, or read the
/// fragment in a `WHERE` clause where SQL `NULL` filters out the row.
pub fn node_held_capture_is_latest(
    sandbox_alias: &str,
    snapshot_alias: &str,
    artifact_expr: &str,
    node_expr: &str,
) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let newer_suspend = newer_suspend_capture();
    let outranked_me = capture_order::outranked("me.rank", "TRUE");
    let outranked_newer = capture_order::outranked("newer.rank", "TRUE");
    let latest_pred = format!(
        "(NOT {outranked_me} \
          AND NOT EXISTS (\
              SELECT 1 FROM capture_order newer \
              WHERE {newer_suspend} \
                AND newer.local_artifact_id IS DISTINCT FROM me.local_artifact_id \
                AND newer.registered_at >= me.registered_at \
                AND NOT {outranked_newer}))"
    );
    let latest =
        capture_order::for_snapshot(sandbox_alias, Ranks::Plain, snapshot_alias, &latest_pred);
    format!(
        "({snapshot_alias}.sandbox_id = {sandbox_alias}.id \
          AND {snapshot_alias}.type = 'full' AND {snapshot_alias}.state = 'ready' \
          AND {snapshot_alias}.local_artifact_id = {artifact_expr} \
          AND {snapshot_alias}.artifact_kind = 'full' \
          AND {snapshot_alias}.artifact_origin = '{suspend}' \
          AND {snapshot_alias}.source_node_id = {node_expr} \
          AND EXISTS (SELECT 1 FROM snapshot_storage_locations held_ssl \
                      WHERE held_ssl.snapshot_id = {snapshot_alias}.id \
                        AND held_ssl.orphaned_at IS NULL) \
          AND {latest})"
    )
}

/// Capture-ordered counterpart of [`crate::newest_suspend_snapshot_current`].
pub fn newest_suspend_capture_current(sandbox_alias: &str) -> String {
    let unordered = restore_order_unordered(sandbox_alias);
    let newest = newest_suspend_capture_published(sandbox_alias);
    format!("(NOT {unordered} AND {newest})")
}

fn newest_suspend_capture_published(sandbox_alias: &str) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let (captured, other_captured) = (capture_registered_at("sn"), capture_registered_at("sn2"));
    let floor = suspend_capture_activity_floor(sandbox_alias);
    let selection_guard = format!(
        "AND NOT EXISTS (\
             SELECT 1 FROM snapshots sn2 \
             JOIN snapshot_storage_locations ssl2 ON ssl2.snapshot_id = sn2.id \
             WHERE sn2.sandbox_id = {sandbox_alias}.id AND ssl2.orphaned_at IS NULL \
               AND sn2.type = 'full' AND sn2.state = 'ready' \
               AND sn2.artifact_origin IS NOT NULL AND sn2.artifact_origin <> '{suspend}' \
               AND sn2.timestamp >= {floor} \
               AND {other_captured} >= {captured})"
    );
    newest_suspend_capture_current_with_guards(sandbox_alias, "", &selection_guard, &captured)
}

fn newest_suspend_capture_current_from_active_node(sandbox_alias: &str) -> String {
    let unordered = restore_order_unordered(sandbox_alias);
    let source_guard = format!("AND sn.source_node_id = {sandbox_alias}.active_node_id");
    let (suspend, newer_susp) = (ArtifactOrigin::Suspend.as_str(), newer_suspend_capture());
    let newer = format!(
        "newer.state = 'ready' AND {newer_susp} \
         AND EXISTS (SELECT 1 FROM snapshot_storage_locations newer_ssl \
                     WHERE newer_ssl.snapshot_id = newer.id AND newer_ssl.orphaned_at IS NULL) \
         AND (me.local_artifact_id IS NULL OR newer.local_artifact_id IS DISTINCT FROM me.local_artifact_id)"
    );
    let spec = Newest {
        rank: "rank",
        newer: &newer,
        outranking: "TRUE",
    };
    let no_newer = capture_order::for_snapshot(
        sandbox_alias,
        Ranks::Plain,
        "sn",
        &capture_order::newest("me", &spec),
    );
    let (captured, tie_captured) = (capture_registered_at("sn"), capture_registered_at("sn2"));
    let (rank, tie_rank) = (capture_rank("sn"), capture_rank("sn2"));
    let floor = suspend_capture_activity_floor(sandbox_alias);
    let selection_guard = format!(
        "AND {no_newer} AND NOT EXISTS (\
             SELECT 1 FROM snapshots sn2 JOIN snapshot_storage_locations ssl2 ON ssl2.snapshot_id = sn2.id \
             WHERE sn2.sandbox_id = {sandbox_alias}.id AND ssl2.orphaned_at IS NULL \
               AND sn2.type = 'full' AND sn2.state = 'ready' AND sn2.id <> sn.id \
               AND COALESCE(sn2.artifact_origin, '{suspend}') = '{suspend}' \
               AND (sn.local_artifact_id IS NULL OR sn2.local_artifact_id IS DISTINCT FROM sn.local_artifact_id) \
               AND sn2.timestamp >= {floor} \
               AND {tie_captured} = {captured} AND {tie_rank} IS NOT DISTINCT FROM {rank})"
    );
    let newest = newest_suspend_capture_current_with_guards(
        sandbox_alias,
        &source_guard,
        &selection_guard,
        &captured,
    );
    format!("(NOT {unordered} AND {newest})")
}

fn newest_suspend_capture_current_with_guards(
    sandbox_alias: &str,
    source_guard: &str,
    selection_guard: &str,
    registered_at: &str,
) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let outranked = full_snapshot_outranked_by_generation(sandbox_alias, "sn");
    let floor = suspend_capture_activity_floor(sandbox_alias);
    format!(
        "EXISTS (SELECT 1 FROM snapshots sn JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id \
                 WHERE sn.sandbox_id = {sandbox_alias}.id AND ssl.orphaned_at IS NULL \
                   AND sn.type = 'full' AND sn.state = 'ready' \
                   AND (sn.artifact_origin IS NULL OR sn.artifact_origin = '{suspend}') \
                   AND sn.timestamp >= {floor} \
                   AND {registered_at} >= {floor} \
                   AND NOT {outranked} {source_guard} {selection_guard})"
    )
}

/// The latest of `sandbox_alias`'s lifecycle change, last command, and last
/// access: [`newest_suspend_capture_current_with_guards`]'s floor for a
/// capture's registration. A capture registers no later than any of its
/// backups ([`capture_registered_at`] is a `MIN` that includes the row), so a
/// row, or a tie of a row, that registered at or after the floor was also
/// taken at or after it. Comparing `timestamp` to the floor first lets the
/// scan skip a long history's older rows without computing each one's
/// registration, which reads every backup of the sandbox.
fn suspend_capture_activity_floor(sandbox_alias: &str) -> String {
    format!(
        "GREATEST({sandbox_alias}.lifecycle_changed_at, \
                  COALESCE({sandbox_alias}.last_command_at, {sandbox_alias}.lifecycle_changed_at), \
                  COALESCE({sandbox_alias}.last_access_at, {sandbox_alias}.lifecycle_changed_at))"
    )
}

/// Capture-ordered counterpart of [`crate::snapshot_durable_for_source_release`]:
/// evaluates markerless source-release durability over `capture_order` and
/// refuses unordered histories.
pub fn capture_durable_for_source_release(sandbox_alias: &str) -> String {
    let unordered = unordered_capture_order();
    let released = released_unpinned_copy(sandbox_alias);
    durable_copy_exists_where(sandbox_alias, &format!("(NOT {unordered} AND {released})"))
}

/// [`capture_durable_for_source_release`] without its refusal of an unpinned
/// unordered history: a durable copy exists that either placement-fresh user
/// restore ([`fresh_ready_capture_exists`], which doesn't require `newest` when
/// `evacuation_restore_target IS NULL`), evacuation restore, or an operator pin
/// via `restore_pin` can still load.
pub fn snapshot_durable_copy_exists(sandbox_alias: &str) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let unordered = unordered_capture_order();
    let ordered = ordered_unpinned_copy(sandbox_alias);
    let released = released_unpinned_copy(sandbox_alias);
    let pinnable = durable_pinnable_copy("sn");
    durable_copy_exists_where(
        sandbox_alias,
        &format!(
            "((sn.artifact_origin IS NULL OR sn.artifact_origin = '{suspend}') \
              AND ({pinnable} OR (NOT {unordered} AND ({ordered} OR {released}))))"
        ),
    )
}

/// [`crate::pinnable_suspend_capture`] check for a `capture_order` row already
/// joined to a live `snapshot_storage_locations` row in [`durable_copy_exists_where`].
fn durable_pinnable_copy(row: &str) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let outranked = capture_order::outranked_or_followed_by_execution(row, LIVE_CAPTURE);
    format!(
        "({row}.local_artifact_id IS NOT NULL AND {row}.artifact_kind = 'full' \
          AND {row}.artifact_origin = '{suspend}' AND NOT {outranked} \
          AND NOT EXISTS (SELECT 1 FROM capture_order pl \
           WHERE (pl.artifact_origin IS NULL OR pl.artifact_origin = '{suspend}') \
             AND pl.local_artifact_id IS DISTINCT FROM {row}.local_artifact_id \
             AND pl.rank IS NOT DISTINCT FROM {row}.rank AND pl.state <> 'failed' \
             AND pl.registered_at > {row}.registered_at))"
    )
}

fn released_unpinned_copy(sandbox_alias: &str) -> String {
    let suspend = ArtifactOrigin::Suspend.as_str();
    let newest = capture_order::newest("sn", &suspend_captures());
    format!(
        "((sn.artifact_origin IS NULL OR sn.artifact_origin = '{suspend}') \
          AND {newest} \
          AND ({sandbox_alias}.evacuation_restore_target IS NOT NULL \
               OR {sandbox_alias}.placement_changed_at IS NULL \
               OR sn.registered_at >= {sandbox_alias}.placement_changed_at))"
    )
}

fn ordered_unpinned_copy(sandbox_alias: &str) -> String {
    let newest = capture_order::newest("sn", &FULL_CAPTURES);
    let outranked = capture_order::outranked("sn.rank", "TRUE");
    format!(
        "(({sandbox_alias}.evacuation_restore_target IS NOT NULL AND {newest}) \
          OR ({sandbox_alias}.evacuation_restore_target IS NULL \
              AND ({sandbox_alias}.placement_changed_at IS NULL \
                   OR sn.registered_at >= {sandbox_alias}.placement_changed_at) \
              AND NOT {outranked}))"
    )
}

fn durable_copy_exists_where(sandbox_alias: &str, unpinned: &str) -> String {
    let order = capture_order::with_capture_order(sandbox_alias, Ranks::Plain);
    let pinned = snapshot_is_current_local_artifact(sandbox_alias, "sn");
    format!(
        "EXISTS ({order} SELECT 1 FROM capture_order sn \
         JOIN snapshot_storage_locations ssl ON ssl.snapshot_id = sn.id \
         WHERE sn.state = 'ready' AND ssl.orphaned_at IS NULL \
           AND ({pinned} OR ({sandbox_alias}.current_local_artifact_id IS NULL AND {unpinned})))"
    )
}

/// Capture-ordered counterpart of [`crate::portable_for_restore_affinity`].
pub fn portable_for_capture_restore_affinity(sandbox_alias: &str) -> String {
    let snapshot_exists = fresh_ready_capture_exists(sandbox_alias);
    format!("{sandbox_alias}.lifecycle IN ('suspended', 'restoring') AND {snapshot_exists}")
}

fn drain_gate_capture_target_pinned_blocks(sandbox_alias: &str, node_expr: &str) -> String {
    let durable = capture_durable_for_source_release(sandbox_alias);
    format!(
        "({sandbox_alias}.target_node_id = {node_expr} \
          AND ({sandbox_alias}.lifecycle = 'suspending' \
               OR ({sandbox_alias}.lifecycle = 'restoring' \
                   AND {sandbox_alias}.evacuation_restore_target IS NULL) \
               OR ({sandbox_alias}.lifecycle = 'suspended' AND NOT {durable})))"
    )
}

/// Capture-ordered reference counterpart of [`crate::drain_gate_blocks_source_release`].
/// Production callers must use [`drain_gate_capture_blockers_for_node`] or
/// [`drain_gate_capture_blocker_pairs`] rather than scanning `sandboxes`.
#[cfg(any(test, feature = "test-support"))]
pub fn drain_gate_blocks_capture_source_release(sandbox_alias: &str, node_expr: &str) -> String {
    let target_pinned = drain_gate_capture_target_pinned_blocks(sandbox_alias, node_expr);
    let durable = capture_durable_for_source_release(sandbox_alias);
    let inflight_upload = inflight_suspend_upload_from_node_exists(sandbox_alias, node_expr);
    let bound_volume = crate::drain_gate_bound_volume_blocks(sandbox_alias, node_expr);
    format!("({target_pinned} OR ({inflight_upload} AND NOT {durable}) OR {bound_volume})")
}

/// Capture-ordered counterpart of [`crate::drain_gate_blocker_pairs`], gated by
/// [`capture_durable_for_source_release`].
pub fn drain_gate_capture_blocker_pairs(node_ids_param: &str) -> String {
    let durable = capture_durable_for_source_release("s");
    let target_pinned = drain_gate_capture_target_pinned_blocks("s", "s.target_node_id");
    let inflight_from_driver =
        inflight_suspend_upload_from_node_exists("s", "driver.source_node_id");
    let bound_volume = crate::drain_gate_bound_volume_blocker_pairs(node_ids_param);
    format!(
        "SELECT s.target_node_id AS node_id, s.id AS sandbox_id FROM sandboxes s \
         WHERE s.target_node_id = ANY({node_ids_param}) AND {target_pinned} \
         UNION \
         SELECT driver.source_node_id AS node_id, s.id AS sandbox_id \
         FROM snapshots driver JOIN sandboxes s ON s.id = driver.sandbox_id \
         WHERE driver.source_node_id = ANY({node_ids_param}) \
           AND driver.type = 'full' AND driver.state = 'creating' \
           AND {inflight_from_driver} AND NOT {durable} \
         UNION \
         {bound_volume}"
    )
}

/// Capture-ordered counterpart of [`crate::drain_gate_blockers_for_node`].
pub fn drain_gate_capture_blockers_for_node(node_param: &str) -> String {
    let pairs = drain_gate_capture_blocker_pairs(&format!("ARRAY[{node_param}]::UUID[]"));
    format!(
        "SELECT gate_blockers.sandbox_id FROM ({pairs}) gate_blockers \
         WHERE gate_blockers.node_id = {node_param}"
    )
}
