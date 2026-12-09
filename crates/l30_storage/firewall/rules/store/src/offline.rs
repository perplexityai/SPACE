//! Which pending targets completion may skip because their nodes have been
//! offline too long, so one dead node can't hold a rollout, and its adoption,
//! until an operator aborts it.
//!
//! A target is offline past the cutoff when it was never issued, and its node
//! is registered, not fenced ([`crate::removed`]), not online as leasing
//! judges it (reachable, with a status that isn't stale), and has been so for
//! at least the cutoff: `coalesce(nss.stale_after, n.created_at) + cutoff` is
//! at or before the statement's clock reading. `stale_after` is when the
//! node's last status stopped counting as fresh, so that's when it went
//! offline; a node that never published one has been offline since it
//! registered. One marked unreachable with a status that isn't stale yet
//! counts from its `stale_after` too, which is later than it went offline:
//! it waits longer, never less, as does one whose status a later write
//! renews. A NULL cutoff, skipping off, makes no target offline past it.
//!
//! Only unissued targets: leasing requires an online node, so an issued
//! target that's offline went dark after it was issued the revision, which
//! is what a revision that knocks nodes offline looks like. It holds
//! completion, and its slot, until it proves or an operator aborts, as
//! without skipping. An unissued one never got the revision, so its being
//! offline says nothing about it, and it holds no slot.
//!
//! Only completion reads it, and nothing is stored: a node that comes back
//! before completion is online, so it's leased, issued and checked as any
//! other.
//!
//! Two guards, judged in the same statement and at the same clock reading,
//! keep a control-plane or status outage, which makes every node look
//! offline, from letting completion adopt a revision few targets proved.
//! Unless both hold, no target is skipped as offline, and completion waits as
//! it would with skipping off:
//!
//! * The budget: at most [`OFFLINE_SKIP_MAX_PERCENT`] of the rollout's
//!   targets, rounded down but at least one, are offline past the cutoff.
//! * The outage floor: at least half the targets whose nodes are registered
//!   and unfenced, done ones included, are online.
//!
//! A `nodes` row in the `deleted` state that hasn't been deleted yet is
//! registered here, as [`crate::removed`] judges it, so its target can be
//! skipped as offline and counts against the budget.

use crate::removed::unfenced;

/// The most of a rollout's targets, rounded down but at least one, that
/// completion skips as offline.
pub(crate) const OFFLINE_SKIP_MAX_PERCENT: u32 = 10;

/// The statement's clock reading, for a statement that opens with
/// [`CLOCK_CTE`].
pub(crate) const CLOCK: &str = "(SELECT reading FROM clock)";

/// The common table expression [`CLOCK`] reads: one reading for the whole
/// statement, so the guards and the targets can't see different instants.
pub(crate) const CLOCK_CTE: &str = "clock AS (SELECT clock_timestamp() AS reading)";

/// SQL predicate over the rollout item aliased `item`: it's unissued and its
/// node has been offline past `cutoff_secs` (an SQL expression for a whole
/// number of seconds, NULL for never) at `clock`. Phase isn't judged.
pub(crate) fn offline_past_cutoff(item: &str, cutoff_secs: &str, clock: &str) -> String {
    let unfenced = unfenced("on_n");
    format!(
        "({item}.issued_at IS NULL
          AND EXISTS (
             SELECT 1
             FROM nodes on_n
             LEFT JOIN node_status_snapshots on_s ON on_s.node_id = on_n.id
             WHERE on_n.id = {item}.node_id
               AND {unfenced}
               AND NOT coalesce(on_s.reachable AND on_s.stale_after > {clock}, false)
               AND coalesce(on_s.stale_after, on_n.created_at)
                       + make_interval(secs => {cutoff_secs}::bigint)
                   <= {clock}))"
    )
}

/// SQL predicate: rollout `rollout`'s guards let completion skip its pending
/// (`pending`, an SQL expression for that phase) targets offline past
/// `cutoff_secs` at `clock`. See the module docs.
pub(crate) fn offline_skip_allowed(
    rollout: &str,
    pending: &str,
    cutoff_secs: &str,
    clock: &str,
) -> String {
    let offline = offline_past_cutoff("g", cutoff_secs, clock);
    let (online_unfenced, registered_unfenced) = (unfenced("og_n"), unfenced("og_r"));
    format!(
        "(SELECT count(*) FILTER (WHERE g.phase = {pending} AND {offline})
                     <= greatest(1, count(*) * {OFFLINE_SKIP_MAX_PERCENT} / 100)
                 AND 2 * count(*) FILTER (WHERE EXISTS (
                         SELECT 1
                         FROM nodes og_n
                         JOIN node_status_snapshots og_s ON og_s.node_id = og_n.id
                         WHERE og_n.id = g.node_id
                           AND {online_unfenced}
                           AND og_s.reachable
                           AND og_s.stale_after > {clock}))
                     >= count(*) FILTER (WHERE EXISTS (
                         SELECT 1
                         FROM nodes og_r
                         WHERE og_r.id = g.node_id
                           AND {registered_unfenced}))
         FROM firewall_rules_rollout_items g
         WHERE g.rollout_id = {rollout})"
    )
}
