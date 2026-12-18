//! Metric helpers for the cluster-controller's node-drain reconciler.
//!
//! Names match the `node_drain.*` namespace.

use std::time::Instant;

use pplx_space_node_model::NodeDrainMode;

use pplx_space_metrics_emit::{counter, elapsed_ms, gauge, tag, timing_ms};

/// What a v2 drain's node reported on the loop's last call, each resident
/// counted once: node-wide problems that keep the drain from ending
/// (`blocked`, which is what to page on), the residents with work still
/// under way (`pending`, evacuations not yet recorded included), and the
/// running sandboxes the drain leaves running until its deadline, whose
/// pinned artifact's upload may be under way (`held`). `stalled` is 1 while
/// the loop finds the drain stalled (see `node_drain::v2::step::stalled`).
/// `unanswered` is 1 while the node didn't answer the loop's last drain or
/// cancel call, which keeps the drain from ending just as `blocked` does. A
/// node a refused terminate returned to `drained` keeps the refused report's
/// `blocked`, `pending` and `held`, with `stalled` and `unanswered` 0; a
/// terminate refused with no report (a failed call, a Node with another
/// UID) changes none of them.
pub fn v2_report(node_id: &str, blocked: u64, pending: u64, held: u64, stalled: bool) {
    gauge("node_drain.v2.unanswered", 0.0, &[tag("node", node_id)]);
    gauge(
        "node_drain.v2.blocked",
        blocked as f64,
        &[tag("node", node_id)],
    );
    gauge(
        "node_drain.v2.pending",
        pending as f64,
        &[tag("node", node_id)],
    );
    gauge("node_drain.v2.held", held as f64, &[tag("node", node_id)]);
    gauge(
        "node_drain.v2.stalled",
        if stalled { 1.0 } else { 0.0 },
        &[tag("node", node_id)],
    );
}

/// A v2 drain's node didn't answer the loop's `DrainNode` call: dead,
/// unreachable or failing. See [`v2_report`].
pub fn v2_unanswered(node_id: &str) {
    gauge("node_drain.v2.unanswered", 1.0, &[tag("node", node_id)]);
}

/// A v2 drain held its `DrainNode` call past the stall bound: the stall
/// gauge alone, the rest as the last report left them.
pub fn v2_stalled(node_id: &str) {
    gauge("node_drain.v2.stalled", 1.0, &[tag("node", node_id)]);
}

/// How many of the sandboxes a v2 drain has seen running are suspended, and
/// have been for longer than the loop's bound: a drain restores nothing, so
/// each waits for a call to bring it back.
pub fn v2_evacuated_still_suspended(node_id: &str, count: u64) {
    gauge(
        "node_drain.v2.evacuated_still_suspended",
        count as f64,
        &[tag("node", node_id)],
    );
}

/// Zero a node's v2 gauges once it is no longer a v2 drain's: its cancel
/// finished, or its row is gone. Left at their last values, a blocked or
/// unanswered node would page after its drain ended. Only the v2 loop
/// calls it, for nodes it listed, so a node no v2 drain touched never gets
/// a v2 series.
pub fn clear_v2_gauges(node_id: &str) {
    for name in [
        "node_drain.v2.unanswered",
        "node_drain.v2.blocked",
        "node_drain.v2.pending",
        "node_drain.v2.held",
        "node_drain.v2.stalled",
        "node_drain.v2.evacuated_still_suspended",
    ] {
        gauge(name, 0.0, &[tag("node", node_id)]);
    }
}

/// Auto Scaling refused, or gave no answer to, the termination of a fenced
/// node's instance; the node stays `terminating`, and the loop asks again
/// on its dispatch backoff.
pub fn v2_terminate_failure(node_id: &str) {
    counter(
        "node_drain.v2.terminate_failures",
        1,
        &[tag("node", node_id)],
    );
}

/// The fenced instance's Auto Scaling lifecycle was absent, unrecognized or
/// could not be read; the v2 loop deferred dispatch.
pub fn v2_lifecycle_lookup_failure(node_id: &str) {
    counter(
        "node_drain.v2.lifecycle_lookup_failures",
        1,
        &[tag("node", node_id)],
    );
}

/// The v2 loop deleted the row of a node whose fenced instance EC2 says is
/// terminated.
pub fn v2_node_deleted() {
    counter("node_drain.v2.nodes_deleted", 1, &[]);
}

/// The v2 loop let a node go, `reason` being why: its instance terminated
/// outside the drain, a fenced instance terminated with no dispatch
/// confirmed, or a guard refused the delete of a terminated node's row.
pub fn v2_let_go(reason: &str) {
    counter("node_drain.v2.let_go", 1, &[tag("reason", reason)]);
}

/// Transition between two `nodes.drain_phase` values (driven by the reconciler).
pub fn transition(from: &str, to: &str) {
    counter(
        "node_drain.transitions",
        1,
        &[tag("from", from), tag("to", to)],
    );
}

/// A draining node finished draining: [`transition`] from `draining` to
/// `drained`, tagged with the drain's `mode` (`forced` evacuates residents,
/// `gentle` waits for them to leave), which only this transition knows.
pub fn drained(from: &str, to: &str, mode: NodeDrainMode) {
    counter(
        "node_drain.transitions",
        1,
        &[tag("from", from), tag("to", to), tag("mode", mode.as_str())],
    );
}

/// Per-state node count. Emit one series per known state per tick so a
/// `state` tag never stops being reported just because it momentarily has
/// zero nodes.
pub fn nodes_by_state(state: &str, count: u64) {
    gauge(
        "node_drain.nodes_by_state",
        count as f64,
        &[tag("state", state)],
    );
}

/// Nodes currently draining in gentle mode — cordoned, residents left alone,
/// waiting for them to leave. Emitted every tick including zero, so an alert can
/// evaluate it directly without the series going stale.
///
/// This is the steady-state signal for a gentle drain. There is deliberately no
/// per-tick log line for a waiting node: a gentle drain is expected to last
/// hours or days, and one info line per node per 5s tick would be ~17k
/// lines/node/day of "still waiting" that buries the reconciler's real warnings.
/// Pair this with the per-node `node_drain.sandboxes_remaining` to see which
/// nodes are parked and how far from converging they are.
pub fn gentle_nodes(count: u64) {
    gauge("node_drain.gentle_nodes", count as f64, &[]);
}

/// Sandboxes still resident on a draining node (work queue length).
pub fn sandboxes_remaining(node_id: &str, count: u64) {
    gauge(
        "node_drain.sandboxes_remaining",
        count as f64,
        &[tag("node", node_id)],
    );
}

/// Rows pinned to the node by `active_node_id` that the node's own published
/// census proves it no longer holds, and which the drain therefore does not
/// count. Emitted on every resident scan, zero included, so the series can be
/// read alongside `sandboxes_remaining`: a drop here with no matching rise
/// there means the node stopped answering and every row is counting again.
pub fn residents_discounted(node_id: &str, count: u64) {
    gauge(
        "node_drain.residents_discounted",
        count as f64,
        &[tag("node", node_id)],
    );
}

/// Rows the `draining -> drained` gate counts against this node.
///
/// The gate's third input, alongside the resident count and the in-flight count.
/// It is published because it does not decompose into the other per-node gauges:
/// it counts rows that are neither in a resident lifecycle nor in the pinned
/// local-only list, so a node can sit held with `sandboxes_remaining` and
/// `pinned_suspended` both at zero. The canonical case is a suspended
/// rollout-skew row with a NULL `current_local_artifact_id`, which a gentle
/// drain excludes from the pinned list to keep it off the legacy reupload route.
///
/// Emitted on every resident scan, zero included, so an alert can read it
/// directly. A node whose `node_drain.gentle_nodes` membership persists while
/// every other per-node gauge reads zero is explained by this one.
pub fn drain_blockers(node_id: &str, count: u64) {
    gauge(
        "node_drain.drain_blockers",
        count as f64,
        &[tag("node", node_id)],
    );
}
/// Sandboxes that the drained-node terminator's resident guard would refuse a
/// draining node for, holding it in `draining` instead of letting it advance to
/// `drained`.
///
/// Emitted once per scan **that reaches the gate**, as the count only when
/// nothing else is holding the node — zero otherwise, because the reconciler
/// skips the scan when a cheaper term already blocks the drain. So nonzero means
/// "this guard is the sole remaining blocker".
///
/// Three gaps to know before building a monitor on it:
///
/// * A tick that fails an earlier gate query returns before this is emitted, so
///   a DB blip stops the series rather than zeroing it.
/// * On the tick where the atomic residency guard in `set_drain_phase` actually
///   fires, this has **already** published zero — the pre-check saw nothing,
///   which is exactly why that guard exists — so the one outcome it catches reads
///   here as "nothing blocking" until the next tick corrects it.
/// * [`clear_node_gauges`] only runs on terminate/delete success, so an admin
///   undrain of a held node stops emission with the last point nonzero.
///
/// Same shape as `sandboxes_remaining` and `residents_discounted` on the first
/// and third. Prefer a staleness window over a bare last-value threshold, and
/// expect a flapping series on a node that moves in and out of otherwise-ready
/// across ticks.
///
/// Not a work queue that drains down like `sandboxes_remaining`: the evacuation
/// pipeline never services these rows (`created`, `stopped`, `deleting`,
/// `quarantined`), so it falls only when the sandbox is deleted, its `deleting`
/// completes, or quarantine resolution releases it. The exception is `stopped`
/// on a forced drain with stopped-resident evacuation in effect: the drain then
/// dispatches those rows every tick, refused ones included, and a tick that
/// dispatched anything isn't otherwise-ready, so this reads `0` on such a node
/// on most ticks while stopped residents hold it. Read
/// [`stopped_evacuation`]'s outcomes there instead.
pub fn termination_blocking_residents(node_id: &str, count: u64) {
    gauge(
        "node_drain.termination_blocking_residents",
        count as f64,
        &[tag("node", node_id)],
    );
}

/// Sandboxes mid-migration on the node — bounded by `max_per_node`.
pub fn sandboxes_in_flight(node_id: &str, count: u64) {
    gauge(
        "node_drain.sandboxes_in_flight",
        count as f64,
        &[tag("node", node_id)],
    );
}

/// Zero the per-node gauges for a node that is leaving the cluster, so the
/// series are eligible for retention-based pruning instead of accumulating
/// forever as nodes churn. Call once when the `nodes` row is deleted
/// (i.e. after a successful `terminating → DELETE FROM nodes`).
pub fn clear_node_gauges(node_id: &str) {
    sandboxes_remaining(node_id, 0);
    sandboxes_in_flight(node_id, 0);
    drain_blockers(node_id, 0);
    pinned_suspended(node_id, 0);
    residents_discounted(node_id, 0);
    termination_blocking_residents(node_id, 0);
    // Cleared with the rest, and it matters more than the others: this gauge
    // is read as an *average over nodes* (gate coverage), so a terminated node
    // left at its last value does not merely linger, it biases the fleet-wide
    // number each environment's flag flip is gated on. `false` is the
    // correct resting value — a node that no longer exists is not reading from
    // the queue.
    backup_queue_gated(node_id, false);
}

/// Per-sandbox suspend latency. `pre_lifecycle` is the user-visible
/// lifecycle the sandbox was in at evacuation start (`started` or
/// `paused`), so the lifecycle-preserving paused path can be charted
/// separately from the normal started path.
///
/// `node` is the node being evacuated. Only forced drains evacuate, so the
/// series needs no `mode`.
pub fn sandbox_suspend_duration(started_at: Instant, node: &str, pre_lifecycle: &str) {
    timing_ms(
        "node_drain.sandbox_suspend_duration_ms",
        elapsed_ms(started_at),
        &[tag("node", node), tag("pre_lifecycle", pre_lifecycle)],
    );
}

/// Per-sandbox restore latency. See [`sandbox_suspend_duration`] for the
/// `pre_lifecycle` tag — the `paused` series covers restores issued with
/// `target_state = Paused`, which skip the post-load resume so the VM
/// stays paused (no extra pause RPC at the end of restore).
pub fn sandbox_restore_duration(started_at: Instant, pre_lifecycle: &str) {
    timing_ms(
        "node_drain.sandbox_restore_duration_ms",
        elapsed_ms(started_at),
        &[tag("pre_lifecycle", pre_lifecycle)],
    );
}

pub fn node_duration(started_at: Instant) {
    timing_ms("node_drain.node_duration_ms", elapsed_ms(started_at), &[]);
}

/// One per-node store query's wall-clock, tagged by `query` and by `outcome`
/// (`ok` / `error`). Neither of these scans costs in proportion to the node's
/// *remaining* work: both pay a per-row probe for every row the node's
/// `target_node_id` still pins, which suspend never clears, so the cost grows
/// monotonically with the node's lifetime and does not fall as the drain
/// converges. A long-lived node can therefore grow into the control-plane
/// `statement_timeout` with no other signal than the reconciler silently
/// making no progress. The `outcome` tag carries the failure rate, so
/// the latency trend and the cancellations read off one metric.
pub fn store_query_duration(node_id: &str, query: &str, outcome: &str, started_at: Instant) {
    timing_ms(
        "node_drain.store_query_duration_ms",
        elapsed_ms(started_at),
        &[
            tag("node", node_id),
            tag("query", query),
            tag("outcome", outcome),
        ],
    );
}

/// Per-sandbox migration failure. `phase` identifies which step in the
/// migration pipeline failed (`suspend`, `restore`, `lookup`, ...).
/// `pre_lifecycle` is the user-visible lifecycle the sandbox was in
/// at evacuation start (`started`, `paused`, or `stopped` for a stopped
/// resident's evacuation and re-placement). A `started` or `paused`
/// cohort-restore wake that timed out while the node was still restoring is
/// NOT a failure — it counts in [`restore_converging`], which carries the
/// readiness step that stalled in its own `phase` tag. A `stopped`
/// re-placement's timed-out wake is a failure here (`phase=restore`), since
/// it has no guest readiness to converge on.
pub fn failure(node_id: &str, phase: &str, pre_lifecycle: &str) {
    counter(
        "node_drain.failures",
        1,
        &[
            tag("node", node_id),
            tag("phase", phase),
            tag("pre_lifecycle", pre_lifecycle),
        ],
    );
}

/// A cohort-restore attempt that has not finished but is still progressing:
/// its blocking wake wait timed out while the node was still restoring (a
/// `started` or `paused` target only; a `stopped` re-placement's timeout is a
/// [`failure`]), or the
/// substrate reported a restore or suspend already in flight, or a restore
/// source not yet available. Not a failure (see [`failure`]): the next sweep
/// re-drives the same sandbox until it converges. `phase` names the readiness
/// step a timed-out wait stalled in — `pod_never_ready` /
/// `proxy_unreachable` / `guest_not_ready` — or `budget` for every other case:
/// a timeout that fired without entering a specific readiness wait, and all
/// three in-flight or pending outcomes. `pre_lifecycle` matches the [`failure`] tag of the same name.
/// A sustained high rate with no matching
/// `node_drain.sandbox_restore_duration_ms` completions means restores are
/// wedged rather than slow — the `phase` tag says where.
pub fn restore_converging(phase: &str, pre_lifecycle: &str) {
    counter(
        "node_drain.restore_converging",
        1,
        &[tag("phase", phase), tag("pre_lifecycle", pre_lifecycle)],
    );
}

/// A sandbox the drain reconciler flipped to `lifecycle = 'failed'` because
/// its evacuation suspend was rejected with "sandbox is failed": the cluster
/// SSOT read it `started`/`paused` (the `pre_lifecycle` tag) but the node
/// reported it `failed`, a divergence that never self-heals and would
/// otherwise wedge the node's drain forever. A sustained rate points at guests
/// dying on a node without the node-local `failed` verdict propagating back to
/// Postgres.
pub fn sandbox_failed_on_node(node_id: &str, pre_lifecycle: &str) {
    counter(
        "node_drain.sandbox_failed_on_node",
        1,
        &[tag("node", node_id), tag("pre_lifecycle", pre_lifecycle)],
    );
}

/// One run of the pod-less give-up: the evacuation suspend of a
/// `started`/`paused` resident (the `pre_lifecycle` tag) found no pod. `outcome`
/// is one of:
///
/// - `"reverted_to_suspended"`: no pod or VM, recovery stalled past the
///   staleness window, the node vouched for the local state, and a durable
///   suspend snapshot made the sandbox recoverable. It's now `suspended` off
///   the node.
/// - `"not_eligible"`: a guard held (a pod or VM may still exist, recovery is
///   still progressing, nothing can restore it, the node doesn't vouch for
///   it, an upload is in flight, or the row moved). Nothing changed and the
///   next tick retries, so a sandbox inside its staleness window counts once
///   per tick until it ages in. A sustained rate for one node with no
///   terminal outcome is a drain parked on a pod-less resident.
///
/// `reason` names the guard for `not_eligible` and is `none` otherwise. The
/// cluster controller's `PodLessHold` defines the set and which of them clear
/// on their own; this list follows it.
///
/// Clears on its own, so the row is only counted: `recent_progress` (an
/// execution advanced inside the window; the reason a row still aging in
/// reports), `row_drifted` (it left the drained node, changed lifecycle,
/// gained an evacuation marker or is gone, or the node stopped
/// force-draining), `no_pod_name` (the execution rows changed between
/// reads), `generation_changed` (a newer generation appeared since the
/// reads), `snapshot_changed`, and `lock_contended`.
///
/// Can keep the drain parked indefinitely, so each also WARNs, paced per node
/// and reason; the give-up never fails these rows, so they wait for the
/// state to change or an operator. The row's own state: `vm_observed` (a
/// node still publishes a live VM or a suspended local row), `pod_bound` (the
/// active execution carries a pod UID, or any execution a pod IP),
/// `pod_present` (a recorded pod reads as present or unready), and
/// `pod_unreadable`. The snapshot state: `no_restore_source` (no durable
/// suspend snapshot can restore it) and `held_for_data_safety` (a marked
/// artifact with no durable copy, an upload in flight, a failed upload newer
/// than the newest ready snapshot, a newer full snapshot in another state,
/// or two ready snapshots tied as newest). And the node: `no_execution_row`
/// (no generation to ask it about), `node_pending` (no delete receipt covers
/// the newest generation: the node never learned it, still holds a row for
/// it without a durable artifact, or has no row and no receipt for the
/// sandbox), `node_suspended` (it holds a suspended local row),
/// `node_superseded` (a newer execution owns the local state, or a
/// generation-fenced stop or activation rollback retired this one),
/// `node_refused` (it refused the generation: a quarantined row, a job with
/// no row left, or a failed job it won't retry), and `node_unreadable` (it
/// couldn't be asked). The set is fixed and small.
pub fn sandbox_no_pod(node_id: &str, pre_lifecycle: &str, outcome: &str, reason: &str) {
    counter(
        "node_drain.sandbox_no_pod",
        1,
        &[
            tag("node", node_id),
            tag("pre_lifecycle", pre_lifecycle),
            tag("outcome", outcome),
            tag("reason", reason),
        ],
    );
}

/// One tick's worth of work on a `stopped` resident's evacuation, tagged with
/// the step it reached. `outcome` is one of:
///
/// - `"awaiting_durable_disk"` — the disk artifact's backup is enqueued (or
///   already in flight) but the catalog does not yet carry a ready row for that
///   exact artifact. The node stays held. This is the steady state for the
///   whole S3 upload, so it is re-counted once per sandbox per tick and its
///   rate says how long uploads are taking, not how often something is wrong.
/// - `"released"` — the bytes are durable and the node's hold is released
///   (retired pods deleted, placement cleared); the row is unplaced. Once per
///   evacuated sandbox. Nothing on the node is deleted: the rootfs stays there
///   until the node is terminated, so this outcome is **not** evidence that
///   the local copy is gone.
/// - `"deferred"` — not this tick, for a reason that can usually clear by itself
///   (a node with no row for a sandbox the cluster still calls stopped is the
///   exception: it's deferred every tick until node-census residency proves the
///   sandbox absent, which needs its placement settled and a fresh heartbeat
///   and census from the node, and forever with that residency off): the
///   claim stopped holding (a user took the sandbox over, its placement
///   drifted, or the node stopped being force-drained); the node disagrees
///   about the sandbox (no row there, not stopped, its VM alive, or an answer it
///   could only publish degraded); or an
///   execution appeared before the teardown. Nothing was destroyed, though a
///   backup may already have been enqueued.
/// - `"unattributable_artifact"` — the sandbox carries an artifact pin this
///   drain did not mint, and its node can't show the pin was captured since
///   the sandbox last stopped, so the next publish would reuse bytes that
///   may predate the rootfs as it stands, and the evacuation refused to start.
///   Read from sbx-mgr over the same connection the publish uses, because
///   that is the row the mint decision is made against; the cluster's column
///   of the same name is checked first, but it is NULL for almost every
///   stopped sandbox. **The one outcome that never self-resolves.**
///
///   Nearly every stopped resident's node row carries a pin, because the
///   execution retire enqueues a disk backup on every ordinary stop. The node
///   reports when that pin was captured and when its row entered `stopped`,
///   and a pin captured no earlier than the stop is evacuated on instead of
///   refused. What lands here: a pin captured before the sandbox's current
///   stop; a pin the node reports with no capture time, because its catalog
///   row is missing, its time is unreadable, or an older node recorded it; a
///   stop time the node can't report; and every pin on a node too old to
///   report a capture time, so a fleet that hasn't rolled the node side
///   reports this for nearly every stopped resident.
///
///   **Don't alert on its rate before the node side reports capture times.**
///   Until then it fires on correct fail-closed behaviour for nearly every
///   stopped resident. Even after, it keeps firing for every sandbox that was
///   already stopped when its node upgraded: that pin was recorded before
///   the node marked its artifacts comparable, and a stopped sandbox keeps its
///   pin until it's next started, so it stays refused, and holds a forced drain
///   of its node, until then. Persisting for a sandbox stopped since its node
///   upgraded is what's worth alerting on: that means "a sandbox nobody can
///   evacuate". **This counter is the whole
///   signal for it** — `node_drain.stopped_evacuation_stall_secs` selects on the
///   evacuation marker, and this refusal returns before the claim writes one, so
///   it does not appear there at all. The per-sandbox log line is at `debug`
///   (a `warn` only when the node's pin could not be read), because the refusal
///   repeats every tick; a responder finds the sandboxes by listing the node's
///   `stopped` residents.
///
/// - `"upgrade_abandon_refused"` — the sandbox's unfinished stay-stopped
///   runtime upgrade has to be abandoned on its node before its disk can be
///   captured, and the node refused that as invalid (sandbox-manager records
///   the operation for another sandbox, or can't parse its ids). It doesn't
///   resolve on its own. The node isn't re-asked while the refusal stays
///   cached in this controller process (bounded by a 1h idle TTL and 1,024
///   entries); later ticks count this from that cache. The sandbox stays
///   `stopped` and placed on its node, so the
///   node is held, neither drained nor terminated. **A repair of the node's
///   record isn't enough by itself:** the node stays held until a controller
///   restart or leader change, or a new upgrade operation on the sandbox, has
///   the drain ask again. Deleting the sandbox stops it holding the node once
///   its row reaches `deleted`. The tick that got the refusal logs it at
///   `warn` with the node, the sandbox, the operation id and the node's
///   reason; later ticks log at `debug`. Like `unattributable_artifact`, it
///   doesn't appear on `node_drain.stopped_evacuation_stall_secs` when the
///   refusal comes before the claim (step 0a), which writes the marker that
///   series selects on.
///
/// A failed attempt is **not** here: it counts on `node_drain.failures` with
/// `pre_lifecycle = "stopped"`, alongside every other evacuation failure.
///
/// `awaiting_durable_disk` rising with no matching `released` means uploads are
/// not finalizing, which is a catalog question rather than a drain one: the
/// gate is waiting for a `snapshots` row for the pinned artifact to reach
/// `state = 'ready'`. Read `node_drain.stopped_evacuation_stall_secs` for how
/// long it has been waiting, then look at the upload worker for that sandbox —
/// the drain only observes that row, it does not write it.
pub fn stopped_evacuation(node_id: &str, outcome: &str) {
    counter(
        "node_drain.stopped_evacuation",
        1,
        &[tag("node", node_id), tag("outcome", outcome)],
    );
}

/// Evacuated `stopped` sandboxes waiting to be re-placed onto a node —
/// cluster-wide, emitted on every periodic restore sweep including zero.
///
/// Each counted row carries the `'stopped'` marker and either reads `stopped`
/// with no `active_node_id` (released, so no node can serve its `start`) or
/// reads `restoring` (claimed for re-placement and not yet settled, on a node
/// or not). The drain's teardown leaves a row in the first shape after proving
/// its disk artifact durable in S3, and the restore sweep's claim moves it to
/// the second; the query doesn't check how a row got there, so a marked row
/// unplaced some other way counts too. A re-placement that never converges,
/// such as one whose destination runs a shim that predates stopped
/// materialization, stays in the second shape and keeps the gauge up. That makes a sustained nonzero value an
/// availability incident in the usual case, which is the condition worth
/// paging on. Durability is deliberately not re-checked here: a row whose
/// backup stopped resolving after the teardown is still counted, because
/// nothing recovers it automatically. Alert on `> 0` sustained over a window
/// comfortably longer than a normal re-placement — a drain legitimately puts
/// rows here for as long as one restore takes.
///
/// Deliberately a gauge over the pending set rather than a counter of failed
/// attempts: attempts fail transiently and back off, and counting them pages on
/// noise. The per-sandbox identity for a responder is in the ERROR log emitted
/// on each failed attempt once a row's attempt count reaches the escalation
/// threshold.
pub fn stopped_replacement_pending(count: u64) {
    gauge("node_drain.stopped_replacement_pending", count as f64, &[]);
}

/// Age, in seconds, of the longest stopped evacuation still claimed on a
/// force-draining node — `0` when there is none. That covers an upload not yet
/// durable and a durable one whose teardown the node keeps declining or that
/// keeps failing; the query doesn't tell them apart, so check
/// `node_drain.stopped_evacuation{outcome}` and `node_drain.failures{phase}`
/// for which. Cluster-wide, emitted on every periodic restore sweep.
///
/// The companion to [`stopped_replacement_pending`], and the two do not
/// overlap: that one counts evacuations whose teardown is *done* and which are
/// waiting to be placed, this one covers the stretch before the teardown, when
/// the sandbox still has its node. An evacuation wedged there shows up in
/// neither the pending gauge (it is not unplaced) nor usefully in
/// `node_drain.stopped_evacuation` (where a stall and a healthy multi-gigabyte
/// upload are the same `awaiting_durable_disk` tick), so without this series a
/// node can park indefinitely with every alert flat at zero.
///
/// **Alert on it.** A stopped evacuation has no give-up: the drain cannot ask
/// the node for a fresher artifact, so a durability gate that will never open
/// holds the node until a human intervenes. Pick a window comfortably longer
/// than the largest legitimate rootfs upload in the environment — an hour is a
/// reasonable start — and expect a steady climb rather than a spike, since the
/// value is an age.
///
/// Measured from the pinned artifact's earliest catalog registration, falling
/// back to the node's `drain_started_at` for a row that has not published, and
/// then to when the sandbox became `stopped` for a draining node with no start
/// time. Scoped to *claimed* evacuations on *forced* drains: a claim can only be
/// opened on one, and the refusal that returns before the claim writes no marker
/// and so is not visible here — see `node_drain.stopped_evacuation`'s
/// `unattributable_artifact` for that one.
///
/// Three clocks so the value can never be NULL — which would publish as a
/// reassuring `0` for the node nobody is watching. The first, the artifact's
/// earliest catalog registration, comes after the claim, so it can
/// under-report, and the value drops when it first appears.
pub fn stopped_evacuation_stall(secs: u64) {
    gauge("node_drain.stopped_evacuation_stall_secs", secs as f64, &[]);
}

/// ASG `TerminateInstanceInAutoScalingGroup` failure.
pub fn terminate_failure(node_id: &str) {
    counter("node_drain.terminate_failures", 1, &[tag("node", node_id)]);
}

/// `drained_node_terminator` skipped a `drained -> terminating` flip
/// because the k8s Node carries the `space.pplx.net/drain-keep`
/// operator override annotation.
pub fn drain_keep_skips(node_id: &str) {
    counter("node_drain.drain_keep_skips", 1, &[tag("node", node_id)]);
}

/// Undrained/draining/drained rows whose backing k8s Node is gone and which
/// could not be safely auto-recovered: either no EC2 cross-check is configured,
/// the EC2 instance is still live-but-deregistered, `instance_id` is
/// missing/unconfirmed, or the EC2/DB call errored (plus, for `phase =
/// "drained"`, the guarded hard-delete being refused). `"draining"`
/// (`node_drain`) and `"drained"` (`drained_node_terminator`) emit every tick —
/// including zero. `"undrained"` (`orphaned_nodes` forced-drain handoff) is a
/// per-sweep gauge emitted when the paginated pinned sweep reaches its final
/// page — including zero — and omitted on intermediate cursor-advancing ticks.
/// A sustained nonzero value needs manual review
/// (`POST /admin/v1/nodes/{id}:terminate`).
pub fn kube_node_gone_parked(phase: &str, count: u64) {
    gauge(
        "node_drain.kube_node_gone_parked",
        count as f64,
        &[tag("phase", phase)],
    );
}

/// Resident sandboxes the node-drain KubeNodeGone recovery flipped to
/// `lifecycle = 'failed'` on a draining node whose kube Node is gone and
/// whose EC2 instance is confirmed terminated: their VMs (and any
/// in-flight transitions) died with the instance, so no suspend/restore
/// pipeline can ever service them. Incremented by the per-node count once
/// per tick that flipped any row (zero-count ticks are not emitted). The
/// matching log line carries `reason = "drain_kube_node_gone"`.
pub fn kube_node_gone_failed_sandboxes(node_id: &str, count: u64) {
    counter(
        "node_drain.kube_node_gone_failed_sandboxes",
        count,
        &[tag("node", node_id)],
    );
}

/// One refusing guard observed after the KubeNodeGone recovery's guarded
/// hard-delete matched no row. `reason` is one of `phase_drift`, `uid_drift`,
/// `non_portable_suspended`, `active_resident`, or `transient_race` (the
/// post-refusal diagnosis found every guard clear — the blocker resolved
/// between the DELETE and the diagnostic read). A single refused tick can
/// increment several reasons when more than one guard refuses at once.
pub fn kube_node_gone_delete_refused(node_id: &str, reason: &str) {
    counter(
        "node_drain.kube_node_gone_delete_refused",
        1,
        &[tag("node", node_id), tag("reason", reason)],
    );
}

/// Suspended sandboxes the KubeNodeGone recovery marked `lifecycle = 'failed'`
/// because the node pinning their only copy has a confirmed-terminated EC2
/// instance and no durable snapshot (nor any upload that could still produce
/// one) exists — the give-up that lets the guarded reap converge on the next
/// tick instead of parking forever. Incremented by the per-node count once per
/// tick that marked any (zero-count ticks are not emitted).
pub fn kube_node_gone_sandboxes_marked_lost(node_id: &str, count: u64) {
    counter(
        "node_drain.kube_node_gone_sandboxes_marked_lost",
        count,
        &[tag("node", node_id)],
    );
}

pub fn loop_latency(started_at: Instant) {
    timing_ms("node_drain.loop_latency_ms", elapsed_ms(started_at), &[]);
}

/// Sandboxes flipped to `lifecycle = 'failed'` by the drain reconciler
/// because they sat wedged in a non-evacuable resident transient
/// lifecycle (creating/starting/pausing/resuming/stopping, or a
/// non-evacuation suspending/restoring) past the
/// stale-abandon deadline on a draining node.
/// Incremented by the per-node count once per tick that did any
/// abandoning (zero-count ticks are not emitted). The matching log line
/// carries `reason = "drain_abandon_stale"` for grepability.
pub fn stale_abandoned(node_id: &str, count: u64) {
    counter("node_drain.stale_abandoned", count, &[tag("node", node_id)]);
}

/// Crash-stranded `suspending` evacuations the node-drain re-drive advanced to
/// `suspended` because their durable snapshot finalized `ready` after a
/// mid-suspend controller crash. Incremented by the count once per restore
/// sweep that advanced any row (zero-count sweeps are not emitted). A non-zero
/// value means the controller crashed in the narrow window between the suspend
/// RPC returning and the `suspended` commit, and self-healed once the upload
/// finalized — rare, so any sustained rate is worth a look.
pub fn redrive_stranded_suspended(count: u64) {
    counter("node_drain.redrive_stranded_suspended", count, &[]);
}

/// Suspended sandboxes whose `target_node_id` still pins them to this
/// draining node *and* whose snapshot has not yet been registered to
/// S3 — the work queue the promotion step has left. Drops to zero once
/// every pinned sandbox has a `state='ready'` snapshots row
/// (`target_node_id` is preserved as a placement diagnostic); only
/// then does the reconciler advance `draining → drained`.
pub fn pinned_suspended(node_id: &str, count: u64) {
    gauge(
        "node_drain.pinned_suspended",
        count as f64,
        &[tag("node", node_id)],
    );
}

/// 1 when this node's pinned-local enumeration read the per-node backup queue
/// behind a fresh inventory gate (queued rows interleaved with any history rows the
/// queue did not name), 0 when it answered from `target_node_id` history alone.
///
/// This is the gate-coverage signal: averaged over draining nodes it is the
/// fraction reading the queue, which is what each environment's flip is gated
/// on. It is deliberately a **separate series** rather than a `source` tag on
/// [`pinned_suspended`], because a backend that allowlists tags per metric
/// (Datadog's Metrics without Limits, for one) hides a new tag on an existing
/// metric until the allowlist names it, and the allowlist is not retroactive,
/// so the tag would read as absent for every point emitted before it changed —
/// during exactly the rollout it exists to measure. A distinct gauge is queryable the moment it is emitted.
///
/// Read it beside `pinned_suspended`, never instead of it. Zero here is not a
/// fault: with the flag off it is the expected value everywhere, and with the
/// flag on it means that node has not reported a backup inventory inside the
/// freshness window and is being enumerated from history — which is the
/// designed fallback, not a degradation.
pub fn backup_queue_gated(node_id: &str, gated: bool) {
    gauge(
        "node_drain.backup_queue_gated",
        if gated { 1.0 } else { 0.0 },
        &[tag("node", node_id)],
    );
}
