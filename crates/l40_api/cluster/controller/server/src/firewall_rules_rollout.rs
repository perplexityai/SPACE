//! The firewall rules rollout controller: each tick drives the database's
//! unfinished rollout one step through the store's verbs, fenced by their
//! lease tokens. No worker is called; a node learns of its work from its
//! `FirewallRulesChanged` wakeup.
//!
//! A tick reads the rollout and its phase again, trusting nothing from an
//! earlier tick. Paused, it does nothing. A canary with nothing issued yet
//! leases and issues one target with [`issue_canary_and_release`], the only
//! way a canary is issued. Otherwise it redrives lapsed leases, leases due
//! checks and, in rolling, first assignments up to `active_limit`, and
//! handles them one at a time, checks first.
//!
//! A target holds one of `active_limit`'s slots from its first lease until its
//! check passes, so issuance stops while checks stall, for whatever reason:
//! the operator sees `awaiting_proof` hold while `unissued` stops falling, and
//! pauses or aborts. A node that never comes back, and isn't removed, holds
//! its slot: its check is never leased, so never failed. Its item lists the
//! `node_offline` blocker, and the rollout's progress age, reported every
//! tick period apart from the ticks ([`report`]), keeps growing. In rolling,
//! with `offline_skip` set, the tick then skips it once it has been offline
//! that long past its status going stale ([`skip_offline_targets`]), within
//! the skip budget and only while most of the fleet is online, so the rollout
//! can finish and adopt; otherwise it holds until the rollout is aborted.
//! Skips are logged, counted per rollout and, for the last completed one,
//! reported until the next completes, so a completed rollout with skips
//! doesn't look like a clean one.
//!
//! A removed node (deregistered, or its instance fenced for termination by a
//! v2 drain) never returns as the same machine and may never answer, so its
//! target is never leased, holds no slot and, issued or not, no longer holds
//! completion: its item lists the `node_removed` blocker, and completion
//! counts it as skipped. One registered again, or let go with its row kept, is
//! a target like any other again. A node a drain hasn't fenced (draining,
//! drained, or terminating under v1 or before the fence) can still return to
//! service, so it's issued and checked and holds completion, but never made a
//! new canary; only the v2 `aws` terminator fences, so under v1, `kube-delete`
//! or `noop` such a node holds the rollout until its row is deleted. A canary
//! whose node is removed once issued still pins the rollout until its node is
//! no longer removed and its check proves it, or an operator aborts. A check
//! leased as its node is removed ends as any check does, and fails its target
//! only if the check itself fails on its last attempt; a lapse, its last
//! included, returns the target to pending, and completion then skips it,
//! except an issued canary, which still holds the rollout in canary as above.
//!
//! The gate: while any item is failed, rolling leases only due checks
//! ([`lease_checks`]), and once a check fails, the tick releases the first
//! assignments it leased with it unissued. A check whose node's trigger is
//! held waits uncharged until its attempt deadline; after that each lease is
//! charged without asking, so the check fails at `max_attempts` and the gate
//! counts it even if the hold never clears.
//!
//! Every lease a tick takes ends before the tick returns ([`ending`]),
//! unless the store can't be reached to end it or the tick is dropped on
//! shutdown; that lease lapses within `lease`, and a later redrive charges
//! it if it was issued and takes it back uncharged if not.
//!
//! Promotion, pause, resume and abort are an operator's. The controller
//! writes the rollout's phase only to complete it: every rolling tick, once
//! every saved target is done or pending on a removed node,
//! [`complete_rollout`] finishes it and adopts its revision, moving the other
//! live workers not on it yet to it and queuing their wakeups with
//! [`RevivingWakeup`]. An abort moves each target still on the rollout's
//! revision to the adopted one, if there is one, and queues the workers'
//! wakeups itself, reviving held ones, since no check follows to ask them.
//!
//! It runs only where [`settings::ENABLED_ENV`] turns it on, which only Kind
//! allows: no production pacing, lease or check policy is approved. Before
//! anything enables it, every reader and rollback target of the queue must
//! decode the reason ([`ReconcileReason::FirewallRulesChanged`]), which the
//! API's abort queues as well, for nodes this loop issued to, and the control
//! plane must be disposable.

use std::num::NonZeroU32;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_cluster_trigger_queue::{
    enqueue_triggers_tx, enqueue_unless_held_tx, wakeup_held_tx,
};
use pplx_space_firewall_rules_store::{
    Check, CheckPolicy, Completion, HeaderPhase, Issuance, LeasedTarget, MoveWakeup,
    OfflineSkipPolicy, OfflineSkips, OpenRefusal, RecheckWakeup, Refusal, Requeue, RolloutId,
    SkipReason, Unproven, Wait, Wakeup, Work, all_targets_done, check_target, complete_rollout,
    fail_target, issue_and_release, issue_canary_and_release, latest_completed_rollout,
    lease_checks, lease_first_canary, lease_targets, list_rollouts, redrive_expired, requeue,
    rollout_has_failed, rollout_phase, skip_offline_targets, unfinished_rollout,
};
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_state_reconciliation::ReconcileReason;
use sqlx::pool::PoolConnection;
use sqlx::{PgConnection, PgPool};
use tokio_util::sync::CancellationToken;

use crate::metrics::firewall_rules as metrics;

pub(crate) mod settings;
#[cfg(test)]
mod tests;

/// The shortest tick [`run`] keeps, so a small one can't spin.
const MIN_TICK: Duration = Duration::from_secs(1);
/// Eligible targets a claim considers, at least; a rolling claim scans
/// `active_limit` if that's more.
const LEASE_SCAN: u32 = 16;

/// Queues the node's reconcile trigger with `FirewallRulesChanged`, coalescing
/// with any it already has. A held trigger is left as it is, without the
/// reason, and counts as woken: the node learns of the change from the first
/// check that asks once the trigger is no longer held. A check sees it held
/// after waking and asks nothing.
pub(crate) struct FirewallWakeup;

impl Wakeup for FirewallWakeup {
    async fn wake<C>(&mut self, tx: &mut C, node: NodeId) -> Result<u64, DbError>
    where
        for<'a> &'a mut C: Executor<'a>,
    {
        let enqueued =
            enqueue_unless_held_tx(tx, [node], ReconcileReason::FirewallRulesChanged).await?;
        Ok(enqueued.queued + enqueued.held)
    }
}

impl RecheckWakeup for FirewallWakeup {
    async fn held<C>(&mut self, tx: &mut C, node: NodeId) -> Result<bool, DbError>
    where
        for<'a> &'a mut C: Executor<'a>,
    {
        wakeup_held_tx(tx, node).await
    }
}

/// Queues each worker a completion moved with `FirewallRulesChanged`,
/// reviving a held trigger: no check asks a moved worker once it clears. The
/// API's abort wakeup does the same.
pub(crate) struct RevivingWakeup;

impl MoveWakeup for RevivingWakeup {
    async fn wake_all<C>(&mut self, tx: &mut C, nodes: &[NodeId]) -> Result<u64, DbError>
    where
        for<'a> &'a mut C: Executor<'a>,
    {
        enqueue_triggers_tx(
            tx,
            nodes.iter().copied(),
            ReconcileReason::FirewallRulesChanged,
        )
        .await
    }
}

/// What [`run`] runs with, from [`Config::from_environment`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Config {
    /// Raised to [`MIN_TICK`].
    pub(crate) tick: Duration,
    /// How long a claim holds its targets. One claim's leases share an
    /// expiry and are handled one after another, so it must cover
    /// `active_limit` of them.
    pub(crate) lease: Duration,
    /// The targets a rolling rollout may have leased, or issued and not yet
    /// proved.
    pub(crate) active_limit: u64,
    pub(crate) policy: CheckPolicy,
    /// The epoch checks judge answers by.
    pub(crate) manager_epoch: u64,
    /// When a rolling rollout skips targets whose nodes stay offline; `None`
    /// never skips them.
    pub(crate) offline_skip: Option<OfflineSkipPolicy>,
}

/// One leased target, as a tick handled it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Handled {
    pub(crate) node: NodeId,
    pub(crate) step: Step,
}

/// What a tick did with a leased target.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Step {
    Check(Check),
    Issue(Issuance),
    /// A first assignment held back by a failure, unissued.
    Skipped,
    /// The check's store call failed.
    CheckError,
    /// The issuance's store call failed.
    IssueError,
}

/// How a tick ends the lease a step leaves.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Ending {
    /// The step's own commit ended it.
    Ended,
    /// Given back uncharged, its schedule as it was.
    Release,
    /// Uncharged, next due `revisit_in` from now.
    Wait,
    /// Charged and next due `revisit_in` from now, or failed once its
    /// attempts reach `max_attempts`.
    Charge(OpenRefusal),
    /// Not ours any more, or lapsed: a redrive charges it.
    Leave,
}

/// Every step's ending.
const fn ending(step: &Step) -> Ending {
    match step {
        Step::Check(
            Check::Asked(_)
            | Check::Waiting(_)
            | Check::Done { .. }
            | Check::Retried { .. }
            | Check::Charged { .. }
            | Check::Failed { .. },
        )
        | Step::Issue(Issuance::Issued(_)) => Ending::Ended,
        // Not due keeps its future check; a paused check is due on resume.
        Step::Check(Check::NotDue | Check::Refused(OpenRefusal::NotChecking)) => Ending::Release,
        // A released check would still be due, and leased again every tick.
        Step::Check(Check::Refused(OpenRefusal::LeaseLost | OpenRefusal::Lapsed)) => Ending::Leave,
        // The controller's epoch is wrong, not the node.
        Step::Check(Check::Refused(OpenRefusal::EpochMismatch)) | Step::CheckError => Ending::Wait,
        // Only an operator can clear these.
        Step::Check(Check::Refused(
            refusal @ (OpenRefusal::Superseded
            | OpenRefusal::LaterGeneration
            | OpenRefusal::NotIssued
            | OpenRefusal::NotATarget),
        )) => Ending::Charge(*refusal),
        // Lapsed includes a node gone offline while issuance waited, which
        // mustn't be charged. A lease no longer ours isn't touched.
        Step::Issue(Issuance::AlreadyIssued(_) | Issuance::Refused(_))
        | Step::Skipped
        | Step::IssueError => Ending::Release,
    }
}

/// Lease what the unfinished rollout has due, handle it and end every lease
/// taken, as the module docs say; a rolling tick then tries to complete it.
/// Empty when nothing was leased.
pub(crate) async fn tick(pool: &PgPool, config: &Config) -> Result<Vec<Handled>, DbError> {
    let mut conn = pool.acquire().await.map_err(DbError::from)?;
    let Some((rollout, phase)) = unfinished_rollout(&mut *conn).await? else {
        return Ok(Vec::new());
    };
    let canary = match phase {
        HeaderPhase::Canary => true,
        HeaderPhase::Rolling => false,
        _ => return Ok(Vec::new()),
    };
    if canary && let Some(target) = lease_first_canary(&mut conn, config.lease, LEASE_SCAN).await? {
        let issued = issue_canary_and_release(
            &mut conn,
            &target,
            config.policy.first_check_in,
            &mut FirewallWakeup,
        )
        .await;
        let step = match issued {
            Ok(issuance) => Step::Issue(issuance),
            Err(error) => {
                tracing::warn!(rollout = %target.rollout_id, node = %target.node_id, %error, "firewall rules canary issuance failed");
                // As in the loop below: the connection may be broken.
                conn = pool.acquire().await.map_err(DbError::from)?;
                Step::IssueError
            }
        };
        end(&mut conn, &target, &step, config).await?;
        log(target.rollout_id, target.node_id, &step);
        return Ok(vec![Handled {
            node: target.node_id,
            step,
        }]);
    }
    // After the canary's own redrive, which takes back its lapsed unissued
    // claims without failing them.
    let redriven = redrive_expired(&mut *conn, rollout, config.policy.max_attempts).await?;
    // After the redrive, so a lapsed check on an offline node is pending
    // again and can be skipped; before leasing, so a skipped one isn't leased.
    match config.offline_skip {
        Some(policy) if !canary => skip_offline(&mut conn, rollout, policy).await,
        // Nothing held back: no series left standing from before.
        None if !canary => held_back(&OfflineSkips::default()),
        _ => {}
    }
    let mut held =
        !canary && (redriven.failed > 0 || rollout_has_failed(&mut *conn, rollout).await?);
    let scan = LEASE_SCAN.max(u32::try_from(config.active_limit).unwrap_or(u32::MAX));
    // A claim leases due checks first, so one that fails holds the first
    // assignments after it.
    let leased = match (canary, held) {
        // The canary's first assignment is `lease_first_canary`'s alone.
        (true, _) => lease_checks(&mut conn, rollout, 1, config.lease, LEASE_SCAN).await?,
        (false, true) => {
            lease_checks(&mut conn, rollout, config.active_limit, config.lease, scan).await?
        }
        (false, false) => {
            lease_targets(&mut conn, rollout, config.active_limit, config.lease, scan).await?
        }
    };
    let mut handled = Vec::with_capacity(leased.len());
    for target in leased {
        let step = match target.work {
            Work::Check { .. } => check_target(
                &mut conn,
                &target,
                config.manager_epoch,
                &config.policy,
                &mut FirewallWakeup,
            )
            .await
            .map(Step::Check),
            Work::FirstAssignment if held => Ok(Step::Skipped),
            Work::FirstAssignment => issue_and_release(
                &mut conn,
                &target,
                config.policy.first_check_in,
                &mut FirewallWakeup,
            )
            .await
            .map(Step::Issue),
        };
        let step = match step {
            Ok(step) => step,
            Err(error) => {
                tracing::warn!(%rollout, node = %target.node_id, %error, "firewall rules rollout step failed");
                // The connection may be broken; end this lease and go on
                // with a fresh one.
                conn = pool.acquire().await.map_err(DbError::from)?;
                match target.work {
                    Work::Check { .. } => Step::CheckError,
                    Work::FirstAssignment => Step::IssueError,
                }
            }
        };
        held |= end(&mut conn, &target, &step, config).await?;
        log(rollout, target.node_id, &step);
        handled.push(Handled {
            node: target.node_id,
            step,
        });
    }
    if !canary {
        complete(&mut conn, rollout).await;
    }
    Ok(handled)
}

/// Skip `rollout`'s targets whose nodes stayed offline past `policy`, logging
/// each and what the guards held back, and reporting the latter. A failure
/// only logs, and reports nothing held back: the tick goes on without
/// skipping.
async fn skip_offline(conn: &mut PgConnection, rollout: RolloutId, policy: OfflineSkipPolicy) {
    let skips = match skip_offline_targets(conn, rollout, policy).await {
        Ok(skips) => skips,
        Err(error) => {
            tracing::warn!(%rollout, %error, "skipping the firewall rules rollout's offline targets failed; retrying next tick");
            held_back(&OfflineSkips::default());
            return;
        }
    };
    for node in &skips.skipped {
        tracing::warn!(%rollout, %node, after_secs = policy.after.as_secs(), "skipped a firewall rules rollout target whose node stayed offline; it proves nothing for this rollout");
    }
    if skips.held_by_outage > 0 {
        tracing::warn!(%rollout, held = skips.held_by_outage, "not skipping offline firewall rules targets: fewer than half of the rollout's registered targets are online");
    }
    if skips.held_by_budget > 0 {
        tracing::warn!(%rollout, held = skips.held_by_budget, max_percent = policy.max_percent, "not skipping offline firewall rules targets: the rollout's skip budget is spent");
    }
    held_back(&skips);
}

fn held_back(skips: &OfflineSkips) {
    metrics::rollout_offline_skip_held("outage", skips.held_by_outage);
    metrics::rollout_offline_skip_held("budget", skips.held_by_budget);
}

/// Complete `rollout` if [`complete_rollout`] allows it. Every rolling tick
/// tries, leased or not, so a rollout proven before a controller stopped
/// completes on any leader's next tick. The unlocked read spares the control
/// lock, which starts and Fetch's saves wait on, while completion can't
/// happen.
async fn complete(conn: &mut PgConnection, rollout: RolloutId) {
    let completion = match all_targets_done(&mut *conn, rollout).await {
        Ok(true) => complete_rollout(conn, rollout, &mut RevivingWakeup).await,
        Ok(false) => return,
        Err(error) => Err(error.into()),
    };
    match completion {
        Ok(Completion::Completed {
            revision,
            previous,
            skipped,
        }) if skipped.total() > 0 => {
            tracing::warn!(
                %rollout,
                %revision,
                %previous,
                skipped_node_offline = skipped.node_offline,
                skipped_node_unregistered = skipped.node_unregistered,
                skipped_node_fenced = skipped.node_fenced,
                "firewall rules rollout completed with skipped targets, which proved nothing; list them with `firewall rollout items ROLLOUT_ID --phase pending`"
            );
        }
        Ok(Completion::Completed {
            revision, previous, ..
        }) => {
            tracing::info!(%rollout, %revision, %previous, "firewall rules rollout completed");
        }
        Ok(Completion::NotComplete) => {}
        Err(error) => {
            tracing::warn!(%rollout, %error, "completing the firewall rules rollout failed; retrying next tick");
        }
    }
}

/// End `target`'s lease as [`ending`] says for `step`. `true` when the item
/// is now failed.
async fn end(
    conn: &mut PoolConnection<sqlx::Postgres>,
    target: &LeasedTarget,
    step: &Step,
    config: &Config,
) -> Result<bool, DbError> {
    let revisit_in = config.policy.revisit_in;
    let ending = match ending(step) {
        Ending::Ended => return Ok(matches!(step, Step::Check(Check::Failed { .. }))),
        Ending::Leave => return Ok(false),
        Ending::Release => Requeue::Release { error: None },
        Ending::Wait => Requeue::Wait {
            next_check_in: revisit_in,
        },
        Ending::Charge(refusal) => {
            let error = format!("the check was refused: {refusal:?}");
            // The attempts count this lease, as a charged check counts them.
            if target.attempts >= config.policy.max_attempts {
                return fail_target(&mut **conn, target, &error).await;
            }
            Requeue::Retry {
                next_check_in: revisit_in,
                error: Some(error),
            }
        }
    };
    // Fenced by the token: a lease no longer ours is left as it is.
    requeue(&mut **conn, target, &ending).await?;
    Ok(false)
}

/// One line per handled target; refusals an operator must clear are errors.
fn log(rollout: RolloutId, node: NodeId, step: &Step) {
    let round = round(step);
    match step {
        Step::Check(Check::Refused(
            refusal @ (OpenRefusal::EpochMismatch
            | OpenRefusal::Superseded
            | OpenRefusal::LaterGeneration
            | OpenRefusal::NotIssued
            | OpenRefusal::NotATarget),
        )) => {
            tracing::error!(%rollout, %node, ?refusal, "firewall rules check refused");
        }
        Step::Issue(Issuance::Refused(
            refusal @ (Refusal::CheckLease | Refusal::NotATarget | Refusal::CanaryChosen),
        )) => {
            tracing::error!(%rollout, %node, ?refusal, "firewall rules issuance refused");
        }
        _ => {
            tracing::info!(%rollout, %node, outcome = ?step, ?round, "firewall rules rollout step")
        }
    }
}

/// The round a step asked or judged, if any.
const fn round(step: &Step) -> Option<u64> {
    let Step::Check(check) = step else {
        return None;
    };
    match check {
        Check::Asked(asked)
        | Check::Waiting(Wait::Answer(asked))
        | Check::Retried { asked, .. } => Some(asked.round),
        Check::Waiting(Wait::Settling { round }) | Check::Done { round, .. } => Some(*round),
        Check::Charged {
            unproven:
                Unproven::RulesMismatch { round }
                | Unproven::InstallRefused { round, .. }
                | Unproven::NoProof { round }
                | Unproven::CensusUnowned { round },
            ..
        }
        | Check::Failed {
            unproven:
                Unproven::RulesMismatch { round }
                | Unproven::InstallRefused { round, .. }
                | Unproven::NoProof { round }
                | Unproven::CensusUnowned { round },
            ..
        } => Some(*round),
        Check::Charged {
            unproven: Unproven::WakeHeld,
            ..
        }
        | Check::Failed {
            unproven: Unproven::WakeHeld,
            ..
        }
        | Check::Waiting(Wait::WakeHeld)
        | Check::NotDue
        | Check::Refused(_) => None,
    }
}

/// Report the unfinished rollout's item counts, skips and progress age, and
/// the latest completed rollout's skips, as the metrics module says. A failed
/// read reports nothing it would have read.
pub(crate) async fn report(pool: &PgPool) {
    match latest_completed_rollout(pool).await {
        Ok(completed) => {
            let skipped = completed
                .as_ref()
                .map(|status| status.items.skipped)
                .unwrap_or_default();
            for reason in SkipReason::ALL {
                metrics::last_completed_skipped(reason.as_str(), skipped.get(reason));
            }
            metrics::last_completed_skipped(
                "unrecorded",
                completed.map_or(0, |status| status.unrecorded_skips()),
            );
        }
        Err(error) => {
            tracing::warn!(%error, "reading the latest completed firewall rules rollout failed");
        }
    }
    let unfinished = match list_rollouts(pool, true, None, NonZeroU32::MIN).await {
        Ok(page) => page.rollouts.into_iter().next(),
        Err(error) => {
            tracing::warn!(%error, "reading the firewall rules rollout's progress failed");
            return;
        }
    };
    if unfinished
        .as_ref()
        .is_none_or(|status| status.phase != HeaderPhase::Rolling)
    {
        // Only a rolling tick skips, and reports what it held back.
        metrics::rollout_offline_skip_held("outage", 0);
        metrics::rollout_offline_skip_held("budget", 0);
    }
    let items = unfinished
        .as_ref()
        .map(|status| status.items)
        .unwrap_or_default();
    for (phase, count) in [
        ("unissued", items.unissued),
        ("awaiting_proof", items.awaiting_proof),
        ("in_flight", items.in_flight),
        ("done", items.done),
        ("failed", items.failed),
    ] {
        metrics::rollout_items(phase, count);
    }
    for reason in SkipReason::ALL {
        metrics::rollout_skipped(reason.as_str(), items.skipped.get(reason));
    }
    for phase in [
        HeaderPhase::Canary,
        HeaderPhase::Rolling,
        HeaderPhase::Paused,
    ] {
        let age = unfinished
            .as_ref()
            .filter(|status| status.phase == phase)
            .map_or(0, |status| {
                u64::try_from(status.progress_age_seconds).unwrap_or(0)
            });
        metrics::rollout_progress_age(rollout_phase(phase), age);
    }
}

/// Tick under `config` until `shutdown`. With no config, wait for shutdown
/// without touching the database. Leader-only: `run_reconcilers` starts it
/// once elected (or on the single replica election skips) and stops it with
/// the lease.
pub(crate) async fn run(config: Option<Config>, pool: PgPool, shutdown: CancellationToken) {
    let Some(config) = config else {
        tracing::info!("the firewall rules rollout controller is off; waiting for shutdown");
        shutdown.cancelled().await;
        return;
    };
    let period = config.tick.max(MIN_TICK);
    let (pool, config) = (&pool, &config);
    // Apart, so a slow read can't hold a tick back, nor a slow tick a report.
    tokio::join!(
        every(period, &shutdown, || report(pool)),
        // A dropped tick's transaction rolls back, and its remaining leases
        // lapse.
        every(period, &shutdown, move || async move {
            if let Err(error) = tick(pool, config).await {
                tracing::warn!(%error, "a firewall rules rollout tick failed; retrying next tick");
            }
        }),
    );
}

/// Run `step` every `period`, one at a time, until `shutdown`, which drops
/// one in progress. The first runs at once.
async fn every<F: Future<Output = ()>>(
    period: Duration,
    shutdown: &CancellationToken,
    mut step: impl FnMut() -> F,
) {
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return,
            _ = interval.tick() => {}
        }
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return,
            () = step() => {}
        }
    }
}
