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
//! its slot until the rollout is aborted: its check is never leased, so never
//! failed. Its item lists the `node_offline` blocker, and the rollout's
//! progress age, reported every tick period apart from the ticks
//! ([`report`]), keeps growing. A target never issued holds no slot; an
//! offline node's never is, and holds only completion, until it returns or,
//! with [`Config::offline_skip_after`], completion skips it.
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
//! leased as its node is removed ends as any check does: it fails its target
//! once its last attempt is spent, or at once, on any attempt, on a fresh
//! census the node reports unowned; a lapse, its last included, returns the
//! target to pending, and completion then skips it, except an issued canary,
//! which still holds the rollout in canary as above.
//!
//! The gate: while any item is failed, rolling leases only due checks
//! ([`lease_checks`]), and once a check fails, the tick releases the first
//! assignments it leased with it unissued. A check whose node's trigger is
//! held waits uncharged until its attempt deadline; after that each lease is
//! charged without asking, so the check fails at `max_attempts` and the gate
//! counts it even if the hold never clears.
//!
//! Every lease a tick takes ends before the tick returns ([`ending`]),
//! unless the store can't be reached to end it or the tick stops early: it
//! crashes, returns an error, or is dropped on shutdown. Such a lease lapses
//! within `lease`. A tick stamps each check just before it starts on it
//! ([`start_handling`]), and a later redrive charges a lapsed check only if
//! that lease was stamped, so a target whose check keeps crashing the
//! controller still fails at `max_attempts`. The committed stamp is the
//! boundary: a tick that stops after it, even before the check runs, is
//! charged. Anything unstamped it takes back uncharged: a first assignment,
//! and a check the tick claimed but never reached.
//!
//! Promotion, pause, resume and abort are an operator's. The controller
//! writes the rollout's phase only to complete it: every rolling tick, once
//! every saved target is done or pending on a removed node, or, with
//! [`Config::offline_skip_after`], unissued on a node offline past it within
//! the store's budget and outage floor, or on one already gone when the
//! rollout started whose Node has left the live Node list the tick read,
//! outside them, [`complete_rollout`] finishes it and
//! adopts its revision, moving the other live workers not on it yet to it and
//! queuing their wakeups with [`RevivingWakeup`]. An abort moves each target
//! still on the rollout's revision to the adopted one, if there is one, and
//! queues the workers' wakeups itself, reviving held ones, since no check
//! follows to ask them.
//!
//! It runs only where [`settings::ENABLED_ENV`] turns it on, which only test
//! and experimental clusters do: no production pacing, lease or check policy
//! is approved. Before anything enables it, every reader and rollback target of the queue must
//! decode the reason ([`ReconcileReason::FirewallRulesChanged`]), which the
//! API's abort queues as well, for nodes this loop issued to, and the control
//! plane must be disposable.

use std::collections::HashSet;
use std::num::NonZeroU32;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_cluster_trigger_queue::{
    enqueue_triggers_tx, enqueue_unless_held_tx, wakeup_held_tx,
};
use pplx_space_firewall_rules_store::{
    Check, CheckPolicy, Completion, HeaderPhase, Issuance, LeasedTarget, MoveWakeup, OpenRefusal,
    RecheckWakeup, Refusal, Requeue, RolloutId, Unproven, Wait, Wakeup, Work, all_targets_done,
    check_target, complete_rollout, fail_target, issue_and_release, issue_canary_and_release,
    lease_checks, lease_first_canary, lease_targets, list_rollouts, redrive_expired, requeue,
    rollout_has_failed, rollout_phase, start_handling, unfinished_rollout,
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
    /// `active_limit` of them: a check that lapses once its handling started
    /// is charged.
    pub(crate) lease: Duration,
    /// The targets a rolling rollout may have leased, or issued and not yet
    /// proved.
    pub(crate) active_limit: u64,
    pub(crate) policy: CheckPolicy,
    /// The epoch checks judge answers by.
    pub(crate) manager_epoch: u64,
    /// How long past going offline a rolling rollout's pending target waits
    /// before completion may skip it ([`complete_rollout`]); `None` never.
    pub(crate) offline_skip_after: Option<Duration>,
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
    /// Not ours any more, or lapsed: a redrive ends a lapse, charging it if
    /// its handling started.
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
///
/// A rolling tick reads `live_nodes`, the cluster's live Kubernetes Node
/// names, `None` when unknown, just before it tries, and completion judges
/// dormant targets by them.
pub(crate) async fn tick(
    pool: &PgPool,
    config: &Config,
    live_nodes: impl FnOnce() -> Option<HashSet<String>>,
) -> Result<Vec<Handled>, DbError> {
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
            // Stamped first, so a lapse from here on is charged; see the
            // module docs. A store error waits, as the check's own does.
            Work::Check { .. } => match start_handling(&mut conn, &target).await {
                Ok(true) => check_target(
                    &mut conn,
                    &target,
                    config.manager_epoch,
                    &config.policy,
                    &mut FirewallWakeup,
                )
                .await
                .map(Step::Check),
                // Not ours any more, or lapsed: nothing was written, and
                // this tick stamped it nowhere else, so a redrive of the
                // lapse takes it back uncharged.
                Ok(false) => Ok(Step::Check(Check::Refused(OpenRefusal::LeaseLost))),
                Err(error) => Err(error),
            },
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
        let live_nodes: Option<Vec<String>> = live_nodes().map(Vec::from_iter);
        complete(
            &mut conn,
            rollout,
            config.offline_skip_after,
            live_nodes.as_deref(),
        )
        .await;
    }
    Ok(handled)
}

/// Complete `rollout` if [`complete_rollout`] allows it. Every rolling tick
/// tries, leased or not, so a rollout proven before a controller stopped
/// completes on any leader's next tick. The unlocked read spares the control
/// lock, which starts and Fetch's saves wait on, while completion can't
/// happen.
async fn complete(
    conn: &mut PgConnection,
    rollout: RolloutId,
    offline_skip_after: Option<Duration>,
    live_nodes: Option<&[String]>,
) {
    let completion =
        match all_targets_done(&mut *conn, rollout, offline_skip_after, live_nodes).await {
            Ok(true) => {
                complete_rollout(
                    conn,
                    rollout,
                    offline_skip_after,
                    live_nodes,
                    &mut RevivingWakeup,
                )
                .await
            }
            Ok(false) => return,
            Err(error) => Err(error.into()),
        };
    match completion {
        Ok(Completion::Completed {
            revision,
            previous,
            skipped_offline: 0,
            skipped_dormant,
        }) => {
            tracing::info!(
                %rollout,
                %revision,
                %previous,
                skipped_dormant,
                "firewall rules rollout completed"
            );
        }
        Ok(Completion::Completed {
            revision,
            previous,
            skipped_offline,
            skipped_dormant,
        }) => {
            tracing::warn!(
                %rollout,
                %revision,
                %previous,
                skipped_offline,
                skipped_dormant,
                "firewall rules rollout completed, skipping unissued targets whose nodes were offline past the cutoff; they proved nothing"
            );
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

/// Report the unfinished rollout's item counts and progress age, as the
/// metrics module says. A failed read reports nothing.
pub(crate) async fn report(pool: &PgPool) {
    let unfinished = match list_rollouts(pool, true, None, NonZeroU32::MIN).await {
        Ok(page) => page.rollouts.into_iter().next(),
        Err(error) => {
            tracing::warn!(%error, "reading the firewall rules rollout's progress failed");
            return;
        }
    };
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
/// the lease. Each rolling tick reads `live_nodes` ([`tick`]).
pub(crate) async fn run(
    config: Option<Config>,
    pool: PgPool,
    live_nodes: impl Fn() -> Option<HashSet<String>>,
    shutdown: CancellationToken,
) {
    let Some(config) = config else {
        tracing::info!("the firewall rules rollout controller is off; waiting for shutdown");
        shutdown.cancelled().await;
        return;
    };
    let period = config.tick.max(MIN_TICK);
    let (pool, config, live_nodes) = (&pool, &config, &live_nodes);
    // Apart, so a slow read can't hold a tick back, nor a slow tick a report.
    tokio::join!(
        every(period, &shutdown, || report(pool)),
        // A dropped tick's transaction rolls back, and its remaining leases
        // lapse.
        every(period, &shutdown, move || async move {
            if let Err(error) = tick(pool, config, live_nodes).await {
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
