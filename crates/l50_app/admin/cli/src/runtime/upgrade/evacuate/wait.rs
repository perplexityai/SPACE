use std::{collections::BTreeMap, time::Duration};

use pplx_space_node_drain::NodeDrainEngine;
use pplx_space_node_model::NodeDrainPhase;
use uuid::Uuid;

use super::{
    AdminClient, CliError, DrainExpectation, EvacuateContainmentSpec, EvacuateNodeOutcome,
    EvacuateNodeReport, NodeInventoryEntry, NodeInventorySnapshot, UpgradePolicy, action_url,
    entry_drain_engine, parse_post_action_phase, poll_until_deadline,
};

const MAX_UNCONFIRMED_REPAIR_POLLS: u8 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct DrainIdentity {
    started_at: Option<String>,
    v2_generation: Option<u64>,
}

impl DrainIdentity {
    pub(super) fn from_entry(entry: &NodeInventoryEntry) -> Self {
        Self {
            started_at: entry.drain_started_at.clone(),
            v2_generation: entry.drain.as_ref().map(|d| d.generation),
        }
    }

    fn from_response(resp: &pplx_space_admin_protocol::AdminNodeResponse) -> Self {
        Self {
            started_at: resp.drain_started_at.clone(),
            v2_generation: resp.drain.as_ref().map(|d| d.generation),
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct CordonRepairOutcome {
    pub(super) phase: NodeDrainPhase,
    pub(super) engine: Option<NodeDrainEngine>,
    pub(super) terminate_decrement_capacity: bool,
    pub(super) identity: DrainIdentity,
}

#[derive(Clone, Debug)]
pub(super) struct RepairedCordonState {
    phase: String,
    drain_engine: Option<NodeDrainEngine>,
    terminate_decrement_capacity: bool,
    identity: DrainIdentity,
    remaining_unconfirmed_polls: u8,
}

impl RepairedCordonState {
    pub(super) fn new(
        phase: String,
        drain_engine: Option<NodeDrainEngine>,
        terminate_decrement_capacity: bool,
        identity: DrainIdentity,
    ) -> Self {
        Self {
            phase,
            drain_engine,
            terminate_decrement_capacity,
            identity,
            remaining_unconfirmed_polls: MAX_UNCONFIRMED_REPAIR_POLLS,
        }
    }

    fn matches(
        &self,
        phase: &str,
        engine: Option<NodeDrainEngine>,
        decrement_cap: bool,
        identity: &DrainIdentity,
    ) -> bool {
        self.phase == phase
            && self.drain_engine == engine
            && self.terminate_decrement_capacity == decrement_cap
            && self.identity == *identity
    }
}

pub(super) struct WaveWaitCtx<'a> {
    pub(super) force_recheck: bool,
    pub(super) expectation: DrainExpectation,
    pub(super) wait_timeout: Duration,
    pub(super) poll_interval: Duration,
    pub(super) containment: EvacuateContainmentSpec<'a>,
    pub(super) policy: &'a mut UpgradePolicy,
    pub(super) warnings: &'a mut Vec<String>,
    pub(super) repaired_cordons: &'a mut BTreeMap<Uuid, RepairedCordonState>,
}

pub(super) struct ReconcileCtx<'a> {
    pub(super) expectation: DrainExpectation,
    pub(super) allow_cordon_repair: bool,
    pub(super) allow_unconfirmed_repair_lag: bool,
    pub(super) containment: Option<(
        EvacuateContainmentSpec<'a>,
        &'a mut UpgradePolicy,
        &'a mut Vec<String>,
    )>,
    pub(super) repaired_cordons: &'a mut BTreeMap<Uuid, RepairedCordonState>,
    pub(super) poll_deadline: Option<tokio::time::Instant>,
    pub(super) wait_timeout: Option<Duration>,
    pub(super) require_cordon_for_draining_prefix: usize,
}

impl<'a> ReconcileCtx<'a> {
    pub(super) fn simple(
        expectation: DrainExpectation,
        allow_cordon_repair: bool,
        repaired_cordons: &'a mut BTreeMap<Uuid, RepairedCordonState>,
    ) -> Self {
        Self {
            expectation,
            allow_cordon_repair,
            allow_unconfirmed_repair_lag: false,
            containment: None,
            repaired_cordons,
            poll_deadline: None,
            wait_timeout: None,
            require_cordon_for_draining_prefix: 0,
        }
    }
}

impl AdminClient {
    pub(super) async fn post_cordon_phase(
        &self,
        node_id: Uuid,
        fallback_phase: Option<String>,
        expectation: DrainExpectation,
    ) -> Result<CordonRepairOutcome, (Option<String>, String)> {
        let url = action_url(&self.base_url, &node_id.to_string(), "cordon");
        match self.send(self.http.post(url)).await {
            Ok(body) => {
                let (phase, resp) = parse_post_action_phase(&body, ":cordon")?;
                expectation.validate_cordon_response(phase, &resp)?;
                let engine = Some(
                    super::plan::require_active_engine(
                        resp.drain_engine.as_deref(),
                        resp.drain_phase.as_deref(),
                        resp.drain_mode.map(|m| m.as_str()),
                        "`:cordon`",
                    )
                    .map_err(|msg| (Some(phase.as_str().to_string()), msg))?,
                );
                Ok(CordonRepairOutcome {
                    phase,
                    engine,
                    terminate_decrement_capacity: resp.terminate_decrement_capacity,
                    identity: DrainIdentity::from_response(&resp),
                })
            }
            Err(err) => Err((fallback_phase, format!("cordon repair failed: {err}"))),
        }
    }

    pub(super) async fn wait_for_wave_drains(
        &self,
        wave: &mut [EvacuateNodeReport],
        ctx: WaveWaitCtx<'_>,
    ) -> Result<(), CliError> {
        if !ctx.force_recheck && !wave.iter().any(EvacuateNodeReport::needs_drain_wait) {
            return Ok(());
        }
        let wait_timeout = ctx.wait_timeout;
        let fail_timeout = |wave: &mut [EvacuateNodeReport]| -> Result<(), CliError> {
            let mut marked = false;
            for node in wave.iter_mut().filter(|r| r.needs_drain_wait()) {
                node.outcome = EvacuateNodeOutcome::WaitTimedOut;
                node.detail = Some(format!(
                    "still in phase {:?} after {wait_timeout:?}",
                    node.drain_phase.as_deref().unwrap_or("draining")
                ));
                marked = true;
            }
            if marked {
                Ok(())
            } else {
                Err(CliError::Transport(format!(
                    "timed out after {wait_timeout:?} rechecking settled target state"
                )))
            }
        };
        let deadline = tokio::time::Instant::now() + wait_timeout;
        loop {
            let Some(snapshot) = poll_until_deadline(Some(deadline), async {
                let (snapshot, _, _) = self.fetch_upgrade_node_timings().await?;
                self.verify_cluster_unchanged(ctx.containment.cluster, "waiting for node drains")
                    .await?;
                Ok(snapshot)
            })
            .await?
            else {
                return fail_timeout(wave);
            };

            let (any_still_draining, repaired_any) = self
                .reconcile_reports_with_snapshot(
                    wave,
                    &snapshot,
                    ReconcileCtx {
                        expectation: ctx.expectation,
                        allow_cordon_repair: true,
                        allow_unconfirmed_repair_lag: true,
                        containment: Some((ctx.containment, ctx.policy, ctx.warnings)),
                        repaired_cordons: ctx.repaired_cordons,
                        poll_deadline: Some(deadline),
                        wait_timeout: Some(wait_timeout),
                        require_cordon_for_draining_prefix: 0,
                    },
                )
                .await;
            if !any_still_draining {
                if !repaired_any {
                    return Ok(());
                }
                // After a cordon repair POST, take a read-only inventory pass within the same
                // deadline to confirm no other target regressed while the repair was in flight.
                let Some(verify_snap) = poll_until_deadline(Some(deadline), async {
                    let (snap, _, _) = self.fetch_upgrade_node_timings().await?;
                    self.verify_cluster_unchanged(
                        ctx.containment.cluster,
                        "rechecking wave after cordon repair",
                    )
                    .await?;
                    Ok(snap)
                })
                .await?
                else {
                    return fail_timeout(wave);
                };
                let (still_draining, _) = self
                    .reconcile_reports_with_snapshot(
                        wave,
                        &verify_snap,
                        ReconcileCtx {
                            expectation: ctx.expectation,
                            allow_cordon_repair: false,
                            allow_unconfirmed_repair_lag: true,
                            containment: None,
                            repaired_cordons: ctx.repaired_cordons,
                            poll_deadline: Some(deadline),
                            wait_timeout: Some(wait_timeout),
                            require_cordon_for_draining_prefix: 0,
                        },
                    )
                    .await;
                if !still_draining {
                    return Ok(());
                }
            }
            let now = tokio::time::Instant::now();
            let remaining = deadline.saturating_duration_since(now);
            if remaining.is_zero() {
                return fail_timeout(wave);
            }
            // Reserve a short window before `deadline` on long sleeps so a final
            // inventory read fits inside the same deadline; once inside the reserve,
            // keep deadline-bounded polling at a bounded sub-reserve cadence until
            // `deadline` expires.
            let final_reserve = Duration::from_millis(250).min(wait_timeout / 4);
            let sleep_for = if remaining > final_reserve {
                ctx.poll_interval.min(remaining - final_reserve)
            } else {
                let reserve_step = ctx
                    .poll_interval
                    .min((final_reserve / 4).max(Duration::from_millis(1)));
                reserve_step.min(remaining)
            };
            tokio::time::sleep(sleep_for).await;
        }
    }

    pub(super) async fn reconcile_reports_with_snapshot(
        &self,
        reports: &mut [EvacuateNodeReport],
        snapshot: &NodeInventorySnapshot,
        mut ctx: ReconcileCtx<'_>,
    ) -> (bool, bool) {
        let mut any_still_draining = false;
        let mut repaired_any = false;
        let mut repair_refusal: Option<String> = None;
        let mut repair_timed_out: Option<String> = None;
        for (idx, node) in reports.iter_mut().enumerate() {
            if !node.needs_drain_wait() && !node.is_settled_drain() {
                continue;
            }
            let was_settled = node.is_settled_drain();
            let Some(entry) = snapshot.entries.get(&node.node_id) else {
                if !was_settled {
                    node.outcome = EvacuateNodeOutcome::Drained;
                }
                node.drain_phase = Some("absent".to_string());
                ctx.repaired_cordons.remove(&node.node_id);
                continue;
            };
            node.drain_phase = entry.drain_phase.clone();
            match entry
                .drain_phase
                .as_deref()
                .and_then(|p| p.parse::<NodeDrainPhase>().ok())
            {
                Some(phase @ (NodeDrainPhase::Drained | NodeDrainPhase::Terminating)) => {
                    if let Some(expected) = ctx.expectation.engine
                        && entry_drain_engine(entry) != Some(expected)
                    {
                        node.outcome = EvacuateNodeOutcome::Failed;
                        node.detail = Some(format!(
                            "drain engine `{}` does not match expected `{}`",
                            super::plan::drain_engine_label(entry_drain_engine(entry)),
                            super::plan::drain_engine_label(Some(expected)),
                        ));
                        continue;
                    }
                    if ctx.expectation.no_replace_after_terminate
                        && !entry.terminate_decrement_capacity
                    {
                        node.outcome = EvacuateNodeOutcome::Failed;
                        node.detail = Some(
                            "drain has `replace_after_terminate=true`, conflicting with `--no-replace-after-terminate`"
                                .to_string(),
                        );
                        continue;
                    }
                    let observed_cordoned = entry.cordoned == Some(true);
                    let valid_lag = if observed_cordoned {
                        // Retire repair marker once inventory confirms the cordon so a later
                        // observed uncordon isn't masked by stale repair evidence.
                        ctx.repaired_cordons.remove(&node.node_id);
                        false
                    } else if ctx.allow_unconfirmed_repair_lag {
                        let entry_engine = entry_drain_engine(entry);
                        let entry_identity = DrainIdentity::from_entry(entry);
                        let mut valid_lag = false;
                        let mut drop_marker = false;
                        if let Some(state) = ctx.repaired_cordons.get_mut(&node.node_id) {
                            if state.matches(
                                phase.as_str(),
                                entry_engine,
                                entry.terminate_decrement_capacity,
                                &entry_identity,
                            ) && state.remaining_unconfirmed_polls > 0
                            {
                                state.remaining_unconfirmed_polls -= 1;
                                valid_lag = true;
                                drop_marker = state.remaining_unconfirmed_polls == 0;
                            } else {
                                drop_marker = true;
                            }
                        }
                        if drop_marker {
                            ctx.repaired_cordons.remove(&node.node_id);
                        }
                        valid_lag
                    } else {
                        ctx.repaired_cordons.remove(&node.node_id);
                        false
                    };
                    if observed_cordoned {
                        if !was_settled {
                            node.outcome = EvacuateNodeOutcome::Drained;
                        }
                    } else if valid_lag {
                        // In `--wait-timeout` mode, keep polling until inventory actually
                        // observes `cordoned == Some(true)` instead of advancing unconfirmed.
                        if ctx.poll_deadline.is_some() {
                            any_still_draining = true;
                        } else if !was_settled {
                            node.outcome = EvacuateNodeOutcome::Drained;
                        }
                    } else if !ctx.allow_cordon_repair {
                        if let Some(detail) = repair_timed_out.as_ref() {
                            node.outcome = EvacuateNodeOutcome::WaitTimedOut;
                            node.detail = Some(detail.clone());
                        } else {
                            node.outcome = EvacuateNodeOutcome::Failed;
                            node.detail = Some(repair_refusal.clone().unwrap_or_else(|| {
                                "Kubernetes cordon is not set on drained worker".to_string()
                            }));
                        }
                    } else {
                        if let Some((spec, policy, warnings)) = ctx.containment.as_mut() {
                            let check = poll_until_deadline(ctx.poll_deadline, async {
                                Ok(self
                                    .refresh_live_containment_policy(
                                        *spec,
                                        policy,
                                        warnings,
                                        "wait-repair",
                                    )
                                    .await)
                            })
                            .await
                            .expect("infallible");
                            match check {
                                Some(Ok(())) => {}
                                Some(Err(reason)) => {
                                    let detail = format!("refused cordon repair because {reason}");
                                    ctx.allow_cordon_repair = false;
                                    repair_refusal = Some(detail.clone());
                                    node.outcome = EvacuateNodeOutcome::Failed;
                                    node.detail = Some(detail);
                                    continue;
                                }
                                None => {
                                    let detail = format!(
                                        "timed out after {:?} verifying containment before cordon repair",
                                        ctx.wait_timeout.unwrap_or_default()
                                    );
                                    ctx.allow_cordon_repair = false;
                                    repair_timed_out = Some(detail.clone());
                                    node.outcome = EvacuateNodeOutcome::WaitTimedOut;
                                    node.detail = Some(detail);
                                    continue;
                                }
                            }
                        }
                        let fallback = node.drain_phase.clone();
                        let outcome = poll_until_deadline(ctx.poll_deadline, async {
                            Ok(self
                                .post_cordon_phase(node.node_id, fallback, ctx.expectation)
                                .await)
                        })
                        .await
                        .expect("infallible");
                        match outcome {
                            Some(Ok(repaired)) => {
                                repaired_any = true;
                                node.drain_phase = Some(repaired.phase.as_str().to_string());
                                if repaired.phase == NodeDrainPhase::Draining {
                                    node.outcome = EvacuateNodeOutcome::AlreadyDraining;
                                    ctx.repaired_cordons.remove(&node.node_id);
                                    any_still_draining = true;
                                } else {
                                    ctx.repaired_cordons.insert(
                                        node.node_id,
                                        RepairedCordonState::new(
                                            repaired.phase.as_str().to_string(),
                                            repaired.engine,
                                            repaired.terminate_decrement_capacity,
                                            repaired.identity,
                                        ),
                                    );
                                    if !was_settled {
                                        node.outcome = EvacuateNodeOutcome::Drained;
                                    } else if matches!(
                                        node.outcome,
                                        EvacuateNodeOutcome::AlreadyDrained
                                            | EvacuateNodeOutcome::AlreadyTerminating
                                    ) {
                                        node.outcome = EvacuateNodeOutcome::RepairedCordon;
                                    }
                                }
                            }
                            Some(Err((observed, detail))) => {
                                node.outcome = EvacuateNodeOutcome::Failed;
                                node.drain_phase = observed;
                                node.detail = Some(detail);
                            }
                            None => {
                                node.outcome = EvacuateNodeOutcome::WaitTimedOut;
                                node.detail = Some(format!(
                                    "timed out after {:?} repairing Kubernetes cordon",
                                    ctx.wait_timeout.unwrap_or_default()
                                ));
                            }
                        }
                    }
                }
                Some(NodeDrainPhase::Draining) => {
                    ctx.repaired_cordons.remove(&node.node_id);
                    if let Err(detail) = ctx.expectation.validate_in_flight_entry(entry) {
                        node.outcome = EvacuateNodeOutcome::Failed;
                        node.detail = Some(detail);
                        continue;
                    }
                    if let (Some(expected_engine), Some(live_engine)) =
                        (node.engine, entry_drain_engine(entry))
                        && live_engine != expected_engine
                    {
                        node.outcome = EvacuateNodeOutcome::Failed;
                        node.detail = Some(format!(
                            "in-flight drain engine changed from {} to {} (concurrent drain replacement)",
                            super::plan::drain_engine_label(Some(expected_engine)),
                            super::plan::drain_engine_label(Some(live_engine))
                        ));
                        continue;
                    }
                    if (!ctx.allow_cordon_repair || idx < ctx.require_cordon_for_draining_prefix)
                        && entry.cordoned != Some(true)
                    {
                        node.outcome = EvacuateNodeOutcome::Failed;
                        node.detail = Some(if entry.cordoned == Some(false) {
                            "Kubernetes cordon is not set on in-flight draining worker".to_string()
                        } else {
                            "Kubernetes cordon state is unavailable on in-flight draining worker"
                                .to_string()
                        });
                        continue;
                    }
                    if was_settled {
                        node.outcome = EvacuateNodeOutcome::AlreadyDraining;
                    }
                    any_still_draining = true;
                }
                None => {
                    ctx.repaired_cordons.remove(&node.node_id);
                    node.outcome = EvacuateNodeOutcome::Failed;
                    node.detail =
                        Some("drain_phase cleared before evacuation finished".to_string());
                }
            }
        }
        (any_still_draining, repaired_any)
    }
}
