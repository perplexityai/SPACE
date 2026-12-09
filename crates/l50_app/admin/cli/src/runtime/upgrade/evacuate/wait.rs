use std::{collections::BTreeMap, time::Duration};

use pplx_space_node_model::NodeDrainPhase;
use uuid::Uuid;

use super::{
    AdminClient, CliError, ClusterIdentity, DrainExpectation, EvacuateNodeOutcome,
    EvacuateNodeReport, NodeInventorySnapshot, action_url, parse_post_action_phase,
    poll_until_deadline,
};

impl AdminClient {
    pub(super) async fn post_cordon_phase(
        &self,
        node_id: Uuid,
        fallback_phase: Option<String>,
        expectation: DrainExpectation,
    ) -> Result<NodeDrainPhase, (Option<String>, String)> {
        let url = action_url(&self.base_url, &node_id.to_string(), "cordon");
        match self.send(self.http.post(url)).await {
            Ok(body) => {
                let (phase, resp) = parse_post_action_phase(&body, ":cordon")?;
                expectation.validate_cordon_response(phase, &resp)?;
                Ok(phase)
            }
            Err(err) => Err((fallback_phase, format!("cordon repair failed: {err}"))),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn wait_for_wave_drains(
        &self,
        wave: &mut [EvacuateNodeReport],
        force_recheck: bool,
        expectation: DrainExpectation,
        repaired_cordons: &mut BTreeMap<Uuid, String>,
        wait_timeout: Duration,
        poll_interval: Duration,
        cluster: &ClusterIdentity,
    ) -> Result<(), CliError> {
        if !force_recheck && !wave.iter().any(EvacuateNodeReport::needs_drain_wait) {
            return Ok(());
        }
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
                self.verify_cluster_unchanged(cluster, "waiting for node drains")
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
                    expectation,
                    true,
                    repaired_cordons,
                    Some(deadline),
                    Some(wait_timeout),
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
                    self.verify_cluster_unchanged(cluster, "rechecking wave after cordon repair")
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
                        expectation,
                        false,
                        repaired_cordons,
                        Some(deadline),
                        Some(wait_timeout),
                    )
                    .await;
                if !still_draining {
                    return Ok(());
                }
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return fail_timeout(wave);
            }
            tokio::time::sleep(poll_interval.min(deadline.saturating_duration_since(now))).await;
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn reconcile_reports_with_snapshot(
        &self,
        reports: &mut [EvacuateNodeReport],
        snapshot: &NodeInventorySnapshot,
        expectation: DrainExpectation,
        allow_cordon_repair: bool,
        repaired_cordons: &mut BTreeMap<Uuid, String>,
        poll_deadline: Option<tokio::time::Instant>,
        wait_timeout: Option<Duration>,
    ) -> (bool, bool) {
        let mut any_still_draining = false;
        let mut repaired_any = false;
        for node in reports.iter_mut() {
            if !node.needs_drain_wait() && !node.is_settled_drain() {
                continue;
            }
            let was_settled = node.is_settled_drain();
            let Some(entry) = snapshot.entries.get(&node.node_id) else {
                if !was_settled {
                    node.outcome = EvacuateNodeOutcome::Drained;
                }
                node.drain_phase = Some("absent".to_string());
                repaired_cordons.remove(&node.node_id);
                continue;
            };
            node.drain_phase = entry.drain_phase.clone();
            match entry
                .drain_phase
                .as_deref()
                .and_then(|p| p.parse::<NodeDrainPhase>().ok())
            {
                Some(phase @ (NodeDrainPhase::Drained | NodeDrainPhase::Terminating)) => {
                    if expectation.no_replace_after_terminate && !entry.terminate_decrement_capacity
                    {
                        node.outcome = EvacuateNodeOutcome::Failed;
                        node.detail = Some(
                            "drain has `replace_after_terminate=true`, conflicting with `--no-replace-after-terminate`"
                                .to_string(),
                        );
                        continue;
                    }
                    let cordon_confirmed = entry.cordoned == Some(true)
                        || repaired_cordons
                            .get(&node.node_id)
                            .is_some_and(|p| p == phase.as_str());
                    if cordon_confirmed {
                        if !was_settled {
                            node.outcome = EvacuateNodeOutcome::Drained;
                        }
                    } else if !allow_cordon_repair {
                        node.outcome = EvacuateNodeOutcome::Failed;
                        node.detail =
                            Some("Kubernetes cordon is not set on drained worker".to_string());
                    } else {
                        repaired_any = true;
                        let fallback = node.drain_phase.clone();
                        let outcome = poll_until_deadline(poll_deadline, async {
                            Ok(self
                                .post_cordon_phase(node.node_id, fallback, expectation)
                                .await)
                        })
                        .await
                        .expect("infallible");
                        match outcome {
                            Some(Ok(observed)) => {
                                node.drain_phase = Some(observed.as_str().to_string());
                                if observed == NodeDrainPhase::Draining {
                                    node.outcome = EvacuateNodeOutcome::AlreadyDraining;
                                    repaired_cordons.remove(&node.node_id);
                                    any_still_draining = true;
                                } else {
                                    repaired_cordons
                                        .insert(node.node_id, observed.as_str().to_string());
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
                                    wait_timeout.unwrap_or_default()
                                ));
                            }
                        }
                    }
                }
                Some(NodeDrainPhase::Draining) => {
                    repaired_cordons.remove(&node.node_id);
                    if expectation.no_replace_after_terminate && !entry.terminate_decrement_capacity
                    {
                        node.outcome = EvacuateNodeOutcome::Failed;
                        node.detail = Some(
                            "in-flight drain has `replace_after_terminate=true`, conflicting with `--no-replace-after-terminate`"
                                .to_string(),
                        );
                        continue;
                    }
                    if was_settled {
                        node.outcome = EvacuateNodeOutcome::AlreadyDraining;
                    }
                    any_still_draining = true;
                }
                None => {
                    repaired_cordons.remove(&node.node_id);
                    node.outcome = EvacuateNodeOutcome::Failed;
                    node.detail =
                        Some("drain_phase cleared before evacuation finished".to_string());
                }
            }
        }
        (any_still_draining, repaired_any)
    }
}
