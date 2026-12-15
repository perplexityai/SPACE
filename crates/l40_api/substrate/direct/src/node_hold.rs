//! Direct substrate census, verification, teardown-suspend probe, and
//! post-settlement cleanup for execution-less sandboxes still reported by a
//! node in `sandbox_observed_states`.

use std::time::Duration;

use pplx_space_direct_store::route_identities;
use pplx_space_node_model::{NodeManagedBy, NodeRole as SpaceNodeRole, SubstrateKind};
use pplx_space_node_registration_store::direct::endpoints as direct_endpoints;
use pplx_space_sandbox_model::ExecutionGeneration;
use pplx_space_sandbox_store::direct::node_hold as store_node_hold;
use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;

use super::{
    DIRECT_SOURCE_RECORD_READ_TIMEOUT, DbContext, DirectNode, DirectSubstrate, NodeApiTarget,
    NodeHeldAbsenceVerdict, NodeHeldDirectRoute, NodeHeldExecutionlessSandbox,
    NodeHeldTeardownSuspend, SubstrateError, TerminatedNodeHeldPod, node_sandbox_record,
    prepare_teardown_suspend_once,
};

const NODE_HELD_SCAN_PAGE_SIZE: i64 = 500;
const NODE_HELD_DB_STATEMENT_TIMEOUT: Duration = Duration::from_secs(5);
const NODE_HELD_DB_LOCK_TIMEOUT: Duration = Duration::from_secs(2);

fn worker_record_has_in_flight_transition(state: SandboxLifecycleState) -> bool {
    matches!(
        state,
        SandboxLifecycleState::Creating
            | SandboxLifecycleState::Starting
            | SandboxLifecycleState::Stopping
            | SandboxLifecycleState::Pausing
            | SandboxLifecycleState::Resuming
            | SandboxLifecycleState::Checkpointing
            | SandboxLifecycleState::Restoring
    )
}

impl DirectSubstrate {
    pub(super) async fn list_node_held_executionless_sandboxes_impl(
        &self,
        live_lifecycles: &[&str],
        pending_lifecycles: &[&str],
        pending_stale_after: Duration,
    ) -> Result<Option<Vec<NodeHeldExecutionlessSandbox>>, SubstrateError> {
        let mut candidates = Vec::new();
        let mut cursor = None;
        loop {
            let mut tx = self
                .pool
                .begin()
                .await
                .db_context("failed to begin Direct node-held scan page")?;
            tx.set_local_statement_timeout(NODE_HELD_DB_STATEMENT_TIMEOUT)
                .await
                .db_context("failed to set Direct node-held scan statement timeout")?;
            let page = store_node_hold::list_candidates_after(
                &mut tx,
                live_lifecycles,
                pending_lifecycles,
                pending_stale_after,
                cursor,
                NODE_HELD_SCAN_PAGE_SIZE,
            )
            .await
            .db_context("failed to list Direct node-held executionless sandboxes")?;
            tx.commit()
                .await
                .db_context("failed to finish Direct node-held scan page")?;

            let page_len = i64::try_from(page.len()).unwrap_or(i64::MAX);
            cursor = page.last().map(|row| row.sandbox_id);

            candidates.extend(page.into_iter().map(|row| {
                NodeHeldExecutionlessSandbox {
                    sandbox_id: row.sandbox_id,
                    lifecycle: row.lifecycle,
                    lifecycle_age: Duration::from_secs_f64(row.lifecycle_age_secs.max(0.0)),
                    holding_node_id: row.holding_node_id,
                    active_node_id: row.active_node_id,
                    execution_generation: row
                        .execution_generation
                        .and_then(|generation| ExecutionGeneration::new(generation).ok()),
                    active_k8s_execution: None,
                    direct_route: row
                        .route_generation
                        .zip(row.route_execution_generation)
                        .map(
                            |(route_generation, execution_generation)| NodeHeldDirectRoute {
                                route_generation,
                                execution_generation,
                            },
                        ),
                }
            }));

            if page_len < NODE_HELD_SCAN_PAGE_SIZE {
                break;
            }
        }

        Ok(Some(candidates))
    }

    pub(super) async fn verify_node_held_execution_absent_impl(
        &self,
        candidate: &NodeHeldExecutionlessSandbox,
    ) -> Result<NodeHeldAbsenceVerdict, SubstrateError> {
        if self
            .active_sandbox_node(candidate.sandbox_id)
            .await?
            .is_some()
        {
            return Ok(NodeHeldAbsenceVerdict::Present);
        }

        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to begin Direct node-held state re-check")?;
        tx.set_local_statement_timeout(NODE_HELD_DB_STATEMENT_TIMEOUT)
            .await
            .db_context("failed to set Direct node-held re-check statement timeout")?;
        let current = store_node_hold::current_state(
            &mut tx,
            candidate.sandbox_id,
            candidate.holding_node_id,
        )
        .await
        .db_context("failed to re-check Direct node-held sandbox state")?;
        let holding_node =
            direct_endpoints::live_worker(&mut tx, candidate.holding_node_id, SubstrateKind::Space)
                .await
                .db_context("failed to look up holding Direct worker node")?
                .map(DirectNode::from);
        tx.commit()
            .await
            .db_context("failed to finish Direct node-held state re-check")?;

        let Some(current) = current else {
            return Ok(NodeHeldAbsenceVerdict::Present);
        };
        if current.lifecycle != candidate.lifecycle
            || current.active_node_id != candidate.active_node_id
            || current.restore_lease_live
        {
            return Ok(NodeHeldAbsenceVerdict::Present);
        }

        let Some(node) = holding_node else {
            return Ok(NodeHeldAbsenceVerdict::Absent {
                terminated_pod_to_clean: None,
            });
        };

        // If the worker endpoint cannot be reached at all, report `Absent` so
        // `prepare_node_held_teardown_suspend` classifies the unreachable worker
        // and settles past the hold cap. Once connected, propagate read errors
        // and timeouts as retryable `SubstrateError` so a transient RPC stall
        // never triggers teardown or quarantine.
        let Ok((_, mut client)) = self
            .worker_client_for_node_with_timeout(&node, DIRECT_SOURCE_RECORD_READ_TIMEOUT)
            .await
        else {
            return Ok(NodeHeldAbsenceVerdict::Absent {
                terminated_pod_to_clean: None,
            });
        };

        let record = match tokio::time::timeout(
            DIRECT_SOURCE_RECORD_READ_TIMEOUT,
            node_sandbox_record(&mut client, candidate.sandbox_id),
        )
        .await
        {
            Ok(Ok(record)) => record,
            Ok(Err(error)) => return Err(error),
            Err(_) => {
                return Err(SubstrateError::Timeout {
                    message: format!(
                        "timed out reading Direct worker {} state for sandbox {}",
                        node.id, candidate.sandbox_id
                    ),
                    phase: None,
                });
            }
        };

        let Some(record) = record else {
            return Ok(NodeHeldAbsenceVerdict::Absent {
                terminated_pod_to_clean: None,
            });
        };

        // Preserve Direct's raced-suspend / raced-restore recovery: an unplaced
        // row whose worker still runs or pauses the VM at a generation permitted
        // by its route identity and provenance is adopted back onto
        // `active_node_id` rather than settled as an orphan.
        if self
            .adopt_live_source_record(candidate.sandbox_id, candidate.lifecycle, &node, &record)
            .await?
            .is_some()
        {
            return Ok(NodeHeldAbsenceVerdict::Present);
        }

        // Mixed-version and slow-transition safety: an undecodable lifecycle
        // from a newer worker binary or an actively progressing worker
        // transition (`Creating`, `Starting`, `Restoring`, `Checkpointing`, ...)
        // must not be interrupted or falsely quarantined via `PrepareTeardownSuspend`.
        match record.observed_status() {
            Err(_) => return Ok(NodeHeldAbsenceVerdict::Present),
            Ok(status)
                if status
                    .unowned()
                    .is_some_and(worker_record_has_in_flight_transition) =>
            {
                return Ok(NodeHeldAbsenceVerdict::Present);
            }
            Ok(_) => {}
        }

        Ok(NodeHeldAbsenceVerdict::Absent {
            terminated_pod_to_clean: None,
        })
    }

    pub(super) async fn prepare_node_held_teardown_suspend_impl(
        &self,
        candidate: &NodeHeldExecutionlessSandbox,
        rpc_timeout: Duration,
    ) -> Result<NodeHeldTeardownSuspend, SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to begin holding Direct worker lookup")?;
        tx.set_local_statement_timeout(NODE_HELD_DB_STATEMENT_TIMEOUT)
            .await
            .db_context("failed to set holding Direct worker lookup timeout")?;
        let holding_node =
            direct_endpoints::live_worker(&mut tx, candidate.holding_node_id, SubstrateKind::Space)
                .await
                .db_context("failed to look up holding Direct worker endpoint")?;
        tx.commit()
            .await
            .db_context("failed to finish holding Direct worker lookup")?;

        let Some(holding_node) = holding_node else {
            return Ok(NodeHeldTeardownSuspend::Unrecoverable(format!(
                "holding Direct worker {} has no active node_direct endpoint",
                candidate.holding_node_id
            )));
        };

        let target = NodeApiTarget {
            managed_by: NodeManagedBy::Space,
            role: SpaceNodeRole::Worker,
            direct_endpoint: Some(&holding_node.node_api_endpoint),
            substrate_node_id: None,
        };
        Ok(prepare_teardown_suspend_once(
            self,
            &target,
            candidate.sandbox_id,
            candidate.execution_generation,
            rpc_timeout,
        )
        .await)
    }

    pub(super) async fn finish_node_held_settlement_impl(
        &self,
        candidate: &NodeHeldExecutionlessSandbox,
        _terminated_pod_to_clean: Option<&TerminatedNodeHeldPod>,
    ) -> Result<(), SubstrateError> {
        let mut tx = self
            .pool
            .begin()
            .await
            .db_context("failed to begin Direct node-held settlement route cleanup")?;
        tx.set_local_lock_timeout(NODE_HELD_DB_LOCK_TIMEOUT)
            .await
            .db_context("failed to set Direct node-held settlement lock timeout")?;
        tx.set_local_statement_timeout(NODE_HELD_DB_STATEMENT_TIMEOUT)
            .await
            .db_context("failed to set Direct node-held settlement statement timeout")?;
        // Lock `sandboxes` before touching `sandbox_direct_route_provenance`
        // so this cleanup follows activation's sandbox-then-provenance lock
        // order and cannot deadlock with concurrent activation.
        if pplx_space_sandbox_store::row_locks::lock_lifecycle(&mut tx, candidate.sandbox_id)
            .await
            .db_context(
                "failed to lock sandbox lifecycle before Direct node-held settlement cleanup",
            )?
            .is_none()
        {
            tx.commit()
                .await
                .db_context("failed to commit Direct node-held settlement route cleanup")?;
            return Ok(());
        }
        self.retain_active_direct_route_provenance(&mut tx, candidate.sandbox_id)
            .await?;
        // Delete only the receipt observed at listing: a wake or adoption can
        // persist a newer same-node receipt while the row is still unplaced,
        // and recovering that successor VM needs it. No route at listing
        // means any row present now was written later, so keep it.
        if let Some(route) = candidate.direct_route {
            route_identities::delete_if_unplaced_on_node(
                &mut tx,
                candidate.sandbox_id,
                candidate.holding_node_id,
                route.route_generation,
                route.execution_generation,
            )
            .await
            .db_context("failed to clear Direct route identity after node-held settlement")?;
        }
        tx.commit()
            .await
            .db_context("failed to commit Direct node-held settlement route cleanup")?;
        Ok(())
    }
}
