//! Kubernetes substrate census, verification, teardown-suspend probe, and
//! post-settlement cleanup for execution-less sandboxes still reported by a
//! node in `sandbox_observed_states`.

use std::collections::HashSet;
use std::time::Duration;

use pplx_space_cluster_pool::WarmPoolStore;
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::{NodeManagedBy as SpaceNodeManagedBy, NodeRole as SpaceNodeRole};
use pplx_space_node_registration_store::lookup as node_lookup;
use pplx_space_sandbox_model::ExecutionGeneration;
use pplx_space_sandbox_store::{
    SandboxStoreError, k8s_executions, orphan::node_hold as store_node_hold,
};
use pplx_space_substrate::{
    NodeApiTarget, NodeHeldAbsenceVerdict, NodeHeldExecutionlessSandbox, NodeHeldK8sExecution,
    NodeHeldTeardownSuspend, TerminatedNodeHeldPod, prepare_teardown_suspend_once,
    run_node_held_probe_within,
};

use super::{
    DbContext, KubernetesSubstrate, SandboxPodKey, SandboxPodView, SubstrateError,
    terminal_pod_phase,
};
use crate::pod_ops::succeeded_pod_publication_grace_remaining;

const NODE_HELD_SCAN_PAGE_SIZE: i64 = 500;
const NODE_HELD_DB_STATEMENT_TIMEOUT: Duration = Duration::from_secs(5);
const NODE_HELD_DB_LOCK_TIMEOUT: Duration = Duration::from_secs(2);

fn pod_is_terminal_exited(pod: &SandboxPodView, now: jiff::Timestamp) -> bool {
    if pod.is_deleting() || terminal_pod_phase(pod).is_none() {
        return false;
    }
    if succeeded_pod_publication_grace_remaining(pod, now).is_some() {
        return false;
    }
    let statuses = pod.container_statuses();
    !statuses.containers.is_empty() && statuses.all().all(|state| state.terminated.is_some())
}

impl KubernetesSubstrate {
    pub(super) async fn list_node_held_executionless_sandboxes_impl(
        &self,
        live_lifecycles: &[&str],
        pending_lifecycles: &[&str],
        pending_stale_after: Duration,
    ) -> Result<Option<Vec<NodeHeldExecutionlessSandbox>>, SubstrateError> {
        if !self.readiness().is_ready() {
            return Ok(None);
        }

        let now = jiff::Timestamp::now();
        let live_pod_sandbox_ids: HashSet<String> = self
            .pod_store
            .state()
            .iter()
            .filter(|pod| !pod_is_terminal_exited(pod, now))
            .filter_map(|pod| {
                pod.annotation_or_label(SandboxPodKey::SandboxId)
                    .map(str::to_owned)
            })
            .collect();

        let mut candidates = Vec::new();
        let mut cursor = None;
        loop {
            let mut tx = self
                .store
                .pool()
                .begin()
                .await
                .db_context("failed to begin Kubernetes node-held scan page")?;
            tx.set_local_statement_timeout(NODE_HELD_DB_STATEMENT_TIMEOUT)
                .await
                .db_context("failed to set Kubernetes node-held scan statement timeout")?;
            let page = store_node_hold::list_k8s_candidates_after(
                &mut tx,
                live_lifecycles,
                pending_lifecycles,
                pending_stale_after,
                cursor,
                NODE_HELD_SCAN_PAGE_SIZE,
            )
            .await
            .db_context("failed to list Kubernetes node-held executionless sandboxes")?;
            tx.commit()
                .await
                .db_context("failed to finish Kubernetes node-held scan page")?;

            let page_len = i64::try_from(page.len()).unwrap_or(i64::MAX);
            cursor = page.last().map(|row| row.sandbox_id);

            for row in page {
                let lifecycle_age = Duration::from_secs_f64(row.lifecycle_age_secs.max(0.0));
                let is_pending_lifecycle = pending_lifecycles.contains(&row.lifecycle.as_str());

                let active_k8s_execution = match (row.pod_name, row.pod_namespace) {
                    (Some(pod_name), Some(pod_namespace)) => {
                        let exec_stale = row.active_exec_stale.unwrap_or(false);
                        if is_pending_lifecycle && !exec_stale {
                            continue;
                        }
                        if !is_pending_lifecycle
                            && matches!(
                                row.active_exec_state.as_deref(),
                                Some("creating" | "recovering")
                            )
                            && !exec_stale
                        {
                            continue;
                        }

                        // Consult the reflector store without touching the apiserver:
                        // any live, pending, deleting, or publication-grace pod in
                        // the configured namespace means the row is not pod-less.
                        if pod_namespace == self.k8s.sandbox_namespace
                            && let Some(cached_pod) = self.lookup_sandbox_pod(&pod_name)
                            && !pod_is_terminal_exited(&cached_pod, now)
                        {
                            continue;
                        }

                        Some(NodeHeldK8sExecution {
                            pod_name,
                            pod_namespace,
                            pod_uid: row.pod_uid.and_then(|raw| PodUid::parse(raw).ok()),
                            state: row.active_exec_state,
                            updated_at_micros: row.active_exec_updated_at_micros,
                        })
                    }
                    _ => {
                        if live_pod_sandbox_ids.contains(&row.sandbox_id.to_string()) {
                            continue;
                        }
                        if is_pending_lifecycle
                            && !row.latest_is_forgotten
                            && lifecycle_age < pending_stale_after
                        {
                            continue;
                        }
                        None
                    }
                };

                candidates.push(NodeHeldExecutionlessSandbox {
                    sandbox_id: row.sandbox_id,
                    lifecycle: row.lifecycle,
                    lifecycle_age,
                    holding_node_id: row.holding_node_id,
                    active_node_id: row.active_node_id,
                    execution_generation: row
                        .execution_generation
                        .and_then(|generation| ExecutionGeneration::new(generation).ok()),
                    active_k8s_execution,
                    direct_route: None,
                });
            }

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
        if !self.readiness().is_ready() {
            return Err(SubstrateError::Unavailable {
                message: "pod reflector cache is not ready to verify execution absence".to_string(),
            });
        }

        // Re-check Postgres before issuing `PrepareTeardownSuspend(BeginOrJoin)`:
        // that worker RPC suspends a live VM at `execution_generation`, so a row
        // whose lifecycle, placement, restore lease, or active execution moved on
        // since listing must step aside before talking to the worker.
        let mut tx = self
            .store
            .pool()
            .begin()
            .await
            .db_context("failed to begin Kubernetes node-held state re-check")?;
        tx.set_local_statement_timeout(NODE_HELD_DB_STATEMENT_TIMEOUT)
            .await
            .db_context("failed to set Kubernetes node-held re-check statement timeout")?;
        let current = store_node_hold::current_k8s_state(
            &mut tx,
            candidate.sandbox_id,
            candidate.holding_node_id,
        )
        .await
        .db_context("failed to re-check Kubernetes node-held sandbox state")?;
        tx.commit()
            .await
            .db_context("failed to finish Kubernetes node-held state re-check")?;

        let Some(current) = current else {
            return Ok(NodeHeldAbsenceVerdict::Present);
        };
        if current.lifecycle != candidate.lifecycle
            || current.active_node_id != candidate.active_node_id
            || current.restore_lease_live
        {
            return Ok(NodeHeldAbsenceVerdict::Present);
        }

        let current_execution = match (current.pod_name, current.pod_namespace) {
            (Some(pod_name), Some(pod_namespace)) => Some(NodeHeldK8sExecution {
                pod_name,
                pod_namespace,
                pod_uid: current.pod_uid.and_then(|raw| PodUid::parse(raw).ok()),
                state: current.active_exec_state,
                updated_at_micros: current.active_exec_updated_at_micros,
            }),
            _ => None,
        };
        if current_execution != candidate.active_k8s_execution {
            return Ok(NodeHeldAbsenceVerdict::Present);
        }

        let now = jiff::Timestamp::now();
        let Some(execution) = &candidate.active_k8s_execution else {
            let sandbox_id_str = candidate.sandbox_id.to_string();
            let has_live_cached_pod = self.pod_store.state().iter().any(|pod| {
                pod.annotation_or_label(SandboxPodKey::SandboxId) == Some(sandbox_id_str.as_str())
                    && !pod_is_terminal_exited(pod, now)
            });
            if has_live_cached_pod {
                return Ok(NodeHeldAbsenceVerdict::Present);
            }
            return Ok(NodeHeldAbsenceVerdict::Absent {
                terminated_pod_to_clean: None,
            });
        };

        let pod_read_budget = self.budgets.readiness_pod_get;
        let pod = match tokio::time::timeout(
            pod_read_budget,
            self.read_sandbox_pod_uncached_in_namespace(
                &execution.pod_namespace,
                &execution.pod_name,
            ),
        )
        .await
        {
            Ok(Ok(pod)) => pod,
            Ok(Err(error)) => {
                return Err(SubstrateError::Unavailable {
                    message: format!(
                        "failed to verify absence of pod {} in namespace {}: {error}",
                        execution.pod_name, execution.pod_namespace
                    ),
                });
            }
            Err(_) => {
                return Err(SubstrateError::Unavailable {
                    message: format!(
                        "timed out after {pod_read_budget:?} verifying absence of pod {} in namespace {}",
                        execution.pod_name, execution.pod_namespace
                    ),
                });
            }
        };

        match pod {
            None => Ok(NodeHeldAbsenceVerdict::Absent {
                terminated_pod_to_clean: None,
            }),
            Some(pod) if pod_is_terminal_exited(&pod, jiff::Timestamp::now()) => {
                let actual_uid = pod.uid().and_then(|raw| PodUid::parse(raw).ok());
                if let (Some(expected_uid), Some(actual)) = (&execution.pod_uid, &actual_uid)
                    && expected_uid != actual
                {
                    return Ok(NodeHeldAbsenceVerdict::Present);
                }
                Ok(NodeHeldAbsenceVerdict::Absent {
                    terminated_pod_to_clean: (execution.pod_namespace
                        == self.k8s.sandbox_namespace)
                        .then(|| TerminatedNodeHeldPod {
                            name: execution.pod_name.clone(),
                            uid: actual_uid.or_else(|| execution.pod_uid.clone()),
                        }),
                })
            }
            Some(_) => Ok(NodeHeldAbsenceVerdict::Present),
        }
    }

    pub(super) async fn prepare_node_held_teardown_suspend_impl(
        &self,
        candidate: &NodeHeldExecutionlessSandbox,
        rpc_timeout: Duration,
    ) -> Result<NodeHeldTeardownSuspend, SubstrateError> {
        let lookup = async {
            let mut tx = self
                .store
                .pool()
                .begin()
                .await
                .db_context("failed to begin holding Kubernetes node lookup")?;
            tx.set_local_statement_timeout(NODE_HELD_DB_STATEMENT_TIMEOUT)
                .await
                .db_context("failed to set holding Kubernetes node lookup timeout")?;
            let k8s_node_name = node_lookup::k8s_node_name(&mut tx, candidate.holding_node_id)
                .await
                .db_context("failed to look up holding Kubernetes node name")?;
            tx.commit()
                .await
                .db_context("failed to finish holding Kubernetes node lookup")?;
            let Some(k8s_node_name) = k8s_node_name else {
                return Ok(Err(NodeHeldTeardownSuspend::Unrecoverable(format!(
                    "holding node {} has no node_k8s row",
                    candidate.holding_node_id
                ))));
            };
            Ok(Ok(k8s_node_name))
        };
        run_node_held_probe_within(rpc_timeout, lookup, |k8s_node_name, budget| async move {
            let target = NodeApiTarget {
                managed_by: SpaceNodeManagedBy::Kubernetes,
                role: SpaceNodeRole::Worker,
                direct_endpoint: None,
                substrate_node_id: Some(&k8s_node_name),
            };
            prepare_teardown_suspend_once(
                self,
                &target,
                candidate.sandbox_id,
                candidate.execution_generation,
                budget,
            )
            .await
        })
        .await
    }

    pub(super) async fn finish_node_held_settlement_impl(
        &self,
        candidate: &NodeHeldExecutionlessSandbox,
        terminated_pod_to_clean: Option<&TerminatedNodeHeldPod>,
    ) -> Result<(), SubstrateError> {
        let mut tx = self
            .store
            .pool()
            .begin()
            .await
            .db_context("failed to begin node-held settlement pool cleanup")?;
        tx.set_local_lock_timeout(NODE_HELD_DB_LOCK_TIMEOUT)
            .await
            .db_context("failed to set node-held settlement pool cleanup lock timeout")?;
        tx.set_local_statement_timeout(NODE_HELD_DB_STATEMENT_TIMEOUT)
            .await
            .db_context("failed to set node-held settlement pool cleanup statement timeout")?;
        // Lock `sandboxes` before checking `sandbox_k8s_executions` and
        // deleting claimed warm-pool slots so a concurrent activation cannot
        // insert a new active execution and claim a slot between the check and
        // the delete, preserving `sandboxes -> sandbox_k8s_executions ->
        // kubernetes_pool_slots` lock order.
        let _lifecycle_lock =
            pplx_space_sandbox_store::row_locks::lock_lifecycle(&mut tx, candidate.sandbox_id)
                .await
                .db_context(
                    "failed to lock sandbox lifecycle before node-held settlement pool cleanup",
                )?;
        let has_active_execution = k8s_executions::exists(&mut tx, candidate.sandbox_id)
            .await
            .map_err(|SandboxStoreError::Database(error)| error)
            .db_context("failed to check active execution before pool-slot cleanup")?;

        if !has_active_execution {
            WarmPoolStore::delete_claimed_slot_for_retired_execution(&mut tx, candidate.sandbox_id)
                .await
                .db_context("failed to clean claimed warm-pool slot")?;
        }
        tx.commit()
            .await
            .db_context("failed to commit node-held settlement pool cleanup")?;

        if let Some(pod) = terminated_pod_to_clean {
            let delete_result = match pod.uid.as_ref() {
                Some(uid) => {
                    self.delete_sandbox_pod_for_projection_cleanup_if_uid(&pod.name, uid)
                        .await
                }
                None => {
                    self.delete_sandbox_pod_for_projection_cleanup(&pod.name)
                        .await
                }
            };
            if let Err(error) = delete_result {
                tracing::warn!(
                    sandbox_id = %candidate.sandbox_id,
                    pod_name = %pod.name,
                    error = %error,
                    "failed to delete terminal pod after node-held orphan settlement"
                );
            }
        }

        Ok(())
    }
}
