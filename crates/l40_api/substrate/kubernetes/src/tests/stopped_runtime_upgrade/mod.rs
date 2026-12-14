//! Stay-stopped runtime upgrade tests (`SubstrateAdapter::upgrade_stopped_runtime`).

use std::sync::atomic::Ordering;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_node_api_sim::{ScriptedReply, WORKER_NODE};
use pplx_space_sandbox_model::{SandboxId, SandboxTransitionTargetState};
use pplx_space_sandbox_pod::{
    PodRuntimeUpgradeTargetState, SANDBOX_NETWORK_SLOTS_RESOURCE,
    SANDBOX_RUNTIME_UPGRADE_AUTHORIZATION_ID_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_MEMORY_LOSS_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_TARGET_ENVIRONMENT_ANNOTATION,
    SANDBOX_RUNTIME_UPGRADE_TARGET_STATE_ANNOTATION,
};
use pplx_space_sql_locator::sql;
use pplx_space_substrate::runtime_upgrade::{StoppedRuntimeUpgrade, UpgradeActivation};
use pplx_space_substrate::{SubstrateAdapter, SubstrateError};

use super::runtime_upgrade_dispatch::{E0, E1, publish_environment};
use super::runtime_upgrade_fixture::{Node, *};
use super::*;
use crate::KubernetesSubstrate;
use crate::test_fixtures::BoxError;

mod backup;
mod claims;
mod outcomes;
mod pods;
mod prechecks;
mod retire;

struct Subject {
    db: pplx_space_db_test_fixtures::TestDb,
    sandbox_id: SandboxId,
    node_id: NodeId,
    substrate: KubernetesSubstrate,
    cluster: Cluster,
}

async fn subject() -> Result<Subject, BoxError> {
    subject_with(backup_enqueued(), None).await
}

async fn subject_with(
    enqueue: ScriptedReply,
    observe: Option<pplx_space_node_api_sim::CallObserver>,
) -> Result<Subject, BoxError> {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let (sandbox_id, node_id) = seed_sandbox_on_e0(&db.pool, "stopped").await?;
    let cluster = Cluster::start_observing_backups(&db.pool, node_id, enqueue, observe).await?;
    let substrate = cluster.substrate(&db.pool);
    Ok(Subject {
        db,
        sandbox_id,
        node_id,
        substrate,
        cluster,
    })
}

impl Subject {
    fn node(&self) -> &Node {
        &self.cluster.node
    }
    fn pods(&self) -> &Pods {
        &self.cluster.pods
    }
    fn forget_cached_policy(&mut self) {
        self.substrate = self.cluster.substrate(&self.db.pool);
    }

    fn cache_the_pod(&mut self) {
        self.cache_pod(None);
    }

    fn cache_pod(&mut self, slots: Option<u64>) {
        let pod = self.pods().current().into_iter().collect();
        let mut node = worker_node();
        if let Some(cap) = slots
            && let Some(status) = node.status.as_mut()
        {
            let map = std::collections::BTreeMap::from([(
                SANDBOX_NETWORK_SLOTS_RESOURCE.to_string(),
                k8s_openapi::apimachinery::pkg::api::resource::Quantity(cap.to_string()),
            )]);
            status.capacity = Some(map.clone());
            status.allocatable = Some(map);
        }
        self.substrate = self
            .cluster
            .substrate_caching(&self.db.pool, pod, vec![node]);
    }

    async fn upgrade(&self) -> Result<StoppedRuntimeUpgrade, SubstrateError> {
        self.substrate
            .upgrade_stopped_runtime(self.sandbox_id, Duration::from_secs(3))
            .await
    }

    async fn upgrade_unsettled(&self) -> SubstrateError {
        self.substrate
            .upgrade_stopped_runtime(self.sandbox_id, Duration::from_millis(800))
            .await
            .expect_err("the upgrade settled")
    }

    async fn active_execution(&self) -> Result<Option<(i64, Option<String>, bool)>, BoxError> {
        Ok(sqlx::query_as(sql!(
            "SELECT generation, activation_attempt_target_state,
                    COALESCE(activation_attempt_expires_at > NOW(), FALSE)
               FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
        ))
        .bind(self.sandbox_id)
        .fetch_optional(&self.db.pool)
        .await?)
    }

    async fn recorded_upgrade(&self) -> Result<Option<uuid::Uuid>, BoxError> {
        Ok(sqlx::query_scalar(sql!(
            "SELECT runtime_upgrade_operation_id FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
        ))
        .bind(self.sandbox_id)
        .fetch_one(&self.db.pool)
        .await?)
    }

    fn enqueued_backups(&self) -> usize {
        self.cluster.worker.received(ENQUEUE_BACKUP).len()
    }

    fn assert_nothing_placed_or_sent(&self, ctx: &str) {
        assert_eq!(self.pods().creates.load(Ordering::SeqCst), 0, "{ctx}");
        assert_eq!(
            self.pods().create_requests.load(Ordering::SeqCst),
            0,
            "{ctx}"
        );
        assert!(self.node().abandons().is_empty(), "{ctx}");
        for m in [GET_RUNTIME_UPGRADE, WAKE, ENQUEUE_BACKUP] {
            assert!(self.cluster.worker.first_call(m).is_none(), "{ctx}: {m}");
        }
    }

    async fn assert_stopped_without_execution(&self, ctx: &str) -> Result<(), BoxError> {
        let lc: String = sqlx::query_scalar(sql!("SELECT lifecycle FROM sandboxes WHERE id = $1"))
            .bind(self.sandbox_id)
            .fetch_one(&self.db.pool)
            .await?;
        assert_eq!(lc, "stopped", "{ctx}");
        assert_eq!(self.active_execution().await?, None, "{ctx}");
        assert!(!self.pods().exists(), "{ctx}: pod outlived upgrade");
        Ok(())
    }

    async fn assert_kept(&self, expected_live: bool, ctx: &str) -> Result<(), BoxError> {
        assert!(self.pods().exists(), "{ctx}: pod is gone");
        let (_, target, live) = self
            .active_execution()
            .await?
            .unwrap_or_else(|| panic!("{ctx}"));
        assert_eq!(
            (target.as_deref(), live),
            (Some("stopped"), expected_live),
            "{ctx}"
        );
        assert!(self.recorded_upgrade().await?.is_some(), "{ctx}");
        Ok(())
    }

    async fn end_the_lease(&self) -> Result<(), BoxError> {
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
              WHERE sandbox_id = $1 AND active"
        ))
        .bind(self.sandbox_id)
        .execute(&self.db.pool)
        .await?;
        Ok(())
    }

    async fn publish_upgraded(&self) -> Result<(), BoxError> {
        publish_environment(&self.db.pool, self.sandbox_id, self.node_id, E1).await
    }
}

fn upgraded(outcome: &StoppedRuntimeUpgrade) -> uuid::Uuid {
    match outcome {
        StoppedRuntimeUpgrade::Upgraded {
            target,
            operation_id,
        } => {
            assert_eq!(target.to_string(), E1);
            *operation_id
        }
        StoppedRuntimeUpgrade::AsRecorded => panic!("expected an upgrade, got {outcome:?}"),
    }
}

async fn held_execution(s: &Subject, target: &str, lease_secs: i64) -> Result<(), BoxError> {
    let pod = format!("space-sbx-{}-g7", s.sandbox_id.as_uuid().simple());
    insert_running_k8s_execution(
        &s.db.pool,
        s.sandbox_id,
        7,
        &pod,
        &format!("{pod}-uid"),
        Some("127.0.0.1"),
        true,
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = a.id, route_activation_id = a.id,
                activation_attempt_target_state = $2,
                activation_attempt_expires_at = NOW() + make_interval(secs => $3::BIGINT),
                k8s_node_name = 'node-a'
           FROM (SELECT gen_random_uuid() AS id) a
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(s.sandbox_id)
    .bind(target)
    .bind(lease_secs)
    .execute(&s.db.pool)
    .await?;
    *s.pods().pod.lock().unwrap() = Some(serde_json::json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": { "name": pod, "namespace": "space", "uid": format!("{pod}-uid") },
        "spec": { "nodeName": "node-a" },
        "status": { "phase": "Running", "podIP": "127.0.0.1" }
    }));
    Ok(())
}

async fn record_upgrade_on_held_execution(s: &Subject) -> Result<uuid::Uuid, BoxError> {
    let op = uuid::Uuid::now_v7();
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET runtime_upgrade_operation_id = $2, runtime_upgrade_target_environment_ref = $3,
                runtime_upgrade_authorization_id = $4
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(s.sandbox_id)
    .bind(op)
    .bind(E1)
    .bind(format!("runtime-environment-blocked:{E0}"))
    .execute(&s.db.pool)
    .await?;
    Ok(op)
}

async fn left_by(
    s: &Subject,
) -> Result<pplx_space_sandbox_model::SandboxActivationAttemptId, BoxError> {
    Ok(s.substrate
        .store
        .stopped_runtime_upgrade_claim(s.sandbox_id)
        .await?
        .ok_or("no stopped runtime upgrade claim")?
        .activation_attempt_id)
}

async fn start_the_sandbox(
    s: &Subject,
) -> Result<pplx_space_substrate::ExecutionActivation, SubstrateError> {
    s.substrate
        .start_execution(
            crate::metrics::sandbox::api::SandboxApiMetricIdentity::native("start"),
            s.sandbox_id,
            pplx_space_substrate::ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_millis(800),
            },
            pplx_space_substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await
}
