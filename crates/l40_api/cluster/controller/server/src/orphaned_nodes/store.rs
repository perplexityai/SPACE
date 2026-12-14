//! Postgres-backed implementation of [`super::OrphanedNodesSink`], over
//! `pplx_space_node_registration_store::orphaned_nodes`, whose docs give the
//! eligibility the candidate scan and the conditional DELETE share.
//!
//! The DELETE additionally checks `node_k8s.k8s_node_uid` against the value
//! we observed during the scan. This catches the same-private-DNS ASG
//! replacement race: `nodes.id` is `Uuid::new_v5(k8s_node_name, role)`, so a
//! replacement instance lands on the same row id. Between candidate-scan
//! and DELETE, kube node-sync upserts the row and bumps the UID. The DELETE
//! refuses to act if the UID has moved.

use pplx_space_accounts::NodeId;
use pplx_space_node_registration_store::orphaned_nodes::{
    self, OrphanCandidateRow, PinnedOrphanCandidateRow,
};
use pplx_space_postgres_pool::{Db, DbError};

use super::{OrphanCandidate, OrphanedNodesSink, PinnedOrphanCandidate};

pub struct NodeDbStore {
    db: Db,
}

impl NodeDbStore {
    pub fn new(db: impl Into<Db>) -> Self {
        Self { db: db.into() }
    }
}

impl OrphanedNodesSink for NodeDbStore {
    async fn list_candidates(
        &self,
        limit: i64,
        after: Option<NodeId>,
    ) -> Result<Vec<OrphanCandidate>, DbError> {
        // `after` is the per-sweep cursor: the reconciler passes the
        // last-scanned id from the prior tick so a fixed `max_per_tick` cap
        // can't permanently starve later candidates when the front of the
        // ascending-`id` order is dominated by live K8s nodes. `None` lets
        // the first tick of a sweep start from the beginning.
        let rows = orphaned_nodes::candidates(&self.db, after, limit).await?;
        Ok(rows
            .into_iter()
            .map(
                |OrphanCandidateRow {
                     node_id,
                     k8s_node_name,
                     k8s_node_uid,
                 }| OrphanCandidate {
                    node_id,
                    k8s_node_name,
                    k8s_node_uid,
                },
            )
            .collect())
    }

    async fn delete_node_if_orphan(
        &self,
        node_id: NodeId,
        expected_uid: Option<String>,
    ) -> Result<bool, DbError> {
        let mut tx = self.db.begin().await?;
        let deleted =
            orphaned_nodes::delete_if_orphan(&mut tx, node_id, expected_uid.as_deref()).await?;
        if deleted {
            tx.commit().await?;
        }
        Ok(deleted)
    }

    async fn list_pinned_candidates(
        &self,
        limit: i64,
        after: Option<NodeId>,
        live_k8s_node_names: &[String],
    ) -> Result<Vec<PinnedOrphanCandidate>, DbError> {
        let rows =
            orphaned_nodes::pinned_candidates(&self.db, after, limit, live_k8s_node_names).await?;
        Ok(rows
            .into_iter()
            .map(
                |PinnedOrphanCandidateRow {
                     node_id,
                     k8s_node_name,
                     k8s_node_uid,
                     instance_id,
                 }| PinnedOrphanCandidate {
                    node_id,
                    k8s_node_name,
                    k8s_node_uid,
                    instance_id,
                },
            )
            .collect())
    }

    async fn start_forced_drain_if_gone(
        &self,
        node_id: NodeId,
        expected_uid: Option<String>,
        expected_instance_id: String,
    ) -> Result<bool, DbError> {
        let mut tx = self.db.begin().await?;
        let started = orphaned_nodes::start_forced_drain_if_gone(
            &mut tx,
            node_id,
            expected_uid.as_deref(),
            &expected_instance_id,
        )
        .await?;
        if started {
            tx.commit().await?;
        }
        Ok(started)
    }
}
