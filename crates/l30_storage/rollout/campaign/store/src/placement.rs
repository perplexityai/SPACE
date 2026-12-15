//! Where a campaign's subjects are, for node pacing and lease eligibility
//! ([`crate::kinds::Placement`]).

use std::collections::HashMap;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_sql_locator::sql;

use crate::kinds::Placement;
use crate::{CampaignKind, LeaseError};

/// Where one subject is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Placed {
    /// Nowhere in particular: the item counts toward the cluster cap only.
    Cluster,
    /// On `node`, counting toward `max_in_flight_per_node` there. A pending
    /// item leases only while the node is `eligible`; otherwise it stays
    /// pending, holding the campaign open, until the node qualifies again.
    Node { node: NodeId, eligible: bool },
}

/// The caller's reading of where sandboxes are, for a kind whose placement
/// is [`Placement::PublishingNode`]: the node that last published each, and
/// whether that node may take work. A subject missing from the map is
/// [`Placed::Cluster`].
pub trait PublishingNodes: Send {
    /// Place `subjects`, in one statement on `tx`, so in-flight and pending
    /// items are placed from one snapshot.
    fn place(
        &mut self,
        tx: &mut Tx<'_>,
        subjects: &[uuid::Uuid],
    ) -> impl Future<Output = Result<HashMap<uuid::Uuid, Placed>, DbError>> + Send;
}

/// No reading of publishing nodes, for [`crate::lease_items`], which refuses
/// a [`Placement::PublishingNode`] kind ([`LeaseError::NoPublishingNodes`])
/// before asking it. Private, so a caller of [`crate::lease_items_placed`]
/// can't pass it and lease sandboxes as if they had no node.
pub(crate) struct NoPublishingNodes;

impl PublishingNodes for NoPublishingNodes {
    async fn place(
        &mut self,
        _tx: &mut Tx<'_>,
        _subjects: &[uuid::Uuid],
    ) -> Result<HashMap<uuid::Uuid, Placed>, DbError> {
        Ok(HashMap::new())
    }
}

/// Place `subjects` of a `kind` campaign. Opens no transaction.
pub(crate) async fn place<P: PublishingNodes>(
    tx: &mut Tx<'_>,
    kind: CampaignKind,
    subjects: &[uuid::Uuid],
    publishing: &mut P,
    has_publishing: bool,
) -> Result<HashMap<uuid::Uuid, Placed>, LeaseError> {
    if subjects.is_empty() {
        return Ok(HashMap::new());
    }
    match kind.placement() {
        Placement::Cluster => Ok(HashMap::new()),
        Placement::PublishingNode if !has_publishing => Err(LeaseError::NoPublishingNodes(kind)),
        Placement::PublishingNode => Ok(publishing.place(tx, subjects).await?),
        Placement::SubjectNode => Ok(subject_nodes(tx, subjects).await?),
    }
}

/// [`Placement::SubjectNode`]: each subject is a node, eligible while no
/// drain of either engine is under way on it (`drain_phase IS NULL`, the
/// rule every "may take work" read of `nodes` uses) and its status is fresh
/// and reachable. A subject no live `nodes` row names, including a
/// soft-deleted one waiting to be pruned, is [`Placed::Cluster`], so it
/// leases for the driver to skip.
async fn subject_nodes(
    tx: &mut Tx<'_>,
    subjects: &[uuid::Uuid],
) -> Result<HashMap<uuid::Uuid, Placed>, DbError> {
    // Freshness at the statement's own time, so a snapshot that went stale
    // while this lease waited for its locks doesn't count.
    let rows = sqlx::query_as::<_, (uuid::Uuid, bool)>(sql!(
        "SELECT n.id,
                n.drain_phase IS NULL
                    AND coalesce(nss.reachable AND nss.stale_after > clock_timestamp(), false)
         FROM nodes n
         LEFT JOIN node_status_snapshots nss ON nss.node_id = n.id
         WHERE n.id = ANY($1)
           AND COALESCE(n.state, 'registered') != 'deleted'"
    ))
    .bind(subjects)
    .fetch_all(tx.into_sqlx())
    .await?;
    Ok(rows
        .into_iter()
        .map(|(id, eligible)| {
            let node = NodeId::from_uuid(id);
            (id, Placed::Node { node, eligible })
        })
        .collect())
}
