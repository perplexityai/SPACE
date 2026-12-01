//! The workers that take part in firewall rules delivery:
//! `SPACE_FIREWALL_RULES_ENROLLED_NODES`, which the Internal API reads to let
//! a worker Fetch and Report. Every reader parses it here, so they agree on
//! what an entry names; if two readers' copies differ, a rollout target the
//! Internal API doesn't list can never fetch, and the rollout never
//! completes.

use std::collections::{BTreeMap, BTreeSet};

use pplx_space_accounts::NodeId;
use pplx_space_k8s_node_id::space_node_id;
use pplx_space_node_model::NodeRole;

/// Comma-separated workers, each a node ID or a Kubernetes node name. A name
/// stands for the worker ID SPACE derives from it, which is the ID every
/// Kubernetes worker registers under. An entry that is neither names no
/// worker; it doesn't stop a reader from starting.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct EnrolledNodes {
    /// Each node with the first entry that named it.
    nodes: BTreeMap<NodeId, String>,
    unresolved: BTreeSet<String>,
}

impl EnrolledNodes {
    pub const ENV: &'static str = "SPACE_FIREWALL_RULES_ENROLLED_NODES";

    /// The list, read once at startup; `None` when unset.
    pub fn from_env() -> Option<Self> {
        let raw = std::env::var(Self::ENV).ok();
        let nodes = raw.as_deref().map(Self::parse);
        tracing::info!(
            setting = Self::ENV,
            raw = raw.as_deref().unwrap_or("<unset>"),
            enrolled = ?nodes.as_ref().map(|nodes| nodes.nodes.keys().collect::<Vec<_>>()),
            "firewall rules enrolled nodes"
        );
        if let Some(nodes) = &nodes
            && !nodes.unresolved.is_empty()
        {
            tracing::warn!(
                setting = Self::ENV,
                unresolved = ?nodes.unresolved,
                "firewall rules enrolled node entries that are neither a node ID nor a \
                 Kubernetes node name, so they name no worker"
            );
        }
        nodes
    }

    /// Blank entries are ignored.
    pub fn parse(raw: &str) -> Self {
        let mut list = Self::default();
        for entry in raw
            .split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
        {
            match space_node_id(entry, NodeRole::Worker) {
                Ok(node) => {
                    list.nodes.entry(node).or_insert_with(|| entry.to_owned());
                }
                Err(_) => {
                    list.unresolved.insert(entry.to_owned());
                }
            }
        }
        list
    }

    /// Whether the list has no entry at all.
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty() && self.unresolved.is_empty()
    }

    pub fn contains(&self, node: NodeId) -> bool {
        self.nodes.contains_key(&node)
    }
}
