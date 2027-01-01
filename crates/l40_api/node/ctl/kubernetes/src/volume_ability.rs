use k8s_openapi::api::core::v1::Node;
use kube::api::{Patch, PatchParams};
use kube::{Api, Client};
use pplx_space_sandbox_pod::{S3_VOLUMES_LABEL, S3_VOLUMES_LABEL_VALUE};

use super::node_watch;

const VOLUME_ABILITY_FIELD_MANAGER: &str = "space-node-ctl-volumes";

#[derive(Debug, thiserror::Error)]
pub enum VolumeAbilityReconcileError {
    #[error("Kubernetes Node metadata cache is not ready for {node_name}")]
    NodeCacheNotReady { node_name: String },
    #[error("failed to patch S3 volume label on node {node_name}: {source}")]
    PatchNode {
        node_name: String,
        #[source]
        source: Box<kube::Error>,
    },
}

/// Publish whether this node serves S3-backed volumes as [`S3_VOLUMES_LABEL`]
/// on the Node.
///
/// A node that doesn't carries no label, whoever set it: an earlier run, or
/// another field manager such as an operator by hand. Removing it is a merge
/// patch that names only this key, because an apply that omits a key leaves it
/// on the Node while another manager owns it. The label is written with a
/// dedicated field manager, and only when it differs from the cached Node.
pub async fn reconcile_s3_volumes_label(
    kube: &Client,
    node_cache: &node_watch::NodeMetadataCache,
    node_name: &str,
    serves_s3_volumes: bool,
) -> Result<(), VolumeAbilityReconcileError> {
    let current_metadata =
        node_cache
            .metadata()
            .ok_or_else(|| VolumeAbilityReconcileError::NodeCacheNotReady {
                node_name: node_name.to_owned(),
            })?;
    let Some(patch) = s3_volumes_label_patch(node_name, &current_metadata, serves_s3_volumes)
    else {
        tracing::debug!(%node_name, serves_s3_volumes, "S3 volume label already current");
        return Ok(());
    };

    patch_node(kube, node_name, &patch).await?;
    tracing::info!(%node_name, serves_s3_volumes, "S3 volume label reconciled");
    Ok(())
}

/// Take [`S3_VOLUMES_LABEL`] off the Node without asking the cache whether it
/// is there.
pub async fn remove_s3_volumes_label(
    kube: &Client,
    node_name: &str,
) -> Result<(), VolumeAbilityReconcileError> {
    patch_node(kube, node_name, &s3_volumes_label_removal()).await?;
    tracing::info!(%node_name, "S3 volume label removed");
    Ok(())
}

async fn patch_node(
    kube: &Client,
    node_name: &str,
    patch: &Patch<serde_json::Value>,
) -> Result<(), VolumeAbilityReconcileError> {
    let nodes: Api<Node> = Api::all(kube.clone());
    nodes
        .patch(node_name, &volume_ability_patch_params(patch), patch)
        .await
        .map_err(|source| VolumeAbilityReconcileError::PatchNode {
            node_name: node_name.to_owned(),
            source: Box::new(source),
        })?;
    Ok(())
}

fn s3_volumes_label_removal() -> Patch<serde_json::Value> {
    Patch::Merge(serde_json::json!({
        "metadata": {"labels": {S3_VOLUMES_LABEL: null}}
    }))
}

/// The patch that gives the Node the wanted label, or `None` when it already
/// has it: an apply when the node serves S3-backed volumes, a merge patch that
/// sets the key to null when it doesn't.
fn s3_volumes_label_patch(
    node_name: &str,
    current_metadata: &node_watch::NodeMetadata,
    serves_s3_volumes: bool,
) -> Option<Patch<serde_json::Value>> {
    let wanted = serves_s3_volumes.then_some(S3_VOLUMES_LABEL_VALUE);
    let current = current_metadata
        .labels
        .get(S3_VOLUMES_LABEL)
        .map(String::as_str);
    if current == wanted {
        return None;
    }
    Some(match wanted {
        Some(value) => Patch::Apply(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {
                "name": node_name,
                "labels": {S3_VOLUMES_LABEL: value},
            }
        })),
        None => s3_volumes_label_removal(),
    })
}

/// Both patches name the same field manager; only an apply may be forced.
fn volume_ability_patch_params(patch: &Patch<serde_json::Value>) -> PatchParams {
    let params = PatchParams::apply(VOLUME_ABILITY_FIELD_MANAGER);
    match patch {
        Patch::Apply(_) => params.force(),
        _ => params,
    }
}

#[cfg(test)]
mod tests;
