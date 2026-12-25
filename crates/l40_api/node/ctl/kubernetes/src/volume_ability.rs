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
/// A node that doesn't carries no label, including one left by an earlier run:
/// an apply that omits the key removes it, because server-side apply drops
/// fields its field manager owned and no longer sends. The label is written
/// with a dedicated field manager, and only when it differs from the cached
/// Node.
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
    let Some(apply) = s3_volumes_label_apply(node_name, &current_metadata, serves_s3_volumes)
    else {
        tracing::debug!(%node_name, serves_s3_volumes, "S3 volume label already current");
        return Ok(());
    };

    let nodes: Api<Node> = Api::all(kube.clone());
    nodes
        .patch(
            node_name,
            &volume_ability_patch_params(),
            &Patch::Apply(apply),
        )
        .await
        .map_err(|source| VolumeAbilityReconcileError::PatchNode {
            node_name: node_name.to_owned(),
            source: Box::new(source),
        })?;

    tracing::info!(%node_name, serves_s3_volumes, "S3 volume label reconciled");
    Ok(())
}

/// The apply that gives the Node the wanted label, or `None` when it already
/// has it: the label when the node serves S3-backed volumes, none when it
/// doesn't.
fn s3_volumes_label_apply(
    node_name: &str,
    current_metadata: &node_watch::NodeMetadata,
    serves_s3_volumes: bool,
) -> Option<serde_json::Value> {
    let wanted = serves_s3_volumes.then_some(S3_VOLUMES_LABEL_VALUE);
    let current = current_metadata
        .labels
        .get(S3_VOLUMES_LABEL)
        .map(String::as_str);
    if current == wanted {
        return None;
    }
    let labels: serde_json::Map<String, serde_json::Value> = wanted
        .map(|value| (S3_VOLUMES_LABEL.to_owned(), value.into()))
        .into_iter()
        .collect();
    Some(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {
            "name": node_name,
            "labels": labels,
        }
    }))
}

fn volume_ability_patch_params() -> PatchParams {
    PatchParams::apply(VOLUME_ABILITY_FIELD_MANAGER).force()
}

#[cfg(test)]
mod tests;
