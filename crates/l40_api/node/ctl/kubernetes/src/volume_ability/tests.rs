use std::collections::BTreeMap;

use super::*;

fn metadata_with_label(value: Option<&str>) -> node_watch::NodeMetadata {
    node_watch::NodeMetadata {
        labels: value
            .map(|value| (S3_VOLUMES_LABEL.to_string(), value.to_string()))
            .into_iter()
            .collect::<BTreeMap<_, _>>(),
        ..Default::default()
    }
}

fn applied_labels(current: Option<&str>, serves_s3_volumes: bool) -> Option<serde_json::Value> {
    s3_volumes_label_apply(
        "space-worker-a",
        &metadata_with_label(current),
        serves_s3_volumes,
    )
    .map(|apply| apply["metadata"]["labels"].clone())
}

#[test]
fn the_label_is_added_when_the_node_serves_s3_volumes() {
    let added = serde_json::json!({"space.pplx.net/s3-volumes": "true"});
    assert_eq!(applied_labels(None, true), Some(added.clone()));
    assert_eq!(applied_labels(Some("false"), true), Some(added));
}

#[test]
fn the_label_is_removed_when_the_node_does_not() {
    for current in ["true", "false"] {
        assert_eq!(
            applied_labels(Some(current), false),
            Some(serde_json::json!({}))
        );
    }
}

#[test]
fn a_current_node_is_not_patched() {
    assert_eq!(applied_labels(Some("true"), true), None);
    assert_eq!(applied_labels(None, false), None);
}

#[test]
fn the_patch_force_owns_the_label_as_its_own_field_manager() {
    let params = volume_ability_patch_params();
    assert_eq!(
        params.field_manager.as_deref(),
        Some("space-node-ctl-volumes")
    );
    assert!(params.force);
}
