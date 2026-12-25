use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use http::Method;
use http_body_util::{BodyExt, Full};
use pplx_space_node_mgr_client::NodeResourceStatusReader;
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::{Controller, template_manager, template_pull_requests};

const NODE: &str = "space-worker-a";

/// Method, path, query and body of each request, in order.
type Requests = Arc<Mutex<Vec<(Method, String, String, Value)>>>;

/// A client whose apiserver records every request and answers it with the Node.
fn recording_client() -> (Client, Requests) {
    let requests = Requests::default();
    let seen = Arc::clone(&requests);
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let seen = Arc::clone(&seen);
        async move {
            let method = request.method().clone();
            let path = request.uri().path().to_owned();
            let query = request.uri().query().unwrap_or_default().to_owned();
            let bytes = request.into_body().collect().await?.to_bytes();
            let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            seen.lock()
                .expect("requests")
                .push((method, path, query, body));
            let node = json!({"apiVersion": "v1", "kind": "Node", "metadata": {"name": NODE}});
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(http::Response::new(
                Full::from(serde_json::to_vec(&node)?).map_err(|never: Infallible| match never {}),
            ))
        }
    });
    (Client::new(service, "default"), requests)
}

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

#[tokio::test]
async fn the_node_is_patched_only_when_its_label_is_wrong() {
    for (current, serves, patched_labels) in [
        (None, true, Some(json!({S3_VOLUMES_LABEL: "true"}))),
        (Some("true"), false, Some(json!({}))),
        (Some("true"), true, None),
        (None, false, None),
    ] {
        let (kube, requests) = recording_client();
        let (_metadata, rx) = watch::channel(Some(metadata_with_label(current)));
        let cache = node_watch::NodeMetadataCache::from_receiver(rx);

        let result = reconcile_s3_volumes_label(&kube, &cache, NODE, serves).await;

        assert!(result.is_ok(), "{current:?} {serves}: {result:?}");
        let sent = requests.lock().expect("requests");
        assert_eq!(
            sent.len(),
            usize::from(patched_labels.is_some()),
            "{current:?} {serves}: {sent:?}"
        );
        if let (Some(labels), Some((method, path, query, body))) = (patched_labels, sent.first()) {
            assert_eq!(*method, Method::PATCH);
            assert_eq!(path, "/api/v1/nodes/space-worker-a");
            let query: Vec<&str> = query.split('&').collect();
            assert!(
                query.contains(&"fieldManager=space-node-ctl-volumes"),
                "{query:?}"
            );
            assert!(query.contains(&"force=true"), "{query:?}");
            assert_eq!(body["metadata"]["labels"], labels);
        }
    }
}

#[tokio::test]
async fn the_label_is_written_only_once_the_node_cache_is_ready() {
    let timeout = Duration::from_secs(1);
    let (kube, requests) = recording_client();
    let (metadata, rx) = watch::channel(None);
    let mut controller = Controller {
        kube: kube.clone(),
        node_name: NODE.to_owned(),
        node_cache: node_watch::NodeMetadataCache::from_receiver(rx),
        tmpl: template_manager::Client::new(timeout, timeout),
        template_writes: template_pull_requests::TemplatePullRequestReconciler::new(
            timeout,
            CancellationToken::new(),
        ),
        resource_status_reader: NodeResourceStatusReader::new(),
        read_inventory: || Box::pin(async { None }),
        advertise_sandbox_resource_capacity: false,
    };

    let skipped = controller.reconcile_s3_volumes_label(true).await;
    assert!(skipped.is_ok(), "{skipped:?}");
    let refused = reconcile_s3_volumes_label(&kube, &controller.node_cache, NODE, true).await;
    assert!(
        matches!(
            refused,
            Err(VolumeAbilityReconcileError::NodeCacheNotReady { .. })
        ),
        "{refused:?}"
    );
    assert_eq!(requests.lock().expect("requests").len(), 0);

    metadata.send_replace(Some(metadata_with_label(None)));
    let written = controller.reconcile_s3_volumes_label(true).await;
    assert!(written.is_ok(), "{written:?}");
    let sent = requests.lock().expect("requests");
    let labels: Vec<&Value> = sent
        .iter()
        .map(|(.., body)| &body["metadata"]["labels"])
        .collect();
    assert_eq!(labels, [&json!({S3_VOLUMES_LABEL: "true"})]);
}
