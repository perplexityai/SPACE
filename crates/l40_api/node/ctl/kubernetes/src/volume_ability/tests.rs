use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, Ordering};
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
const MERGE_PATCH: &str = "application/merge-patch+json";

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

/// A client whose apiserver keeps one Node's labels. A merge patch sets or
/// removes the keys it names. An apply sets them and removes none, as for a
/// label that another field manager owns.
fn node_holding(labels: Arc<Mutex<BTreeMap<String, String>>>) -> (Client, Requests) {
    let requests = Requests::default();
    let seen = Arc::clone(&requests);
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let seen = Arc::clone(&seen);
        let labels = Arc::clone(&labels);
        async move {
            let method = request.method().clone();
            let path = request.uri().path().to_owned();
            let query = request.uri().query().unwrap_or_default().to_owned();
            let merge = request.headers()[http::header::CONTENT_TYPE] == MERGE_PATCH;
            let bytes = request.into_body().collect().await?.to_bytes();
            let body: Value = serde_json::from_slice(&bytes)?;
            let held = {
                let mut labels = labels.lock().expect("labels");
                match body.pointer("/metadata/labels") {
                    Some(Value::Null) if merge => labels.clear(),
                    Some(Value::Object(patched)) => {
                        for (key, value) in patched {
                            if let Some(value) = value.as_str() {
                                labels.insert(key.clone(), value.to_owned());
                            } else if merge {
                                labels.remove(key);
                            }
                        }
                    }
                    _ => {}
                }
                labels.clone()
            };
            seen.lock()
                .expect("requests")
                .push((method, path, query, body));
            let node = json!({
                "apiVersion": "v1",
                "kind": "Node",
                "metadata": {"name": NODE, "labels": held},
            });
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

fn patched_labels(current: Option<&str>, serves_s3_volumes: bool) -> Option<Value> {
    s3_volumes_label_patch(NODE, &metadata_with_label(current), serves_s3_volumes).map(|patch| {
        match patch {
            Patch::Apply(body) | Patch::Merge(body) => body["metadata"]["labels"].clone(),
            other => panic!("{other:?}"),
        }
    })
}

#[test]
fn the_label_is_added_when_the_node_serves_s3_volumes() {
    let added = serde_json::json!({"space.pplx.net/s3-volumes": "true"});
    assert_eq!(patched_labels(None, true), Some(added.clone()));
    assert_eq!(patched_labels(Some("false"), true), Some(added));
}

#[test]
fn the_label_is_removed_when_the_node_does_not() {
    for current in ["true", "false"] {
        assert_eq!(
            patched_labels(Some(current), false),
            Some(json!({S3_VOLUMES_LABEL: null}))
        );
    }
}

#[test]
fn a_current_node_is_not_patched() {
    assert_eq!(patched_labels(Some("true"), true), None);
    assert_eq!(patched_labels(None, false), None);
}

#[test]
fn the_patch_force_owns_the_label_as_its_own_field_manager() {
    for (patch, forced) in [
        (Patch::Apply(Value::Null), true),
        (Patch::Merge(Value::Null), false),
    ] {
        let params = volume_ability_patch_params(&patch);
        assert_eq!(
            params.field_manager.as_deref(),
            Some("space-node-ctl-volumes")
        );
        assert_eq!(params.force, forced, "{patch:?}");
    }
}

#[tokio::test]
async fn the_node_is_patched_only_when_its_label_is_wrong() {
    for (current, serves, patched_labels) in [
        (None, true, Some(json!({S3_VOLUMES_LABEL: "true"}))),
        (Some("true"), false, Some(json!({S3_VOLUMES_LABEL: null}))),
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
            assert_eq!(query.contains(&"force=true"), serves, "{query:?}");
            assert_eq!(body["metadata"]["labels"], labels);
        }
    }
}

fn controller(kube: Client, rx: watch::Receiver<Option<node_watch::NodeMetadata>>) -> Controller {
    let timeout = Duration::from_secs(1);
    Controller {
        kube,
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
        s3_volumes_label_asked: false,
    }
}

/// A client whose apiserver records each label change and, while `fails` is
/// set, answers it with an error.
fn failing_client(fails: Arc<AtomicBool>) -> (Client, Arc<Mutex<Vec<Value>>>) {
    let sent = Arc::<Mutex<Vec<Value>>>::default();
    let seen = Arc::clone(&sent);
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let seen = Arc::clone(&seen);
        let fails = Arc::clone(&fails);
        async move {
            let bytes = request.into_body().collect().await?.to_bytes();
            let body: Value = serde_json::from_slice(&bytes)?;
            seen.lock()
                .expect("sent")
                .push(body["metadata"]["labels"].clone());
            let (code, answer) = if fails.load(Ordering::SeqCst) {
                (
                    500,
                    json!({"kind": "Status", "apiVersion": "v1", "code": 500}),
                )
            } else {
                let node = json!({"apiVersion": "v1", "kind": "Node", "metadata": {"name": NODE}});
                (200, node)
            };
            let mut response = http::Response::new(
                Full::from(serde_json::to_vec(&answer)?)
                    .map_err(|never: Infallible| match never {}),
            );
            *response.status_mut() = http::StatusCode::from_u16(code)?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(response)
        }
    });
    (Client::new(service, "default"), sent)
}

/// The Node cache can be behind node-ctl's own write, and a write that reports
/// an error may have landed. A label this run asked for is removed all the
/// same, until a removal succeeds. A node that serves volumes keeps it.
#[tokio::test]
async fn a_label_asked_for_is_removed_while_the_cache_does_not_show_it() {
    let fails = Arc::new(AtomicBool::new(false));
    let (kube, sent) = failing_client(Arc::clone(&fails));
    let (_metadata, rx) = watch::channel(Some(metadata_with_label(None)));
    let mut controller = controller(kube, rx);

    for (apiserver_fails, serves) in [
        (true, true),
        (true, false),
        (false, false),
        (false, false),
        (false, true),
        (false, true),
    ] {
        fails.store(apiserver_fails, Ordering::SeqCst);
        let result = controller.reconcile_s3_volumes_label(serves).await;
        assert_eq!(result.is_err(), apiserver_fails, "{serves}: {result:?}");
    }

    let removal = json!({S3_VOLUMES_LABEL: null});
    let label = json!({S3_VOLUMES_LABEL: "true"});
    assert_eq!(
        *sent.lock().expect("sent"),
        [
            label.clone(),
            removal.clone(),
            removal,
            label.clone(),
            label
        ]
    );
}

#[tokio::test]
async fn the_label_is_written_only_once_the_node_cache_is_ready() {
    let (kube, requests) = recording_client();
    let (metadata, rx) = watch::channel(None);
    let mut controller = controller(kube.clone(), rx);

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

#[tokio::test]
async fn a_label_another_field_manager_set_is_removed_and_the_others_stay() {
    // Set by hand, so no apply from node-ctl's field manager can drop it.
    let labels = Arc::new(Mutex::new(BTreeMap::from([
        (S3_VOLUMES_LABEL.to_owned(), "true".to_owned()),
        ("example.com/rack".to_owned(), "r1".to_owned()),
    ])));
    let (kube, requests) = node_holding(Arc::clone(&labels));
    let (metadata, rx) = watch::channel(None);
    let cache = node_watch::NodeMetadataCache::from_receiver(rx);

    for _poll in 0..2 {
        metadata.send_replace(Some(node_watch::NodeMetadata {
            labels: labels.lock().expect("labels").clone(),
            ..Default::default()
        }));
        let result = reconcile_s3_volumes_label(&kube, &cache, NODE, false).await;
        assert!(result.is_ok(), "{result:?}");
    }

    let left = labels.lock().expect("labels").clone();
    let sent = requests.lock().expect("requests").len();
    let others = BTreeMap::from([("example.com/rack".to_owned(), "r1".to_owned())]);
    assert_eq!(
        (left, sent),
        (others, 1),
        "only the S3 volume label goes, and the second poll sends nothing"
    );
}
