use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::time::Instant;

use super::*;

/// The line the Go shim prints for `--print-capabilities`.
const GO_SHIM_LINE: &str =
    r#"{"capabilities":["guarded_policy_delivery","egress_forward_rules_v2"]}"#;

const ALL_SERVED: ManagerAnswer = ManagerAnswer {
    guarded_lifecycle_v2: true,
    accepts_forward_rules: true,
    enforces_forward_rules: true,
};

#[derive(Clone, Copy)]
enum Reply<T> {
    Answer(T),
    Hang,
}

async fn reply<T: Copy>(reply: Reply<T>) -> T {
    match reply {
        Reply::Answer(answer) => answer,
        Reply::Hang => std::future::pending().await,
    }
}

#[derive(Clone)]
struct FakeShim {
    reply: Arc<Mutex<Reply<bool>>>,
    calls: Arc<AtomicUsize>,
}

impl FakeShim {
    fn new(reply: Reply<bool>) -> Self {
        Self {
            reply: Arc::new(Mutex::new(reply)),
            calls: Arc::default(),
        }
    }
}

impl ShimCapabilities for FakeShim {
    fn delivers_forward_rules(&mut self) -> BoxFuture<'_, bool> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let next = *self.reply.lock().unwrap();
        Box::pin(reply(next))
    }
}

#[derive(Clone)]
struct FakeManager {
    reply: Arc<Mutex<Reply<ManagerAnswer>>>,
    calls: Arc<AtomicUsize>,
}

impl FakeManager {
    fn new(reply: Reply<ManagerAnswer>) -> Self {
        Self {
            reply: Arc::new(Mutex::new(reply)),
            calls: Arc::default(),
        }
    }
}

impl ManagerServices for FakeManager {
    fn read(&self) -> BoxFuture<'_, ManagerAnswer> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let next = *self.reply.lock().unwrap();
        Box::pin(reply(next))
    }
}

#[derive(Clone, Copy)]
enum ApplyReply {
    Ok,
    Refused,
    Hang,
}

#[derive(Clone)]
struct FakeNode {
    cached: Arc<Mutex<Option<Option<String>>>>,
    reply: Arc<Mutex<ApplyReply>>,
    applies: Arc<Mutex<Vec<bool>>>,
    /// The label another field manager keeps through an apply without it.
    kept: Arc<Mutex<Option<String>>>,
    /// The label the Node still has after a merge patch removal.
    stuck: Arc<Mutex<Option<String>>>,
    removes: Arc<AtomicUsize>,
}

impl FakeNode {
    fn new(cached: Option<Option<&str>>) -> Self {
        let node = Self {
            cached: Arc::default(),
            reply: Arc::new(Mutex::new(ApplyReply::Ok)),
            applies: Arc::default(),
            kept: Arc::default(),
            stuck: Arc::default(),
            removes: Arc::default(),
        };
        node.cache(cached);
        node
    }

    fn cache(&self, cached: Option<Option<&str>>) {
        *self.cached.lock().unwrap() = cached.map(|label| label.map(str::to_owned));
    }

    fn reply(&self, reply: ApplyReply) {
        *self.reply.lock().unwrap() = reply;
    }

    fn applies(&self) -> Vec<bool> {
        self.applies.lock().unwrap().clone()
    }

    fn removes(&self) -> usize {
        self.removes.load(Ordering::SeqCst)
    }
}

impl NodeLabel for FakeNode {
    fn cached(&self) -> Option<Option<String>> {
        self.cached.lock().unwrap().clone()
    }

    fn apply(&self, set: bool) -> BoxFuture<'_, Result<Option<String>, String>> {
        self.applies.lock().unwrap().push(set);
        let reply = *self.reply.lock().unwrap();
        let label = if set {
            Some(LABEL_VALUE.to_owned())
        } else {
            self.kept.lock().unwrap().clone()
        };
        Box::pin(async move {
            match reply {
                ApplyReply::Ok => Ok(label),
                ApplyReply::Refused => Err("admission webhook denied the request".to_owned()),
                ApplyReply::Hang => std::future::pending().await,
            }
        })
    }

    fn remove(&self) -> BoxFuture<'_, Result<Option<String>, String>> {
        self.removes.fetch_add(1, Ordering::SeqCst);
        let label = self.stuck.lock().unwrap().clone();
        Box::pin(async move { Ok(label) })
    }
}

fn publisher(
    publish: bool,
    shim: &FakeShim,
    manager: &FakeManager,
    node: &FakeNode,
) -> Publisher<FakeShim, FakeManager, FakeNode> {
    Publisher::new(
        publish,
        ManagerAssumption::None,
        shim.clone(),
        manager.clone(),
        node.clone(),
    )
}

fn assuming(
    shim: &FakeShim,
    manager: &FakeManager,
    node: &FakeNode,
) -> Publisher<FakeShim, FakeManager, FakeNode> {
    Publisher::new(
        true,
        ManagerAssumption::ForwardRules,
        shim.clone(),
        manager.clone(),
        node.clone(),
    )
}

#[tokio::test]
async fn off_runs_no_probe_reads_no_manager_and_writes_nothing_without_a_label() {
    let shim = FakeShim::new(Reply::Answer(true));
    let manager = FakeManager::new(Reply::Answer(ALL_SERVED));
    for cached in [None, Some(None)] {
        let node = FakeNode::new(cached);
        let mut publisher = publisher(false, &shim, &manager, &node);
        publisher.pass().await;
        publisher.pass().await;
        assert_eq!(node.applies(), Vec::<bool>::new());
    }
    assert_eq!(shim.calls.load(Ordering::SeqCst), 0);
    assert_eq!(manager.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn off_removes_a_label_the_cached_node_shows() {
    let shim = FakeShim::new(Reply::Answer(true));
    let manager = FakeManager::new(Reply::Answer(ALL_SERVED));
    let node = FakeNode::new(Some(Some("true")));
    let mut publisher = publisher(false, &shim, &manager, &node);
    publisher.pass().await;
    assert_eq!(node.applies(), vec![false]);

    node.cache(Some(None));
    publisher.pass().await;
    assert_eq!(node.applies(), vec![false]);
    assert_eq!(shim.calls.load(Ordering::SeqCst), 0);
    assert_eq!(manager.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn the_label_is_set_only_while_all_four_inputs_hold() {
    let shim = FakeShim::new(Reply::Answer(true));
    let manager = FakeManager::new(Reply::Answer(ALL_SERVED));
    let node = FakeNode::new(Some(None));
    publisher(true, &shim, &manager, &node).pass().await;
    assert_eq!(node.applies(), vec![true]);

    let without_v2 = ManagerAnswer {
        guarded_lifecycle_v2: false,
        ..ALL_SERVED
    };
    let without_accepts = ManagerAnswer {
        accepts_forward_rules: false,
        ..ALL_SERVED
    };
    let without_enforces = ManagerAnswer {
        enforces_forward_rules: false,
        ..ALL_SERVED
    };
    for (shim_delivers, answer) in [
        (false, ALL_SERVED),
        (true, without_v2),
        (true, without_accepts),
        (true, without_enforces),
    ] {
        let shim = FakeShim::new(Reply::Answer(shim_delivers));
        let manager = FakeManager::new(Reply::Answer(answer));
        let node = FakeNode::new(Some(Some("true")));
        publisher(true, &shim, &manager, &node).pass().await;
        assert_eq!(node.applies(), vec![false], "{shim_delivers} {answer:?}");
    }
}

#[tokio::test]
async fn assuming_forward_rules_sets_the_label_only_with_the_shim_and_v2() {
    let read = ManagerAnswer {
        guarded_lifecycle_v2: true,
        accepts_forward_rules: false,
        enforces_forward_rules: false,
    };
    let shim = FakeShim::new(Reply::Answer(true));
    let manager = FakeManager::new(Reply::Answer(read));
    let node = FakeNode::new(Some(None));
    assuming(&shim, &manager, &node).pass().await;
    assert_eq!(node.applies(), vec![true]);

    let node = FakeNode::new(Some(None));
    publisher(true, &shim, &manager, &node).pass().await;
    assert_eq!(node.applies(), Vec::<bool>::new());

    let without_v2 = ManagerAnswer {
        guarded_lifecycle_v2: false,
        ..read
    };
    for (shim_delivers, answer) in [
        (false, read),
        (false, ALL_SERVED),
        (true, without_v2),
        (true, ManagerAnswer::default()),
    ] {
        let shim = FakeShim::new(Reply::Answer(shim_delivers));
        let manager = FakeManager::new(Reply::Answer(answer));
        let node = FakeNode::new(Some(Some("true")));
        assuming(&shim, &manager, &node).pass().await;
        assert_eq!(node.applies(), vec![false], "{shim_delivers} {answer:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn assuming_forward_rules_needs_an_answer_in_time() {
    let shim = FakeShim::new(Reply::Answer(true));
    let manager = FakeManager::new(Reply::Hang);
    let node = FakeNode::new(Some(Some("true")));
    let started = Instant::now();
    assuming(&shim, &manager, &node).pass().await;
    assert_eq!(started.elapsed(), MANAGER_READ_TIMEOUT);
    assert_eq!(node.applies(), vec![false]);
}

/// With the assumption, a read that fails (the reader's answer when it
/// can't connect) or doesn't answer in time leaves an unlabeled Node as it is.
#[tokio::test(start_paused = true)]
async fn assuming_forward_rules_keeps_the_label_off_without_a_timely_read() {
    for read in [Reply::Answer(ManagerAnswer::default()), Reply::Hang] {
        let shim = FakeShim::new(Reply::Answer(true));
        let manager = FakeManager::new(read);
        let node = FakeNode::new(Some(None));
        let mut publisher = assuming(&shim, &manager, &node);
        publisher.pass().await;
        publisher.pass().await;
        assert_eq!(node.applies(), Vec::<bool>::new());
        assert_eq!(manager.calls.load(Ordering::SeqCst), 2);
    }
}

#[tokio::test]
async fn a_current_label_is_not_written_again() {
    let shim = FakeShim::new(Reply::Answer(true));
    let manager = FakeManager::new(Reply::Answer(ALL_SERVED));
    let node = FakeNode::new(Some(Some("true")));
    let mut publisher = publisher(true, &shim, &manager, &node);
    publisher.pass().await;
    assert_eq!(node.applies(), Vec::<bool>::new());

    *manager.reply.lock().unwrap() = Reply::Answer(ManagerAnswer::default());
    node.cache(Some(None));
    publisher.pass().await;
    assert_eq!(node.applies(), Vec::<bool>::new());
}

#[tokio::test]
async fn a_label_set_then_unwanted_is_removed_while_the_cache_lags() {
    let shim = FakeShim::new(Reply::Answer(true));
    let manager = FakeManager::new(Reply::Answer(ALL_SERVED));
    let node = FakeNode::new(Some(None));
    let mut publisher = publisher(true, &shim, &manager, &node);
    publisher.pass().await;
    assert_eq!(node.applies(), vec![true]);

    // The cached Node hasn't caught up with the set yet.
    *shim.reply.lock().unwrap() = Reply::Answer(false);
    publisher.pass().await;
    assert_eq!(node.applies(), vec![true, false]);
}

#[tokio::test]
async fn with_no_cached_node_a_removal_is_applied_when_on() {
    let shim = FakeShim::new(Reply::Answer(false));
    let manager = FakeManager::new(Reply::Answer(ALL_SERVED));
    let node = FakeNode::new(None);
    publisher(true, &shim, &manager, &node).pass().await;
    assert_eq!(node.applies(), vec![false]);
}

#[tokio::test]
async fn a_refused_apply_is_applied_again_on_the_next_pass() {
    let shim = FakeShim::new(Reply::Answer(true));
    let manager = FakeManager::new(Reply::Answer(ALL_SERVED));
    let node = FakeNode::new(Some(None));
    node.reply(ApplyReply::Refused);
    let mut publisher = publisher(true, &shim, &manager, &node);
    publisher.pass().await;
    assert_eq!(node.applies(), vec![true]);

    // The refused set may or may not have landed, so the removal is sent
    // although the cached Node shows no label.
    node.reply(ApplyReply::Ok);
    *shim.reply.lock().unwrap() = Reply::Answer(false);
    publisher.pass().await;
    assert_eq!(node.applies(), vec![true, false]);
}

#[tokio::test]
async fn a_removal_another_field_manager_shares_is_finished_with_a_merge_patch() {
    let shim = FakeShim::new(Reply::Answer(true));
    let manager = FakeManager::new(Reply::Answer(ALL_SERVED));
    let node = FakeNode::new(Some(Some("true")));
    *node.kept.lock().unwrap() = Some("true".to_owned());
    let mut publisher = publisher(false, &shim, &manager, &node);
    publisher.pass().await;
    assert_eq!(node.applies(), vec![false]);
    assert_eq!(node.removes(), 1);

    // The removal counts as done: with the label gone from the cached Node,
    // nothing more is written.
    node.cache(Some(None));
    publisher.pass().await;
    assert_eq!(node.applies(), vec![false]);
    assert_eq!(node.removes(), 1);
}

#[tokio::test]
async fn a_label_a_merge_patch_leaves_fails_the_pass_and_is_removed_again() {
    let shim = FakeShim::new(Reply::Answer(true));
    let manager = FakeManager::new(Reply::Answer(ALL_SERVED));
    let node = FakeNode::new(Some(Some("true")));
    *node.kept.lock().unwrap() = Some("true".to_owned());
    *node.stuck.lock().unwrap() = Some("true".to_owned());
    let mut publisher = publisher(false, &shim, &manager, &node);
    publisher.pass().await;
    assert_eq!(node.applies(), vec![false]);
    assert_eq!(node.removes(), 1);

    // The failed removal is sent again even though the cached Node now shows
    // no label.
    node.cache(Some(None));
    *node.kept.lock().unwrap() = None;
    publisher.pass().await;
    assert_eq!(node.applies(), vec![false, false]);
    assert_eq!(node.removes(), 1);
}

#[tokio::test]
async fn off_with_no_cached_node_the_removal_waits_for_the_node() {
    let shim = FakeShim::new(Reply::Answer(true));
    let manager = FakeManager::new(Reply::Answer(ALL_SERVED));
    let node = FakeNode::new(None);
    let mut publisher = publisher(false, &shim, &manager, &node);
    publisher.pass().await;
    assert_eq!(node.applies(), Vec::<bool>::new());

    node.cache(Some(Some("true")));
    publisher.pass().await;
    assert_eq!(node.applies(), vec![false]);
}

#[tokio::test(start_paused = true)]
async fn a_timed_out_apply_is_applied_again_on_the_next_pass() {
    let shim = FakeShim::new(Reply::Answer(true));
    let manager = FakeManager::new(Reply::Answer(ALL_SERVED));
    let node = FakeNode::new(Some(None));
    node.reply(ApplyReply::Hang);
    let mut publisher = publisher(true, &shim, &manager, &node);
    let started = Instant::now();
    publisher.pass().await;
    assert_eq!(started.elapsed(), APPLY_TIMEOUT);

    // The timed-out set landed after all, but the task can't know that.
    node.reply(ApplyReply::Ok);
    node.cache(Some(Some("true")));
    publisher.pass().await;
    assert_eq!(node.applies(), vec![true, true]);
}

#[tokio::test(start_paused = true)]
async fn slow_inputs_are_read_together_within_their_bounds() {
    let shim = FakeShim::new(Reply::Hang);
    let manager = FakeManager::new(Reply::Answer(ALL_SERVED));
    let node = FakeNode::new(Some(Some("true")));
    let started = Instant::now();
    publisher(true, &shim, &manager, &node).pass().await;
    assert_eq!(started.elapsed(), SHIM_CHECK_TIMEOUT);
    assert_eq!(node.applies(), vec![false]);

    let shim = FakeShim::new(Reply::Hang);
    let manager = FakeManager::new(Reply::Hang);
    let node = FakeNode::new(Some(Some("true")));
    let started = Instant::now();
    publisher(true, &shim, &manager, &node).pass().await;
    assert_eq!(started.elapsed(), MANAGER_READ_TIMEOUT);
    assert_eq!(node.applies(), vec![false]);
}

#[tokio::test(start_paused = true)]
async fn the_first_pass_runs_at_startup_and_then_every_interval() {
    let shim = FakeShim::new(Reply::Answer(true));
    let manager = FakeManager::new(Reply::Answer(ALL_SERVED));
    let node = FakeNode::new(Some(Some("true")));
    let shutdown = CancellationToken::new();
    let interval = Duration::from_secs(60);
    let task = tokio::spawn(run(
        publisher(true, &shim, &manager, &node),
        interval,
        shutdown.clone(),
    ));
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(manager.calls.load(Ordering::SeqCst), 1);
    tokio::time::sleep(interval - Duration::from_millis(2)).await;
    assert_eq!(manager.calls.load(Ordering::SeqCst), 1);
    tokio::time::sleep(Duration::from_millis(2)).await;
    assert_eq!(manager.calls.load(Ordering::SeqCst), 2);
    shutdown.cancel();
    task.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn shutdown_stops_a_pass_mid_read_and_mid_apply_without_a_write() {
    // Mid-read: the shim and Sandbox Manager never answer.
    let shim = FakeShim::new(Reply::Hang);
    let manager = FakeManager::new(Reply::Hang);
    let node = FakeNode::new(Some(Some("true")));
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(run(
        publisher(true, &shim, &manager, &node),
        Duration::from_secs(60),
        shutdown.clone(),
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(manager.calls.load(Ordering::SeqCst), 1);
    shutdown.cancel();
    task.await.unwrap();
    assert_eq!(node.applies(), Vec::<bool>::new());

    // Mid-apply: the apply never returns.
    let shim = FakeShim::new(Reply::Answer(true));
    let manager = FakeManager::new(Reply::Answer(ALL_SERVED));
    let node = FakeNode::new(Some(None));
    node.reply(ApplyReply::Hang);
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(run(
        publisher(true, &shim, &manager, &node),
        Duration::from_secs(60),
        shutdown.clone(),
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(node.applies(), vec![true]);
    shutdown.cancel();
    let started = Instant::now();
    task.await.unwrap();
    assert!(started.elapsed() < APPLY_TIMEOUT);
}

/// An executable shell script at `dir/name` that counts its runs in
/// `dir/name.runs` and then runs `body`.
fn script(dir: &tempfile::TempDir, name: &str, body: &str) -> PathBuf {
    let path = dir.path().join(name);
    let runs = dir.path().join(format!("{name}.runs"));
    std::fs::write(
        &path,
        format!("#!/bin/sh\necho run >> '{}'\n{body}\n", runs.display()),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

fn runs(dir: &tempfile::TempDir, name: &str) -> usize {
    std::fs::read_to_string(dir.path().join(format!("{name}.runs")))
        .map(|runs| runs.lines().count())
        .unwrap_or(0)
}

fn prints(line: &str) -> String {
    format!("echo '{line}'")
}

#[test]
fn the_go_shim_line_names_forward_rules() {
    let capabilities = pplx_space_capability_probe::parse_capabilities_line(
        format!("{GO_SHIM_LINE}\n").as_bytes(),
    )
    .unwrap();
    assert!(capabilities.contains(SHIM_EGRESS_FORWARD_RULES_CAPABILITY));
}

#[tokio::test]
async fn a_shim_that_names_only_the_earlier_capability_does_not_qualify() {
    let dir = tempfile::tempdir().unwrap();
    let mut shim = InstalledShim::new(script(
        &dir,
        "earlier",
        &prints(r#"{"capabilities":["guarded_policy_delivery","egress_forward_rules"]}"#),
    ));
    assert!(!shim.delivers_forward_rules().await);
}

#[tokio::test]
async fn an_unchanged_shim_is_probed_once_and_a_shim_with_no_answer_each_check() {
    let dir = tempfile::tempdir().unwrap();
    let mut shim = InstalledShim::new(script(&dir, "good", &prints(GO_SHIM_LINE)));
    assert!(shim.delivers_forward_rules().await);
    assert!(shim.delivers_forward_rules().await);
    assert_eq!(runs(&dir, "good"), 1);

    let mut shim = InstalledShim::new(script(&dir, "legacy", "exit 1"));
    assert!(!shim.delivers_forward_rules().await);
    assert!(!shim.delivers_forward_rules().await);
    assert_eq!(runs(&dir, "legacy"), 2);

    let mut shim = InstalledShim::new(dir.path().join("missing"));
    assert!(!shim.delivers_forward_rules().await);
}

#[tokio::test]
async fn a_switched_symlink_is_probed_again() {
    let dir = tempfile::tempdir().unwrap();
    let older = script(
        &dir,
        "older",
        &prints(r#"{"capabilities":["guarded_policy_delivery"]}"#),
    );
    let newer = script(&dir, "newer", &prints(GO_SHIM_LINE));
    let link = dir.path().join("containerd-shim-space-v2");
    std::os::unix::fs::symlink(&older, &link).unwrap();
    let mut shim = InstalledShim::new(link.clone());
    assert!(!shim.delivers_forward_rules().await);
    assert!(!shim.delivers_forward_rules().await);
    assert_eq!(runs(&dir, "older"), 1);

    let switched = dir.path().join("switched");
    std::os::unix::fs::symlink(&newer, &switched).unwrap();
    std::fs::rename(&switched, &link).unwrap();
    assert!(shim.delivers_forward_rules().await);
    assert_eq!(runs(&dir, "newer"), 1);
}

type Requests = Arc<Mutex<Vec<(String, String, serde_json::Value)>>>;

/// A [`KubeNodeLabel`] for the Node `n1` whose apiserver answers every
/// request with `node` and records its query, content type and body.
fn kube_node_label(node: serde_json::Value) -> (KubeNodeLabel, Requests) {
    use http_body_util::BodyExt;
    let requests = Requests::default();
    let seen = Arc::clone(&requests);
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let (node, seen) = (node.clone(), Arc::clone(&seen));
        async move {
            let query = request.uri().query().unwrap_or_default().to_owned();
            let content_type = request
                .headers()
                .get(http::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_owned();
            let bytes = request.into_body().collect().await?.to_bytes();
            let body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
            seen.lock().unwrap().push((query, content_type, body));
            http::Response::builder()
                .status(http::StatusCode::OK)
                .body(
                    http_body_util::Full::from(serde_json::to_vec(&node)?)
                        .map_err(|never: std::convert::Infallible| match never {}),
                )
                .map_err(Box::<dyn std::error::Error + Send + Sync>::from)
        }
    });
    (
        KubeNodeLabel::new(
            kube::Client::new(service, "default"),
            "n1".to_owned(),
            node_watch::NodeMetadataCache::fixed(None),
        ),
        requests,
    )
}

fn node_with_labels(labels: serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": { "name": "n1", "labels": labels },
    })
}

#[tokio::test]
async fn an_apply_reports_the_label_on_the_node_it_returns() {
    let (label, requests) = kube_node_label(node_with_labels(
        serde_json::json!({ EGRESS_FORWARD_RULES_NODE_LABEL: "true" }),
    ));
    assert_eq!(label.apply(false).await, Ok(Some("true".to_owned())));
    let (query, content_type, body) = requests.lock().unwrap()[0].clone();
    assert!(query.contains("fieldManager=space-node-ctl-egress-forward-rules"));
    assert!(query.contains("force=true"));
    assert_eq!(content_type, "application/apply-patch+yaml");
    assert_eq!(body["metadata"]["labels"], serde_json::json!({}));

    let (label, _) = kube_node_label(node_with_labels(serde_json::json!({ "other": "x" })));
    assert_eq!(label.apply(false).await, Ok(None));
}

#[tokio::test]
async fn a_merge_patch_removal_sets_the_label_to_null() {
    let (label, requests) = kube_node_label(node_with_labels(serde_json::json!({})));
    assert_eq!(label.remove().await, Ok(None));
    let (query, content_type, body) = requests.lock().unwrap()[0].clone();
    assert!(query.contains("fieldManager=space-node-ctl-egress-forward-rules"));
    assert!(!query.contains("force"));
    assert_eq!(content_type, "application/merge-patch+json");
    assert_eq!(
        body,
        serde_json::json!({
            "metadata": { "labels": { EGRESS_FORWARD_RULES_NODE_LABEL: null } },
        })
    );
}
