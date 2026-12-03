//! Unit tests for reflector-first Kubernetes worker presence probing and
//! reduction.

use std::sync::Mutex;

use uuid::Uuid;

use super::*;

#[derive(Clone)]
enum LookupStub {
    Exists(bool),
    Failed(&'static str),
    PendingForever,
}

struct FakePresence {
    lookups: HashMap<String, LookupStub>,
    calls: Mutex<Vec<String>>,
}

impl FakePresence {
    fn new(lookups: HashMap<String, LookupStub>) -> Self {
        Self {
            lookups,
            calls: Mutex::new(Vec::new()),
        }
    }

    fn take_calls(&self) -> Vec<String> {
        std::mem::take(&mut *self.calls.lock().expect("calls mutex"))
    }
}

impl KubernetesNodePresence for FakePresence {
    fn live_node_names(&self) -> Option<HashSet<String>> {
        None
    }

    fn kube_node_exists<'a>(
        &'a self,
        node_name: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>> {
        self.calls
            .lock()
            .expect("calls mutex")
            .push(node_name.to_owned());
        let stub = self.lookups.get(node_name).cloned();
        Box::pin(async move {
            match stub {
                Some(LookupStub::Exists(exists)) => Ok(exists),
                Some(LookupStub::Failed(message)) => Err(message.to_owned()),
                Some(LookupStub::PendingForever) => std::future::pending().await,
                None => Ok(false),
            }
        })
    }
}

fn worker(
    id: u128,
    k8s_node_name: Option<&str>,
    k8s_node_uid: Option<&str>,
    reads_twins: bool,
) -> WorkerTwinStatus {
    WorkerTwinStatus {
        id: Uuid::from_u128(id),
        k8s_node_name: k8s_node_name.map(str::to_owned),
        k8s_node_uid: k8s_node_uid.map(str::to_owned),
        reads_twins,
    }
}

#[tokio::test(flavor = "current_thread")]
async fn warm_reflector_skips_direct_lookups_for_live_and_nameless_workers() {
    let live = HashSet::from(["node-live-a".to_owned(), "node-live-b".to_owned()]);
    let fake = FakePresence::new(HashMap::new());
    let statuses = vec![
        worker(1, Some("node-live-a"), Some("uid-a"), true),
        worker(2, Some("node-live-b"), Some("uid-b"), false),
        worker(3, None, None, true),
    ];

    let permits = Semaphore::new(MAX_CONCURRENT_NODE_LOOKUPS);
    let probed = probe_absent_kubernetes_nodes(&fake, &permits, &live, &statuses).await;
    assert!(probed.is_empty());
    assert!(fake.take_calls().is_empty());

    let readers = classify_kubernetes_workers(statuses, &live, &probed);
    assert_eq!(
        readers,
        TwinReaders {
            workers: 3,
            holding: 2,
            sample: vec![Uuid::from_u128(2), Uuid::from_u128(3)],
        },
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn absent_candidates_deduplicate_fence_uid_and_bound_pass_latency() {
    let live = HashSet::from(["node-live".to_owned()]);
    let fake = FakePresence::new(HashMap::from([
        ("node-gone".to_owned(), LookupStub::Exists(false)),
        ("node-lagged-reader".to_owned(), LookupStub::Exists(true)),
        ("node-lagged-old".to_owned(), LookupStub::Exists(true)),
        ("node-error".to_owned(), LookupStub::Failed("503")),
        ("node-hang".to_owned(), LookupStub::PendingForever),
    ]));
    let statuses = vec![
        worker(1, Some("node-live"), Some("uid-live"), true),
        worker(2, Some("node-gone"), Some("uid-gone-2"), false),
        worker(3, Some("node-gone"), Some("uid-gone-3"), false),
        worker(4, Some("node-lagged-reader"), Some("uid-4"), true),
        worker(5, Some("node-lagged-old"), Some("uid-5"), false),
        worker(6, Some("node-error"), Some("uid-6"), true),
        worker(7, Some("node-hang"), Some("uid-7"), true),
    ];

    let permits = Semaphore::new(MAX_CONCURRENT_NODE_LOOKUPS);
    let by_name = probe_absent_kubernetes_nodes(&fake, &permits, &live, &statuses).await;
    let mut calls = fake.take_calls();
    calls.sort();
    assert_eq!(
        calls,
        vec![
            "node-error",
            "node-gone",
            "node-hang",
            "node-lagged-old",
            "node-lagged-reader",
        ],
        "duplicate node-gone rows share one direct GET and node-live makes none"
    );

    let fenced = fence_probed_workers(&statuses, &by_name);
    let readers = classify_fenced_kubernetes_workers(statuses.clone(), &live, &fenced);
    assert_eq!(
        readers,
        TwinReaders {
            workers: 5,
            holding: 3,
            sample: vec![Uuid::from_u128(5), Uuid::from_u128(6), Uuid::from_u128(7)],
        },
    );

    // Same-name Node replacement that updates k8s_node_uid before read_in_tx
    // misses the fenced 404 verdict and fails closed even if reads_twins = true.
    let mut uid_replaced = statuses.clone();
    uid_replaced[1].k8s_node_uid = Some("uid-gone-2-replaced".to_owned());
    uid_replaced[1].reads_twins = true;
    let after_uid_change = classify_fenced_kubernetes_workers(uid_replaced, &live, &fenced);
    assert_eq!(after_uid_change.workers, 6);
    assert!(after_uid_change.sample.contains(&Uuid::from_u128(2)));

    // If a confirmed-gone node reappears in the reflector before an in-tx
    // re-read, the live reflector wins over the earlier 404 probe.
    let reappeared = HashSet::from(["node-live".to_owned(), "node-gone".to_owned()]);
    let rechecked = classify_fenced_kubernetes_workers(statuses, &reappeared, &fenced);
    assert_eq!(rechecked.workers, 7);
    assert!(rechecked.sample.contains(&Uuid::from_u128(2)));
    assert!(rechecked.sample.contains(&Uuid::from_u128(3)));

    // Three waves of hanging candidates (96 > 2 * 32) cap at PROBE_PASS_TIMEOUT
    // (6s) rather than 9s and classify every unfinished candidate as Unknown.
    let mut hanging_lookups = HashMap::new();
    let mut hanging_statuses = Vec::new();
    for idx in 1..=96u128 {
        let name = format!("node-stall-{idx}");
        hanging_lookups.insert(name.clone(), LookupStub::PendingForever);
        hanging_statuses.push(worker(idx, Some(&name), Some("uid"), true));
    }
    let stall_fake = FakePresence::new(hanging_lookups);
    let started = Instant::now();
    let stalled =
        probe_absent_kubernetes_nodes(&stall_fake, &permits, &live, &hanging_statuses).await;
    assert_eq!(started.elapsed(), PROBE_PASS_TIMEOUT);
    let stalled_readers = classify_kubernetes_workers(hanging_statuses, &live, &stalled);
    assert_eq!((stalled_readers.workers, stalled_readers.holding), (96, 96));
}
