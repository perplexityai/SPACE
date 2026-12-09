//! Unit tests for reflector-first Kubernetes worker presence probing and
//! reduction.

use std::sync::Mutex;

use uuid::Uuid;

use super::*;

#[derive(Clone)]
enum LookupStub {
    Exists(bool),
    DelayedExists { exists: bool, delay: Duration },
    Failed(&'static str),
    PendingForever,
}

struct FakePresence {
    lookups: Mutex<HashMap<String, LookupStub>>,
    calls: Mutex<Vec<String>>,
}

impl FakePresence {
    fn new(lookups: HashMap<String, LookupStub>) -> Self {
        Self {
            lookups: Mutex::new(lookups),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn set_lookup(&self, name: &str, stub: LookupStub) {
        self.lookups
            .lock()
            .expect("lookups mutex")
            .insert(name.to_owned(), stub);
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
        let stub = self
            .lookups
            .lock()
            .expect("lookups mutex")
            .get(node_name)
            .cloned();
        Box::pin(async move {
            match stub {
                Some(LookupStub::Exists(exists)) => Ok(exists),
                Some(LookupStub::DelayedExists { exists, delay }) => {
                    tokio::time::sleep(delay).await;
                    Ok(exists)
                }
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
    let fake = Arc::new(FakePresence::new(HashMap::new()));
    let presence = Arc::clone(&fake) as Arc<dyn KubernetesNodePresence>;
    let statuses = vec![
        worker(1, Some("node-live-a"), Some("uid-a"), true),
        worker(2, Some("node-live-b"), Some("uid-b"), false),
        worker(3, None, None, true),
    ];

    let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_NODE_LOOKUPS));
    let cache = Arc::new(Mutex::new(ProbeCacheState::default()));
    let probed = probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &statuses).await;
    assert!(probed.is_empty());
    assert!(fake.take_calls().is_empty());

    let readers = classify_fenced_kubernetes_workers(statuses, &live, &probed);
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
    let fake = Arc::new(FakePresence::new(HashMap::from([
        ("node-gone".to_owned(), LookupStub::Exists(false)),
        ("node-lagged-reader".to_owned(), LookupStub::Exists(true)),
        ("node-lagged-old".to_owned(), LookupStub::Exists(true)),
        ("node-error".to_owned(), LookupStub::Failed("503")),
        ("node-hang".to_owned(), LookupStub::PendingForever),
    ])));
    let presence = Arc::clone(&fake) as Arc<dyn KubernetesNodePresence>;
    let statuses = vec![
        worker(1, Some("node-live"), Some("uid-live"), true),
        worker(2, Some("node-gone"), Some("uid-gone-2"), false),
        worker(3, Some("node-gone"), Some("uid-gone-3"), false),
        worker(4, Some("node-lagged-reader"), Some("uid-4"), true),
        worker(5, Some("node-lagged-old"), Some("uid-5"), false),
        worker(6, Some("node-error"), Some("uid-6"), true),
        worker(7, Some("node-hang"), Some("uid-7"), true),
    ];

    let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_NODE_LOOKUPS));
    let cache = Arc::new(Mutex::new(ProbeCacheState::default()));
    let fenced = probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &statuses).await;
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
    let stall_fake = Arc::new(FakePresence::new(hanging_lookups));
    let stall_presence = Arc::clone(&stall_fake) as Arc<dyn KubernetesNodePresence>;
    let stall_permits = Arc::new(Semaphore::new(MAX_CONCURRENT_NODE_LOOKUPS));
    let stall_cache = Arc::new(Mutex::new(ProbeCacheState::default()));
    let started = Instant::now();
    let stalled = probe_absent_kubernetes_nodes(
        &stall_presence,
        &stall_permits,
        &stall_cache,
        &live,
        &hanging_statuses,
    )
    .await;
    assert_eq!(started.elapsed(), PROBE_PASS_TIMEOUT);
    let stalled_readers = classify_fenced_kubernetes_workers(hanging_statuses, &live, &stalled);
    assert_eq!((stalled_readers.workers, stalled_readers.holding), (96, 96));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn concurrent_80_way_wave_coalesces_500_absent_workers_and_warm_wave_uses_cache() {
    let live = Arc::new(HashSet::from(["node-live".to_owned()]));
    let mut lookups = HashMap::new();
    let mut statuses = vec![worker(1, Some("node-live"), Some("uid-live"), true)];
    for idx in 1..=500u128 {
        let name = format!("node-absent-{idx:03}");
        let uid = format!("uid-absent-{idx:03}");
        lookups.insert(
            name.clone(),
            LookupStub::DelayedExists {
                exists: false,
                delay: Duration::from_millis(50),
            },
        );
        statuses.push(worker(idx + 1, Some(&name), Some(&uid), false));
    }

    let fake = Arc::new(FakePresence::new(lookups));
    let presence = Arc::clone(&fake) as Arc<dyn KubernetesNodePresence>;
    let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_NODE_LOOKUPS));
    let cache = Arc::new(Mutex::new(ProbeCacheState::default()));
    let statuses = Arc::new(statuses);

    // Cold wave: 80 concurrent callers share one direct GET per absent node and
    // finish well inside PROBE_PASS_TIMEOUT (16 batches * 50 ms = 800 ms << 6 s).
    let cold_started = Instant::now();
    let mut cold_handles = Vec::with_capacity(80);
    for _ in 0..80 {
        let presence = Arc::clone(&presence);
        let permits = Arc::clone(&permits);
        let cache = Arc::clone(&cache);
        let live = Arc::clone(&live);
        let statuses = Arc::clone(&statuses);
        cold_handles.push(tokio::spawn(async move {
            let probed =
                probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &statuses).await;
            classify_fenced_kubernetes_workers((*statuses).clone(), &live, &probed)
        }));
    }
    for handle in cold_handles {
        let readers = handle.await.expect("cold task joined");
        assert_eq!(
            readers,
            TwinReaders {
                workers: 1,
                holding: 0,
                sample: Vec::new(),
            }
        );
    }
    let cold_elapsed = cold_started.elapsed();
    assert!(
        cold_elapsed < PROBE_PASS_TIMEOUT,
        "expected coalesced cold wave to finish well inside {PROBE_PASS_TIMEOUT:?}, took {cold_elapsed:?}"
    );
    let cold_calls = fake.take_calls();
    assert!(
        cold_calls.len() <= 500,
        "expected <= 500 direct GETs across 80 concurrent callers, got {}",
        cold_calls.len()
    );
    assert_eq!(cold_calls.len(), 500);

    // Warm wave: all 500 confirmed-gone identities are cached, so 80 concurrent
    // callers issue zero direct GETs.
    let mut warm_handles = Vec::with_capacity(80);
    for _ in 0..80 {
        let presence = Arc::clone(&presence);
        let permits = Arc::clone(&permits);
        let cache = Arc::clone(&cache);
        let live = Arc::clone(&live);
        let statuses = Arc::clone(&statuses);
        warm_handles.push(tokio::spawn(async move {
            let probed =
                probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &statuses).await;
            classify_fenced_kubernetes_workers((*statuses).clone(), &live, &probed)
        }));
    }
    for handle in warm_handles {
        let readers = handle.await.expect("warm task joined");
        assert_eq!(
            readers,
            TwinReaders {
                workers: 1,
                holding: 0,
                sample: Vec::new(),
            }
        );
    }
    assert!(
        fake.take_calls().is_empty(),
        "second wave must issue 0 kube_node_exists calls for cached ConfirmedGone workers"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn confirmed_gone_cache_bypasses_null_uid_rotated_uid_and_live_reflector() {
    let live = HashSet::from(["node-live".to_owned()]);
    let fake = Arc::new(FakePresence::new(HashMap::from([
        ("node-cached".to_owned(), LookupStub::Exists(false)),
        ("node-null-uid".to_owned(), LookupStub::Exists(false)),
        ("node-empty-uid".to_owned(), LookupStub::Exists(false)),
        ("node-pruned".to_owned(), LookupStub::Exists(false)),
    ])));
    let presence = Arc::clone(&fake) as Arc<dyn KubernetesNodePresence>;
    let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_NODE_LOOKUPS));
    let cache = Arc::new(Mutex::new(ProbeCacheState::default()));

    let statuses = vec![
        worker(1, Some("node-live"), Some("uid-live"), true),
        worker(2, Some("node-cached"), Some("uid-cached-1"), false),
        worker(3, Some("node-null-uid"), None, false),
        worker(4, Some("node-empty-uid"), Some(""), false),
        worker(5, Some("node-pruned"), Some("uid-pruned"), false),
    ];

    // Pass 1 probes all four absent nodes and caches only the non-empty UID rows.
    let probed = probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &statuses).await;
    let readers = classify_fenced_kubernetes_workers(statuses.clone(), &live, &probed);
    assert_eq!((readers.workers, readers.holding), (1, 0));
    let mut pass1_calls = fake.take_calls();
    pass1_calls.sort();
    assert_eq!(
        pass1_calls,
        vec![
            "node-cached",
            "node-empty-uid",
            "node-null-uid",
            "node-pruned",
        ]
    );

    // Pass 2 skips cached non-empty UID rows, but still probes None and empty-UID
    // rows fresh; removing node-pruned from statuses prunes it from the cache.
    let without_pruned = statuses[..4].to_vec();
    let probed2 =
        probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &without_pruned).await;
    let readers2 = classify_fenced_kubernetes_workers(without_pruned.clone(), &live, &probed2);
    assert_eq!((readers2.workers, readers2.holding), (1, 0));
    let mut pass2_calls = fake.take_calls();
    pass2_calls.sort();
    assert_eq!(pass2_calls, vec!["node-empty-uid", "node-null-uid"]);
    assert_eq!(
        cache.lock().expect("cache mutex").confirmed_gone.len(),
        1,
        "only node-cached remains in confirmed_gone after node-pruned leaves statuses"
    );

    // If node-cached re-registers with a new k8s_node_uid and is now live,
    // it bypasses the stale cache entry, probes fresh, and holds when reads_twins = false.
    fake.set_lookup("node-cached", LookupStub::Exists(true));
    let rotated = vec![
        worker(1, Some("node-live"), Some("uid-live"), true),
        worker(2, Some("node-cached"), Some("uid-cached-2"), false),
    ];
    let probed_rotated =
        probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &rotated).await;
    let readers_rotated =
        classify_fenced_kubernetes_workers(rotated.clone(), &live, &probed_rotated);
    assert_eq!(readers_rotated.workers, 2);
    assert_eq!(readers_rotated.holding, 1);
    assert_eq!(readers_rotated.sample, vec![Uuid::from_u128(2)]);
    assert_eq!(fake.take_calls(), vec!["node-cached"]);
    assert!(
        cache.lock().expect("cache mutex").confirmed_gone.is_empty(),
        "stale uid-cached-1 entry is pruned on UID rotation"
    );

    // Re-cache uid-cached-2 as ConfirmedGone, then make node-cached reappear in
    // live_names with reads_twins = false: live_names bypasses and prunes the cache.
    fake.set_lookup("node-cached", LookupStub::Exists(false));
    let _ = probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &rotated).await;
    assert_eq!(fake.take_calls(), vec!["node-cached"]);
    assert_eq!(cache.lock().expect("cache mutex").confirmed_gone.len(), 1);

    let reappeared_live = HashSet::from(["node-live".to_owned(), "node-cached".to_owned()]);
    let probed_live =
        probe_absent_kubernetes_nodes(&presence, &permits, &cache, &reappeared_live, &rotated)
            .await;
    let readers_live = classify_fenced_kubernetes_workers(rotated, &reappeared_live, &probed_live);
    assert_eq!(readers_live.workers, 2);
    assert_eq!(readers_live.holding, 1);
    assert_eq!(readers_live.sample, vec![Uuid::from_u128(2)]);
    assert!(fake.take_calls().is_empty());
    assert!(
        cache.lock().expect("cache mutex").confirmed_gone.is_empty(),
        "live_names hit must prune cached ConfirmedGone entry"
    );
}
