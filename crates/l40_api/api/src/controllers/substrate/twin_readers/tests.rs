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

#[tokio::test(flavor = "current_thread")]
async fn in_flight_404_is_not_shared_with_or_cached_for_rotated_uid() {
    use tokio::sync::{Notify, oneshot};

    struct GatedPresence {
        first_started: Arc<Notify>,
        first_gate: Mutex<Option<oneshot::Receiver<bool>>>,
        second_result: bool,
        calls: Mutex<Vec<String>>,
    }

    impl KubernetesNodePresence for GatedPresence {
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
            let gate = self.first_gate.lock().expect("gate mutex").take();
            let first_started = Arc::clone(&self.first_started);
            let second_result = self.second_result;
            Box::pin(async move {
                if let Some(rx) = gate {
                    first_started.notify_one();
                    Ok(rx.await.expect("first gate sender"))
                } else {
                    Ok(second_result)
                }
            })
        }
    }

    let live = HashSet::from(["node-live".to_owned()]);
    let first_started = Arc::new(Notify::new());
    let (release_u1, u1_rx) = oneshot::channel();
    let gated = Arc::new(GatedPresence {
        first_started: Arc::clone(&first_started),
        first_gate: Mutex::new(Some(u1_rx)),
        second_result: true,
        calls: Mutex::new(Vec::new()),
    });
    let presence = Arc::clone(&gated) as Arc<dyn KubernetesNodePresence>;
    let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_NODE_LOOKUPS));
    let cache = Arc::new(Mutex::new(ProbeCacheState::default()));

    // Caller 1 starts probing node-rotated under UID U1; hold its GET open.
    let statuses_u1 = vec![
        worker(1, Some("node-live"), Some("uid-live"), true),
        worker(2, Some("node-rotated"), Some("uid-1"), false),
    ];
    let p1 = Arc::clone(&presence);
    let perm1 = Arc::clone(&permits);
    let cache1 = Arc::clone(&cache);
    let live1 = live.clone();
    let u1_handle = tokio::spawn(async move {
        probe_absent_kubernetes_nodes(&p1, &perm1, &cache1, &live1, &statuses_u1).await
    });
    first_started.notified().await;

    // While U1's GET is still in flight, Caller 2 observes rotated UID U2.
    // It must NOT join U1's in-flight GET; it must issue its own GET and see Live.
    let statuses_u2 = vec![
        worker(1, Some("node-live"), Some("uid-live"), true),
        worker(2, Some("node-rotated"), Some("uid-2"), false),
    ];
    let probed_u2 =
        probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &statuses_u2).await;
    assert_eq!(
        probed_u2.get(&(
            Uuid::from_u128(2),
            "node-rotated".to_owned(),
            Some("uid-2".to_owned()),
        )),
        Some(&KubernetesWorkerPresence::Live),
        "U2 must receive Live from its own GET rather than Unknown or U1's 404"
    );
    let readers_u2 = classify_fenced_kubernetes_workers(statuses_u2, &live, &probed_u2);
    assert_eq!(readers_u2.workers, 2);
    assert_eq!(readers_u2.holding, 1);
    assert_eq!(readers_u2.sample, vec![Uuid::from_u128(2)]);

    // Release U1's 404 now: it must not poison the cache for U2.
    release_u1.send(false).expect("send u1 result");
    let probed_u1 = u1_handle.await.expect("u1 task joined");
    assert_eq!(
        probed_u1.get(&(
            Uuid::from_u128(2),
            "node-rotated".to_owned(),
            Some("uid-1".to_owned())
        )),
        Some(&KubernetesWorkerPresence::ConfirmedGone)
    );
    assert_eq!(
        gated.calls.lock().expect("calls mutex").len(),
        2,
        "U2 must issue its own direct GET instead of inheriting U1's in-flight 404"
    );
    assert!(
        !cache
            .lock()
            .expect("cache mutex")
            .confirmed_gone
            .contains_key(&(
                Uuid::from_u128(2),
                "node-rotated".to_owned(),
                "uid-2".to_owned(),
            )),
        "U2 must never be cached as ConfirmedGone by U1's lookup"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn cancelling_last_waiter_aborts_shared_lookup_and_releases_permit() {
    use tokio::sync::{Notify, oneshot};

    struct BlockingPresence {
        started: Arc<Notify>,
        gate: Mutex<Option<oneshot::Receiver<bool>>>,
    }

    impl KubernetesNodePresence for BlockingPresence {
        fn live_node_names(&self) -> Option<HashSet<String>> {
            None
        }

        fn kube_node_exists<'a>(
            &'a self,
            _node_name: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>> {
            let started = Arc::clone(&self.started);
            let gate = self.gate.lock().expect("gate mutex").take();
            Box::pin(async move {
                started.notify_one();
                if let Some(rx) = gate {
                    Ok(rx.await.expect("gate sender"))
                } else {
                    std::future::pending().await
                }
            })
        }
    }

    let live = HashSet::from(["node-live".to_owned()]);
    let statuses = vec![
        worker(1, Some("node-live"), Some("uid-live"), true),
        worker(2, Some("node-slow"), Some("uid-slow"), false),
    ];

    // Case 1: two waiters share one lookup; cancelling the first keeps it running
    // for the second waiter.
    let started = Arc::new(Notify::new());
    let (release_tx, release_rx) = oneshot::channel();
    let presence = Arc::new(BlockingPresence {
        started: Arc::clone(&started),
        gate: Mutex::new(Some(release_rx)),
    }) as Arc<dyn KubernetesNodePresence>;
    let permits = Arc::new(Semaphore::new(1));
    let cache = Arc::new(Mutex::new(ProbeCacheState::default()));

    let h1 = tokio::spawn({
        let presence = Arc::clone(&presence);
        let permits = Arc::clone(&permits);
        let cache = Arc::clone(&cache);
        let live = live.clone();
        let statuses = statuses.clone();
        async move { probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &statuses).await }
    });
    started.notified().await;
    assert_eq!(permits.available_permits(), 0);

    let h2 = tokio::spawn({
        let presence = Arc::clone(&presence);
        let permits = Arc::clone(&permits);
        let cache = Arc::clone(&cache);
        let live = live.clone();
        let statuses = statuses.clone();
        async move { probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &statuses).await }
    });
    tokio::task::yield_now().await;

    h1.abort();
    let _ = h1.await;
    tokio::task::yield_now().await;
    assert_eq!(
        permits.available_permits(),
        0,
        "shared lookup must stay alive while the second waiter is still awaiting it"
    );

    release_tx.send(false).expect("release lookup");
    let probed = h2.await.expect("second waiter joined");
    assert_eq!(
        probed.get(&(
            Uuid::from_u128(2),
            "node-slow".to_owned(),
            Some("uid-slow".to_owned())
        )),
        Some(&KubernetesWorkerPresence::ConfirmedGone)
    );
    assert_eq!(permits.available_permits(), 1);

    // Case 2: cancelling the sole waiter aborts the spawned lookup immediately,
    // retires its in-flight entry, releases its semaphore permit, and doesn't cache.
    let started2 = Arc::new(Notify::new());
    let presence2 = Arc::new(BlockingPresence {
        started: Arc::clone(&started2),
        gate: Mutex::new(None),
    }) as Arc<dyn KubernetesNodePresence>;
    let permits2 = Arc::new(Semaphore::new(1));
    let cache2 = Arc::new(Mutex::new(ProbeCacheState::default()));

    let sole = tokio::spawn({
        let presence = Arc::clone(&presence2);
        let permits = Arc::clone(&permits2);
        let cache = Arc::clone(&cache2);
        let live = live.clone();
        let statuses = statuses.clone();
        async move { probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &statuses).await }
    });
    started2.notified().await;
    assert_eq!(permits2.available_permits(), 0);

    sole.abort();
    let _ = sole.await;
    tokio::task::yield_now().await;
    assert_eq!(
        permits2.available_permits(),
        1,
        "aborting the last waiter must cancel the spawned lookup and release its permit"
    );
    assert!(cache2.lock().expect("cache mutex").in_flight.is_empty());
    assert!(
        cache2
            .lock()
            .expect("cache mutex")
            .confirmed_gone
            .is_empty()
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn confirmed_gone_cache_evicts_expired_entries_and_reprobes_fresh() {
    let live = HashSet::from(["node-live".to_owned()]);
    let fake = Arc::new(FakePresence::new(HashMap::from([(
        "node-expiring".to_owned(),
        LookupStub::Exists(false),
    )])));
    let presence = Arc::clone(&fake) as Arc<dyn KubernetesNodePresence>;
    let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_NODE_LOOKUPS));
    let cache = Arc::new(Mutex::new(ProbeCacheState::default()));
    let statuses = vec![
        worker(1, Some("node-live"), Some("uid-live"), true),
        worker(2, Some("node-expiring"), Some("uid-expiring"), false),
    ];

    // Cold pass caches ConfirmedGone; an immediate follow-up hits the cache.
    let _ = probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &statuses).await;
    assert_eq!(fake.take_calls(), vec!["node-expiring"]);
    let _ = probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &statuses).await;
    assert!(fake.take_calls().is_empty());

    // Once CONFIRMED_GONE_CACHE_TTL elapses, the entry expires and re-probes fresh.
    tokio::time::advance(CONFIRMED_GONE_CACHE_TTL + Duration::from_secs(1)).await;
    fake.set_lookup("node-expiring", LookupStub::Exists(true));
    let reprobed =
        probe_absent_kubernetes_nodes(&presence, &permits, &cache, &live, &statuses).await;
    assert_eq!(fake.take_calls(), vec!["node-expiring"]);
    assert_eq!(
        reprobed.get(&(
            Uuid::from_u128(2),
            "node-expiring".to_owned(),
            Some("uid-expiring".to_owned()),
        )),
        Some(&KubernetesWorkerPresence::Live)
    );
    assert!(cache.lock().expect("cache mutex").confirmed_gone.is_empty());
}
