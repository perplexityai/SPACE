use super::*;

async fn poll_once_pending<F>(mut fut: std::pin::Pin<&mut F>)
where
    F: std::future::Future,
    F::Output: std::fmt::Debug,
{
    let polled = std::future::poll_fn(|cx| std::task::Poll::Ready(fut.as_mut().poll(cx))).await;
    assert!(
        matches!(polled, std::task::Poll::Pending),
        "expected waiter future to subscribe and park Pending, got {polled:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn wait_for_returns_true_on_matching_event_or_whole_store_wakeup() {
    let (events, publisher) = PodEvents::new();
    let waiter = tokio::spawn({
        let events = events.clone();
        async move { events.wait_for("pod-a", Duration::from_secs(5)).await }
    });
    // Yield so the waiter subscribes before the send.
    tokio::task::yield_now().await;
    let pod: SandboxPodView = pod_named("pod-a").into();
    publisher.record_watcher_event(&watcher::Event::Apply(pod));
    assert!(waiter.await.unwrap());

    let whole_store_waiter = tokio::spawn({
        let events = events.clone();
        async move { events.wait_for("pod-b", Duration::from_secs(5)).await }
    });
    tokio::task::yield_now().await;
    publisher.record_watcher_event(&watcher::Event::InitDone);
    assert!(whole_store_waiter.await.unwrap());

    let watch_error_started = Instant::now();
    let watch_error_waiter = tokio::spawn({
        let events = events.clone();
        async move { events.wait_for("pod-c", Duration::from_millis(250)).await }
    });
    tokio::task::yield_now().await;
    publisher.record_watch_error();
    assert!(
        !watch_error_waiter.await.unwrap(),
        "watch error must not collapse PodEvents::wait_for into an early false-positive wakeup"
    );
    assert!(Instant::now() >= watch_error_started + Duration::from_millis(250));
}

#[tokio::test(start_paused = true)]
async fn wait_for_ignores_other_pod_names() {
    let (events, publisher) = PodEvents::new();
    let waiter = tokio::spawn({
        let events = events.clone();
        async move { events.wait_for("pod-a", Duration::from_millis(250)).await }
    });
    tokio::task::yield_now().await;
    publisher.record_watcher_event(&watcher::Event::Apply(pod_named("pod-b").into()));
    publisher.record_watcher_event(&watcher::Event::Apply(pod_named("pod-c").into()));
    assert!(!waiter.await.unwrap());
}

#[tokio::test(start_paused = true)]
async fn wait_for_returns_false_on_timeout_with_no_events() {
    let (events, _tx) = PodEvents::new();
    assert!(!events.wait_for("pod-a", Duration::from_millis(250)).await);
}

fn pod_named(name: &str) -> Pod {
    let mut pod = Pod::default();
    pod.metadata.name = Some(name.to_string());
    pod.metadata.namespace = Some(TEST_NS.to_string());
    pod
}

/// A bound sandbox pod requesting `slots` network slots on `node`.
fn slot_pod(name: &str, node: &str, slots: u64) -> Pod {
    serde_json::from_value(serde_json::json!({
        "metadata": { "name": name },
        "spec": {
            "nodeName": node,
            "containers": [{
                "name": "sandbox",
                "resources": {
                    "requests": {
                        pplx_space_sandbox_pod::SANDBOX_NETWORK_SLOTS_RESOURCE:
                            slots.to_string()
                    }
                }
            }]
        },
        "status": { "phase": "Running" }
    }))
    .expect("valid pod fixture")
}

struct CheckingPublisher<OnEvent, OnWatchError> {
    inner: PodEventPublisher,
    on_event: OnEvent,
    on_watch_error: OnWatchError,
}

impl<OnEvent, OnWatchError> PodEventSink for CheckingPublisher<OnEvent, OnWatchError>
where
    OnEvent: Fn(&kube::runtime::watcher::Event<SandboxPodView>),
    OnWatchError: Fn(),
{
    fn record_watcher_event(&self, event: &kube::runtime::watcher::Event<SandboxPodView>) {
        (self.on_event)(event);
        self.inner.record_watcher_event(event);
    }

    fn record_watch_error(&self) {
        (self.on_watch_error)();
        self.inner.record_watch_error();
    }
}

#[tokio::test]
async fn reflect_sandbox_pods_updates_store_and_slots_then_broadcasts_readable_updates() {
    use futures_util::stream;
    use kube::runtime::watcher::Event;

    let (store, indexes, writer) = sandbox_pod_view::sandbox_pod_cache();
    let network_slots = indexes.network_slots;
    let client_pods = indexes.client_pods;
    let (events, publisher) = PodEvents::new();
    let ready = ReflectorReady::new();
    assert!(!ready.is_ready());
    assert!(
        client_pods
            .healthy_watch_generation(ready.is_ready())
            .is_none()
    );
    let mut rx = events.subscribe();

    // Cold-start `Init` and `InitApply` only populate `kube-runtime`'s private
    // rebuild buffer, so they do not broadcast prematurely or mark the watch
    // healthy. `InitDone` swaps the buffer in, marks `ready` and watch health,
    // and broadcasts `Relisted`; `Apply` and `Delete` broadcast the pod name;
    // stream end marks the watch failing and broadcasts `CacheDegraded`.
    publisher.record_watcher_event(&Event::Init);
    publisher.record_watcher_event(&Event::InitApply(slot_pod("buffered", "node-a", 1).into()));
    assert_eq!(
        events.queued_events(),
        0,
        "Init/InitApply must not broadcast before InitDone"
    );

    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let init_done_checked = Arc::new(AtomicBool::new(false));
    let stream_end_checked = Arc::new(AtomicBool::new(false));
    let publisher = CheckingPublisher {
        inner: publisher,
        on_event: {
            let (store, ready, client_pods, checked) = (
                store.clone(),
                ready.clone(),
                client_pods.clone(),
                Arc::clone(&init_done_checked),
            );
            move |event: &Event<SandboxPodView>| {
                if matches!(event, Event::InitDone) {
                    assert!(ready.is_ready() && !client_pods.is_watch_failing());
                    assert_eq!(store.len(), 1);
                    checked.store(true, Ordering::Release);
                }
            }
        },
        on_watch_error: {
            let (client_pods, checked) = (client_pods.clone(), Arc::clone(&stream_end_checked));
            move || {
                assert!(client_pods.is_watch_failing());
                checked.store(true, Ordering::Release);
            }
        },
    };

    let (tx, event_rx) = tokio::sync::mpsc::unbounded_channel();
    let stream = stream::unfold(event_rx, |mut rx| async move {
        rx.recv().await.map(|ev| (ev, rx))
    });
    let reflector_task = tokio::spawn({
        let ready = ready.clone();
        async move {
            reflect_sandbox_pods(
                stream.boxed(),
                None,
                writer,
                &ready,
                publisher,
                TEST_NS,
                CancellationToken::new(),
            )
            .await;
        }
    });
    let init_done_waiter = {
        let (events, ready, client_pods) = (events.clone(), ready.clone(), client_pods.clone());
        async move {
            assert!(events.wait_for("unseen-pod", Duration::from_secs(5)).await);
            client_pods
                .healthy_watch_generation(ready.is_ready())
                .is_some()
                && !client_pods.is_watch_failing()
        }
    };
    tokio::pin!(init_done_waiter);
    poll_once_pending(init_done_waiter.as_mut()).await;

    for event in [
        Event::Init,
        Event::InitApply(slot_pod("pod-listed", "node-a", 2)),
        Event::InitDone,
    ] {
        tx.send(Ok(sandbox_pod_view::sandbox_pod_view_event(event)))
            .unwrap();
    }
    assert!(init_done_waiter.await);
    assert!(init_done_checked.load(Ordering::Acquire));

    for event in [
        Event::Apply(slot_pod("pod-applied", "node-a", 1)),
        Event::Delete(slot_pod("pod-listed", "node-a", 2)),
    ] {
        tx.send(Ok(sandbox_pod_view::sandbox_pod_view_event(event)))
            .unwrap();
    }
    drop(tx);
    reflector_task.await.unwrap();
    assert!(stream_end_checked.load(Ordering::Acquire));
    assert!(
        client_pods
            .healthy_watch_generation(ready.is_ready())
            .is_none()
            && client_pods.is_watch_failing()
    );
    let seen: Vec<PodEventSignal> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
    assert_eq!(
        seen,
        [
            PodEventSignal::Relisted,
            PodEventSignal::Pod("pod-applied".into()),
            PodEventSignal::Pod("pod-listed".into()),
            PodEventSignal::CacheDegraded,
        ]
    );
    let cached: Vec<String> = store
        .state()
        .iter()
        .map(|pod| pod.name().to_owned())
        .collect();
    assert_eq!(cached, ["pod-applied"]);
    assert_eq!(network_slots.requested_on("node-a"), 1);
}

#[tokio::test]
async fn reflect_sandbox_pods_tracks_watch_health_and_wakes_subscribers_on_relist_and_error() {
    use kube::runtime::watcher::Event;

    let (store, indexes, writer) = sandbox_pod_view::sandbox_pod_cache();
    let client_pods = indexes.client_pods;
    let (events, publisher) = PodEvents::new();
    let ready = ReflectorReady::new();
    let mut rx = events.subscribe();
    let (feed_tx, feed_rx) = tokio::sync::mpsc::unbounded_channel();
    let feed = futures_util::stream::unfold(feed_rx, |mut feed_rx| async move {
        let item = feed_rx.recv().await?;
        Some((item, feed_rx))
    });

    let reflector = tokio::spawn({
        let ready = ready.clone();
        async move {
            reflect_sandbox_pods(
                feed.boxed(),
                None,
                writer,
                &ready,
                publisher,
                TEST_NS,
                CancellationToken::new(),
            )
            .await;
        }
    });
    let watch_healthy = || {
        client_pods
            .healthy_watch_generation(ready.is_ready())
            .is_some()
    };

    feed_tx
        .send(Ok(sandbox_pod_view::sandbox_pod_view_event(Event::Init)))
        .unwrap();
    feed_tx
        .send(Ok(sandbox_pod_view::sandbox_pod_view_event(
            Event::InitApply(slot_pod("pod-relisted", "node-a", 1)),
        )))
        .unwrap();
    tokio::task::yield_now().await;
    assert!(!watch_healthy());
    assert_eq!(events.queued_events(), 0);

    // `InitDone` swaps the rebuilt buffer into `Store<SandboxPodView>` and
    // broadcasts `Relisted`, waking both `wait_for` and `subscribe()` callers.
    let named_wait = tokio::spawn({
        let events = events.clone();
        async move { events.wait_for("other-pod", Duration::from_secs(1)).await }
    });
    tokio::task::yield_now().await;

    feed_tx
        .send(Ok(sandbox_pod_view::sandbox_pod_view_event(
            Event::InitDone,
        )))
        .unwrap();
    assert_eq!(rx.recv().await.unwrap(), PodEventSignal::Relisted);
    assert!(watch_healthy());
    assert_eq!(store.state().len(), 1);
    assert!(named_wait.await.unwrap());

    feed_tx
        .send(Err(watcher::Error::WatchStartFailed(
            kube::Error::LinesCodecMaxLineLengthExceeded,
        )))
        .unwrap();
    assert_eq!(rx.recv().await.unwrap(), PodEventSignal::CacheDegraded);
    assert!(!watch_healthy());

    feed_tx
        .send(Ok(sandbox_pod_view::sandbox_pod_view_event(Event::Apply(
            slot_pod("pod-live", "node-a", 1),
        ))))
        .unwrap();
    assert_eq!(
        rx.recv().await.unwrap(),
        PodEventSignal::Pod("pod-live".into())
    );
    assert!(watch_healthy());

    // A 410-Gone relist starts with `Event::Init` while healthy; subscribers
    // must wake immediately with `CacheDegraded` as `ClientLivePods` flips watch
    // health back to false, while `wait_for` ignores `CacheDegraded`.
    let relist_start_wait = tokio::spawn({
        let events = events.clone();
        async move {
            events
                .wait_for("other-pod", Duration::from_millis(60))
                .await
        }
    });
    tokio::task::yield_now().await;
    feed_tx
        .send(Ok(sandbox_pod_view::sandbox_pod_view_event(Event::Init)))
        .unwrap();
    assert_eq!(rx.recv().await.unwrap(), PodEventSignal::CacheDegraded);
    assert!(!watch_healthy());
    assert!(!relist_start_wait.await.unwrap());

    drop(feed_tx);
    reflector.await.unwrap();
    assert_eq!(rx.recv().await.unwrap(), PodEventSignal::CacheDegraded);
    assert!(!watch_healthy());
}

#[tokio::test]
async fn reflect_sandbox_pods_marks_writer_dropped_when_stream_ends_before_init_done() {
    use futures_util::stream;
    use kube::runtime::watcher::Event;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    let (_store, indexes, writer) = sandbox_pod_view::sandbox_pod_cache();
    let (events, publisher) = PodEvents::new();
    let mut rx = events.subscribe();
    let ready = ReflectorReady::new();
    let checked = Arc::new(AtomicBool::new(false));
    let publisher = CheckingPublisher {
        inner: publisher,
        on_event: |_: &Event<SandboxPodView>| {},
        on_watch_error: {
            let (ready, client_pods, checked) = (
                ready.clone(),
                indexes.client_pods.clone(),
                Arc::clone(&checked),
            );
            move || {
                assert_eq!(*ready.state.borrow(), ReflectorReadiness::WriterDropped);
                assert!(client_pods.is_watch_failing());
                checked.store(true, Ordering::Release);
            }
        },
    };
    let raw = stream::iter([Ok::<_, watcher::Error>(
        sandbox_pod_view::sandbox_pod_view_event(Event::Init),
    )]);

    reflect_sandbox_pods(
        raw.boxed(),
        None,
        writer,
        &ready,
        publisher,
        TEST_NS,
        CancellationToken::new(),
    )
    .await;

    assert!(checked.load(Ordering::Acquire));
    assert!(!ready.is_ready());
    assert_eq!(rx.try_recv().unwrap(), PodEventSignal::CacheDegraded);
    assert!(
        matches!(
            ready.wait_until_ready().await,
            Err(ReflectorReadyError::WriterDropped)
        ),
        "dropping before InitDone transitions ReflectorReady to WriterDropped"
    );
}

const TEST_NS: &str = "test-ns";

fn pod_store_with(pods: &[Pod]) -> (Store<SandboxPodView>, SandboxPodWriter) {
    let (store, _indexes, writer) = sandbox_pod_view::seeded_sandbox_pod_cache(pods.to_vec());
    (store, writer)
}

use InitialPodCacheState::{ExpectedPresent, IgnoredPresent, Uncached};

async fn wait_any_uid(
    store: &Store<SandboxPodView>,
    events: &PodEvents,
    name: &str,
    deadline: Instant,
    initial: InitialPodCacheState,
) -> ReflectorAbsence {
    wait_for_pod_absence(store, TEST_NS, events, name, None, &[], deadline, initial).await
}

#[tokio::test(start_paused = true)]
async fn wait_for_pod_absence_pending_when_pod_never_cached() {
    // A pod that is never seen present (cold cache / watch restart) must
    // NOT be reported as a confirmed deletion — a bare cache miss is not
    // proof of deletion and could retire an execution whose pod still
    // exists as `Terminating`.
    let (store, _writer) = pod_store_with(&[]);
    let (events, _tx) = PodEvents::new();
    let deadline = Instant::now() + Duration::from_millis(150);
    assert_eq!(
        wait_any_uid(&store, &events, "pod-a", deadline, Uncached).await,
        ReflectorAbsence::Pending
    );
    assert!(Instant::now() >= deadline);
}

#[tokio::test(start_paused = true)]
async fn wait_for_pod_absence_confirms_fast_delete_when_present_before_delete() {
    // Fast-delete race: the pod was cached before the DELETE, but the
    // reflector removed it before the wait started, so the store is already
    // absent on entry. Seeded with ExpectedPresent, that absence is a real
    // present->absent transition and must confirm immediately rather than
    // burning the full budget.
    let (store, _writer) = pod_store_with(&[]);
    let (events, _tx) = PodEvents::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    assert_eq!(
        wait_any_uid(&store, &events, "pod-a", deadline, ExpectedPresent).await,
        ReflectorAbsence::Absent
    );
    assert!(Instant::now() < deadline);
}

#[tokio::test(start_paused = true)]
async fn wait_for_pod_absence_pending_when_only_matching_signal_and_store_absent() {
    // A name-matching event with the store still absent must NOT confirm:
    // `PodEventSignal::Pod` carries no `Apply`-vs-`Delete` kind, so a matching
    // name + absent store isn't proof this wait observed a delete. Without a
    // present-then-absent transition the wait stays Pending and the caller
    // falls back to an authoritative GET.
    let (store, _writer) = pod_store_with(&[]);
    let (events, publisher) = PodEvents::new();
    let deadline = Instant::now() + Duration::from_millis(150);

    let waiter = wait_any_uid(&store, &events, "pod-a", deadline, Uncached);
    let driver = async {
        tokio::task::yield_now().await;
        publisher.record_watcher_event(&watcher::Event::Apply(pod_named("pod-a").into()));
    };
    let (absence, ()) = tokio::join!(waiter, driver);
    assert_eq!(absence, ReflectorAbsence::Pending);
    assert!(Instant::now() >= deadline);
}

#[tokio::test(start_paused = true)]
async fn wait_for_pod_absence_confirms_when_pod_appears_then_is_deleted() {
    use kube::runtime::watcher::Event;
    // Cold cache on entry, but the reflector catches up: the pod first
    // appears in the store and is then deleted. That present->absent
    // transition is a real observed delete, so this confirms.
    let pod = pod_named("pod-a");
    let (store, mut writer) = pod_store_with(&[]);
    let (events, publisher) = PodEvents::new();
    let deadline = Instant::now() + Duration::from_secs(5);

    let waiter = wait_any_uid(&store, &events, "pod-a", deadline, Uncached);
    let driver = async {
        tokio::task::yield_now().await;
        let applied = Event::Apply(pod.clone().into());
        writer.apply_watcher_event(&applied);
        publisher.record_watcher_event(&applied);
        tokio::task::yield_now().await;
        let deleted = Event::Delete(pod.clone().into());
        writer.apply_watcher_event(&deleted);
        publisher.record_watcher_event(&deleted);
    };
    let (absence, ()) = tokio::join!(waiter, driver);
    assert_eq!(absence, ReflectorAbsence::Absent);
    assert!(Instant::now() < deadline);
}

#[tokio::test(start_paused = true)]
async fn wait_for_pod_absence_confirms_on_delete_signal() {
    use kube::runtime::watcher::Event;
    let pod = pod_named("pod-a");
    let (store, mut writer) = pod_store_with(std::slice::from_ref(&pod));
    let (events, publisher) = PodEvents::new();
    let deadline = Instant::now() + Duration::from_secs(5);

    let waiter = wait_any_uid(&store, &events, "pod-a", deadline, ExpectedPresent);
    let driver = async {
        // Let the waiter take its first (present) store check and subscribe.
        tokio::task::yield_now().await;
        // Mirror the reflector ordering: store updated, then signal fired.
        let deleted = Event::Delete(pod.clone().into());
        writer.apply_watcher_event(&deleted);
        publisher.record_watcher_event(&deleted);
    };
    let (absence, ()) = tokio::join!(waiter, driver);
    assert_eq!(absence, ReflectorAbsence::Absent);
    assert!(
        Instant::now() < deadline,
        "delete signal must wake wait_for_pod_absence before deadline"
    );
}

#[tokio::test(start_paused = true)]
async fn wait_for_pod_absence_confirms_on_unrelated_event_after_store_drop() {
    use kube::runtime::watcher::Event;
    // Regression: the absence wait must re-check the store on ANY wakeup,
    // not only on its own pod name — if the target pod's delete signal was
    // dropped on `Lagged`, a subsequent event for an unrelated pod
    // (here `pod-b`) must still wake the waiter to observe the drop.
    let pod = pod_named("pod-a");
    let (store, mut writer) = pod_store_with(std::slice::from_ref(&pod));
    let (events, publisher) = PodEvents::new();
    let deadline = Instant::now() + Duration::from_secs(5);

    let waiter = wait_any_uid(&store, &events, "pod-a", deadline, ExpectedPresent);
    let driver = async {
        tokio::task::yield_now().await;
        // pod-a's delete lands in the store but its signal never arrives;
        // only an unrelated pod-b event fires.
        writer.apply_watcher_event(&Event::Delete(pod.clone().into()));
        publisher.record_watcher_event(&Event::Apply(pod_named("pod-b").into()));
    };
    let (absence, ()) = tokio::join!(waiter, driver);
    assert_eq!(absence, ReflectorAbsence::Absent);
    assert!(
        Instant::now() < deadline,
        "unrelated pod wakeup must confirm store drop before deadline"
    );
}

#[tokio::test(start_paused = true)]
async fn wait_for_pod_absence_ignores_stale_predecessor_uid_until_expected_pod_deletes() {
    use kube::runtime::watcher::Event;
    let mut stale = pod_named("pod-a");
    stale.metadata.uid = Some("stale-uid-0".to_string());
    let mut target = pod_named("pod-a");
    target.metadata.uid = Some("target-uid-1".to_string());

    let (store, mut writer) = pod_store_with(std::slice::from_ref(&stale));
    let (events, publisher) = PodEvents::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    let ignored = vec!["stale-uid-0".to_string()];
    let mut emit = |ev: Event<SandboxPodView>| {
        writer.apply_watcher_event(&ev);
        publisher.record_watcher_event(&ev);
    };

    let empty: &[String] = &[];
    let wait = |skip_stale: bool, init| {
        wait_for_pod_absence(
            &store,
            TEST_NS,
            &events,
            "pod-a",
            Some("target-uid-1"),
            if skip_stale { &ignored } else { empty },
            deadline,
            init,
        )
    };

    assert_eq!(
        wait(false, Uncached).await,
        ReflectorAbsence::ReplacedUid("stale-uid-0".to_string()),
    );
    assert!(Instant::now() < deadline);

    let clear_waiter = wait(true, IgnoredPresent);
    tokio::pin!(clear_waiter);
    poll_once_pending(clear_waiter.as_mut()).await;
    emit(Event::Delete(stale.clone().into()));
    assert_eq!(clear_waiter.await, ReflectorAbsence::IgnoredCleared);
    assert!(Instant::now() < deadline);

    let delete_waiter = wait(true, Uncached);
    tokio::pin!(delete_waiter);
    poll_once_pending(delete_waiter.as_mut()).await;
    emit(Event::Apply(target.clone().into()));
    poll_once_pending(delete_waiter.as_mut()).await;
    emit(Event::Delete(target.clone().into()));
    assert_eq!(delete_waiter.await, ReflectorAbsence::Absent);
    assert!(Instant::now() < deadline);

    emit(Event::Apply(stale.into()));
    let ignored_present_waiter = wait(true, IgnoredPresent);
    tokio::pin!(ignored_present_waiter);
    poll_once_pending(ignored_present_waiter.as_mut()).await;
    emit(Event::Apply(target.clone().into()));
    poll_once_pending(ignored_present_waiter.as_mut()).await;
    assert_eq!(events.queued_events(), 0);
    emit(Event::Delete(target.into()));
    assert_eq!(ignored_present_waiter.await, ReflectorAbsence::Absent);
    assert!(Instant::now() < deadline);
}

#[tokio::test(start_paused = true)]
async fn wait_for_pod_absence_pending_when_still_present_at_deadline() {
    let pod = pod_named("pod-a");
    let (store, _writer) = pod_store_with(&[pod]);
    let (events, _tx) = PodEvents::new();
    let deadline = Instant::now() + Duration::from_millis(150);
    assert_eq!(
        wait_any_uid(&store, &events, "pod-a", deadline, ExpectedPresent,).await,
        ReflectorAbsence::Pending
    );
    assert!(Instant::now() >= deadline);
}

#[test]
fn reflector_ready_starts_false_and_flips_once() {
    let ready = ReflectorReady::new();
    let cloned = ready.clone();
    assert!(!ready.is_ready());
    assert!(!cloned.is_ready());

    ready.mark_ready();
    assert!(ready.is_ready());
    assert!(cloned.is_ready());

    // Idempotent.
    ready.mark_ready();
    assert!(cloned.is_ready());
}

#[tokio::test]
async fn reflector_ready_wakes_all_waiters() {
    let ready = ReflectorReady::new();
    let first = tokio::spawn({
        let ready = ready.clone();
        async move { ready.wait_until_ready().await }
    });
    let second = tokio::spawn({
        let ready = ready.clone();
        async move { ready.wait_until_ready().await }
    });
    tokio::task::yield_now().await;

    ready.mark_ready();

    tokio::time::timeout(Duration::from_secs(1), async {
        first
            .await
            .expect("first readiness waiter should finish")
            .expect("first readiness waiter should observe ready");
        second
            .await
            .expect("second readiness waiter should finish")
            .expect("second readiness waiter should observe ready");
    })
    .await
    .expect("all readiness waiters should be notified");
}

#[tokio::test]
async fn reflector_ready_wait_after_mark_returns_immediately() {
    let ready = ReflectorReady::new();
    ready.mark_ready();

    tokio::time::timeout(Duration::from_secs(1), ready.wait_until_ready())
        .await
        .expect("an already-ready reflector should not block")
        .expect("an already-ready reflector should return ready");
}

#[tokio::test]
async fn reflector_ready_retains_writer_failure_for_current_and_late_waiters() {
    let ready = ReflectorReady::new();
    let waiting = tokio::spawn({
        let ready = ready.clone();
        async move { ready.wait_until_ready().await }
    });
    tokio::task::yield_now().await;

    ready.mark_writer_dropped();
    ready.mark_ready();

    assert_eq!(
        waiting.await.expect("readiness waiter should finish"),
        Err(ReflectorReadyError::WriterDropped)
    );
    assert_eq!(
        ready.wait_until_ready().await,
        Err(ReflectorReadyError::WriterDropped)
    );
    assert!(!ready.is_ready());
}
