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

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn bounded_pod_watch_stream_bounds_list_and_watch_open_and_gates_init_done() {
    use crate::test_fixtures::{KubeReply, kube_status, scripted_kube_client};
    use axum::http::StatusCode;
    use std::sync::Mutex;

    let empty_list = serde_json::json!({
        "apiVersion": "v1",
        "kind": "PodList",
        "metadata": { "resourceVersion": "42" },
        "items": []
    });

    enum FaultCase {
        HungList,
        HungListBody,
        HungWatchOpen,
        WatchOpenServerError,
    }

    for (name, case, expected_elapsed, expected_requests) in [
        ("hung_list", FaultCase::HungList, POD_LIST_TIMEOUT, 1),
        (
            "hung_list_body",
            FaultCase::HungListBody,
            POD_LIST_TIMEOUT,
            1,
        ),
        (
            "hung_watch_open",
            FaultCase::HungWatchOpen,
            POD_WATCH_OPEN_TIMEOUT,
            2,
        ),
        (
            "watch_open_500",
            FaultCase::WatchOpenServerError,
            Duration::ZERO,
            2,
        ),
    ] {
        let (_stalled_body_tx, stalled_body_rx) = tokio::sync::mpsc::unbounded_channel();
        let stalled_body_rx = Mutex::new(Some(stalled_body_rx));
        let list_json = empty_list.clone();
        let (client, log) = scripted_kube_client(move |req| {
            let is_watch = req
                .query
                .as_deref()
                .is_some_and(|q| q.split('&').any(|pair| pair == "watch=true"));
            match (&case, is_watch) {
                (FaultCase::HungList, false) | (FaultCase::HungWatchOpen, true) => KubeReply::Hang,
                (FaultCase::HungListBody, false) => KubeReply::WatchStream(
                    stalled_body_rx
                        .lock()
                        .unwrap()
                        .take()
                        .expect("single stalled list body expected"),
                ),
                (FaultCase::WatchOpenServerError, true) => {
                    kube_status(StatusCode::INTERNAL_SERVER_ERROR, "InternalError")
                }
                _ => KubeReply::Json(StatusCode::OK, list_json.clone()),
            }
        });
        let mut bounded = bounded_pod_watch_stream(client, TEST_NS);
        assert!(
            matches!(bounded.next().await, Some(Ok(watcher::Event::Init))),
            "{name}: expected Event::Init before fault"
        );
        let t0 = Instant::now();
        let outcome = bounded.next().await;
        match name {
            "hung_list" | "hung_list_body" => assert!(
                matches!(outcome, Some(Err(watcher::Error::InitialListFailed(_)))),
                "{name}: expected InitialListFailed, got {outcome:?}"
            ),
            _ => assert!(
                matches!(outcome, Some(Err(watcher::Error::WatchStartFailed(_)))),
                "{name}: expected WatchStartFailed (and no premature InitDone), got {outcome:?}"
            ),
        }
        assert_eq!(
            t0.elapsed(),
            expected_elapsed,
            "{name}: unexpected elapsed time"
        );
        assert_eq!(
            log.lock().unwrap().len(),
            expected_requests,
            "{name}: unexpected request count"
        );
    }

    // Empty-body 503 on watch open fails immediately as WatchStartFailed instead
    // of spinning in kube-runtime's State::InitListed; stalled-body 503 times out
    // at POD_WATCH_OPEN_TIMEOUT.
    for (name, stall_body, expected_elapsed) in [
        ("empty_503_watch_open", false, Duration::ZERO),
        ("stalled_503_watch_open", true, POD_WATCH_OPEN_TIMEOUT),
    ] {
        let list_bytes = serde_json::to_vec(&empty_list).unwrap();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_cl = Arc::clone(&calls);
        let svc = tower::service_fn(move |req: axum::http::Request<kube::client::Body>| {
            let is_watch = req
                .uri()
                .query()
                .is_some_and(|q| q.split('&').any(|pair| pair == "watch=true"));
            calls_cl.fetch_add(1, Ordering::AcqRel);
            let list_bytes = list_bytes.clone();
            async move {
                let resp = if !is_watch {
                    axum::http::Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json")
                        .body(axum::body::Body::from(list_bytes))
                        .unwrap()
                } else if stall_body {
                    axum::http::Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(axum::body::Body::from_stream(
                            futures_util::stream::pending::<Result<Vec<u8>, std::io::Error>>(),
                        ))
                        .unwrap()
                } else {
                    axum::http::Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(axum::body::Body::empty())
                        .unwrap()
                };
                Ok::<_, std::convert::Infallible>(resp)
            }
        });
        let mut bounded = bounded_pod_watch_stream(Client::new(svc, TEST_NS), TEST_NS);
        assert!(matches!(
            bounded.next().await,
            Some(Ok(watcher::Event::Init))
        ));
        let t0 = Instant::now();
        let outcome = bounded.next().await;
        assert!(
            matches!(outcome, Some(Err(watcher::Error::WatchStartFailed(_)))),
            "{name}: expected WatchStartFailed, got {outcome:?}"
        );
        assert_eq!(t0.elapsed(), expected_elapsed, "{name}: unexpected elapsed");
        assert_eq!(
            calls.load(Ordering::Acquire),
            2,
            "{name}: expected LIST + 1 watch"
        );
    }

    // Healthy LIST + 200 OK idle watch stream releases InitDone immediately on headers.
    let (watch_tx, watch_rx) = tokio::sync::mpsc::unbounded_channel();
    let watch_rx = Mutex::new(Some(watch_rx));
    let list_json = empty_list.clone();
    let (client, _log) = scripted_kube_client(move |req| {
        let is_watch = req
            .query
            .as_deref()
            .is_some_and(|q| q.split('&').any(|pair| pair == "watch=true"));
        if is_watch {
            KubeReply::WatchStream(
                watch_rx
                    .lock()
                    .unwrap()
                    .take()
                    .expect("single watch open expected"),
            )
        } else {
            KubeReply::Json(StatusCode::OK, list_json.clone())
        }
    });
    let mut bounded = bounded_pod_watch_stream(client, TEST_NS);
    assert!(matches!(
        bounded.next().await,
        Some(Ok(watcher::Event::Init))
    ));
    let t0 = Instant::now();
    assert!(matches!(
        bounded.next().await,
        Some(Ok(watcher::Event::InitDone))
    ));
    assert_eq!(t0.elapsed(), Duration::ZERO);
    watch_tx
        .send(serde_json::json!({
            "type": "ADDED",
            "object": {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {
                    "name": "pod-after-open",
                    "namespace": TEST_NS,
                    "resourceVersion": "43"
                }
            }
        }))
        .unwrap();
    match bounded.next().await {
        Some(Ok(watcher::Event::Apply(pod))) => assert_eq!(pod.name(), "pod-after-open"),
        other => panic!("expected Apply(pod-after-open), got {other:?}"),
    }
    drop(watch_tx);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn relisting_pod_stream_relists_on_fault_or_eof_and_preserves_backoff_across_slow_lists() {
    use futures_util::stream;
    use kube::runtime::watcher::Event;
    use std::sync::atomic::AtomicUsize;
    use std::task::Poll;

    let ev = sandbox_pod_view::sandbox_pod_view_event;
    let watch_err = || watcher::Error::WatchFailed(kube::Error::LinesCodecMaxLineLengthExceeded);

    // Fault on stream 0 marks watch unhealthy immediately before backoff sleep,
    // then stream 1 starts fresh and must complete a full relist before healthy again.
    let (store, indexes, writer) = sandbox_pod_view::sandbox_pod_cache();
    let client_live = indexes.client_pods;
    let (events, publisher) = PodEvents::new();
    let mut rx = events.subscribe();
    let builds = Arc::new(AtomicUsize::new(0));
    let mid_untrusted = Arc::new(AtomicBool::new(false));
    let gen_before_err = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let err_at = Arc::new(std::sync::Mutex::new(None::<Instant>));
    let (builds_cl, mid_cl, live_cl, gen_cl, err_at_cl) = (
        Arc::clone(&builds),
        Arc::clone(&mid_untrusted),
        client_live.clone(),
        Arc::clone(&gen_before_err),
        Arc::clone(&err_at),
    );
    let sp = move |n| ev(Event::InitApply(slot_pod(n, "node-a", 1)));
    let relisting = relisting_pod_stream_with(move || {
        let idx = builds_cl.fetch_add(1, Ordering::AcqRel);
        let (live, mid, gen_slot, err_at) = (
            live_cl.clone(),
            Arc::clone(&mid_cl),
            Arc::clone(&gen_cl),
            Arc::clone(&err_at_cl),
        );
        let mut step = 0usize;
        stream::poll_fn(move |_cx| {
            let cur = step;
            step += 1;
            match (idx, cur) {
                (0, 0) => Poll::Ready(Some(Ok(ev(Event::Init)))),
                (0, 1) => Poll::Ready(Some(Ok(sp("stale-before-err")))),
                (0, 2) => Poll::Ready(Some(Ok(ev(Event::InitDone)))),
                (0, 3) => {
                    let g = live
                        .healthy_watch_generation(true)
                        .expect("watch must be healthy after initial InitDone");
                    gen_slot.store(g, Ordering::Release);
                    *err_at.lock().unwrap() = Some(Instant::now());
                    Poll::Ready(Some(Err(watch_err())))
                }
                (1, 0) => {
                    assert_eq!(live.healthy_watch_generation(true), None);
                    mid.store(true, Ordering::Release);
                    Poll::Ready(Some(Ok(ev(Event::Init))))
                }
                (1, 1) => Poll::Ready(Some(Ok(sp("fresh-after-relist")))),
                (1, 2) => Poll::Ready(Some(Ok(ev(Event::InitDone)))),
                _ => Poll::Pending,
            }
        })
        .boxed()
    });

    let ready = ReflectorReady::new();
    let ready_cl = ready.clone();
    let shutdown = CancellationToken::new();
    let driver = tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            reflect_sandbox_pods(
                relisting, None, writer, &ready_cl, publisher, TEST_NS, shutdown,
            )
            .await;
        }
    });
    assert_eq!(rx.recv().await.unwrap(), PodEventSignal::Relisted);
    assert_eq!(rx.recv().await.unwrap(), PodEventSignal::CacheDegraded);
    assert_eq!(
        Instant::now(),
        err_at.lock().unwrap().expect("error timestamp recorded"),
        "CacheDegraded must arrive before backoff sleep advances the paused clock"
    );
    assert_eq!(rx.recv().await.unwrap(), PodEventSignal::Relisted);
    assert!(ready.is_ready() && mid_untrusted.load(Ordering::Acquire));
    assert_eq!(builds.load(Ordering::Acquire), 2);
    assert_ne!(
        gen_before_err.load(Ordering::Acquire),
        client_live.healthy_watch_generation(true).unwrap()
    );
    assert_eq!(
        store.state().iter().map(|p| p.name()).collect::<Vec<_>>(),
        ["fresh-after-relist"]
    );
    driver.abort();
    let _ = driver.await;

    // WatchTerminationGuard flips watch health to degraded on task abort even
    // after ReflectorReady latched Ready.
    assert_eq!(client_live.healthy_watch_generation(true), None);
    assert!(client_live.is_watch_failing());
    assert_eq!(rx.try_recv().unwrap(), PodEventSignal::CacheDegraded);

    // Slow 121s LIST + immediate WATCH error retains exponential backoff across 755s.
    let flap_n = Arc::new(AtomicUsize::new(0));
    let flap_cl = Arc::clone(&flap_n);
    let mut flapping = relisting_pod_stream_with(move || {
        flap_cl.fetch_add(1, Ordering::AcqRel);
        futures_util::stream::once(async move {
            tokio::time::sleep(Duration::from_secs(121)).await;
            Ok(ev(Event::Init))
        })
        .chain(stream::iter([Ok(ev(Event::InitDone)), Err(watch_err())]))
        .boxed()
    });
    let drained = tokio::time::timeout(Duration::from_secs(755), async {
        while flapping.next().await.is_some() {}
    })
    .await;
    assert!(drained.is_err());
    assert_eq!(flap_n.load(Ordering::Acquire), 6);

    // Unexpected None from inner watch stream immediately flips watch_failing before backoff sleep.
    let (_eof_store, eof_idx, eof_writer) = sandbox_pod_view::sandbox_pod_cache();
    let (eof_events, eof_pub) = PodEvents::new();
    let mut eof_rx = eof_events.subscribe();
    let eof_n = Arc::new(AtomicUsize::new(0));
    let eof_at = Arc::new(std::sync::Mutex::new(None::<Instant>));
    let eof_at_cl = Arc::clone(&eof_at);
    let eof_stream = relisting_pod_stream_with(move || {
        if eof_n.fetch_add(1, Ordering::AcqRel) == 0 {
            let eof_at = Arc::clone(&eof_at_cl);
            let mut step = 0usize;
            stream::poll_fn(move |_cx| {
                let cur = step;
                step += 1;
                match cur {
                    0 => Poll::Ready(Some(Ok(ev(Event::Init)))),
                    1 => Poll::Ready(Some(Ok(ev(Event::InitDone)))),
                    _ => {
                        *eof_at.lock().unwrap() = Some(Instant::now());
                        Poll::Ready(None)
                    }
                }
            })
            .boxed()
        } else {
            stream::pending().boxed()
        }
    });
    let eof_ready = ReflectorReady::new();
    let eof_shutdown = CancellationToken::new();
    let eof_driver = tokio::spawn({
        let eof_ready = eof_ready.clone();
        let eof_shutdown = eof_shutdown.clone();
        async move {
            reflect_sandbox_pods(
                eof_stream,
                None,
                eof_writer,
                &eof_ready,
                eof_pub,
                TEST_NS,
                eof_shutdown,
            )
            .await;
        }
    });
    assert_eq!(eof_rx.recv().await.unwrap(), PodEventSignal::Relisted);
    assert_eq!(eof_rx.recv().await.unwrap(), PodEventSignal::CacheDegraded);
    assert_eq!(
        Instant::now(),
        eof_at.lock().unwrap().expect("eof timestamp recorded"),
        "CacheDegraded on EOF must arrive before backoff sleep advances the paused clock"
    );
    assert_eq!(eof_idx.client_pods.healthy_watch_generation(true), None);
    eof_shutdown.cancel();
    eof_driver.await.unwrap();

    // Scripted HTTP watches: normal renewal after POD_WATCH_SERVER_TIMEOUT stays
    // healthy without a fresh LIST, while repeated early 200-OK EOF watch closes
    // surface CacheDegraded immediately and trigger a fresh LIST + Relisted.
    let (_http_store, http_idx, http_writer) = sandbox_pod_view::sandbox_pod_cache();
    let (http_events, http_pub) = PodEvents::new();
    let mut http_rx = http_events.subscribe();
    let list_calls = Arc::new(AtomicUsize::new(0));
    let watch_calls = Arc::new(AtomicUsize::new(0));
    let list_calls_cl = Arc::clone(&list_calls);
    let watch_calls_cl = Arc::clone(&watch_calls);
    let (renew_tx, renew_rx) = tokio::sync::mpsc::unbounded_channel();
    let renew_rx = Arc::new(std::sync::Mutex::new(Some(renew_rx)));
    let (renew2_tx, renew2_rx) = tokio::sync::mpsc::unbounded_channel();
    let renew2_rx = Arc::new(std::sync::Mutex::new(Some(renew2_rx)));
    let renew_opened = Arc::new(tokio::sync::Notify::new());
    let renew_opened_cl = Arc::clone(&renew_opened);
    let (_hold_tx, hold_rx) = tokio::sync::mpsc::unbounded_channel();
    let hold_rx = Arc::new(std::sync::Mutex::new(Some(hold_rx)));
    let empty_list = serde_json::json!({
        "apiVersion": "v1",
        "kind": "PodList",
        "metadata": { "resourceVersion": "10" },
        "items": [],
    });
    let (http_client, _http_log) = crate::test_fixtures::scripted_kube_client(move |req| {
        let is_watch = req
            .query
            .as_deref()
            .is_some_and(|q| q.split('&').any(|pair| pair == "watch=true"));
        if !is_watch {
            list_calls_cl.fetch_add(1, Ordering::AcqRel);
            return crate::test_fixtures::KubeReply::Json(
                axum::http::StatusCode::OK,
                empty_list.clone(),
            );
        }
        match watch_calls_cl.fetch_add(1, Ordering::AcqRel) {
            // Watch 0 stays open until test advances past POD_WATCH_SERVER_TIMEOUT and drops renew_tx.
            0 => crate::test_fixtures::KubeReply::WatchStream(
                renew_rx.lock().unwrap().take().unwrap(),
            ),
            // Watch 1 is the normal renewal after server timeout; stays open until renew2_tx drops.
            1 => {
                renew_opened_cl.notify_one();
                crate::test_fixtures::KubeReply::WatchStream(
                    renew2_rx.lock().unwrap().take().unwrap(),
                )
            }
            // Watch 2 (early replacement) returns 200 OK + immediate EOF, tripping MAX_RAPID_WATCH_REOPENS.
            2 => crate::test_fixtures::KubeReply::WatchEvents(Vec::new()),
            // Watch 3 (after fresh LIST) stays open.
            _ => crate::test_fixtures::KubeReply::WatchStream(
                hold_rx.lock().unwrap().take().unwrap(),
            ),
        }
    });
    let http_ready = ReflectorReady::new();
    let http_shutdown = CancellationToken::new();
    let http_driver = tokio::spawn({
        let http_ready = http_ready.clone();
        let http_shutdown = http_shutdown.clone();
        async move {
            reflect_sandbox_pods(
                relisting_pod_stream(http_client, TEST_NS.to_owned()),
                None,
                http_writer,
                &http_ready,
                http_pub,
                TEST_NS,
                http_shutdown,
            )
            .await;
        }
    });
    assert_eq!(http_rx.recv().await.unwrap(), PodEventSignal::Relisted);
    assert_eq!(list_calls.load(Ordering::Acquire), 1);

    // Advance past server timeout and close watch 0 cleanly: watch 1 renews without re-listing.
    tokio::time::sleep(POD_WATCH_SERVER_TIMEOUT).await;
    let renew_eof_at = Instant::now();
    drop(renew_tx);
    renew_opened.notified().await;
    assert_eq!(
        Instant::now(),
        renew_eof_at,
        "normal watch EOF must renew immediately without advancing to kube-runtime idle timeout"
    );
    tokio::task::yield_now().await;
    assert_eq!(list_calls.load(Ordering::Acquire), 1);
    http_rx.try_recv().unwrap_err();
    assert!(
        http_idx
            .client_pods
            .healthy_watch_generation(true)
            .is_some()
    );

    // Closing watch 1 immediately followed by an immediate-EOF watch 2 trips rapid-reopen
    // detection, emitting CacheDegraded before backoff and triggering a fresh LIST.
    let renew_close_at = Instant::now();
    drop(renew2_tx);
    assert_eq!(http_rx.recv().await.unwrap(), PodEventSignal::CacheDegraded);
    assert_eq!(
        Instant::now(),
        renew_close_at,
        "repeated early 200-OK watch EOF must emit CacheDegraded before backoff sleep"
    );
    assert_eq!(http_idx.client_pods.healthy_watch_generation(true), None);
    assert_eq!(http_rx.recv().await.unwrap(), PodEventSignal::Relisted);
    assert_eq!(list_calls.load(Ordering::Acquire), 2);
    assert!(
        http_idx
            .client_pods
            .healthy_watch_generation(true)
            .is_some()
    );
    http_shutdown.cancel();
    http_driver.await.unwrap();
}
