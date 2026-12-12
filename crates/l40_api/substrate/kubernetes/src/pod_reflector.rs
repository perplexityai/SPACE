use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use futures_util::{Stream, StreamExt};
use k8s_openapi::api::core::v1::Pod;
use kube::{
    Api, Client,
    api::{ListParams, ObjectList},
    runtime::{
        reflector::{ObjectRef, Store},
        watcher::{self, Config as WatcherConfig},
    },
};
use tokio::{
    sync::{Notify, broadcast, watch},
    time::{Instant, sleep_until, timeout},
};
use tokio_util::sync::{CancellationToken, DropGuard};

use super::{
    sandbox_pod_view::{self, SandboxPodIndexes, SandboxPodView, SandboxPodWriter},
    unscheduled_pods::UNSCHEDULED_POD_RECONFIRM_INTERVAL,
};

const SANDBOX_POD_LABEL_SELECTOR: &str = "space.pplx.net/managed-by=space-api";
const UNSCHEDULED_POD_FIELD_SELECTOR: &str = "spec.nodeName=";
const UNSCHEDULED_RECONFIRM_TIMEOUT: Duration = Duration::from_secs(5);
/// Buffer depth for the per-name event broadcast. Sized well above the steady-
/// state event rate so a slow `wait_for` consumer can absorb a burst before
/// being marked lagged.
const EVENT_CHANNEL_CAPACITY: usize = 1024;

/// Tracks whether a reflector has completed its initial `LIST` and the store is
/// safe to read from cache. Cheap to clone (shared `Arc`).
///
/// The sandbox pod reflector exposes it through HTTP `/readyz`; the Node
/// reflector uses it to distinguish a cold cache from a confidently empty
/// cluster without creating a second waiter on the kube store's one-shot
/// readiness notification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReflectorReadiness {
    Pending,
    Ready,
    WriterDropped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ReflectorReadyError {
    #[error("reflector writer dropped before initial sync")]
    WriterDropped,
}

#[derive(Clone)]
pub struct ReflectorReady {
    state: watch::Sender<ReflectorReadiness>,
    /// Cancels `reflect_sandbox_pods` when the owning substrate and its
    /// readiness clones drop (after HTTP graceful drain in production, and at
    /// the end of each substrate test).
    _watch_guard: Option<Arc<DropGuard>>,
}

impl Default for ReflectorReady {
    fn default() -> Self {
        let (state, _) = watch::channel(ReflectorReadiness::Pending);
        Self {
            state,
            _watch_guard: None,
        }
    }
}

impl ReflectorReady {
    pub fn new() -> Self {
        Self::default()
    }

    fn with_watch_guard(guard: DropGuard) -> (Self, Self) {
        let (state, _) = watch::channel(ReflectorReadiness::Pending);
        let unguarded = Self {
            state: state.clone(),
            _watch_guard: None,
        };
        let guarded = Self {
            state,
            _watch_guard: Some(Arc::new(guard)),
        };
        (guarded, unguarded)
    }

    /// Returns a handle that reports ready immediately. Use this for the
    /// non-Kubernetes substrate (local dev) where there is no reflector to
    /// gate on.
    pub fn always_ready() -> Self {
        let handle = Self::new();
        handle.mark_ready();
        handle
    }

    pub fn mark_ready(&self) {
        self.transition_to(ReflectorReadiness::Ready);
    }

    pub(crate) fn mark_writer_dropped(&self) {
        self.transition_to(ReflectorReadiness::WriterDropped);
    }

    pub fn is_ready(&self) -> bool {
        *self.state.borrow() == ReflectorReadiness::Ready
    }

    pub async fn wait_until_ready(&self) -> Result<(), ReflectorReadyError> {
        let mut state = self.state.subscribe();
        loop {
            match *state.borrow_and_update() {
                ReflectorReadiness::Pending => {}
                ReflectorReadiness::Ready => return Ok(()),
                ReflectorReadiness::WriterDropped => {
                    return Err(ReflectorReadyError::WriterDropped);
                }
            }
            if state.changed().await.is_err() {
                return Err(ReflectorReadyError::WriterDropped);
            }
        }
    }

    fn transition_to(&self, next: ReflectorReadiness) {
        self.state.send_if_modified(|current| {
            if *current != ReflectorReadiness::Pending {
                return false;
            }
            *current = next;
            true
        });
    }
}

/// Signal broadcast by [`PodEventPublisher`] after updating the sandbox-pod
/// reflector store or watch-health state.
#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum PodEventSignal {
    /// A single pod (`Apply` or `Delete`) was updated in `Store<SandboxPodView>`.
    Pod(String),
    /// `watcher::Event::InitDone` swapped a rebuilt list buffer into
    /// `Store<SandboxPodView>`, so any pod's cached state may have changed.
    Relisted,
    /// The reflector cache entered a degraded window — either the watch stream
    /// failed/ended (`SandboxPodWriter::mark_watch_error`) or a healthy watch
    /// started a re-list rebuild (`watcher::Event::Init`). Reflector-health
    /// consumers must re-check health, while pure store-update waiters
    /// ([`PodEvents::wait_for`]) keep waiting for an actual store update.
    CacheDegraded,
}

/// Write handle pairing the `PodEvents` broadcast channel with the sandbox-pod
/// reflector loop, so tests and [`reflect_sandbox_pods`] drive identical
/// store-delivery and watch-error signals while watch health lives on
/// [`super::client_live_pods::ClientLivePods`].
pub(super) struct PodEventPublisher {
    tx: broadcast::Sender<PodEventSignal>,
    healthy: std::sync::atomic::AtomicBool,
}

impl PodEventPublisher {
    /// Record a watcher event after `SandboxPodWriter::apply_watcher_event` has
    /// updated the readable store. Cold-start `Init` and `InitApply` write only
    /// into `kube-runtime`'s private rebuild buffer, so neither wakes store
    /// readers; a relist `Init` after the watch was healthy broadcasts
    /// [`PodEventSignal::CacheDegraded`] so readiness consumers switch to degraded
    /// fallback immediately; `InitDone` broadcasts [`PodEventSignal::Relisted`]
    /// once the rebuilt buffer is swapped in.
    pub(super) fn record_watcher_event(&self, event: &watcher::Event<SandboxPodView>) {
        use std::sync::atomic::Ordering;
        match event {
            watcher::Event::Apply(pod) | watcher::Event::Delete(pod) => {
                self.healthy.store(true, Ordering::Release);
                drop(self.tx.send(PodEventSignal::Pod(pod.name().to_string())));
            }
            watcher::Event::InitDone => {
                self.healthy.store(true, Ordering::Release);
                drop(self.tx.send(PodEventSignal::Relisted));
            }
            watcher::Event::Init => {
                if self.healthy.swap(false, Ordering::AcqRel) {
                    drop(self.tx.send(PodEventSignal::CacheDegraded));
                }
            }
            watcher::Event::InitApply(_) => {}
        }
    }

    /// Broadcast [`PodEventSignal::CacheDegraded`] after
    /// `SandboxPodWriter::mark_watch_error` so reflector-health consumers
    /// re-evaluate health without waiting for a timer.
    pub(super) fn record_watch_error(&self) {
        self.healthy
            .store(false, std::sync::atomic::Ordering::Release);
        drop(self.tx.send(PodEventSignal::CacheDegraded));
    }

    #[cfg(test)]
    pub(super) fn receiver_count(&self) -> usize {
        self.tx.receiver_count()
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.tx.is_empty()
    }
}

trait PodEventSink {
    fn record_watcher_event(&self, event: &watcher::Event<SandboxPodView>);
    fn record_watch_error(&self);
}

impl PodEventSink for PodEventPublisher {
    fn record_watcher_event(&self, event: &watcher::Event<SandboxPodView>) {
        Self::record_watcher_event(self, event);
    }

    fn record_watch_error(&self) {
        Self::record_watch_error(self);
    }
}

/// Per-pod-name event signaller backed by a `broadcast` channel populated by
/// the sandbox-pod reflector watch loop. Watch health lives on
/// [`super::client_live_pods::ClientLivePods`]; this channel lets
/// `read_sandbox_pod`, delete confirmation, and pre-IP create readiness wake on
/// the shared reflector stream (including [`PodEventSignal::Relisted`] and
/// [`PodEventSignal::CacheDegraded`]) instead of opening per-pod watches or
/// polling `GET /pods` directly.
#[derive(Clone)]
pub struct PodEvents {
    tx: broadcast::WeakSender<PodEventSignal>,
    #[cfg(test)]
    subscribed: std::sync::Arc<tokio::sync::Notify>,
}

impl PodEvents {
    pub(super) fn new() -> (Self, PodEventPublisher) {
        let (tx, _) = broadcast::channel(EVENT_CHANNEL_CAPACITY);
        (
            Self {
                tx: tx.downgrade(),
                #[cfg(test)]
                subscribed: std::sync::Arc::new(tokio::sync::Notify::new()),
            },
            PodEventPublisher {
                tx,
                healthy: std::sync::atomic::AtomicBool::new(false),
            },
        )
    }

    pub(super) fn is_closed(&self) -> bool {
        self.tx.upgrade().is_none()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn for_test() -> Self {
        Self::new().0
    }

    #[cfg(test)]
    pub(super) fn for_test_with_sender() -> (
        Self,
        broadcast::Sender<PodEventSignal>,
        std::sync::Arc<tokio::sync::Notify>,
    ) {
        let (events, publisher) = Self::new();
        let subscribed = std::sync::Arc::clone(&events.subscribed);
        (events, publisher.tx, subscribed)
    }

    /// Subscribe to the raw event stream. Used by waiters that must re-check
    /// their own store or health condition on *every* wakeup — including
    /// `Lagged`, [`PodEventSignal::Relisted`], and
    /// [`PodEventSignal::CacheDegraded`] — rather than waiting for a specific pod
    /// name alone. An absence waiter can't use [`PodEvents::wait_for`] because
    /// that swallows `Lagged` and keeps blocking: if the target pod's delete
    /// signal was one of the dropped messages there may be no later event for
    /// it, stranding the wait even though the store already removed the pod.
    pub(super) fn subscribe(&self) -> broadcast::Receiver<PodEventSignal> {
        let rx = self
            .tx
            .upgrade()
            .map_or_else(|| broadcast::channel(1).1, |tx| tx.subscribe());
        #[cfg(test)]
        self.subscribed.notify_waiters();
        rx
    }

    #[cfg(test)]
    pub(crate) fn queued_events(&self) -> usize {
        self.tx.upgrade().map_or(0, |tx| tx.len())
    }

    /// Wait up to `budget` for a reflector store update referencing `pod_name`
    /// ([`PodEventSignal::Pod`]) or a whole-store relist swap
    /// ([`PodEventSignal::Relisted`]). [`PodEventSignal::CacheDegraded`] is
    /// ignored here because it does not publish a new store snapshot, and an
    /// early `true` return on watch error would collapse callers' wait budgets
    /// into immediate `GET` fallbacks during transient reconnects.
    ///
    /// Returns `true` if a matching pod update or relist swap arrived within
    /// the budget. `Lagged` (consumer fell behind, broadcast dropped messages)
    /// is *not* treated as a hit: under burst the broadcast carries every
    /// sandbox-pod event and lag on unrelated pods would otherwise collapse
    /// the wait and force a `GET` fallback, recreating the APF spike this
    /// path is meant to absorb. On `Lagged` we simply keep waiting; the
    /// reflector store is updated by the same task that broadcasts, so
    /// callers should still re-check the cache after this returns regardless
    /// of the boolean result, in case the store caught up while the broadcast
    /// receiver was lagging.
    pub async fn wait_for(&self, pod_name: &str, budget: Duration) -> bool {
        let Some(tx) = self.tx.upgrade() else {
            return false;
        };
        let mut rx = tx.subscribe();
        drop(tx);
        let deadline = Instant::now() + budget;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            match timeout(remaining, rx.recv()).await {
                Ok(Ok(PodEventSignal::Relisted)) => return true,
                Ok(Ok(PodEventSignal::Pod(name))) if name == pod_name => return true,
                Ok(Ok(PodEventSignal::Pod(_) | PodEventSignal::CacheDegraded)) => continue,
                Ok(Err(broadcast::error::RecvError::Lagged(skipped))) => {
                    tracing::warn!(
                        pod_name,
                        skipped,
                        "sandbox pod reflector event broadcast lagged; continuing wait"
                    );
                    continue;
                }
                Ok(Err(broadcast::error::RecvError::Closed)) => return false,
                Err(_) => return false,
            }
        }
    }
}

/// Cache observation captured by the caller immediately before issuing or
/// confirming a `DELETE`.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) enum InitialPodCacheState {
    /// Neither the target pod nor a known stale predecessor was cached before
    /// entering [`wait_for_pod_absence`].
    Uncached,
    /// The target pod itself was cached before the `DELETE`, so an already-empty
    /// store on entry proves the reflector processed its deletion.
    ExpectedPresent,
    /// A disambiguated stale predecessor UID was cached before entering the
    /// wait, so an empty store means the predecessor was cleared (potentially
    /// in the same burst as `Apply(expected)` + `Delete(expected)`).
    IgnoredPresent,
}

/// Outcome of waiting for a sandbox pod to disappear from the reflector store.
#[derive(Debug, Clone, Eq, PartialEq)]
pub(super) enum ReflectorAbsence {
    /// The reflector store observed a present-then-absent transition for the
    /// target pod, with no apiserver `GET`.
    Absent,
    /// The reflector store holds a pod at `(namespace, pod_name)` whose UID
    /// differs from `expected_pod_uid` and isn't in `ignored_uids`. That may be
    /// either a newer replacement pod (after Kubernetes deleted the expected
    /// UID) or a stale cached predecessor when the reflector lags; the caller
    /// disambiguates via `GET` and can add a stale predecessor UID to
    /// `ignored_uids` to keep watching without burning the full delete budget.
    ReplacedUid(String),
    /// An ignored predecessor UID was removed from `(namespace, pod_name)`
    /// without `expected_pod_uid` being observed in an intermediate snapshot
    /// (either only `Delete(predecessor)` landed so far, or `Apply(expected)` +
    /// `Delete(expected)` landed in the same burst). The caller disambiguates
    /// via `GET` and resumes with [`InitialPodCacheState::Uncached`] if the
    /// expected pod is still terminating.
    IgnoredCleared,
    /// The wait budget elapsed with the pod still present (or never observed)
    /// in the store. The caller should fall back to a single direct apiserver
    /// `GET` to decide (reflector lag or watch failure).
    Pending,
}

/// Wait up to `deadline` for `pod_name` to disappear from the reflector
/// `Store<SandboxPodView>`, driven by the `PodEvents` delete signal rather than a
/// fixed-interval apiserver poll. This opens no new watch; it rides the shared
/// reflector.
///
/// Only a **present-then-absent transition** in the store counts as proof the
/// reflector observed the delete: kube's reflector drops a pod from the store
/// solely when it processes a `Delete` event, or when a re-list no longer
/// lists it (which is itself a delete the watch observed). A pod that is merely
/// *uncached* — never seen present during the wait — is ambiguous: it may be a
/// delete observed in a gap, but it may equally be a cold-cache miss (watch
/// restart / reflector lag) for a pod that still exists as `Terminating`. A
/// bare cache miss is therefore never confirmed; instead the wait runs out the
/// budget (in case the reflector catches up and observes a real transition) and
/// otherwise returns [`ReflectorAbsence::Pending`] for the caller's `GET`. A
/// name-matching [`PodEventSignal::Pod`] event with the store absent is *not* a
/// shortcut either: [`PodEventSignal::Pod`] does not distinguish `Apply` from
/// `Delete` (for example, a notification whose pod was never observed present
/// in `pod_store` by this wait, or a [`PodEventSignal::Relisted`] /
/// [`PodEventSignal::CacheDegraded`] wakeup). Only the `seen_present`-then-absent
/// transition is reliable.
///
/// `initial_state` seeds the initial cache observation: pass
/// [`InitialPodCacheState::ExpectedPresent`] when the caller observed the
/// target pod in the store *before* issuing the `DELETE` (the normal suspend
/// case — the pod is a running execution). This closes the fast-delete race
/// where the reflector removes the pod between the accepted `DELETE` and this
/// call: the store is already absent on entry, but because we know it was
/// genuinely present, that absence is a real present-then-absent transition and
/// confirms immediately instead of waiting out the budget. It is safe because
/// the live store retains its prior contents through a re-list (kube swaps the
/// rebuilt buffer in only at `InitDone`), so a previously-cached pod never
/// reads as transiently absent — only a real delete removes it.
///
/// The wait consumes the full budget up to `deadline` in the unconfirmed case —
/// it does not give up early — so a pod that is still `Terminating` mid-budget
/// but deleted before the deadline is still confirmed, and a cold-cache miss
/// does not collapse to an immediate timeout right after the DELETE.
///
/// Returns [`ReflectorAbsence::Absent`] once a pod that was (or was seeded as)
/// present disappears from the store, [`ReflectorAbsence::ReplacedUid`] when an
/// unignored non-matching UID is cached at `pod_name`,
/// [`ReflectorAbsence::IgnoredCleared`] when an ignored predecessor UID clears
/// without observing `expected_pod_uid` in between, or
/// [`ReflectorAbsence::Pending`] if the budget elapses without confirmation.
#[expect(
    clippy::too_many_arguments,
    reason = "internal helper threads store, event channel, pod identity, ignored predecessor UIDs, and deadline"
)]
pub(super) async fn wait_for_pod_absence(
    pod_store: &Store<SandboxPodView>,
    namespace: &str,
    pod_events: &PodEvents,
    pod_name: &str,
    expected_pod_uid: Option<&str>,
    ignored_uids: &[String],
    deadline: Instant,
    initial_state: InitialPodCacheState,
) -> ReflectorAbsence {
    let key = ObjectRef::<SandboxPodView>::new(pod_name).within(namespace);
    // Subscribe directly rather than via `PodEvents::wait_for`: we re-check the
    // store on *every* wakeup, including `Lagged`, so a delete signal dropped
    // under burst can't strand us for the whole budget while the store has
    // already removed the pod. Any wakeup is a cheap O(1) store re-check.
    let mut rx = pod_events.subscribe();
    let mut seen_present = matches!(initial_state, InitialPodCacheState::ExpectedPresent);
    let mut seen_ignored = matches!(initial_state, InitialPodCacheState::IgnoredPresent);
    loop {
        match pod_store.get(&key) {
            Some(pod)
                if pod
                    .uid()
                    .is_some_and(|cur| ignored_uids.iter().any(|ignored| ignored == cur)) =>
            {
                // Stale cached predecessor already disambiguated by the caller:
                // don't count it as `seen_present` for `expected_pod_uid` and
                // keep waiting for the reflector to catch up.
                seen_ignored = true;
            }
            Some(pod)
                if expected_pod_uid.is_some_and(|uid| pod.uid().is_some_and(|cur| cur != uid)) =>
            {
                return ReflectorAbsence::ReplacedUid(pod.uid().unwrap_or_default().to_owned());
            }
            Some(_) => {
                seen_present = true;
                seen_ignored = false;
            }
            // Present-then-absent: the reflector processed the pod's delete.
            None if seen_present => return ReflectorAbsence::Absent,
            None if seen_ignored => return ReflectorAbsence::IgnoredCleared,
            // Never seen present yet — a bare cache miss is not proof; keep
            // waiting in case the reflector catches up and observes a real one.
            None => {}
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return ReflectorAbsence::Pending;
        }
        match timeout(remaining, rx.recv()).await {
            // Any event (matching pod or not), a lagged burst, or the budget
            // elapsing: loop back and let the store re-check at the top resolve
            // the outcome. We deliberately do NOT shortcut on a name-matching
            // `PodEventSignal::Pod` with the store absent: `Pod` carries no
            // `Apply`-vs-`Delete` kind, and a `Relisted` / `CacheDegraded` wakeup
            // carries no pod identity at all. Only the `seen_present`-then-absent
            // transition checked at the loop top confirms; everything else falls
            // through to the caller's GET.
            Ok(Ok(_)) | Ok(Err(broadcast::error::RecvError::Lagged(_))) | Err(_) => continue,
            Ok(Err(broadcast::error::RecvError::Closed)) => {
                // Reflector task ended; no further events will arrive. Don't
                // busy-loop on the closed receiver and don't give up the budget
                // early — wait it out so a delete completing at the apiserver
                // can still be confirmed by the caller's GET, then stop.
                sleep_until(deadline).await;
                return match pod_store.get(&key) {
                    Some(pod)
                        if pod.uid().is_some_and(|cur| {
                            ignored_uids.iter().any(|ignored| ignored == cur)
                        }) =>
                    {
                        ReflectorAbsence::Pending
                    }
                    Some(pod)
                        if expected_pod_uid
                            .is_some_and(|uid| pod.uid().is_some_and(|cur| cur != uid)) =>
                    {
                        ReflectorAbsence::ReplacedUid(pod.uid().unwrap_or_default().to_owned())
                    }
                    None if seen_present => ReflectorAbsence::Absent,
                    None if seen_ignored => ReflectorAbsence::IgnoredCleared,
                    _ => ReflectorAbsence::Pending,
                };
            }
        }
    }
}

/// Starts a kube reflector that watches sandbox pods in `namespace` and
/// populates a `Store<SandboxPodView>`. Each watcher event is converted to the
/// slim [`SandboxPodView`] before the store sees it, so the cache never holds
/// a full `Pod`. The watcher runs in a detached background task for the
/// lifetime of the process. The returned store is cheap to clone (internally
/// an `Arc`) and is safe to call from any sync context.
///
/// The returned [`SandboxPodIndexes`] are the per-node network-slot index and
/// the per-client live-pod index, written from the same events just before
/// the store.
///
/// The returned `PodEvents` is fed by the same watch stream and lets callers
/// wait for the next add/modify/delete event for a specific pod name.
///
/// The returned `ReflectorReady` is flipped to `true` once the reflector's
/// initial `LIST` populates the store. The HTTP `/readyz` probe gates the
/// Service endpoint on this flag, so kube-apiserver does not see traffic on
/// a freshly-spawned API replica before its cache is warm. Returns
/// immediately — the boot budget is enforced by the Kubernetes startup probe
/// (which restarts the pod after `failureThreshold * periodSeconds`), not by
/// an inline timeout here.
pub fn start(
    client: Client,
    namespace: String,
) -> (
    Store<SandboxPodView>,
    SandboxPodIndexes,
    PodEvents,
    ReflectorReady,
) {
    let reconfirm_pods: Api<Pod> = Api::namespaced(client.clone(), &namespace);
    let (store, indexes, writer) = sandbox_pod_view::sandbox_pod_cache();
    let stream = relisting_pod_stream(client, namespace.clone());
    let (events, publisher) = PodEvents::new();
    let watch_shutdown = CancellationToken::new();
    let (ready, ready_for_task) =
        ReflectorReady::with_watch_guard(watch_shutdown.clone().drop_guard());

    let log_namespace = namespace;
    tokio::spawn(async move {
        reflect_sandbox_pods(
            stream,
            Some(reconfirm_pods),
            writer,
            &ready_for_task,
            publisher,
            &log_namespace,
            watch_shutdown,
        )
        .await;
    });

    (store, indexes, events, ready)
}

type PodWatchStream = futures_util::stream::BoxStream<
    'static,
    Result<watcher::Event<SandboxPodView>, watcher::Error>,
>;

const POD_LIST_TIMEOUT: Duration = Duration::from_secs(60);
const POD_WATCH_OPEN_TIMEOUT: Duration = Duration::from_secs(15);
const POD_WATCH_SERVER_TIMEOUT: Duration = Duration::from_secs(290);
const WATCH_RECOVERY_WINDOW: Duration = Duration::from_secs(120);
const RAPID_WATCH_REOPEN_WINDOW: Duration = Duration::from_secs(5);
const MAX_RAPID_WATCH_REOPENS: u32 = 2;

struct ReflectorBackoff {
    current: Duration,
}

impl ReflectorBackoff {
    const INITIAL: Duration = Duration::from_millis(800);
    const MAX: Duration = Duration::from_secs(30);

    fn new() -> Self {
        Self {
            current: Self::INITIAL,
        }
    }

    fn reset(&mut self) {
        self.current = Self::INITIAL;
    }

    fn next_delay(&mut self) -> Duration {
        let base = self.current;
        self.current = self.current.saturating_mul(2).min(Self::MAX);
        base.mul_f64(0.85 + rand::random::<f64>() * 0.3)
            .min(Self::MAX)
    }
}

struct BoundedPodWatchService {
    client: Client,
    watch_opened: Arc<(AtomicBool, Notify)>,
    rapid_reopens: Arc<std::sync::Mutex<(Option<Instant>, u32)>>,
}

impl tonic::codegen::Service<axum::http::Request<kube::client::Body>> for BoundedPodWatchService {
    type Response = axum::http::Response<kube::client::Body>;
    type Error = kube::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: axum::http::Request<kube::client::Body>) -> Self::Future {
        let client = self.client.clone();
        let opened = Arc::clone(&self.watch_opened);
        let is_watch = req
            .uri()
            .query()
            .is_some_and(|q| q.split('&').any(|pair| pair == "watch=true"));
        if is_watch {
            let rapid_eof = {
                let mut state = self
                    .rapid_reopens
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let now = Instant::now();
                if state.0.is_some_and(|prev| {
                    now.saturating_duration_since(prev) < RAPID_WATCH_REOPEN_WINDOW
                }) {
                    state.1 = state.1.saturating_add(1);
                } else {
                    state.1 = 0;
                }
                state.0 = Some(now);
                state.1 >= MAX_RAPID_WATCH_REOPENS
            };
            if rapid_eof {
                return Box::pin(std::future::ready(Err(kube::Error::Service(Box::new(
                    std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "sandbox pod watch closed repeatedly before renewal window",
                    ),
                )))));
            }
        }
        let budget = if is_watch {
            opened.0.store(false, Ordering::Release);
            POD_WATCH_OPEN_TIMEOUT
        } else {
            POD_LIST_TIMEOUT
        };
        Box::pin(async move {
            let fut = async move {
                let resp = client.send(req).await?;
                if is_watch {
                    if resp.status().is_success() {
                        opened.0.store(true, Ordering::Release);
                        opened.1.notify_waiters();
                        Ok(resp)
                    } else {
                        let code = resp.status();
                        let bytes = resp.into_body().collect_bytes().await?;
                        let status = serde_json::from_slice::<kube::core::Status>(&bytes)
                            .unwrap_or_else(|_| {
                                let msg = String::from_utf8_lossy(&bytes);
                                kube::core::Status::failure(
                                    msg.as_ref(),
                                    code.canonical_reason().unwrap_or("WatchOpenFailed"),
                                )
                                .with_code(code.as_u16())
                            });
                        Err(kube::Error::Api(status.boxed()))
                    }
                } else {
                    let (parts, body) = resp.into_parts();
                    let bytes = body.collect_bytes().await?;
                    Ok(axum::http::Response::from_parts(
                        parts,
                        kube::client::Body::from(bytes),
                    ))
                }
            };
            match timeout(budget, fut).await {
                Ok(result) => result,
                Err(_) => Err(kube::Error::Service(Box::new(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "sandbox pod reflector request timed out",
                )))),
            }
        })
    }
}

/// Paginated `LIST` + bookmarked `WATCH` stream over `kube::runtime::watcher`
/// that bounds `LIST` calls (`60s`) and `WATCH` response-header opens (`15s`),
/// holding `Event::InitDone` until the initial `watch=true` stream responds
/// with `2xx` headers so a half-open watch never marks `healthy_watch_generation`
/// healthy.
fn bounded_pod_watch_stream(client: Client, namespace: &str) -> PodWatchStream {
    let watch_opened = Arc::new((AtomicBool::new(false), Notify::new()));
    let svc = BoundedPodWatchService {
        client,
        watch_opened: Arc::clone(&watch_opened),
        rapid_reopens: Arc::new(std::sync::Mutex::new((None, 0))),
    };
    let pods: Api<Pod> = Api::namespaced(Client::new(svc, namespace), namespace);
    let server_timeout_secs =
        u32::try_from(POD_WATCH_SERVER_TIMEOUT.as_secs()).expect("watch server timeout fits u32");
    let cfg = WatcherConfig::default()
        .labels(SANDBOX_POD_LABEL_SELECTOR)
        .timeout(server_timeout_secs);
    let inner = watcher::watcher(pods, cfg)
        .map(|res| res.map(sandbox_pod_view::sandbox_pod_view_event))
        .boxed();

    futures_util::stream::unfold(
        (inner, watch_opened, None),
        |(mut inner, watch_opened, mut queued)| async move {
            if let Some(ev) = queued.take() {
                return Some((Ok(ev), (inner, watch_opened, None)));
            }
            match inner.next().await {
                Some(Ok(watcher::Event::InitDone)) => {
                    watch_opened.0.store(false, Ordering::Release);
                    let res = loop {
                        let notified = watch_opened.1.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        if watch_opened.0.swap(false, Ordering::AcqRel) {
                            break Some((Ok(watcher::Event::InitDone), None));
                        }
                        tokio::select! {
                            biased;
                            item = inner.next() => break match item {
                                Some(Ok(ev)) => Some((Ok(watcher::Event::InitDone), Some(ev))),
                                Some(Err(err)) => Some((Err(err), None)),
                                None => None,
                            },
                            () = &mut notified => {}
                        }
                    };
                    res.map(|(out, next_q)| (out, (inner, watch_opened, next_q)))
                }
                Some(other) => Some((other, (inner, watch_opened, None))),
                None => None,
            }
        },
    )
    .boxed()
}

/// Wraps [`bounded_pod_watch_stream`] so any watch error or unexpected stream
/// end backs off via [`ReflectorBackoff`] (without wall-clock auto-reset across
/// slow `LIST`s) and starts a fresh paginated `Init` -> `InitApply*` ->
/// `InitDone` re-list before `ClientLivePods::healthy_watch_generation` trusts
/// `pod_store` absence again.
fn relisting_pod_stream(client: Client, namespace: String) -> PodWatchStream {
    relisting_pod_stream_with(move || bounded_pod_watch_stream(client.clone(), &namespace))
}

fn relisting_pod_stream_with<F>(make_stream: F) -> PodWatchStream
where
    F: FnMut() -> PodWatchStream + Send + 'static,
{
    struct RelistingState<F> {
        make_stream: F,
        inner: Option<PodWatchStream>,
        backoff: ReflectorBackoff,
        pending_backoff: Option<Duration>,
        init_done_at: Option<Instant>,
    }

    impl<F> RelistingState<F> {
        fn record_failure(&mut self) {
            self.inner = None;
            if self
                .init_done_at
                .take()
                .is_some_and(|t| t.elapsed() >= WATCH_RECOVERY_WINDOW)
            {
                self.backoff.reset();
            }
            self.pending_backoff = Some(self.backoff.next_delay());
        }
    }

    let init = RelistingState {
        make_stream,
        inner: None,
        backoff: ReflectorBackoff::new(),
        pending_backoff: None,
        init_done_at: None,
    };

    futures_util::stream::unfold(init, |mut state| async move {
        if let Some(delay) = state.pending_backoff.take() {
            tokio::time::sleep(delay).await;
        }
        if state.inner.is_none() {
            state.inner = Some((state.make_stream)());
        }
        let stream = state.inner.as_mut().expect("watcher stream initialized");
        let item = match stream.next().await {
            Some(Ok(event)) => {
                match &event {
                    watcher::Event::Init => state.init_done_at = None,
                    watcher::Event::InitDone => {
                        state.init_done_at = Some(Instant::now());
                    }
                    watcher::Event::Apply(_) | watcher::Event::Delete(_) => {
                        if state
                            .init_done_at
                            .is_some_and(|t| t.elapsed() >= WATCH_RECOVERY_WINDOW)
                        {
                            state.backoff.reset();
                        }
                    }
                    watcher::Event::InitApply(_) => {}
                }
                Ok(event)
            }
            Some(Err(err)) => {
                state.record_failure();
                Err(err)
            }
            None => {
                state.record_failure();
                Err(watcher::Error::WatchFailed(kube::Error::Service(Box::new(
                    std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "sandbox pod watch stream ended unexpectedly",
                    ),
                ))))
            }
        };
        Some((item, state))
    })
    .boxed()
}

/// Ensures `ReflectorReady` transitions to `WriterDropped` (if still `Pending`)
/// and watch health flips to degraded (`mark_watch_error` + `CacheDegraded`)
/// whenever `reflect_sandbox_pods` exits — whether by stream termination,
/// shutdown cancellation, task abort, or unwind after `ReflectorReady` has
/// latched `Ready`.
struct WatchTerminationGuard<'a, P: PodEventSink> {
    writer: SandboxPodWriter,
    publisher: P,
    ready: &'a ReflectorReady,
    namespace: &'a str,
}

impl<P: PodEventSink> Drop for WatchTerminationGuard<'_, P> {
    fn drop(&mut self) {
        if *self.ready.state.borrow() == ReflectorReadiness::Pending {
            self.ready.mark_writer_dropped();
            tracing::warn!(
                namespace = %self.namespace,
                "sandbox pod reflector writer dropped before initial sync; readiness will stay false until the pod is restarted"
            );
        }
        self.writer.mark_watch_error();
        self.publisher.record_watch_error();
    }
}

type ReconfirmFuture = Pin<
    Box<
        dyn Future<
                Output = Result<Result<ObjectList<Pod>, kube::Error>, tokio::time::error::Elapsed>,
            > + Send,
    >,
>;

/// Bounded background `LIST` of unbound sandbox pods (`spec.nodeName=`) used
/// only when the unscheduled-pod circuit breaker is configured and
/// `unscheduled_pods` is at or above that ceiling while the watch stream is
/// silent.
///
/// The reflector watch stream alone cannot prove an above-limit unscheduled
/// count is still current: `kube-runtime`'s watcher waits nearly five minutes
/// before timing out an idle stream and transitions internally from `Watching`
/// back to `InitListed` without emitting `Event::Init` or `Err`. Querying from
/// the single per-replica reflector loop (never on a request path, never when
/// the circuit breaker is off or below its ceiling, never while watch events
/// keep arriving, and scoped by both `SANDBOX_POD_LABEL_SELECTOR` and
/// `spec.nodeName=`) lets the replica notice a drained scheduler queue within
/// seconds while keeping apiserver load zero in steady state.
fn list_unbound_sandbox_pods(pods: Api<Pod>) -> ReconfirmFuture {
    Box::pin(async move {
        let lp = ListParams::default()
            .labels(SANDBOX_POD_LABEL_SELECTOR)
            .fields(UNSCHEDULED_POD_FIELD_SELECTOR);
        timeout(UNSCHEDULED_RECONFIRM_TIMEOUT, pods.list(&lp)).await
    })
}

/// Drains the sandbox-pod watcher stream: applies each event to the indexes
/// (including `ClientLivePods` watch health and generation) and store, marks
/// `ready` on the first `InitDone` before publishing its
/// [`PodEventSignal::Relisted`] wakeup, and notifies `publisher` once the
/// readable store, watch-health state, and readiness handle all reflect the
/// change. `Apply` and `Delete` broadcast the touched pod's name; cold-start
/// `Init` and `InitApply` only populate `kube-runtime`'s private rebuild buffer
/// so they do not wake readers prematurely, while a relist `Init` after the
/// watch was healthy broadcasts [`PodEventSignal::CacheDegraded`]; `InitDone`
/// marks `ready` synchronously and then broadcasts [`PodEventSignal::Relisted`]
/// once the rebuilt buffer is swapped into the readable store. Watch errors and
/// stream termination mark the live-pod index stale (and transition `ready` to
/// `WriterDropped` if initial sync never completed) before broadcasting
/// [`PodEventSignal::CacheDegraded`] so waiting callers observe the updated
/// reflector health on that wakeup.
async fn reflect_sandbox_pods<S, P>(
    mut stream: S,
    reconfirm_pods: Option<Api<Pod>>,
    writer: SandboxPodWriter,
    ready: &ReflectorReady,
    publisher: P,
    namespace: &str,
    shutdown: CancellationToken,
) where
    S: Stream<Item = Result<watcher::Event<SandboxPodView>, watcher::Error>> + Unpin,
    P: PodEventSink,
{
    let mut guard = WatchTerminationGuard {
        writer,
        publisher,
        ready,
        namespace,
    };
    let mut marked_ready = false;
    let mut reconfirm_fut: Option<(Instant, ReconfirmFuture)> = None;
    let mut events_during_reconfirm: Vec<watcher::Event<SandboxPodView>> = Vec::new();
    let mut next_reconfirm_not_before: Option<Instant> = None;

    loop {
        let reconfirm_deadline = if reconfirm_fut.is_none() && reconfirm_pods.is_some() {
            guard
                .writer
                .unscheduled_reconfirm_deadline(UNSCHEDULED_POD_RECONFIRM_INTERVAL)
                .map(|deadline| {
                    next_reconfirm_not_before
                        .map_or(deadline, |not_before| deadline.max(not_before))
                })
        } else {
            None
        };

        if let (Some(pods_api), Some(deadline)) = (&reconfirm_pods, reconfirm_deadline)
            && Instant::now() >= deadline
        {
            events_during_reconfirm.clear();
            reconfirm_fut = Some((Instant::now(), list_unbound_sandbox_pods(pods_api.clone())));
        }

        let sleep_deadline = if reconfirm_fut.is_none() {
            reconfirm_deadline
        } else {
            None
        };

        tokio::select! {
            () = shutdown.cancelled() => return,
            maybe_event = stream.next() => {
                let Some(event) = maybe_event else {
                    break;
                };
                match event {
                    Ok(event) => {
                        if reconfirm_fut.is_some() {
                            match &event {
                                watcher::Event::Init | watcher::Event::InitDone => {
                                    reconfirm_fut = None;
                                    events_during_reconfirm.clear();
                                    next_reconfirm_not_before = None;
                                }
                                watcher::Event::Apply(_) | watcher::Event::Delete(_) => {
                                    events_during_reconfirm.push(event.clone());
                                }
                                watcher::Event::InitApply(_) => {}
                            }
                        } else if matches!(event, watcher::Event::InitDone) {
                            next_reconfirm_not_before = None;
                        }
                        guard.writer.apply_watcher_event(&event);
                        if !marked_ready && matches!(event, watcher::Event::InitDone) {
                            marked_ready = true;
                            ready.mark_ready();
                            tracing::info!(
                                namespace = %namespace,
                                pod_count = guard.writer.store_len(),
                                "sandbox pod reflector initial sync complete; marked ready"
                            );
                        }
                        guard.publisher.record_watcher_event(&event);
                    }
                    Err(err) => {
                        guard.writer.mark_watch_error();
                        guard.publisher.record_watch_error();
                        tracing::warn!(
                            namespace = %namespace,
                            error = %err,
                            "sandbox pod reflector watch error"
                        );
                    }
                }
            }
            (list_started_at, result) = async {
                let (started_at, fut) = reconfirm_fut
                    .as_mut()
                    .expect("guarded by reconfirm_fut.is_some()");
                (*started_at, fut.await)
            }, if reconfirm_fut.is_some() => {
                reconfirm_fut = None;
                match result {
                    Ok(Ok(list)) => {
                        if guard.writer.reconfirm_unscheduled_pods(
                            list.metadata.resource_version.as_deref(),
                            list.items.into_iter().map(SandboxPodView::from),
                            &events_during_reconfirm,
                            list_started_at,
                        ) {
                            next_reconfirm_not_before = None;
                        } else {
                            next_reconfirm_not_before =
                                Some(Instant::now() + UNSCHEDULED_POD_RECONFIRM_INTERVAL);
                        }
                    }
                    Ok(Err(err)) => {
                        if guard.writer.mark_unscheduled_reconfirm_failed(list_started_at) {
                            next_reconfirm_not_before =
                                Some(Instant::now() + UNSCHEDULED_POD_RECONFIRM_INTERVAL);
                        }
                        tracing::warn!(
                            namespace = %namespace,
                            error = %err,
                            "sandbox pod reflector unscheduled-pod reconfirmation failed"
                        );
                    }
                    Err(_) => {
                        if guard.writer.mark_unscheduled_reconfirm_failed(list_started_at) {
                            next_reconfirm_not_before =
                                Some(Instant::now() + UNSCHEDULED_POD_RECONFIRM_INTERVAL);
                        }
                        tracing::warn!(
                            namespace = %namespace,
                            timeout_ms = UNSCHEDULED_RECONFIRM_TIMEOUT.as_millis(),
                            "sandbox pod reflector unscheduled-pod reconfirmation timed out"
                        );
                    }
                }
                events_during_reconfirm.clear();
            }
            () = async {
                sleep_until(sleep_deadline.expect("guarded by sleep_deadline.is_some()")).await;
            }, if sleep_deadline.is_some() => {}
            () = guard.writer.unscheduled_reconfirm_notified() => {}
        }
    }
    drop(guard);
    tracing::warn!(
        namespace = %namespace,
        "sandbox pod reflector stream ended"
    );
}

#[cfg(test)]
mod tests;
