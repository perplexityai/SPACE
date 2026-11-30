use std::time::Duration;

use futures_util::{Stream, StreamExt, TryStreamExt};
use k8s_openapi::api::core::v1::Pod;
use kube::{
    Api, Client,
    runtime::{
        WatchStreamExt,
        reflector::{ObjectRef, Store},
        watcher::{self, Config as WatcherConfig},
    },
};
use tokio::{
    sync::{broadcast, watch},
    time::{Instant, sleep_until, timeout},
};

use super::sandbox_pod_view::{self, SandboxPodIndexes, SandboxPodView, SandboxPodWriter};

const SANDBOX_POD_LABEL_SELECTOR: &str = "space.pplx.net/managed-by=space-api";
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
pub(crate) enum ReflectorReadyError {
    #[error("reflector writer dropped before initial sync")]
    WriterDropped,
}

#[derive(Clone)]
pub struct ReflectorReady {
    state: watch::Sender<ReflectorReadiness>,
}

impl Default for ReflectorReady {
    fn default() -> Self {
        let (state, _) = watch::channel(ReflectorReadiness::Pending);
        Self { state }
    }
}

impl ReflectorReady {
    pub fn new() -> Self {
        Self::default()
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

    pub(crate) async fn wait_until_ready(&self) -> Result<(), ReflectorReadyError> {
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

/// Per-pod-name event signaller backed by a `broadcast` channel populated by
/// the sandbox-pod reflector watch loop. Watch health lives on
/// [`super::client_live_pods::ClientLivePods`]; this channel lets
/// `read_sandbox_pod` and pre-IP create readiness wait on the shared reflector
/// stream instead of opening per-pod watches or polling `GET /pods` while a
/// sandbox pod is scheduling and acquiring its IP.
#[derive(Clone)]
pub struct PodEvents {
    tx: broadcast::WeakSender<String>,
    #[cfg(test)]
    subscribed: std::sync::Arc<tokio::sync::Notify>,
}

impl PodEvents {
    fn new() -> (Self, broadcast::Sender<String>) {
        let (tx, _) = broadcast::channel(EVENT_CHANNEL_CAPACITY);
        (
            Self {
                tx: tx.downgrade(),
                #[cfg(test)]
                subscribed: std::sync::Arc::new(tokio::sync::Notify::new()),
            },
            tx,
        )
    }

    pub(super) fn is_closed(&self) -> bool {
        self.tx.upgrade().is_none()
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(super) fn for_test() -> Self {
        Self::new().0
    }

    #[cfg(test)]
    pub(super) fn for_test_with_sender() -> (
        Self,
        broadcast::Sender<String>,
        std::sync::Arc<tokio::sync::Notify>,
    ) {
        let (events, tx) = Self::new();
        let subscribed = std::sync::Arc::clone(&events.subscribed);
        (events, tx, subscribed)
    }

    /// Subscribe to the raw event stream. Touch events carry the pod's name;
    /// `Init` / `InitDone` re-list boundaries, watch errors, and stream end
    /// broadcast an empty string so subscribers wake immediately to re-read the
    /// store or switch to degraded fallback. Waiters that re-check their own
    /// store condition on every wakeup — including `Lagged` — subscribe here
    /// rather than calling [`PodEvents::wait_for`], which swallows `Lagged` and
    /// ignores empty control wakeups.
    pub(super) fn subscribe(&self) -> broadcast::Receiver<String> {
        let rx = self
            .tx
            .upgrade()
            .map_or_else(|| broadcast::channel(1).1, |tx| tx.subscribe());
        #[cfg(test)]
        self.subscribed.notify_waiters();
        rx
    }

    /// Wait up to `budget` for a reflector event referencing `pod_name`.
    /// The broadcast carries every touched pod name, so the signal fires on pod
    /// add/modify *and* delete events; a delete signal lets a waiter observe
    /// pod absence (by re-checking the reflector `Store<SandboxPodView>`)
    /// without polling the apiserver.
    ///
    /// Returns `true` only if such an event was definitively observed within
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
                Ok(Ok(name)) if name == pod_name => return true,
                Ok(Ok(_)) => continue,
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

/// Outcome of waiting for a sandbox pod to disappear from the reflector store.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) enum ReflectorAbsence {
    /// The reflector store shows the pod gone — its delete was observed through
    /// the shared watch, with no apiserver `GET`.
    Confirmed,
    /// The wait budget elapsed with the pod still present in the store. The
    /// caller should fall back to a single direct apiserver `GET` to decide
    /// (reflector lag or watch failure).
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
/// name-matching event with the store absent is *not* a shortcut either: the
/// broadcast carries no event type, and a reflector re-list broadcasts buffered
/// `InitApply` names for pods that still exist before swapping them into the
/// readable store, so a matching name + absent store can be a live pod, not a
/// delete. Only the `seen_present`-then-absent transition is reliable.
///
/// `present_before_delete` seeds the seen-present state: pass `true` when the
/// caller observed the pod in the store *before* issuing the `DELETE` (the
/// normal suspend case — the pod is a running execution). This closes the
/// fast-delete race where the reflector removes the pod between the accepted
/// `DELETE` and this call: the store is already absent on entry, but because we
/// know it was genuinely present, that absence is a real present-then-absent
/// transition and confirms immediately instead of waiting out the budget. It is
/// safe because the live store retains its prior contents through a re-list
/// (kube swaps the rebuilt buffer in only at `InitDone`), so a previously-cached
/// pod never reads as transiently absent — only a real delete removes it.
///
/// The wait consumes the full budget up to `deadline` in the unconfirmed case —
/// it does not give up early — so a pod that is still `Terminating` mid-budget
/// but deleted before the deadline is still confirmed, and a cold-cache miss
/// does not collapse to an immediate timeout right after the DELETE.
///
/// Returns [`ReflectorAbsence::Confirmed`] once a pod that was (or was seeded as)
/// present disappears from the store, or [`ReflectorAbsence::Pending`] if the
/// budget elapses without such a transition.
pub(super) async fn wait_for_pod_absence(
    pod_store: &Store<SandboxPodView>,
    namespace: &str,
    pod_events: &PodEvents,
    pod_name: &str,
    deadline: Instant,
    present_before_delete: bool,
) -> ReflectorAbsence {
    let key = ObjectRef::<SandboxPodView>::new(pod_name).within(namespace);
    // Subscribe directly rather than via `PodEvents::wait_for`: we re-check the
    // store on *every* wakeup, including `Lagged`, so a delete signal dropped
    // under burst can't strand us for the whole budget while the store has
    // already removed the pod. Any wakeup is a cheap O(1) store re-check.
    let mut rx = pod_events.subscribe();
    let mut seen_present = present_before_delete;
    loop {
        match pod_store.get(&key) {
            Some(_) => seen_present = true,
            // Present-then-absent: the reflector processed the pod's delete.
            None if seen_present => return ReflectorAbsence::Confirmed,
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
            // event with the store absent: the broadcast carries no event type,
            // and during a reflector re-list kube-runtime buffers `InitApply`
            // events for pods that still exist, broadcasting their names before
            // `InitDone` swaps the buffer into the readable store — so a matching
            // name + absent store is not proof of a delete. Only the reliable
            // `seen_present`-then-absent transition (checked at the loop top)
            // confirms; everything else falls through to the caller's GET.
            Ok(Ok(_)) | Ok(Err(broadcast::error::RecvError::Lagged(_))) | Err(_) => continue,
            Ok(Err(broadcast::error::RecvError::Closed)) => {
                // Reflector task ended; no further events will arrive. Don't
                // busy-loop on the closed receiver and don't give up the budget
                // early — wait it out so a delete completing at the apiserver
                // can still be confirmed by the caller's GET, then stop.
                sleep_until(deadline).await;
                return if seen_present && pod_store.get(&key).is_none() {
                    ReflectorAbsence::Confirmed
                } else {
                    ReflectorAbsence::Pending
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
    let pods: Api<Pod> = Api::namespaced(client, &namespace);
    let cfg = WatcherConfig::default().labels(SANDBOX_POD_LABEL_SELECTOR);
    let (store, indexes, writer) = sandbox_pod_view::sandbox_pod_cache();
    let stream = watcher::watcher(pods, cfg)
        .map_ok(sandbox_pod_view::sandbox_pod_view_event)
        .default_backoff();
    let (events, events_tx) = PodEvents::new();
    let ready = ReflectorReady::new();

    let log_namespace = namespace.clone();
    let store_for_task = store.clone();
    let ready_for_task = ready.clone();
    tokio::spawn(async move {
        reflect_sandbox_pods(
            stream.boxed(),
            writer,
            store_for_task,
            ready_for_task,
            events_tx,
            &log_namespace,
        )
        .await;
    });

    (store, indexes, events, ready)
}

struct ReadinessDropGuard<'a> {
    ready: &'a ReflectorReady,
    namespace: &'a str,
}

impl Drop for ReadinessDropGuard<'_> {
    fn drop(&mut self) {
        if !self.ready.is_ready() {
            self.ready.mark_writer_dropped();
            tracing::warn!(
                namespace = %self.namespace,
                "sandbox pod reflector writer dropped before initial sync; readiness will stay false until the pod is restarted"
            );
        }
    }
}

/// Drains the sandbox-pod watcher stream: applies each event to the store and
/// indexes (including `ClientLivePods` watch health and generation), flips
/// `ready` at the first `InitDone`, and broadcasts on `events_tx`. Applied
/// (add/modify, including re-list `InitApply`) and deleted pods broadcast their
/// pod name; `Init`, `InitDone`, watch errors, and stream end broadcast an
/// empty string so `subscribe()` consumers wake as soon as a re-list starts or
/// swaps into the readable store or a watch degrades, without matching
/// non-empty pod names in `PodEvents::wait_for`.
async fn reflect_sandbox_pods<S>(
    mut stream: S,
    mut writer: SandboxPodWriter,
    store: Store<SandboxPodView>,
    ready: ReflectorReady,
    events_tx: broadcast::Sender<String>,
    namespace: &str,
) where
    S: Stream<Item = Result<watcher::Event<SandboxPodView>, watcher::Error>> + Unpin,
{
    let _readiness_guard = ReadinessDropGuard {
        ready: &ready,
        namespace,
    };
    while let Some(event) = stream.next().await {
        match event {
            Ok(event) => {
                writer.apply_watcher_event(&event);
                match &event {
                    watcher::Event::Apply(pod)
                    | watcher::Event::InitApply(pod)
                    | watcher::Event::Delete(pod) => {
                        let _ = events_tx.send(pod.name().to_string());
                    }
                    watcher::Event::Init => {
                        let _ = events_tx.send(String::new());
                    }
                    watcher::Event::InitDone => {
                        if !ready.is_ready() {
                            ready.mark_ready();
                            tracing::info!(
                                namespace = %namespace,
                                pod_count = store.len(),
                                "sandbox pod reflector initial sync complete; marked ready"
                            );
                        }
                        let _ = events_tx.send(String::new());
                    }
                }
            }
            Err(err) => {
                writer.mark_watch_error();
                let _ = events_tx.send(String::new());
                tracing::warn!(
                    namespace = %namespace,
                    error = %err,
                    "sandbox pod reflector watch error"
                );
            }
        }
    }
    writer.mark_watch_error();
    let _ = events_tx.send(String::new());
    tracing::warn!(
        namespace = %namespace,
        "sandbox pod reflector stream ended"
    );
}

#[cfg(test)]
mod tests;
