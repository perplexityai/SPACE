//! Traffic-independent liveness ticks for the two admission limiters.
//!
//! Both [`crate::cluster_admission`] and [`crate::client_concurrency`] write
//! their decision counter only when there is a decision to record, so a silent
//! counter means either "nothing arrived to admit" or "this emitter is gone",
//! and no query of that counter can tell the two apart. Each limiter therefore
//! also ticks a heartbeat counter on the timer below, from its own module, so
//! the heartbeat and the decision counter share everything beneath the metric
//! helper: the process, the metrics sink, and the `counter` path through it.
//!
//! What that proves, exactly: a heartbeat visible in Datadog means the process
//! is running and the whole chain from that `counter` call to ingestion works.
//! It does not prove the decision call sites are reachable — whether a code
//! path executes is not something a metric from a different call site can show
//! — and it reports nothing about the limiter's configuration or verdicts.

use std::time::Duration;

/// Heartbeat cadence, shared by both limiters so one number sets the absence
/// window a liveness monitor can safely assume.
pub(crate) const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(60);

// The metrics catalog and the rate-limiting RFC both state this cadence, and a
// liveness monitor's evaluation window is sized from it. No test pins it — the
// loop's tests supply their own interval — so pin it here, and a change fails
// the build rather than the prose.
const _: () = assert!(HEARTBEAT_INTERVAL.as_secs() == 60);

/// The heartbeat loop both limiters tick on. Its own documentation says what
/// holds for any caller; what follows is what that means for these heartbeats.
///
/// When the loop starts is the caller's choice, and it is neither the
/// process's start nor its serving boundary — space-api spawns it partway
/// through `AppState` construction, after the substrate is built but before the
/// server listens. So a silent replica may simply not have got there yet, and a
/// ticking one is not thereby serving requests. What the cluster controller's
/// silence means has more cases than that, and they are enumerated at its spawn
/// site in `run_reconcilers` rather than summarized here.
///
/// Granularity, because it bounds what any monitor over this can claim: the
/// counter carries no call-site tags at all, so **there is no replica
/// dimension**. A group reports whether *some* process is emitting, and one
/// replica whose metric path is broken while its peers are healthy lowers the
/// group's count without ever making it absent. Detecting that would need a
/// per-pod tag, which is a cardinality decision and a tag-configuration
/// change, not a code one.
///
/// Which of the sink's process-global tags a query can actually group by is a
/// separate question, and not one this file can answer — unlisted tags are
/// dropped at ingestion until the deployment's tag configuration allows them.
///
/// The loop's `MissedTickBehavior::Delay` is a choice about count fidelity,
/// not about absence: an absence monitor cannot tell it apart from tokio's
/// default either, so this matters only to a reader who thresholds on the
/// count.
///
/// A liveness monitor's window rests on the loop's cadence: a process that is
/// serving nothing at all still reports throughout. Because the first tick is
/// due immediately, a process that dies young still contributes a point, so
/// its service's group is not empty for the window it lived in; which replica
/// it was is not recoverable from this counter (see the granularity note
/// above).
///
/// Shutdown has to end the heartbeat. space-api awaits it through its
/// `TaskTracker` drain, and the cluster controller through its reconciler join
/// set on a 10-second budget — and there, blowing that budget does more than
/// delay exit: the controller reports an unclean drain and *abandons* its
/// leadership lease rather than releasing it, so a standby waits the lease out
/// instead of taking over promptly.
pub(crate) use pplx_space_service_lifecycle::run_heartbeat;
