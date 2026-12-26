//! Ingress gauges report worker-wide protected-stream count and oldest live age,
//! sampled by lifecycle scheduling. Admission wait latency and lifecycle deferrals
//! describe contention independently of request preparation latency.
//!
//! `sandbox.worker.activation_env.attempt` counts completed environment-setup
//! attempts (including local deadlines and fence failures) for nonempty maps.
//! Tags are phase, attempt=first|retry, and result=ok|error. First-attempt errors
//! divided by all first attempts measure initial reliability independently of
//! recovery. Dropped futures have no completed outcome; empty maps are skipped.
//!
//! `sandbox.worker.teardown_suspend.backup_refusal_replayed` counts teardown
//! drives that rejoined a refused backup upload of their own generation's
//! capture instead of starting a new attempt, tagged by `reason`. A teardown
//! that keeps replaying keeps its pod terminating, and wakes of its sandbox
//! wait on that pod; the drive's log line names the sandbox.
//!
//! `sandbox.worker.earlier_release_state.count` is how many entries of each
//! kind the node holds, tagged by `kind` (`EarlierReleaseState`). Some kinds
//! are node state under the sandbox cache root that only earlier releases
//! wrote, so the code that tolerates a kind can be removed once no node holds
//! any. The others are entries of the cache and run roots whose name parses as
//! a sandbox id but is not its canonical spelling, or that are not real
//! directories, so the code's four readings of "sandbox directory" can become
//! one once no node holds any. Every node counts the whole cache root and then
//! the run root at most every five minutes and emits all kinds, zeros
//! included, when the sweep ends. A kind the sweep could not count gets
//! no point; `sandbox.worker.earlier_release_state.count_failed`, emitted for
//! every kind on every sweep, is then 1 for it and otherwise 0. A node shows no
//! `count` series for a kind over a window longer than its sweep (five minutes
//! plus ten seconds per pass) when it runs a binary that does not count,
//! exports no metrics, has not finished a sweep since it started, or failed
//! that kind (then `count_failed` is 1). Read the count per node over such a
//! window, not as a sum at a finer rollup.

use std::{fmt, str::FromStr, time::Instant};

use pplx_space_auto_lifecycle::AutoLifecycleIdleAction;
use pplx_space_sandbox_model::QuarantineRecoveryNoProgressReason;

use pplx_space_metrics_emit::{
    counter, distribution, elapsed_ms, gauge, metric_vocabulary, tag, timing_ms,
};
use pplx_space_sbx_mgr_store::metrics::AutoLifecycleDeleteAdmissionReason;

mod auto_lifecycle;
mod checkpoint;
mod cleanup;
mod earlier_release_state;
mod guest_bridge;
mod health;
mod ingress;
mod inventory;
mod net_gateway;
mod quarantine_recovery;
mod route_authorization;
mod teardown_suspend;

pub use auto_lifecycle::*;
pub use checkpoint::*;
pub use cleanup::*;
pub use earlier_release_state::*;
pub use guest_bridge::*;
pub use health::*;
pub use ingress::*;
pub use inventory::*;
pub use net_gateway::*;
pub use quarantine_recovery::*;
pub use route_authorization::*;
pub use teardown_suspend::*;
