//! The cluster controller's leader election. The mechanism, and the safety
//! argument it rests on, are [`pplx_space_kube_leader_election`]'s; this
//! module re-exports it and adds what is the controller's own: the settings it
//! reads from the environment, the metrics it records, and the drain window it
//! pins against the lease's renew-deadline margin.
//!
//! The cluster-controller hosts cluster-*singleton* reconcilers (warm-pool,
//! sweepers, node-drain, ...). Running two copies concurrently would
//! double-provision the warm pool and double-drive every CAS loop. That
//! invariant used to be enforced by a single-replica `Recreate` Deployment;
//! the election is what lets the Deployment run more than one replica.
//!
//! Every replica builds the substrate up front, before contending, so a
//! standby is a *warm* standby (see [`crate::run`]). Election runs in a pod
//! whichever substrate places the sandboxes: a Direct controller in a
//! multi-replica Deployment needs the lease as much as a Kubernetes one. A
//! Kubernetes-substrate controller contends wherever it runs, because `run`
//! decides through [`election_for`], which passes the substrate's
//! `uses_kubernetes_api` capability as `drives_kubernetes_api`. A Direct controller outside a pod (a systemd host),
//! or the kill-switch off (it is on by default), runs the reconcilers without
//! contending, which is only safe at one replica: that is what the chart
//! enforces for this case.
//!
//! The controller requests the default 60s lease TTL (only a test hook
//! changes it), so a holder that can't renew is forced out at 48s. A restart
//! rebuilds the substrate: it discards the warm pod and node reflector caches
//! `run` builds before contending and re-LISTs every Node, which is the restart
//! cost the lease's failure categories weigh. The liveness budget observes only
//! the lease store's client, which `run` builds separately from the
//! substrate's, so a fault that freezes the Kubernetes substrate's pod/node
//! reflectors while lease calls keep succeeding isn't caught. The readiness marker lives in `/tmp`, which the chart's readiness
//! probe tests. When the budget is spent, `run` returns
//! [`crate::RunClusterControllerError::LeaseUnreachable`] and the binary exits
//! non-zero. The events are recorded as the `cluster_controller.leader_election.*`
//! metrics ([`crate::metrics::leader_election`]), so a contender refused by the
//! apiserver shows as `acquire_failed{reason:refused}` climbing.
//!
//! One documented exception to mutual exclusion, accepted because the write is
//! idempotent: `node_group_mirror`'s bulk UPDATE can still commit after the
//! lease changes hands on a slow connection (see its `WRITE_BACKSTOP`). The
//! controller's reconcilers are written to be CAS-safe / idempotent, which is
//! what bounds a frozen holder's overlap.
//!
//! `run` gives the lease store a client that records spans only for failed
//! calls, so renewals and standby polls leave no trace and the election's
//! `leader_election.change` span is what shows a change. The lease store's
//! methods return `impl Future + Send`, matching the reconciler sink traits in
//! this crate. `run_under` relinquishes the leadership guard on every path
//! today, but its `result?` sits one line below the `relinquish` call and no
//! test drives a reconciler failure through it, which is why the guard fails
//! closed on drop and owns the release-or-abandon choice.

pub(crate) use pplx_space_kube_leader_election::*;

use std::path::PathBuf;

use pplx_space_control_plane::controllers::substrate::SubstrateCapabilities;

/// The single logical lease every cluster-controller replica contends for.
const LEASE_NAME: &str = "cluster-controller";

const ENABLED_ENV: &str = "SPACE_CLUSTER_CONTROLLER_LEADER_ELECTION_ENABLED";

/// Test hook (`pplx_space_test_hooks::test_hook`) for the budget
/// `Timings::derive` is asked for, in whole seconds; it is bounded and
/// spread like the default. Lets a Kind scenario wait out a budget at its
/// floor instead of the default (`DEFAULT_LEASE_FAILURE_GRACE`). Inert unless the `test-hooks` feature is
/// compiled in.
const LEASE_FAILURE_GRACE_TEST_ENV: &str =
    "SPACE_CLUSTER_CONTROLLER_LEADER_ELECTION_LEASE_FAILURE_GRACE_SECS";
/// Test hook (`pplx_space_test_hooks::test_hook`) for the lease TTL
/// `Timings::derive` is asked for, in whole seconds; it is clamped into
/// `MIN_LEASE_TTL..MAX_LEASE_TTL` like the default, and the retry interval
/// and the budget's floor follow the resolved TTL. Lets a Kind scenario run
/// the election at the TTL floor, where the budget's floor is 72 s instead of
/// 240 s. Inert unless the `test-hooks` feature is compiled in.
const LEASE_TTL_TEST_ENV: &str = "SPACE_CLUSTER_CONTROLLER_LEADER_ELECTION_LEASE_TTL_SECS";

// The renew-deadline margin is sized for the reconciler drain window. Pin the
// drain window absolutely, so a change there fails the build rather than the
// prose.
const _: () = assert!(crate::reconcilers::SHUTDOWN_DRAIN_TIMEOUT.as_secs() == 10);
// The renew-deadline margin must *exceed* the drain window, not merely equal it:
// at equality the old leader's last tick finishes exactly as a standby may
// acquire, with no room for scheduling or clock skew.
const _: () =
    assert!(RENEW_DEADLINE_MARGIN.as_secs() > crate::reconcilers::SHUTDOWN_DRAIN_TIMEOUT.as_secs());
// The margin is the drain window plus a 2s buffer. The election crate holds
// it as a literal, so the sum is stated here: a change to either side fails
// the build until the other is decided on purpose.
const _: () = assert!(
    RENEW_DEADLINE_MARGIN.as_secs() == crate::reconcilers::SHUTDOWN_DRAIN_TIMEOUT.as_secs() + 2
);

pub fn config_from_env() -> LeaderElectionConfig {
    config_from_environment(&pplx_space_env_vars::ProcessEnvironment)
}

/// The election's settings, resolved once from the environment, which supplies
/// the kill-switch and the identity (`HOSTNAME`). The TTL and the budget are
/// the election's defaults, with test-hook overrides; `EnvConfig` already
/// rejects a zero override.
pub(crate) fn config_from_environment(
    env: &dyn pplx_space_env_vars::Environment,
) -> LeaderElectionConfig {
    let config = crate::env_config::EnvConfig(env);
    let identity = election_identity(env);
    let requested_ttl = config.test_duration_secs(LEASE_TTL_TEST_ENV, DEFAULT_LEASE_TTL);
    let requested_grace =
        config.test_duration_secs(LEASE_FAILURE_GRACE_TEST_ENV, DEFAULT_LEASE_FAILURE_GRACE);
    LeaderElectionConfig::new(
        LEASE_NAME.to_string(),
        identity,
        config.truthy_default(ENABLED_ENV, true),
        requested_ttl,
        requested_grace,
        Some(PathBuf::from("/tmp/space-cluster-controller-ready")),
    )
}

/// Whether this replica contends, given its substrate: the substrate's
/// `uses_kubernetes_api` capability is what [`LeaderElectionConfig::election`]
/// takes as `drives_kubernetes_api`.
pub(crate) fn election_for(
    config: &LeaderElectionConfig,
    host: ProcessHost,
    capabilities: SubstrateCapabilities,
) -> Election {
    config.election(host, capabilities.uses_kubernetes_api)
}

/// Resolve the election identity from the pod's `HOSTNAME` (Kubernetes sets it
/// to the pod name), else a fresh UUID so two
/// replicas can never accidentally share an identity and both believe they
/// hold the lease.
fn election_identity(env: &dyn pplx_space_env_vars::Environment) -> String {
    if let Ok(value) = env.var("HOSTNAME") {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    uuid::Uuid::now_v7().to_string()
}

/// Records the election's events as the `cluster_controller.leader_election.*`
/// metrics.
pub(crate) struct ControllerElectionMetrics;

impl ElectionObserver for ControllerElectionMetrics {
    fn is_leader(&self, identity: &str, leader: bool) {
        crate::metrics::leader_election::is_leader(identity, leader);
    }

    fn liveness_budget(&self, identity: &str, seconds: f64) {
        crate::metrics::leader_election::liveness_budget(identity, seconds);
    }

    fn acquired(&self, identity: &str) {
        crate::metrics::leader_election::acquired(identity);
    }

    fn renew_failed(&self, reason: &'static str) {
        crate::metrics::leader_election::renew_failed(reason);
    }

    fn acquire_failed(&self, reason: &'static str) {
        crate::metrics::leader_election::acquire_failed(reason);
    }

    fn lease_lost(&self, identity: &str) {
        crate::metrics::leader_election::lease_lost(identity);
    }

    fn lease_unreachable(&self, identity: &str, reason: &'static str) {
        crate::metrics::leader_election::lease_unreachable(identity, reason);
    }
}

#[cfg(test)]
mod tests;
