use std::{num::NonZeroU64, time::Duration};

use k8s_openapi::api::core::v1::Pod;
use kube::runtime::watcher::Event;

use super::*;

fn pod(name: &str, node_name: Option<&str>, phase: &str, deleting: bool) -> SandboxPodView {
    pod_full(name, node_name, phase, deleting, None, &[], &[])
}

fn pod_rv(name: &str, node_name: Option<&str>, phase: &str, rv: &str) -> SandboxPodView {
    pod_full(name, node_name, phase, false, Some(rv), &[], &[])
}

fn pod_cond(name: &str, reason: &str, message: Option<&str>) -> SandboxPodView {
    let mut cond = serde_json::json!({
        "type": "PodScheduled",
        "status": "False",
        "reason": reason,
    });
    if let Some(message) = message {
        cond["message"] = message.into();
    }
    pod_full(name, None, "Pending", false, None, &[cond], &[])
}

fn pod_gated(name: &str, reason: Option<&str>) -> SandboxPodView {
    let conds = reason
        .map(|r| serde_json::json!({ "type": "PodScheduled", "status": "False", "reason": r }))
        .into_iter()
        .collect::<Vec<_>>();
    pod_full(
        name,
        None,
        "Pending",
        false,
        None,
        &conds,
        &["example.com/hold"],
    )
}

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

fn seeded_at(pods: impl IntoIterator<Item = SandboxPodView>, now: Instant) -> UnscheduledPods {
    let index = UnscheduledPods::default();
    index.apply_at(&Event::Init, now);
    for pod in pods {
        index.apply_at(&Event::InitApply(pod), now);
    }
    index.apply_at(&Event::InitDone, now);
    index
}

fn seeded(pods: impl IntoIterator<Item = SandboxPodView>) -> UnscheduledPods {
    seeded_at(pods, Instant::now())
}

#[test]
fn cold_reflector_reports_pod_cache_cold() {
    let index = UnscheduledPods::default();
    assert_eq!(
        index.count(false),
        UnscheduledPodBacklog::Unknown(UnscheduledPodBacklogUnknown::PodCacheCold),
    );
}

fn pod_full(
    name: &str,
    node_name: Option<&str>,
    phase: &str,
    deleting: bool,
    resource_version: Option<&str>,
    conditions: &[serde_json::Value],
    scheduling_gates: &[&str],
) -> SandboxPodView {
    let mut metadata = serde_json::json!({ "name": name, "namespace": "space" });
    if deleting {
        metadata["deletionTimestamp"] = "2026-10-30T00:00:00Z".into();
    }
    if let Some(rv) = resource_version {
        metadata["resourceVersion"] = rv.into();
    }
    let mut spec = serde_json::json!({ "containers": [] });
    if let Some(node_name) = node_name {
        spec["nodeName"] = node_name.into();
    }
    if !scheduling_gates.is_empty() {
        spec["schedulingGates"] = scheduling_gates
            .iter()
            .map(|gate| serde_json::json!({ "name": gate }))
            .collect::<Vec<_>>()
            .into();
    }
    let mut status = serde_json::json!({ "phase": phase });
    if !conditions.is_empty() {
        status["conditions"] = serde_json::Value::Array(conditions.to_vec());
    }
    serde_json::from_value::<Pod>(serde_json::json!({
        "metadata": metadata,
        "spec": spec,
        "status": status,
    }))
    .expect("valid pod")
    .into()
}

#[test]
fn counts_unscheduled_non_terminal_non_deleting_ungated_unassessed_pods_only() {
    let index = seeded([
        pod("pending-unscheduled", None, "Pending", false),
        pod("pending-empty-node", Some(""), "Pending", false),
        pod_cond("pending-scheduler-error", "SchedulerError", None),
        pod_gated("pending-scheduling-gated", Some("SchedulingGated")),
        pod_cond(
            "pending-unschedulable-with-msg",
            "Unschedulable",
            Some("0/3 nodes are available: insufficient space.pplx.net/network-slots."),
        ),
        pod_cond("pending-unschedulable-reason-only", "Unschedulable", None),
        pod("pending-bound", Some("node-a"), "Pending", false),
        pod("running-bound", Some("node-a"), "Running", false),
        pod("pending-deleting", None, "Pending", true),
        pod("failed-unscheduled", None, "Failed", false),
        pod("succeeded-unscheduled", None, "Succeeded", false),
    ]);
    assert_eq!(index.count(true), UnscheduledPodBacklog::Fresh(3));
}

#[test]
fn gate_release_bind_unschedulable_delete_and_terminal_transitions_update_count_idempotently() {
    let index = seeded([
        pod("pod-a", None, "Pending", false),
        pod("pod-b", None, "Pending", false),
        pod("pod-c", None, "Pending", false),
        pod("pod-d", None, "Pending", false),
        pod_gated("pod-gated", None),
    ]);
    assert_eq!(index.count(true), UnscheduledPodBacklog::Fresh(4));

    // Clearing `schedulingGates` admits `pod-gated` into the scheduler queue.
    index.apply(&Event::Apply(pod("pod-gated", None, "Pending", false)));
    assert_eq!(index.count(true), UnscheduledPodBacklog::Fresh(5));
    index.apply(&Event::Apply(pod(
        "pod-gated",
        Some("node-1"),
        "Pending",
        false,
    )));
    assert_eq!(index.count(true), UnscheduledPodBacklog::Fresh(4));

    // Duplicate unscheduled Apply is idempotent; scheduler bind removes `pod-a`.
    index.apply(&Event::Apply(pod("pod-a", None, "Pending", false)));
    assert_eq!(index.count(true), UnscheduledPodBacklog::Fresh(4));
    index.apply(&Event::Apply(pod(
        "pod-a",
        Some("node-1"),
        "Pending",
        false,
    )));
    assert_eq!(index.count(true), UnscheduledPodBacklog::Fresh(3));

    // `PodScheduled=False, reason=Unschedulable` removes `pod-d` once evaluated.
    index.apply(&Event::Apply(pod_cond(
        "pod-d",
        "Unschedulable",
        Some("0/2 nodes are available: node affinity mismatch."),
    )));
    assert_eq!(index.count(true), UnscheduledPodBacklog::Fresh(2));

    // Deletion timestamp removes `pod-b`; explicit Delete removes `pod-c` idempotently.
    index.apply(&Event::Apply(pod("pod-b", None, "Pending", true)));
    assert_eq!(index.count(true), UnscheduledPodBacklog::Fresh(1));
    let deleted = pod("pod-c", None, "Pending", false);
    index.apply(&Event::Delete(deleted.clone()));
    index.apply(&Event::Delete(deleted));
    assert_eq!(index.count(true), UnscheduledPodBacklog::Fresh(0));
}

fn stale(last_count: u64, secs: u64) -> UnscheduledPodBacklog {
    UnscheduledPodBacklog::Stale {
        last_count,
        stale_for: Duration::from_secs(secs),
    }
}

#[test]
fn watch_error_and_repeated_relist_preserve_original_stale_timestamp_until_swap() {
    let t0 = Instant::now();
    let index = seeded_at(
        [
            pod("pod-a", None, "Pending", false),
            pod("pod-b", None, "Pending", false),
        ],
        t0,
    );

    index.mark_watch_error_at(t0);
    assert_eq!(index.count_at(true, t0 + secs(5)), stale(2, 5));

    // A later watch error or failed re-list `Init` must NOT reset `since`, or
    // repeated apiserver `504` retries would hold a stale trip forever.
    index.mark_watch_error_at(t0 + secs(12));
    index.apply_at(&Event::Init, t0 + secs(20));
    index.apply_at(
        &Event::InitApply(pod("pod-c", None, "Pending", false)),
        t0 + secs(25),
    );
    assert_eq!(index.count_at(true, t0 + secs(35)), stale(2, 35));

    // Completing the re-list swaps in the rebuilt snapshot and clears staleness.
    index.apply_at(&Event::InitDone, t0 + secs(36));
    assert_eq!(
        index.count_at(true, t0 + secs(36)),
        UnscheduledPodBacklog::Fresh(1)
    );
}

#[test]
fn silent_watch_ages_positive_count_into_staleness_and_reconfirm_reconciles_concurrent_events() {
    let t0 = Instant::now();
    let index = seeded_at([pod("pod-a", None, "Pending", false)], t0);

    // With the circuit breaker disabled (`reconfirm_threshold = None`), neither
    // background `LIST` reconfirmation nor silent-watch confirmation expiry runs.
    assert_eq!(
        index.reconfirm_deadline(UNSCHEDULED_POD_RECONFIRM_INTERVAL),
        None
    );
    assert_eq!(
        index.count_at(true, t0 + secs(120)),
        UnscheduledPodBacklog::Fresh(1)
    );

    // Enabling a ceiling of 2 leaves count 1 below ceiling: still no `LIST`
    // deadline or silent-watch staleness.
    index.set_reconfirm_threshold(NonZeroU64::new(2));
    assert_eq!(
        index.reconfirm_deadline(UNSCHEDULED_POD_RECONFIRM_INTERVAL),
        None
    );
    assert_eq!(
        index.count_at(true, t0 + secs(120)),
        UnscheduledPodBacklog::Fresh(1)
    );

    // Lowering the ceiling to 1 puts `pod-a` at the ceiling; live watch traffic
    // (`Apply` on an unrelated pod) advances `last_confirmed_at`, keeping the
    // snapshot `Fresh` during active overload without needing a `LIST`.
    index.set_reconfirm_threshold(NonZeroU64::new(1));
    let t_live = t0 + secs(121);
    index.apply_at(
        &Event::Apply(pod("pod-running", Some("node-1"), "Running", false)),
        t_live,
    );
    assert_eq!(
        index.reconfirm_deadline(UNSCHEDULED_POD_RECONFIRM_INTERVAL),
        Some(t_live + UNSCHEDULED_POD_RECONFIRM_INTERVAL),
    );
    assert_eq!(
        index.count_at(true, t_live + secs(4)),
        UnscheduledPodBacklog::Fresh(1)
    );

    // If the watch stream then goes silent and background reconfirmation fails,
    // `count_at` immediately reports `Stale` anchored at `t_live`, and neither
    // elapsed silence nor a late watch error resets `stale_for`.
    let t_fail_start = t_live + secs(5);
    assert!(index.mark_reconfirm_failed_at(t_fail_start, t_fail_start));
    assert_eq!(index.count_at(true, t_live + secs(7)), stale(1, 7));
    assert_eq!(index.count_at(true, t_live + secs(120)), stale(1, 120));
    index.mark_watch_error_at(t_live + secs(125));
    assert_eq!(index.count_at(true, t_live + secs(130)), stale(1, 130));

    // Background reconfirmation reconciles in-flight watch events by
    // `resourceVersion`: events at or before `list_rv` ("100") were superseded by
    // the `spec.nodeName=` snapshot (including `pod-bound-before-list`, whose
    // unbound creation landed at rv 95 before binding prior to rv 100, and a
    // stale rv 97 `Delete` before `pod-recreated` reappeared at rv 99), while
    // post-snapshot additions/binds/deletes (rv > 100) replay onto the snapshot.
    let events_during_list = [
        Event::Apply(pod_rv("pod-bound-before-list", None, "Pending", "95")),
        Event::Apply(pod_rv("pod-unschedulable", None, "Pending", "96")),
        Event::Delete(pod_rv("pod-recreated", None, "Pending", "97")),
        Event::Apply(pod_rv("pod-created-after-list", None, "Pending", "101")),
        Event::Apply(pod_rv(
            "pod-bound-after-list",
            Some("node-1"),
            "Pending",
            "102",
        )),
        Event::Delete(pod_rv("pod-deleted-after-list", None, "Pending", "103")),
    ];
    let t_reconfirm = t_live + secs(131);
    assert!(index.reconfirm_at(
        Some("100"),
        [
            pod_rv("pod-a", None, "Pending", "10"),
            pod_rv("pod-recreated", None, "Pending", "99"),
            pod_rv("pod-bound-after-list", None, "Pending", "98"),
            pod_rv("pod-deleted-after-list", None, "Pending", "94"),
            pod_cond(
                "pod-unschedulable",
                "Unschedulable",
                Some("0/2 nodes: insufficient memory."),
            ),
        ],
        &events_during_list,
        t_reconfirm,
        t_reconfirm,
    ));
    // Surviving pods: `pod-a`, `pod-recreated`, and `pod-created-after-list`.
    assert_eq!(
        index.count_at(true, t_reconfirm + secs(4)),
        UnscheduledPodBacklog::Fresh(3),
    );

    // Unorderable overlap refusals: missing event `resourceVersion` (even with a
    // valid `list_rv` above `max_seen_rv`) and missing `list_rv` both leave `live` intact.
    assert!(!index.reconfirm_at(
        Some("104"),
        [],
        &[Event::Apply(pod("pod-no-rv", None, "Pending", false))],
        t_reconfirm + secs(3),
        t_reconfirm + secs(4),
    ));
    assert!(!index.reconfirm_at(
        None,
        [],
        &[Event::Apply(pod_rv("pod-valid-rv", None, "Pending", "104"))],
        t_reconfirm + secs(3),
        t_reconfirm + secs(4),
    ));
    index.apply_at(
        &Event::Apply(pod_rv("pod-bound-before-list", None, "Pending", "95")),
        t_reconfirm + secs(4),
    );
    assert_eq!(
        index.count_at(true, t_reconfirm + secs(4)),
        UnscheduledPodBacklog::Fresh(3),
    );

    // An event at the reconfirmed watermark (`rv == 103`) neither mutates `live`
    // nor renews freshness after a failed reconfirmation, whereas a newer watch
    // event (`rv == 104`) proves the watch live and suppresses in-flight failure.
    let t_fail2 = t_reconfirm + secs(5);
    assert!(index.mark_reconfirm_failed_at(t_fail2, t_fail2));
    index.apply_at(
        &Event::Apply(pod_rv("pod-a", None, "Pending", "103")),
        t_reconfirm + secs(40),
    );
    assert_eq!(index.count_at(true, t_reconfirm + secs(40)), stale(3, 40));
    let t_in_flight = t_reconfirm + secs(41);
    index.apply_at(
        &Event::Apply(pod_rv("pod-a", None, "Pending", "104")),
        t_in_flight + secs(1),
    );
    assert!(!index.mark_reconfirm_failed_at(t_in_flight, t_in_flight + secs(2)));
    assert_eq!(
        index.count_at(true, t_in_flight + secs(2)),
        UnscheduledPodBacklog::Fresh(3),
    );

    assert!(index.reconfirm_at(
        Some("105"),
        [],
        &[],
        t_in_flight + secs(5),
        t_in_flight + secs(5),
    ));
    // Once drained below the ceiling, a late in-flight `LIST` failure does not
    // wedge `count_at` into `Stale { last_count: 0 }`.
    assert!(!index.mark_reconfirm_failed_at(t_in_flight, t_in_flight + secs(6)));
    assert_eq!(
        index.count_at(true, t_in_flight + secs(600)),
        UnscheduledPodBacklog::Fresh(0),
    );
}

#[test]
fn live_event_clears_watch_error_staleness() {
    let t0 = Instant::now();
    let index = seeded_at([pod("pod-a", None, "Pending", false)], t0);
    index.mark_watch_error_at(t0);

    index.apply_at(
        &Event::Apply(pod("pod-a", Some("node-1"), "Pending", false)),
        t0 + Duration::from_secs(3),
    );
    assert_eq!(
        index.count_at(true, t0 + Duration::from_secs(4)),
        UnscheduledPodBacklog::Fresh(0),
    );
}
