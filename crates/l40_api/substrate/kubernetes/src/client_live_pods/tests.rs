use std::collections::HashSet;

use k8s_openapi::api::core::v1::Pod;
use kube::runtime::watcher::Event;
use pplx_space_accounts::ClientId;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_pod::{
    SANDBOX_CHECKPOINT_ANNOTATION, SANDBOX_CLIENT_ID_LABEL, SANDBOX_ID_ANNOTATION,
};

use super::*;

fn id(value: &str) -> ClientId {
    ClientId::parse(value).expect("valid id")
}

/// A sandbox pod for `sandbox`, labeled `client` when set, in `phase`.
fn pod(
    name: &str,
    sandbox: SandboxId,
    client: Option<&str>,
    phase: &str,
    deleting: bool,
) -> SandboxPodView {
    let mut labels = serde_json::Map::new();
    if let Some(client) = client {
        labels.insert(SANDBOX_CLIENT_ID_LABEL.into(), client.into());
    }
    let mut metadata = serde_json::json!({
        "name": name,
        "namespace": "space",
        "labels": labels,
        "annotations": { SANDBOX_ID_ANNOTATION: sandbox.to_string() },
    });
    if deleting {
        metadata["deletionTimestamp"] = "2026-10-30T00:00:00Z".into();
    }
    let pod: Pod = serde_json::from_value(serde_json::json!({
        "metadata": metadata,
        "spec": { "containers": [] },
        "status": { "phase": phase },
    }))
    .expect("valid pod");
    pod.into()
}

fn seeded(pods: impl IntoIterator<Item = SandboxPodView>) -> ClientLivePods {
    let index = ClientLivePods::default();
    index.apply(&Event::Init);
    for pod in pods {
        index.apply(&Event::InitApply(pod));
    }
    index.apply(&Event::InitDone);
    index
}

fn count(
    index: &ClientLivePods,
    ids: &CountedIds,
    activating: Option<SandboxId>,
) -> LiveSandboxCount {
    let pending = HashSet::new();
    index.count(
        ids,
        &LiveCountExclusions {
            activating,
            already_pending: &pending,
        },
        true,
    )
}

/// A client's count is its distinct sandboxes with a live pod carrying its
/// label: a pending pod counts, a terminal or deleting one doesn't, and two
/// pods of one sandbox count once.
#[test]
fn counts_distinct_sandboxes_with_a_live_labeled_pod() {
    let (a, b, c, d) = (
        SandboxId::new(),
        SandboxId::new(),
        SandboxId::new(),
        SandboxId::new(),
    );
    let index = seeded([
        pod("a-1", a, Some("alpha"), "Running", false),
        // A restore pod beside the old one: still one sandbox.
        pod("a-2", a, Some("alpha"), "Pending", false),
        pod("b-1", b, Some("alpha"), "Running", true),
        pod("c-1", c, Some("alpha"), "Succeeded", false),
        pod("d-1", d, Some("beta"), "Running", false),
        pod("unlabeled", SandboxId::new(), None, "Running", false),
    ]);
    let alpha = CountedIds::Exactly(vec![id("alpha")]);
    assert_eq!(count(&index, &alpha, None), LiveSandboxCount::Known(1));
    assert_eq!(
        count(&index, &CountedIds::Exactly(vec![id("beta")]), None),
        LiveSandboxCount::Known(1)
    );
}

/// A pod that starts deleting stops counting at once, so a pod stuck
/// terminating on a lost node never holds its client's slot.
#[test]
fn a_deleting_pod_stops_counting() {
    let sandbox = SandboxId::new();
    let index = seeded([pod("a-1", sandbox, Some("alpha"), "Running", false)]);
    let alpha = CountedIds::Exactly(vec![id("alpha")]);
    assert_eq!(count(&index, &alpha, None), LiveSandboxCount::Known(1));
    index.apply(&Event::Apply(pod(
        "a-1",
        sandbox,
        Some("alpha"),
        "Running",
        true,
    )));
    assert_eq!(count(&index, &alpha, None), LiveSandboxCount::Known(0));
}

/// The sandbox being activated never counts against its own activation, so
/// reaching or replacing a sandbox the client already holds is never refused
/// (RFC Decision 5); nor does one the pending set already counts.
#[test]
fn the_activating_sandbox_and_pending_ones_never_count() {
    let (a, b) = (SandboxId::new(), SandboxId::new());
    let index = seeded([
        pod("a-1", a, Some("alpha"), "Running", false),
        pod("b-1", b, Some("alpha"), "Running", false),
    ]);
    let alpha = CountedIds::Exactly(vec![id("alpha")]);
    assert_eq!(count(&index, &alpha, Some(a)), LiveSandboxCount::Known(1));
    let pending = HashSet::from([b]);
    assert_eq!(
        index.count(
            &alpha,
            &LiveCountExclusions {
                activating: Some(a),
                already_pending: &pending,
            },
            true,
        ),
        LiveSandboxCount::Known(0)
    );
}

/// `unknown` counts every id outside the key set except `native`.
#[test]
fn unknown_counts_every_unlisted_id_but_native() {
    let index = seeded([
        pod("listed", SandboxId::new(), Some("alpha"), "Running", false),
        pod(
            "unlisted",
            SandboxId::new(),
            Some("gamma"),
            "Running",
            false,
        ),
        pod(
            "anonymous",
            SandboxId::new(),
            Some("unknown"),
            "Running",
            false,
        ),
        pod("native", SandboxId::new(), Some("native"), "Running", false),
    ]);
    assert_eq!(
        count(&index, &CountedIds::AllExcept(vec![id("alpha")]), None),
        LiveSandboxCount::Known(2)
    );
}

/// A sandbox leaves its client's set only when its last qualifying pod does,
/// and repeated or terminal events land idempotently.
#[test]
fn a_sandbox_leaves_with_its_last_live_pod() {
    let a = SandboxId::new();
    let index = seeded([
        pod("a-1", a, Some("alpha"), "Running", false),
        pod("a-2", a, Some("alpha"), "Pending", false),
    ]);
    let alpha = CountedIds::Exactly(vec![id("alpha")]);
    index.apply(&Event::Apply(pod(
        "a-1",
        a,
        Some("alpha"),
        "Running",
        false,
    )));
    index.apply(&Event::Delete(pod(
        "a-1",
        a,
        Some("alpha"),
        "Running",
        false,
    )));
    assert_eq!(count(&index, &alpha, None), LiveSandboxCount::Known(1));
    index.apply(&Event::Apply(pod("a-2", a, Some("alpha"), "Failed", false)));
    assert_eq!(count(&index, &alpha, None), LiveSandboxCount::Known(0));
    index.apply(&Event::Delete(pod(
        "a-2",
        a,
        Some("alpha"),
        "Failed",
        false,
    )));
    assert_eq!(count(&index, &alpha, None), LiveSandboxCount::Known(0));
}

/// A re-list swaps in whole at `InitDone`, so a pod deleted during a watch
/// gap stops counting; until the list completes the count isn't trusted.
#[test]
fn a_relist_replaces_the_index_when_it_completes() {
    let (a, b) = (SandboxId::new(), SandboxId::new());
    let index = seeded([pod("a-1", a, Some("alpha"), "Running", false)]);
    let alpha = CountedIds::Exactly(vec![id("alpha")]);
    index.apply(&Event::Init);
    assert!(
        !index.is_watch_failing(),
        "a healthy re-list does not mark the watch as failing"
    );
    index.apply(&Event::InitApply(pod(
        "b-1",
        b,
        Some("alpha"),
        "Running",
        false,
    )));
    assert_eq!(
        count(&index, &alpha, Some(b)),
        LiveSandboxCount::Unknown(LiveSandboxCountUnknown::PodCacheStale)
    );
    index.apply(&Event::InitDone);
    assert_eq!(count(&index, &alpha, Some(b)), LiveSandboxCount::Known(0));
    assert_eq!(count(&index, &alpha, Some(a)), LiveSandboxCount::Known(1));
}

/// A cold reflector answers unknown, and so does one whose watch failed,
/// until the next event shows it's delivering again.
#[test]
fn a_cold_or_failing_reflector_answers_unknown() {
    let index = seeded([pod(
        "a-1",
        SandboxId::new(),
        Some("alpha"),
        "Running",
        false,
    )]);
    let alpha = CountedIds::Exactly(vec![id("alpha")]);
    let pending = HashSet::new();
    let exclusions = LiveCountExclusions {
        activating: None,
        already_pending: &pending,
    };
    assert_eq!(
        index.count(&alpha, &exclusions, false),
        LiveSandboxCount::Unknown(LiveSandboxCountUnknown::PodCacheCold)
    );
    assert_eq!(index.healthy_watch_generation(false), None);
    assert_eq!(
        index.count(&alpha, &exclusions, true),
        LiveSandboxCount::Known(1)
    );
    let gen_seeded = index
        .healthy_watch_generation(true)
        .expect("seeded ready watch is healthy");
    index.mark_watch_error();
    assert!(index.is_watch_failing());
    let first_error_at = index
        .watch_failing_since()
        .expect("watch_failing_since must record onset");
    index.mark_watch_error();
    assert_eq!(
        index.watch_failing_since(),
        Some(first_error_at),
        "repeated watch errors must preserve continuous error onset"
    );
    assert_eq!(
        index.count(&alpha, &exclusions, true),
        LiveSandboxCount::Unknown(LiveSandboxCountUnknown::PodCacheStale)
    );
    assert_eq!(index.healthy_watch_generation(true), None);
    index.apply(&Event::Apply(pod(
        "b-1",
        SandboxId::new(),
        Some("alpha"),
        "Pending",
        false,
    )));
    assert!(!index.is_watch_failing());
    assert_eq!(index.watch_failing_since(), None);
    assert_eq!(
        index.count(&alpha, &exclusions, true),
        LiveSandboxCount::Known(2),
        "an event after the error shows the watch is delivering again"
    );
    let gen_recovered = index
        .healthy_watch_generation(true)
        .expect("live Apply clears watch_failing with a bumped generation");
    assert!(gen_recovered > gen_seeded);
    // A live Delete after a watch fault also restores watch health with a new generation.
    index.mark_watch_error();
    assert_eq!(index.healthy_watch_generation(true), None);
    index.apply(&Event::Delete(pod(
        "b-1",
        SandboxId::new(),
        Some("alpha"),
        "Pending",
        false,
    )));
    let gen_after_delete = index
        .healthy_watch_generation(true)
        .expect("live Delete clears watch_failing with a bumped generation");
    assert!(gen_after_delete > gen_recovered);
    // A healthy re-list (`Init` without a preceding error) leaves
    // `is_watch_failing` false while `healthy_watch_generation` and `count`
    // treat the cache as rebuilding until `InitDone`; a re-list after an error
    // keeps `is_watch_failing` true until `InitDone`.
    index.apply(&Event::Init);
    assert!(!index.is_watch_failing());
    let relist_since = index
        .unhealthy_since()
        .expect("re-list records unhealthy onset");
    assert_eq!(index.healthy_watch_generation(true), None);
    index.mark_watch_error();
    assert_eq!(
        index.unhealthy_since(),
        Some(relist_since),
        "later watch error preserves earlier continuous unhealthy onset"
    );
    index.apply(&Event::Init);
    assert!(index.is_watch_failing());
    assert_eq!(index.unhealthy_since(), Some(relist_since));
    assert_eq!(index.healthy_watch_generation(true), None);
    index.apply(&Event::InitApply(pod(
        "c-1",
        SandboxId::new(),
        Some("alpha"),
        "Running",
        false,
    )));
    assert!(index.is_watch_failing());
    assert_eq!(
        index.count(&alpha, &exclusions, true),
        LiveSandboxCount::Unknown(LiveSandboxCountUnknown::PodCacheStale),
        "the old index serves until the re-list completes"
    );
    assert_eq!(index.healthy_watch_generation(true), None);
    index.apply(&Event::InitDone);
    assert!(!index.is_watch_failing());
    assert_eq!(index.unhealthy_since(), None);
    assert_eq!(
        index.count(&alpha, &exclusions, true),
        LiveSandboxCount::Known(1)
    );
    let gen_relisted = index
        .healthy_watch_generation(true)
        .expect("completed re-list restores healthy watch generation");
    assert!(gen_relisted > gen_after_delete);
}

/// A drain's stopped re-placement pod runs no VM, so it never counts while
/// it waits for the drain to release it; an ordinary pod beside it does.
#[test]
fn a_stopped_re_placement_pod_never_counts() {
    let (placed, running) = (SandboxId::new(), SandboxId::new());
    let re_placement: Pod = serde_json::from_value(serde_json::json!({
        "metadata": {
            "name": "a-1",
            "namespace": "space",
            "labels": { SANDBOX_CLIENT_ID_LABEL: "alpha" },
            "annotations": {
                SANDBOX_ID_ANNOTATION: placed.to_string(),
                SANDBOX_CHECKPOINT_ANNOTATION: STOPPED_MATERIALIZATION_CHECKPOINT,
            },
        },
        "spec": { "containers": [] },
        "status": { "phase": "Running" },
    }))
    .expect("valid pod");
    let index = seeded([
        re_placement.into(),
        pod("b-1", running, Some("alpha"), "Running", false),
    ]);
    let alpha = CountedIds::Exactly(vec![id("alpha")]);
    assert_eq!(count(&index, &alpha, None), LiveSandboxCount::Known(1));
}

/// `count_usage` sums declared pod memory per distinct sandbox, falls back when
/// the annotation is absent, deduplicates multiple pods for the same sandbox by
/// max declared size, and respects activating/pending exclusions.
#[test]
fn count_usage_sums_mixed_declared_memory_and_deduplicates_sandboxes() {
    let pod_with_memory =
        |name: &str, sandbox: SandboxId, client: &str, memory_mib: Option<u64>| {
            let mut annotations = serde_json::Map::new();
            annotations.insert(
                SANDBOX_ID_ANNOTATION.to_string(),
                serde_json::Value::String(sandbox.to_string()),
            );
            if let Some(memory_mib) = memory_mib {
                annotations.insert(
                    pplx_space_sandbox_pod::SANDBOX_MEMORY_MIB_ANNOTATION.to_string(),
                    serde_json::Value::String(memory_mib.to_string()),
                );
            }
            let raw: Pod = serde_json::from_value(serde_json::json!({
                "metadata": {
                    "name": name,
                    "namespace": "space",
                    "labels": { SANDBOX_CLIENT_ID_LABEL: client },
                    "annotations": annotations,
                },
                "spec": { "containers": [] },
                "status": { "phase": "Running" },
            }))
            .expect("valid pod");
            SandboxPodView::from(raw)
        };

    let (small, large, unannotated, pending_sbx) = (
        SandboxId::new(),
        SandboxId::new(),
        SandboxId::new(),
        SandboxId::new(),
    );
    let index = seeded([
        pod_with_memory("small-1", small, "alpha", Some(512)),
        // Two pods for `large` (e.g. replacement in flight): counted once at max (4096).
        pod_with_memory("large-1", large, "alpha", Some(2048)),
        pod_with_memory("large-2", large, "alpha", Some(4096)),
        // Missing annotation uses fallback (1024).
        pod_with_memory("unannotated-1", unannotated, "alpha", None),
        // Excluded via already_pending.
        pod_with_memory("pending-1", pending_sbx, "alpha", Some(8192)),
        // Different client: not counted for alpha.
        pod_with_memory("other-1", SandboxId::new(), "beta", Some(16384)),
    ]);

    let alpha = CountedIds::Exactly(vec![id("alpha")]);
    let already_pending = HashSet::from([pending_sbx]);
    let exclusions = LiveCountExclusions {
        activating: None,
        already_pending: &already_pending,
    };
    assert_eq!(
        index.count_usage(&alpha, &exclusions, 1024, true),
        LiveSandboxUsage::Known {
            count: 3,
            memory_mib: 512 + 4096 + 1024,
        }
    );
}
