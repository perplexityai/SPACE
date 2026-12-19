use std::sync::{Arc, atomic::Ordering};

use axum::http::StatusCode;
use kube::runtime::watcher::Event;
use pplx_space_test_env::TestResult;
use tokio::sync::Notify;

use super::harness::{
    ScriptedGet, build_harness, emit, pod_with_uid, status_json, wait_subscriber,
};
use super::*;

#[tokio::test(start_paused = true)]
async fn early_reflector_wakeup_near_deadline_clamps_get_and_does_not_stack_deadline_get()
-> TestResult {
    let pod_name = "space-sbx-near-deadline-g1";
    let expected_uid = PodUid::parse("target-uid-1")?;
    for (wake_ms, replies, expected_outcome, expected_gets, expected_elapsed) in [
        (
            // Remaining = 500ms (< 2s): shortened early GET times out at deadline, so the single
            // full-budget 2s deadline GET still runs and observes 404.
            2500,
            vec![
                ScriptedGet::Hang,
                ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
            ],
            K8sBlockingDeleteOutcome::Deleted,
            2,
            Duration::from_secs(3),
        ),
        (
            // Remaining = 500ms: fast 404 on the shortened early GET returns immediately.
            2500,
            vec![ScriptedGet::Reply(
                StatusCode::NOT_FOUND,
                status_json(404, "NotFound"),
            )],
            K8sBlockingDeleteOutcome::Deleted,
            1,
            Duration::from_millis(2500),
        ),
        (
            // Remaining = 50ms (< 200ms RTT floor): skips early GET and issues only the deadline GET.
            2950,
            vec![ScriptedGet::Reply(
                StatusCode::NOT_FOUND,
                status_json(404, "NotFound"),
            )],
            K8sBlockingDeleteOutcome::Deleted,
            1,
            Duration::from_secs(3),
        ),
        (
            // Remaining = 2000ms (full 2s fallback budget): early GET times out right at deadline
            // and must not stack a second 2s deadline GET.
            1000,
            vec![ScriptedGet::Hang],
            K8sBlockingDeleteOutcome::TimedOut,
            1,
            Duration::from_secs(3),
        ),
    ] {
        let target = pod_with_uid(pod_name, expected_uid.as_str());
        let mut h = build_harness(
            vec![target.clone()],
            target.clone(),
            replies,
            Duration::from_secs(3),
        )?;
        let started = Instant::now();
        let del = h
            .substrate
            .k8s_blocking_delete_sandbox_pod_if_uid(pod_name, &expected_uid);
        let drv = async {
            h.delete_seen.notified().await;
            wait_subscriber(&h.publisher).await;
            tokio::time::sleep(Duration::from_millis(wake_ms)).await;
            emit(&mut h.writer, &h.publisher, Event::Delete(target.into()));
        };
        let (outcome, ()) =
            tokio::time::timeout(Duration::from_secs(60), async { tokio::join!(del, drv) })
                .await
                .expect("delete confirmation timed out");
        assert_eq!(outcome?, expected_outcome, "wake_ms={wake_ms}");
        assert_eq!(
            h.gets.load(Ordering::SeqCst),
            expected_gets,
            "wake_ms={wake_ms}"
        );
        assert_eq!(started.elapsed(), expected_elapsed, "wake_ms={wake_ms}");
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn inconclusive_early_get_retries_once_after_backoff_then_caps_to_deadline() -> TestResult {
    enum Case {
        Transient429Recovers,
        TransientTimeoutRecovers,
        Sustained429SleepsToDeadline,
        BackoffCrossesDeadlineStillRunsFinalGet,
    }
    for case in [
        Case::Transient429Recovers,
        Case::TransientTimeoutRecovers,
        Case::Sustained429SleepsToDeadline,
        Case::BackoffCrossesDeadlineStillRunsFinalGet,
    ] {
        let pod_name = "space-sbx-inconclusive-g1";
        let expected_uid = PodUid::parse("target-uid-1")?;
        let target = pod_with_uid(pod_name, expected_uid.as_str());
        let (timeout, replies, expected_outcome, expected_gets, max_elapsed, min_elapsed) =
            match case {
                Case::Transient429Recovers => (
                    Duration::from_secs(30),
                    vec![
                        ScriptedGet::Reply(
                            StatusCode::TOO_MANY_REQUESTS,
                            status_json(429, "TooManyRequests"),
                        ),
                        ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
                    ],
                    K8sBlockingDeleteOutcome::Deleted,
                    2,
                    Duration::from_secs(2),
                    Duration::from_millis(500),
                ),
                Case::TransientTimeoutRecovers => (
                    Duration::from_secs(30),
                    vec![
                        ScriptedGet::Hang,
                        ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
                    ],
                    K8sBlockingDeleteOutcome::Deleted,
                    2,
                    Duration::from_secs(4),
                    K8S_BLOCKING_DELETE_FALLBACK_GET_TIMEOUT + Duration::from_millis(500),
                ),
                Case::Sustained429SleepsToDeadline => (
                    Duration::from_secs(30),
                    vec![
                        ScriptedGet::Reply(
                            StatusCode::TOO_MANY_REQUESTS,
                            status_json(429, "TooManyRequests"),
                        ),
                        ScriptedGet::Reply(
                            StatusCode::TOO_MANY_REQUESTS,
                            status_json(429, "TooManyRequests"),
                        ),
                        ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
                    ],
                    K8sBlockingDeleteOutcome::Deleted,
                    3,
                    Duration::from_secs(31),
                    Duration::from_secs(30),
                ),
                // Wake immediately with 3s remaining (>= 500ms backoff + 2s GET budget) so the
                // 429 enters retry backoff; advancing paused time past the 3s deadline during
                // backoff skips the retry (`return None`) while still running the final deadline GET.
                Case::BackoffCrossesDeadlineStillRunsFinalGet => (
                    Duration::from_secs(3),
                    vec![
                        ScriptedGet::Reply(
                            StatusCode::TOO_MANY_REQUESTS,
                            status_json(429, "TooManyRequests"),
                        ),
                        ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
                    ],
                    K8sBlockingDeleteOutcome::Deleted,
                    2,
                    Duration::from_secs(4),
                    Duration::from_secs(3),
                ),
            };
        let mut h = build_harness(vec![target.clone()], target.clone(), replies, timeout)?;
        let first_get = Arc::new(Notify::new());
        if matches!(case, Case::BackoffCrossesDeadlineStillRunsFinalGet) {
            *h.get_notifies.lock().expect("notifies") = vec![Arc::clone(&first_get)];
        }

        let started = Instant::now();
        let del = h
            .substrate
            .k8s_blocking_delete_sandbox_pod_if_uid(pod_name, &expected_uid);
        let drv = async {
            h.delete_seen.notified().await;
            wait_subscriber(&h.publisher).await;
            emit(&mut h.writer, &h.publisher, Event::Delete(target.into()));
            if matches!(case, Case::BackoffCrossesDeadlineStillRunsFinalGet) {
                first_get.notified().await;
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
                tokio::time::advance(Duration::from_secs(3)).await;
            }
        };
        let (outcome, ()) =
            tokio::time::timeout(Duration::from_secs(60), async { tokio::join!(del, drv) })
                .await
                .expect("delete confirmation timed out");
        assert_eq!(outcome?, expected_outcome);
        assert_eq!(h.gets.load(Ordering::SeqCst), expected_gets);
        let elapsed = started.elapsed();
        assert!(
            elapsed >= min_elapsed && elapsed <= max_elapsed,
            "elapsed {elapsed:?} outside [{min_elapsed:?}, {max_elapsed:?}]"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn flapping_stale_uids_stop_at_early_get_cap_and_sleep_to_deadline() -> TestResult {
    let pod_name = "space-sbx-flap-g1";
    let expected_uid = PodUid::parse("target-uid-1")?;
    let target = pod_with_uid(pod_name, expected_uid.as_str());
    let target_val = serde_json::to_value(&target)?;
    let mut h = build_harness(
        vec![],
        target.clone(),
        vec![
            ScriptedGet::Reply(
                StatusCode::TOO_MANY_REQUESTS,
                status_json(429, "TooManyRequests"),
            ),
            ScriptedGet::Reply(StatusCode::OK, target_val.clone()),
            ScriptedGet::Reply(StatusCode::OK, target_val.clone()),
            ScriptedGet::Reply(StatusCode::OK, target_val),
            ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
        ],
        Duration::from_secs(30),
    )?;
    let notifies: Vec<Arc<Notify>> = (0..K8S_BLOCKING_DELETE_MAX_EARLY_GETS + 1)
        .map(|_| Arc::new(Notify::new()))
        .collect();
    *h.get_notifies.lock().expect("notifies") = notifies.clone();

    let started = Instant::now();
    let deadline = started + Duration::from_secs(30);
    let teardown_deadline = deadline + Duration::from_secs(30);
    let del = h.substrate.k8s_blocking_delete_sandbox_pod_until_detailed(
        pod_name,
        "suspend",
        Some((expected_uid.as_str(), None)),
        ConfirmationDeadline::internal(deadline),
        Some(teardown_deadline),
    );
    let drv = async {
        h.delete_seen.notified().await;
        for (idx, notify_idx) in [(0, 1), (1, 2)] {
            wait_subscriber(&h.publisher).await;
            let stale = pod_with_uid(pod_name, &format!("stale-uid-{idx}"));
            emit(&mut h.writer, &h.publisher, Event::Apply(stale.into()));
            notifies[notify_idx].notified().await;
        }
        notifies[3].notified().await;
        let extra = pod_with_uid(pod_name, "stale-uid-overflow");
        emit(&mut h.writer, &h.publisher, Event::Apply(extra.into()));
    };
    let (outcome, ()) =
        tokio::time::timeout(Duration::from_secs(90), async { tokio::join!(del, drv) })
            .await
            .expect("delete confirmation timed out");
    assert_eq!(outcome?.into_public(), K8sBlockingDeleteOutcome::Deleted);
    assert_eq!(
        h.gets.load(Ordering::SeqCst),
        K8S_BLOCKING_DELETE_MAX_EARLY_GETS + 2,
        "combined early GETs across both suspend windows must stop at K8S_BLOCKING_DELETE_MAX_EARLY_GETS before each window's deadline GET"
    );
    assert_eq!(started.elapsed(), Duration::from_secs(60));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn caller_enforced_deadline_allows_immediate_sub_floor_early_get_within_budget() -> TestResult
{
    let pod_name = "space-sbx-caller-deadline-g1";
    let expected_uid = PodUid::parse("target-uid-1")?;
    let target = pod_with_uid(pod_name, expected_uid.as_str());
    let mut h = build_harness(
        vec![target.clone()],
        target.clone(),
        vec![ScriptedGet::Reply(
            StatusCode::NOT_FOUND,
            status_json(404, "NotFound"),
        )],
        Duration::from_secs(30),
    )?;
    let started = Instant::now();
    let deadline = started + Duration::from_secs(3);
    let del = tokio::time::timeout_at(
        deadline,
        h.substrate.k8s_blocking_delete_sandbox_pod_until_detailed(
            pod_name,
            "projection_cleanup",
            Some((expected_uid.as_str(), None)),
            ConfirmationDeadline {
                at: deadline,
                caller_enforced: true,
            },
            None,
        ),
    );
    let drv = async {
        h.delete_seen.notified().await;
        wait_subscriber(&h.publisher).await;
        // 150ms remaining (< 200ms internal RTT floor): must still issue the
        // early GET before the outer timeout_at cancels cleanup at 3s.
        tokio::time::sleep(Duration::from_millis(2850)).await;
        emit(&mut h.writer, &h.publisher, Event::Delete(target.into()));
    };
    let (outcome, ()) = tokio::join!(del, drv);
    assert_eq!(
        outcome
            .expect("outer timeout_at must not cancel before confirmation")?
            .into_public(),
        K8sBlockingDeleteOutcome::Deleted
    );
    assert_eq!(h.gets.load(Ordering::SeqCst), 1);
    assert_eq!(started.elapsed(), Duration::from_millis(2850));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn terminal_delete_confirmation_retires_row_on_both_sides_of_early_get_floor() -> TestResult {
    use std::sync::atomic::AtomicUsize;

    use axum::http::Method;
    use pplx_space_sandbox_test_fixtures::{
        insert_running_k8s_execution, insert_unplaced_k8s_sandbox,
    };

    use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
    use crate::pod_reflector::{PodEventSignal, PodEvents};
    use crate::sandbox_pod_view::{SandboxPodView, sandbox_pod_cache};
    use crate::test_fixtures::{
        kube_status, pod_path, pod_reply, sandbox_pod, scripted_kube_client,
        substrate_with_inventory_caches_and_pool,
    };
    use crate::wait_ready::{PodIpWaitOutcome, PodProxyWaitTarget, PreIpWaitOptions};

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    for remaining_ms in [150u64, 250u64] {
        let sandbox_id = SandboxId::new();
        let pod_name = format!("space-sbx-term-floor-{remaining_ms}-g1");
        let pod_uid = format!("term-floor-uid-{remaining_ms}");
        insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
        insert_running_k8s_execution(&db.pool, sandbox_id, 1, &pod_name, &pod_uid, None, true)
            .await?;

        let deleted = Arc::new(AtomicUsize::new(0));
        let confirm_gets = Arc::new(AtomicUsize::new(0));
        let delete_notify = Arc::new(Notify::new());
        let failed_pod = sandbox_pod(&pod_name, &pod_uid, sandbox_id, 1, "Failed", None);
        let (reply_deleted, reply_confirm_gets, reply_notify, reply_pod, reply_path) = (
            Arc::clone(&deleted),
            Arc::clone(&confirm_gets),
            Arc::clone(&delete_notify),
            failed_pod.clone(),
            pod_path(&pod_name),
        );
        let (client, _) = scripted_kube_client(move |request| {
            if request.method == Method::GET && request.path == reply_path {
                if reply_deleted.load(Ordering::SeqCst) > 0 {
                    reply_confirm_gets.fetch_add(1, Ordering::SeqCst);
                    kube_status(StatusCode::NOT_FOUND, "NotFound")
                } else {
                    pod_reply(&reply_pod)
                }
            } else if request.method == Method::DELETE && request.path == reply_path {
                reply_deleted.fetch_add(1, Ordering::SeqCst);
                reply_notify.notify_one();
                kube_status(StatusCode::OK, "Success")
            } else {
                kube_status(StatusCode::BAD_REQUEST, "BadRequest")
            }
        });
        let mut substrate =
            substrate_with_inventory_caches_and_pool(Vec::new(), Vec::new(), db.pool.clone());
        let (pod_store, pod_indexes, mut writer) = sandbox_pod_cache();
        writer.apply_watcher_event(&Event::Init);
        writer.apply_watcher_event(&Event::InitDone);
        let (pod_events, events_tx, _subscribed) = PodEvents::for_test_with_sender();
        substrate.k8s.client = client;
        substrate.pod_store = pod_store;
        substrate.pod_network_slots = pod_indexes.network_slots;
        substrate.pod_client_index = pod_indexes.client_pods;
        substrate.pod_events = pod_events;
        // Ensure the caller's readiness deadline (not TEST_BLOCKING_DELETE_TIMEOUT's
        // 20 ms default) is the active blocking-delete deadline.
        substrate.k8s.k8s_blocking_delete_timeout = DEFAULT_K8S_BLOCKING_DELETE_TIMEOUT;

        let deadline = Instant::now() + Duration::from_millis(900);
        let target = PodProxyWaitTarget {
            generation: 1,
            pod_name: &pod_name,
            pod_uid: Some(&pod_uid),
        };
        let drv = async {
            // Wait until `reflect_until_pod_ip_assigned` has subscribed inside
            // `timeout_at(deadline, raced)` rather than racing the cached precheck.
            tokio::time::timeout(Duration::from_secs(2), async {
                while events_tx.receiver_count() == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("reflector subscriber did not register in time");
            writer.apply_watcher_event(&Event::Apply(SandboxPodView::from(failed_pod.clone())));
            let _ = events_tx.send(PodEventSignal::Pod(pod_name.clone()));
            tokio::time::timeout(Duration::from_secs(2), delete_notify.notified())
                .await
                .expect("readiness cleanup did not issue DELETE before timeout");
            let emit_at = deadline
                .checked_sub(Duration::from_millis(remaining_ms))
                .expect("remaining_ms fits within readiness budget");
            tokio::time::sleep_until(emit_at).await;
            writer.apply_watcher_event(&Event::Delete(SandboxPodView::from(failed_pod)));
            let _ = events_tx.send(PodEventSignal::Pod(pod_name.clone()));
        };
        let wait = substrate.wait_for_pod_ip_assignment(
            SandboxApiMetricIdentity::native("create"),
            sandbox_id,
            &target,
            deadline,
            None,
            PreIpWaitOptions::default(),
        );
        let ((), resolved) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(drv, wait) })
                .await
                .expect("readiness regression test timed out");
        assert!(
            matches!(resolved?, PodIpWaitOutcome::TimedOut),
            "remaining_ms={remaining_ms}"
        );
        assert_eq!(
            deleted.load(Ordering::SeqCst),
            1,
            "remaining_ms={remaining_ms}"
        );
        assert_eq!(
            confirm_gets.load(Ordering::SeqCst),
            1,
            "remaining_ms={remaining_ms} must issue confirmation GET before outer timeout_at"
        );
        assert!(
            substrate
                .store
                .active_execution_status(sandbox_id)
                .await?
                .is_none(),
            "remaining_ms={remaining_ms} must retire active execution row"
        );
    }
    Ok(())
}
