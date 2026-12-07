//! A committed generation's first pass deciding it, under a node-wide binding:
//! the fake nft refuses 13 on slots while the trial namespace holds it.

use pplx_space_metrics_emit::test_capture::{capture_counters_guard, capture_values};

use super::start::{Launched, acknowledged, bind_all, launcher, pooled, start};
use super::*;

const REFUSES_13: Option<Fault> = Some(Fault::RefusesFrom(13));

fn sidecar(bound: &Bound, suffix: &str) -> PathBuf {
    bound.path.with_extension(format!("{suffix}.json"))
}

fn recorded(bound: &Bound) -> Option<u64> {
    let sync = bound.service.firewall_sync.as_ref();
    let current = sync.map(|sync| sync.assignments.current());
    current
        .and_then(Result::ok)
        .flatten()
        .map(|current| current.generation)
}

/// What the gauge reads now.
fn gauge(bound: &Bound) -> Vec<f64> {
    let sync = bound.service.firewall_sync.clone().unwrap();
    let values = capture_values(|| sync.report_refused());
    values.into_iter().map(|value| value.value).collect()
}

/// Each install fallback counted, by outcome.
fn fallbacks(counters: Vec<pplx_space_metrics_emit::test_capture::CapturedCounter>) -> Vec<String> {
    let counted = counters.into_iter();
    let fallback = counted.filter(|c| c.name == "node_mgr.firewall_rules.install_fallback");
    fallback.flat_map(|counter| counter.tags).collect()
}

/// `round`'s question about 13, alone.
async fn ask_13(bound: &Bound, round: u64) -> SyncFirewallRulesResponse {
    let asked = SyncFirewallRulesRequest {
        assignment: None,
        question: ask(round, 13),
        ..delivery(13)
    };
    sync(&bound.service, asked).await.unwrap()
}

/// The node's refusal of 13, as `round` reports it.
fn refused_13(round: u64) -> Option<FirewallRulesObservation> {
    Some(FirewallRulesObservation {
        node_id: NODE.to_string(),
        round: Some(round),
        assignment_generation: Some(13),
        revision_id: Uuid::from_u128(13).to_string(),
        manager_epoch: Some(EPOCH),
        extra_namespaces: Some(0),
        install_refused: REFUSAL.into(),
        ..FirewallRulesObservation::default()
    })
}

/// A launch on the lowest ready slot, and what it ran under.
async fn launch(bound: &mut Bound) -> (Result<(), Status>, Launched) {
    let lease = pooled(&bound.service).await;
    let launched = launcher(bound, &lease, acknowledged);
    let link = bound.host.link(lease.slot);
    (start(&bound.service, &lease, &link).await, launched)
}

/// Stops the binding as a crash would, then binds a fresh one over the same
/// record and two ready slots, and waits for its startup pass.
async fn restart(bound: &mut Bound) {
    let ended = bound.service.firewall_sync.clone().unwrap().ended.clone();
    bound.service.pool.shutdown_token.cancel();
    bounded(ended.cancelled()).await;
    let mut service = service_for_unit_tests().await;
    service.pool = NetworkPool::open_in_memory_for_test(NetworkPoolConfig::new(2));
    for slot in 0..2 {
        set_slot(&service.pool, slot, SlotState::Ready, 1);
    }
    bound.service = rebind(service, BoundSlots::All, &bound.path, &bound.host, WAIT);
    settled(&bound.service).await;
}

// Catches a node that keeps a generation nft refused on every slot, so it
// refuses every launch; a revert that leaves anything but the record before
// it (with none, no file, so launches go unchecked); a refusal that a round,
// the gauge or the counter doesn't show; a redelivery not tried again; or a
// refusal that outlives a newer generation the node keeps.
#[tokio::test]
async fn a_generation_refused_on_every_slot_goes_back_to_the_record_before_it() {
    for before in [Some(12), None] {
        let mut bound = bind_all(REFUSES_13, before).await;
        let record = std::fs::read(&bound.path).ok();
        let counters = capture_counters_guard();
        assert_eq!(
            sync_all(&bound.service, 13).await,
            FirewallAssignmentAcceptance::Committed
        );
        settled(&bound.service).await;
        assert_eq!(recorded(&bound), before, "{before:?}");
        assert_eq!(std::fs::read(&bound.path).ok(), record, "{before:?}");
        assert!(!sidecar(&bound, "fallback").exists());
        assert_eq!(fallbacks(counters.finish()), ["outcome:reverted"]);
        assert_eq!(gauge(&bound), [1.0]);
        assert_eq!(ask_13(&bound, 7).await.observation, refused_13(7));

        // Tried again, and refused again, with the round it carries.
        let trials = bound.host.trials().len();
        let again = SyncFirewallRulesRequest {
            question: ask(8, 13),
            ..delivery(13)
        };
        let again = sync(&bound.service, again).await.unwrap();
        assert_eq!(again.acceptance(), FirewallAssignmentAcceptance::Committed);
        assert_eq!(again.observation, refused_13(8));
        assert_eq!(bound.host.trials().len(), trials + 1);
        assert_eq!(recorded(&bound), before);

        let (started, launched) = launch(&mut bound).await;
        started.unwrap();
        let table = before.map(installed);
        assert_eq!(*launched.lock().unwrap(), [(before, table, true)]);

        *bound.host.fault.lock().unwrap() = None;
        sync_all(&bound.service, 14).await;
        settled(&bound.service).await;
        assert_eq!(recorded(&bound), Some(14));
        assert_eq!(gauge(&bound), [0.0]);
        assert!(!sidecar(&bound, "refused").exists());
    }
}

// Catches a revert on one slot's refusal while the other verified, or while
// the other wasn't reached, and an undecided generation a redelivery doesn't
// decide.
#[tokio::test]
async fn one_refused_slot_never_takes_the_record_back() {
    // Slot 0 refuses 13, then nft takes it on slot 1.
    let bound = bind_all(REFUSES_13, Some(12)).await;
    let fake = bound.host.clone();
    hook(&bound.host.installed, move || {
        *fake.fault.lock().unwrap() = None;
    });
    sync_all(&bound.service, 13).await;
    let (refused, matched) = (Some(Outcome::Mismatched), Some(Outcome::Matched));
    assert_eq!(
        passed(&bound.service, 13).await.unwrap(),
        [(0, refused), (1, matched)]
    );
    assert_eq!(recorded(&bound), Some(13));
    assert!(!sidecar(&bound, "fallback").exists(), "13 is kept");
    assert_eq!(gauge(&bound), [0.0]);

    // Slot 1 is busy, so slot 0's refusal alone decides nothing.
    let bound = bind_all(REFUSES_13, Some(12)).await;
    let held = busy(&bound.service.pool, 1);
    sync_all(&bound.service, 13).await;
    let not_run = Some(Outcome::NotRun);
    assert_eq!(
        passed(&bound.service, 13).await.unwrap(),
        [(0, refused), (1, not_run)]
    );
    assert_eq!(recorded(&bound), Some(13));
    assert!(sidecar(&bound, "fallback").exists(), "13 is undecided");
    drop(held);
    assert_eq!(
        sync_all(&bound.service, 13).await,
        FirewallAssignmentAcceptance::Replayed
    );
    settled(&bound.service).await;
    assert_eq!(recorded(&bound), Some(12));
}

/// Holds the pass at its second slot's install, so both refusals are in.
fn second_install(bound: &Bound) -> (oneshot::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let (enter, entered) = oneshot::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let fake = bound.host.clone();
    hook(&bound.host.installed, move || {
        hook(&fake.installed, move || {
            let _ = enter.send(());
            let _ = released.recv_timeout(BOUND);
        });
    });
    (entered, release)
}

// Catches a redelivery replayed just before a revert that then arms its
// generation over the record taken back, so that record's pass never runs.
#[tokio::test]
async fn a_replay_racing_a_revert_arms_only_the_record() {
    let bound = bind_all(REFUSES_13, Some(12)).await;
    let binding = bound.service.firewall_sync.clone().unwrap();
    let (installing, finish_pass) = second_install(&bound);
    sync_all(&bound.service, 13).await;
    bounded(installing).await.unwrap();
    let (accepted, arm_it) = gate(&bound.host.accepted);
    let service = bound.service.clone();
    let replaying = tokio::spawn(async move { sync(&service, delivery(13)).await });
    bounded(accepted).await.unwrap();
    finish_pass.send(()).unwrap();
    armed(&bound.service, 12).await;
    arm_it.send(()).unwrap();
    let replayed = bounded(replaying).await.unwrap().unwrap();
    assert_eq!(
        replayed.acceptance(),
        FirewallAssignmentAcceptance::Replayed
    );
    settled(&bound.service).await;
    let armed = binding
        .wanted
        .borrow()
        .as_ref()
        .map(|wanted| wanted.generation);
    assert_eq!(armed, Some(12));
}

// Catches a revert that re-arms the record it took back over a redelivery
// that committed the generation again meanwhile, leaving it undecided.
#[tokio::test]
async fn a_recommit_racing_a_revert_is_decided() {
    let bound = bind_all(REFUSES_13, Some(12)).await;
    let (reverted, rearm) = gate(&bound.host.decided);
    sync_all(&bound.service, 13).await;
    bounded(reverted).await.unwrap();
    assert_eq!(recorded(&bound), Some(12));
    assert_eq!(
        sync_all(&bound.service, 13).await,
        FirewallAssignmentAcceptance::Committed
    );
    rearm.send(()).unwrap();
    armed(&bound.service, 12).await;
    settled(&bound.service).await;
    assert_eq!(recorded(&bound), Some(12));
    assert!(!sidecar(&bound, "fallback").exists());
}

/// Where node-manager stops on the way from 12 to 13 and back.
#[derive(Clone, Copy, Debug)]
enum Crash {
    /// 13's fallback written, its record not.
    InAccept,
    /// 13 accepted, before its pass.
    AfterAccept,
    /// During 13's pass, which then decides nothing though both slots refused.
    MidPass,
    /// 13's refusal written, the record not taken back.
    MidRevert,
    /// The record back on 12, the stale fallback left.
    AfterRevert,
}

// Catches a crash at any write from 13's acceptance to its revert that leaves
// a restarted node on 13, so it refuses every launch; a refusal the restart
// forgets, or one it invents for a 13 never accepted; a worker that decides
// while it stops; or a revert that can't be written and stays quiet.
#[tokio::test]
async fn a_restart_after_any_write_finishes_the_revert() {
    use Crash::*;
    for crash in [InAccept, AfterAccept, MidPass, MidRevert, AfterRevert] {
        let mut bound = bind_all(REFUSES_13, Some(12)).await;
        let binding = bound.service.firewall_sync.clone().unwrap();
        let writes = match crash {
            InAccept => Some(1),
            AfterAccept => Some(2),
            MidRevert => Some(3),
            AfterRevert => Some(4),
            MidPass => None,
        };
        if let Some(writes) = writes {
            binding
                .assignments
                .crash_after
                .store(writes, Ordering::SeqCst);
        }
        let counters = capture_counters_guard();
        match crash {
            InAccept => {
                let error = sync(&bound.service, delivery(13)).await.unwrap_err();
                assert_eq!(error.code(), Code::Unavailable, "{error}");
            }
            MidPass => {
                let (entered, release) = second_install(&bound);
                sync_all(&bound.service, 13).await;
                bounded(entered).await.unwrap();
                bound.service.pool.shutdown_token.cancel();
                release.send(()).unwrap();
                bounded(binding.ended.cancelled()).await;
            }
            AfterAccept | MidRevert | AfterRevert => {
                sync_all(&bound.service, 13).await;
                settled(&bound.service).await;
            }
        }
        let counted = fallbacks(counters.finish());
        match crash {
            // The revert couldn't be written: loud, and launches refused as before.
            AfterAccept | MidRevert => {
                assert_eq!(counted, ["outcome:failed"], "{crash:?}");
                assert_eq!(recorded(&bound), Some(13), "{crash:?}");
                assert_eq!(gauge(&bound), [1.0], "{crash:?}");
                assert_eq!(ask_13(&bound, 7).await.observation, refused_13(7));
                launch(&mut bound).await.0.unwrap_err();
            }
            AfterRevert => assert_eq!(counted, ["outcome:reverted"]),
            InAccept | MidPass => assert_eq!(counted, Vec::<String>::new(), "{crash:?}"),
        }
        if let MidPass = crash {
            assert!(
                !sidecar(&bound, "refused").exists(),
                "decided while stopping"
            );
        }

        restart(&mut bound).await;
        assert_eq!(recorded(&bound), Some(12), "{crash:?}");
        let refused = !matches!(crash, InAccept);
        assert_eq!(gauge(&bound), [f64::from(u8::from(refused))], "{crash:?}");
        let answer = ask_13(&bound, 9).await.observation;
        assert_eq!(
            answer,
            refused.then(|| refused_13(9)).flatten(),
            "{crash:?}"
        );
        let (started, launched) = launch(&mut bound).await;
        started.unwrap();
        let seen = (Some(12), Some(installed(12)), true);
        assert_eq!(*launched.lock().unwrap(), [seen], "{crash:?}");
    }
}

// Catches a trial refusal the gauge doesn't show, or that a restart forgets.
#[tokio::test]
async fn a_refused_trial_is_reported_across_a_restart() {
    let mut bound = bind_all(None, Some(12)).await;
    *bound.host.scratch_fault.lock().unwrap() = Some(Fault::Refuses);
    let refused = sync(&bound.service, delivery(13)).await.unwrap();
    assert_eq!(refused.install_refused, REFUSAL);
    assert_eq!(gauge(&bound), [1.0]);
    restart(&mut bound).await;
    assert_eq!(recorded(&bound), Some(12));
    assert_eq!(gauge(&bound), [1.0]);
    assert_eq!(ask_13(&bound, 7).await.observation, refused_13(7));
}
