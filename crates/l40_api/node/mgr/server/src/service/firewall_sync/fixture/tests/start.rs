//! Gated starts through `launch_admitted_runtime` under a node-wide binding,
//! against the fake nft and a scripted launcher that records what it ran under.

use std::sync::Mutex;
use std::task::Poll;

use pplx_space_node_runtime_core::proto::{
    ArtifactIntegrityRequirement, LaunchRuntimeRequest, LaunchRuntimeResponse,
    VerifiedRuntimeLaunch,
};
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use serde_json::Value;

use super::*;
use crate::firewall::assignment::tests::make_unavailable;
use crate::net::SlotInfo;
use crate::runtime_supervisor_client::tests::{SupervisorScript, scripted_in_process_client};
use crate::slot_pool::NewLeaseMemoryReservation;

/// The accepted generation and the leased slot's table as the launcher ran,
/// and whether an acceptance was still held back.
type Seen = (Option<u64>, Option<Vec<Value>>, bool);

type Launched = Arc<Mutex<Vec<Seen>>>;

/// The execution environment every start's launch is verified against.
const ENVIRONMENT: &str = "sha256:abababababababababababababababababababababababababababababababab";

/// A supervisor reply that acknowledges [`ENVIRONMENT`].
pub(super) fn acknowledged() -> Result<LaunchRuntimeResponse, Status> {
    Ok(LaunchRuntimeResponse {
        accepted_environment_reference: ENVIRONMENT.into(),
        ..Default::default()
    })
}

/// Two ready slots under a node-wide binding, with `accepted` in the record.
async fn bind_all(fault: Option<Fault>, accepted: Option<u64>) -> Bound {
    let ready = [SlotState::Ready; 2];
    bind_slots(BoundSlots::All, fault, accepted, WAIT, &ready).await
}

/// A pooled create's lease of the lowest ready slot.
pub(super) async fn pooled(service: &NodeManagerService) -> SlotInfo {
    let reservation = NewLeaseMemoryReservation {
        memory_reservation_mib: 8320,
    };
    let id = pplx_space_sandbox_model::SandboxId::new().to_string();
    let lease = service.pool.allocate(&id, None, Some(reservation));
    bounded(lease).await.unwrap()
}

/// A launcher that records what it ran under, then answers with `reply`.
fn launcher(
    bound: &mut Bound,
    lease: &SlotInfo,
    reply: impl Fn() -> Result<LaunchRuntimeResponse, Status> + Send + Sync + 'static,
) -> Launched {
    let launched = Launched::default();
    let (seen, host) = (launched.clone(), bound.host.clone());
    let binding = bound.service.firewall_sync.clone().unwrap();
    let (assignments, order) = (binding.assignments.clone(), binding.order.clone());
    let namespace = identity(&bound.host.link(lease.slot));
    bound.service.runtime_supervisor = scripted_in_process_client(SupervisorScript {
        launch: Some(Arc::new(move |_| {
            let accepted = assignments.current().ok().flatten();
            let table = host.tables.lock().unwrap().get(&namespace).cloned();
            let held = order.try_write().is_err();
            let generation = accepted.map(|accepted| accepted.generation);
            seen.lock().unwrap().push((generation, table, held));
            reply()
        })),
        ..Default::default()
    });
    launched
}

fn identity(path: &Path) -> NamespaceIdentity {
    let entry = std::fs::metadata(path).unwrap();
    NamespaceIdentity {
        device: entry.dev(),
        inode: entry.ino(),
    }
}

/// Launches `lease`'s runtime, verified against [`ENVIRONMENT`], into the
/// namespace entry `namespace`.
pub(super) async fn start(
    service: &NodeManagerService,
    lease: &SlotInfo,
    namespace: &Path,
) -> Result<(), Status> {
    let request = LaunchRuntimeRequest {
        sandbox_id: lease.sandbox_id.clone(),
        execution_id: SandboxActivationAttemptId::new().to_string(),
        runtime: pplx_space_execution_common::proto::RuntimeKind::Firecracker as i32,
        launcher_binary: Some("/runtime/bin/jailer".into()),
        runtime_binary: "/runtime/bin/firecracker".into(),
        workspace_root: "/runtime/jails".into(),
        network_namespace: namespace.display().to_string(),
        verified_runtime: Some(VerifiedRuntimeLaunch {
            sandbox_id: lease.sandbox_id.clone(),
            environment_reference: ENVIRONMENT.into(),
            integrity_requirement: ArtifactIntegrityRequirement::AuthenticatedImmutableSources
                .into(),
        }),
        ..Default::default()
    };
    bounded(service.launch_admitted_runtime(lease, request))
        .await
        .map(drop)
}

/// Why a start in `a_start_that_does_not_verify_never_launches` must not launch.
#[derive(Clone, Copy, Debug)]
enum Refusal {
    Unavailable,
    /// The sweep matched the slot while idle; the lease's own readback mismatches.
    MatchedIdleThenMismatched,
    Inconclusive,
    UnreadableNamespace,
    /// The slot is leased again after the launch read its lease.
    LeasedAgain,
    /// The launch names slot 1's namespace entry.
    OtherNamespace,
    BindingEnded,
    /// The binding ends once an assignment is accepted.
    EndedAfterAcceptance,
}

// Catches a start launched on an unreadable record or an ended binding, even
// before any acceptance, on an idle slot's earlier result, on a readback that
// mismatched, was inconclusive or never ran, or for an occupant or namespace
// other than the launch's own; a refusal that ends the binding, or an
// unavailable store a later delivery doesn't reopen, or whose newer record no
// pass reaches when that delivery is refused.
#[tokio::test]
async fn a_start_that_does_not_verify_never_launches() {
    use Refusal::*;
    for case in [
        Unavailable,
        MatchedIdleThenMismatched,
        Inconclusive,
        UnreadableNamespace,
        LeasedAgain,
        OtherNamespace,
        BindingEnded,
        EndedAfterAcceptance,
    ] {
        let fault = matches!(case, Inconclusive).then_some(Fault::Unlistable);
        // Unaccepted where a delivery must commit and run a pass, or an
        // ended binding must refuse before any acceptance.
        let unaccepted = matches!(case, MatchedIdleThenMismatched | BindingEnded);
        let accepted = (!unaccepted).then_some(12);
        let mut bound = bind_all(fault, accepted).await;
        if let MatchedIdleThenMismatched = case {
            sync_all(&bound.service, 12).await;
            let matched = Some(Outcome::Matched);
            let swept = passed(&bound.service, 12).await.unwrap();
            assert_eq!(swept, [(0, matched), (1, matched)]);
        }
        let lease = pooled(&bound.service).await;
        let launched = launcher(&mut bound, &lease, acknowledged);
        let mut link = bound.host.link(0);
        let binding = bound.service.firewall_sync.clone().unwrap();
        match case {
            Inconclusive => {}
            Unavailable => {
                make_unavailable(&bound.service.firewall_sync.clone().unwrap().assignments);
            }
            MatchedIdleThenMismatched => {
                let (fake, first) = (bound.host.clone(), bound.namespaces[0]);
                // Stale before the start, so it installs, and after.
                fake.tables.lock().unwrap().insert(first, installed(11));
                hook(&bound.host.installed, move || {
                    fake.tables.lock().unwrap().insert(first, installed(11));
                });
            }
            UnreadableNamespace => std::fs::remove_file(&link).unwrap(),
            LeasedAgain => {
                let again = i64::try_from(lease.generation + 1).unwrap();
                set_slot(&bound.service.pool, 0, SlotState::Leased, again);
            }
            OtherNamespace => link = bound.host.link(1),
            BindingEnded | EndedAfterAcceptance => {
                bound.service.pool.shutdown_token.cancel();
                bounded(binding.ended.cancelled()).await;
            }
        }
        let installs = bound.host.installs().len();
        let refused = start(&bound.service, &lease, &link).await.unwrap_err();
        assert_eq!(
            refused.code(),
            Code::FailedPrecondition,
            "{case:?}: {refused}"
        );
        assert_eq!(*launched.lock().unwrap(), [], "{case:?}");
        let ended = matches!(case, BindingEnded | EndedAfterAcceptance);
        assert_eq!(binding.ended.is_cancelled(), ended, "{case:?}");
        if let Unavailable = case {
            // 13 reached the record unconfirmed, and the delivery that
            // reopens it is refused.
            let thirteen = document(13);
            FirewallAssignments::open(&bound.path)
                .unwrap()
                .accept(NODE, incoming(13, &thirteen))
                .unwrap();
            let refused = sync(&bound.service, delivery(12)).await.unwrap_err();
            assert_eq!(refused.code(), Code::Aborted, "{refused}");
            let matched = Some(Outcome::Matched);
            let swept = passed(&bound.service, 13).await.unwrap();
            assert_eq!(swept, [(0, matched), (1, matched)]);
        }
        if let MatchedIdleThenMismatched = case {
            assert_eq!(
                bound.host.installs().len(),
                installs + 1,
                "no fresh install"
            );
        }
    }
}

// Catches a start refused or applied before any assignment is accepted, or
// one that frees the order before its launch, so a first acceptance could
// land between its read and its launch.
#[tokio::test]
async fn a_start_before_any_acceptance_launches_unchecked() {
    let mut bound = bind_all(None, None).await;
    let lease = pooled(&bound.service).await;
    let launched = launcher(&mut bound, &lease, acknowledged);
    start(&bound.service, &lease, &bound.host.link(0))
        .await
        .unwrap();
    assert_eq!(*launched.lock().unwrap(), [(None, None, true)]);
    assert_eq!(bound.host.calls(), []);
}

// Catches a start refused later than its one deadline, as a doubled wait or a
// fresh wait for the pass once the order frees would be, or earlier.
#[tokio::test]
async fn a_start_is_refused_at_its_one_deadline() {
    let tick = Duration::from_millis(1);
    // The order is freed after `held`, if at all, while the pass stays held.
    for (held, waited) in [
        (None, "acceptance is still running"),
        (
            Some(WAIT * 3 / 5),
            "pass is still applying the launch's slot",
        ),
    ] {
        let mut bound = bind_all(None, held.is_none().then_some(12)).await;
        // Leased before the pass lists, so the pass holds the launch's own slot.
        let lease = pooled(&bound.service).await;
        let mut pass = None;
        if held.is_some() {
            // At the pass's lookup, as acceptance proves 12 on an idle slot.
            let (entered, release) = gate(&bound.host.looked_up);
            sync_all(&bound.service, 12).await;
            bounded(entered).await.unwrap();
            pass = Some(release);
        }
        let launched = launcher(&mut bound, &lease, acknowledged);
        let binding = bound.service.firewall_sync.clone().unwrap();
        let mut accepting = Some(binding.order.clone().try_write_owned().unwrap());
        let link = bound.host.link(lease.slot);
        // From here only `advance` moves time.
        tokio::time::pause();
        let mut starting = std::pin::pin!(start(&bound.service, &lease, &link));
        assert!(futures_util::poll!(&mut starting).is_pending());
        let mut left = WAIT;
        if let Some(held) = held {
            tokio::time::advance(held).await;
            accepting = None;
            assert!(futures_util::poll!(&mut starting).is_pending());
            left -= held;
        }
        tokio::time::advance(left - tick).await;
        assert!(futures_util::poll!(&mut starting).is_pending(), "{waited}");
        // Timers round their deadline up to the next millisecond.
        tokio::time::advance(2 * tick).await;
        let Poll::Ready(Err(refused)) = futures_util::poll!(&mut starting) else {
            panic!("not refused at the deadline: {waited}");
        };
        tokio::time::resume();
        drop((accepting, pass));
        assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
        assert!(refused.message().contains(waited), "{refused}");
        assert_eq!(*launched.lock().unwrap(), []);
        assert!(!binding.ended.is_cancelled());
    }
}

// Catches a start that launches on its proof of 12 after 13 is accepted, lets
// 13 be accepted between its verification and its launch, skips its own
// verification of 13, or reinstalls a slot that already matches it.
#[tokio::test(flavor = "multi_thread")]
async fn acceptance_is_ordered_against_a_start() {
    // 13 is accepted first, so the start verifies 13 itself after 13's sweep,
    // which follows 12's startup pass.
    let mut bound = bind_all(None, Some(12)).await;
    let lease = pooled(&bound.service).await;
    let launched = launcher(&mut bound, &lease, acknowledged);
    sync_all(&bound.service, 13).await;
    start(&bound.service, &lease, &bound.host.link(0))
        .await
        .unwrap();
    assert_eq!(
        *launched.lock().unwrap(),
        [(Some(13), Some(installed(13)), true)]
    );
    let [first, second] = bound.namespaces[..] else {
        unreachable!()
    };
    // The proof leaves 13 on idle `second`, so the pass reads it back there.
    let expected = [(first, 12), (second, 12), (second, 13), (first, 13)]
        .map(|(namespace, generation)| (namespace, installed(generation)));
    assert_eq!(bound.host.submissions(), expected);

    // The start wins: 13 queues behind it from its install of 12 to its launch.
    let mut bound = bind_all(None, Some(12)).await;
    let lease = pooled(&bound.service).await;
    let launched = launcher(&mut bound, &lease, acknowledged);
    let (started, accepting) = queued_behind_a_start(&bound, &lease).await;
    started.unwrap();
    let committed = FirewallAssignmentAcceptance::Committed;
    assert_eq!(
        bounded(accepting).await.unwrap().unwrap().acceptance(),
        committed
    );
    assert_eq!(
        *launched.lock().unwrap(),
        [(Some(12), Some(installed(12)), true)]
    );
}

// Catches a ruleset nft refused, or whose trial couldn't tell, written or
// applied to a slot; a refusal without nft's error, a question about it left
// unanswered, or one about another generation answered; an untested one
// answered as refused; or a launch that no longer runs on the ruleset the node
// kept, as when a refused delivery leaves an unreadable record unread.
#[tokio::test]
async fn a_ruleset_that_does_not_hold_is_never_accepted() {
    let mut bound = bind_all(None, Some(12)).await;
    let (record, installs) = (std::fs::read(&bound.path).unwrap(), bound.host.installs());
    make_unavailable(&bound.service.firewall_sync.clone().unwrap().assignments);
    *bound.host.scratch_fault.lock().unwrap() = Some(Fault::Refuses);
    let asked = SyncFirewallRulesRequest {
        question: ask(7, 13),
        ..delivery(13)
    };
    let observation = FirewallRulesObservation {
        node_id: NODE.to_string(),
        round: Some(7),
        assignment_generation: Some(13),
        revision_id: Uuid::from_u128(13).to_string(),
        manager_epoch: Some(EPOCH),
        extra_namespaces: Some(0),
        install_refused: REFUSAL.into(),
        ..FirewallRulesObservation::default()
    };
    let refused = SyncFirewallRulesResponse {
        observation: Some(observation),
        install_refused: REFUSAL.into(),
        ..SyncFirewallRulesResponse::default()
    };
    assert_eq!(sync(&bound.service, asked).await.unwrap(), refused);
    let elsewhere = SyncFirewallRulesRequest {
        question: ask(8, 12),
        ..delivery(14)
    };
    let elsewhere = sync(&bound.service, elsewhere).await.unwrap();
    assert_eq!(elsewhere.install_refused, REFUSAL);
    assert_eq!(elsewhere.observation, None, "{elsewhere:?}");
    assert!(
        elsewhere.unanswered.contains("not the refused 14"),
        "{elsewhere:?}"
    );
    *bound.host.scratch_fault.lock().unwrap() = Some(Fault::Unlistable);
    let untested = sync(&bound.service, delivery(13)).await.unwrap_err();
    assert_eq!(untested.code(), Code::Unavailable, "{untested:?}");
    assert!(
        untested.message().contains("could not be tried"),
        "{untested:?}"
    );
    let trials = [installed(13), installed(14), installed(13)];
    assert_eq!(bound.host.trials(), trials);
    assert_eq!(std::fs::read(&bound.path).unwrap(), record);
    assert_eq!(bound.host.installs(), installs);

    let lease = pooled(&bound.service).await;
    let launched = launcher(&mut bound, &lease, acknowledged);
    start(&bound.service, &lease, &bound.host.link(0))
        .await
        .unwrap();
    assert_eq!(
        *launched.lock().unwrap(),
        [(Some(12), Some(installed(12)), true)]
    );
}

// Catches a ruleset that holds in a fresh namespace but that nft refuses on
// the slots being written to the record, so every launch is checked against
// rules no slot holds; or a proof that couldn't tell taken as either answer.
#[tokio::test]
async fn a_ruleset_a_slot_refuses_is_never_accepted() {
    let mut bound = bind_all(None, Some(12)).await;
    let record = std::fs::read(&bound.path).unwrap();
    let binding = bound.service.firewall_sync.clone().unwrap();
    let accepted = || binding.assignments.current().unwrap().unwrap().generation;
    *bound.host.fault.lock().unwrap() = Some(Fault::Refuses);
    let refused = SyncFirewallRulesResponse {
        install_refused: REFUSAL.into(),
        ..SyncFirewallRulesResponse::default()
    };
    assert_eq!(sync(&bound.service, delivery(13)).await.unwrap(), refused);
    assert_eq!(bound.host.trials(), [installed(13)]);
    assert_eq!(
        (std::fs::read(&bound.path).unwrap(), accepted()),
        (record.clone(), 12)
    );

    let lease = pooled(&bound.service).await;
    let launched = launcher(&mut bound, &lease, acknowledged);
    start(&bound.service, &lease, &bound.host.link(0))
        .await
        .unwrap();
    assert_eq!(
        *launched.lock().unwrap(),
        [(Some(12), Some(installed(12)), true)]
    );

    *bound.host.fault.lock().unwrap() = Some(Fault::Unlistable);
    let untested = sync(&bound.service, delivery(13)).await.unwrap_err();
    assert_eq!(untested.code(), Code::Unavailable, "{untested:?}");
    *bound.host.fault.lock().unwrap() = None;
    let held = busy(&bound.service.pool, 1 - lease.slot);
    let untested = sync(&bound.service, delivery(13)).await.unwrap_err();
    assert_eq!(untested.code(), Code::Unavailable, "{untested:?}");
    assert_eq!(
        (std::fs::read(&bound.path).unwrap(), accepted()),
        (record, 12)
    );
    drop(held);
    let committed = sync(&bound.service, delivery(13)).await.unwrap();
    assert_eq!(
        committed.acceptance(),
        FirewallAssignmentAcceptance::Committed
    );
}

// Catches a trial that holds the order, so a launch waits for it and is
// refused as "an acceptance is still running", or a replay tried or proved
// again.
#[tokio::test(flavor = "multi_thread")]
async fn a_launch_runs_during_a_trial() {
    let mut bound = bind_all(None, Some(12)).await;
    let lease = pooled(&bound.service).await;
    let launched = launcher(&mut bound, &lease, acknowledged);
    let (entered, release) = gate(&bound.host.tried);
    let service = bound.service.clone();
    let accepting = tokio::spawn(async move { sync(&service, delivery(13)).await });
    bounded(entered).await.unwrap();
    start(&bound.service, &lease, &bound.host.link(0))
        .await
        .unwrap();
    assert_eq!(
        *launched.lock().unwrap(),
        [(Some(12), Some(installed(12)), true)]
    );
    release.send(()).unwrap();
    let accepted = bounded(accepting).await.unwrap().unwrap();
    assert_eq!(
        accepted.acceptance(),
        FirewallAssignmentAcceptance::Committed
    );
    // Acceptance only arms 13's pass; once it settles every slot matches.
    settled(&bound.service).await;
    let installs = bound.host.installs();
    let replayed = sync(&bound.service, delivery(13)).await.unwrap();
    assert_eq!(
        replayed.acceptance(),
        FirewallAssignmentAcceptance::Replayed
    );
    settled(&bound.service).await;
    assert_eq!(bound.host.trials(), [installed(13)]);
    assert_eq!(bound.host.installs(), installs);
}

type Starting = tokio::task::JoinHandle<Result<(), Status>>;
type Accepting = tokio::task::JoinHandle<Result<SyncFirewallRulesResponse, Status>>;

/// Holds a start of `lease` after its install and queues a delivery of 13
/// behind it. The start runs on once the returned sender is sent or dropped.
async fn held_start_with_queued_delivery(
    bound: &Bound,
    lease: &SlotInfo,
) -> (Starting, Accepting, std::sync::mpsc::Sender<()>) {
    let binding = bound.service.firewall_sync.clone().unwrap();
    // Blank, so the start installs.
    bound
        .host
        .tables
        .lock()
        .unwrap()
        .remove(&bound.namespaces[0]);
    let (entered, release) = gate(&bound.host.installed);
    let (service, leased, link) = (bound.service.clone(), lease.clone(), bound.host.link(0));
    let starting = tokio::spawn(async move { start(&service, &leased, &link).await });
    bounded(entered).await.unwrap();
    assert!(
        binding.order.try_write().is_err(),
        "the start does not hold the order"
    );
    let service = bound.service.clone();
    let accepting = tokio::spawn(async move { sync(&service, delivery(13)).await });
    let accepted = || binding.assignments.current().unwrap().unwrap().generation;
    // A queued writer takes the lock's free permits, so readers then fail.
    bounded(async {
        while binding.order.try_read().is_ok() && accepted() == 12 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(accepted(), 12, "13 was accepted during the start");
    (starting, accepting, release)
}

/// Pauses a start of `lease` after its install, queues a delivery of 13 behind
/// it, and returns the start's result and that delivery once the start returned.
async fn queued_behind_a_start(bound: &Bound, lease: &SlotInfo) -> (Result<(), Status>, Accepting) {
    let (starting, accepting, release) = held_start_with_queued_delivery(bound, lease).await;
    release.send(()).unwrap();
    (bounded(starting).await.unwrap(), accepting)
}

// Catches a start dropped during its apply, or a launch whose outcome is
// unknown, that ends the binding or holds back the acceptance queued behind it,
// or a slot that dropped start's job kept on 12 that 13's pass leaves or reads
// busy instead of reaching once the job ends.
#[tokio::test(flavor = "multi_thread")]
async fn an_uncertain_start_refuses_only_itself() {
    let mut bound = bind_all(None, Some(12)).await;
    let lease = pooled(&bound.service).await;
    // Only the first launch's outcome is unknown.
    let launches = std::sync::atomic::AtomicUsize::new(0);
    let launched = launcher(&mut bound, &lease, move || {
        match launches.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
            0 => Err(Status::deadline_exceeded("launch timed out")),
            _ => acknowledged(),
        }
    });
    let (starting, accepting, release) = held_start_with_queued_delivery(&bound, &lease).await;
    starting.abort();
    assert!(bounded(starting).await.unwrap_err().is_cancelled());
    let committed = FirewallAssignmentAcceptance::Committed;
    let accepted = bounded(accepting).await.unwrap().unwrap();
    assert_eq!(accepted.acceptance(), committed);
    // The detached job still holds slot 0, so 13's pass applies slot 1 and
    // leaves slot 0 until the job, which installs 12, ends.
    let matched = Some(Outcome::Matched);
    assert_eq!(
        deferred(&bound.service, 13).await,
        [(0, None), (1, matched)]
    );
    release.send(()).unwrap();
    applied(&bound.service).await;
    assert_eq!(
        passed(&bound.service, 13).await.unwrap(),
        [(0, matched), (1, matched)]
    );
    let tables = bound.host.tables.lock().unwrap().clone();
    assert_eq!(tables[&bound.namespaces[0]], installed(13));

    let link = |lease: &SlotInfo| bound.host.link(lease.slot);
    start(&bound.service, &lease, &link(&lease))
        .await
        .unwrap_err();
    let other = pooled(&bound.service).await;
    start(&bound.service, &other, &link(&other)).await.unwrap();
    let seen = (Some(13), Some(installed(13)), true);
    assert_eq!(*launched.lock().unwrap(), [seen.clone(), seen]);
}

// Catches a replay that waits for a start's order, or queues behind it so
// later starts wait too, one that writes, or one that no longer reruns the
// settled pass.
#[tokio::test(flavor = "multi_thread")]
async fn a_replay_takes_no_order() {
    let mut bound = bind_all(None, Some(12)).await;
    let lease = pooled(&bound.service).await;
    let launched = launcher(&mut bound, &lease, acknowledged);
    let binding = bound.service.firewall_sync.clone().unwrap();
    let record = std::fs::read(&bound.path).unwrap();
    // Blank, so the start installs.
    bound
        .host
        .tables
        .lock()
        .unwrap()
        .remove(&bound.namespaces[0]);
    let (entered, release) = gate(&bound.host.installed);
    let (service, leased, link) = (bound.service.clone(), lease.clone(), bound.host.link(0));
    let starting = tokio::spawn(async move { start(&service, &leased, &link).await });
    bounded(entered).await.unwrap();

    // The start holds the order until it is released.
    let replayed = tokio::time::timeout(WAIT, sync(&bound.service, delivery(12)))
        .await
        .expect("waited for the order")
        .unwrap();
    let expected = SyncFirewallRulesResponse {
        accepted_generation: Some(12),
        acceptance: FirewallAssignmentAcceptance::Replayed.into(),
        ..SyncFirewallRulesResponse::default()
    };
    assert_eq!(replayed, expected);
    assert!(binding.order.try_read().is_ok(), "a later start would wait");
    assert_eq!(std::fs::read(&bound.path).unwrap(), record);
    // The replay reran 12's settled pass, which leaves the start's slot.
    assert_eq!(
        deferred(&bound.service, 12).await,
        [(0, None), (1, Some(Outcome::Matched))]
    );

    release.send(()).unwrap();
    bounded(starting).await.unwrap().unwrap();
    assert_eq!(
        *launched.lock().unwrap(),
        [(Some(12), Some(installed(12)), true)]
    );
}

/// Starts `lease` and drops the start during its install, then lets the
/// install end and waits for its work.
async fn dropped_during_install(bound: &Bound, lease: &SlotInfo) {
    let (entered, release) = gate(&bound.host.installed);
    let link = bound.host.link(lease.slot);
    let (service, leased) = (bound.service.clone(), lease.clone());
    let starting = tokio::spawn(async move { start(&service, &leased, &link).await });
    bounded(entered).await.unwrap();
    starting.abort();
    assert!(bounded(starting).await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    applied(&bound.service).await;
}

// Catches a start's refused install left unremembered, so a census reads its
// slot as a mismatch, or a start dropped during its install whose result is
// lost: its refusal unremembered, or an earlier one its verified install leaves.
#[tokio::test]
async fn a_start_remembers_a_refused_install() {
    use crate::slot_pool::SlotOutcome;
    use crate::slot_pool::firewall_rules::observe::Failure;
    use crate::slot_pool::firewall_rules::tests::REFUSAL;
    let bound = bind_all(None, Some(12)).await;
    let lease = pooled(&bound.service).await;
    // Blanks the leased slot, as a reset does, under `fault`.
    let blank = |fault| {
        bound
            .host
            .tables
            .lock()
            .unwrap()
            .remove(&bound.namespaces[0]);
        *bound.host.fault.lock().unwrap() = fault;
    };
    let (sync, pool) = (
        bound.service.firewall_sync.clone().unwrap(),
        &bound.service.pool,
    );
    let census = async |round| {
        let round = bounded(sync.observe(pool, 12, round).unwrap()).await;
        let slots = &round.answer.as_ref().unwrap().slots;
        slots
            .iter()
            .map(|slot| slot.outcome.clone())
            .collect::<Vec<_>>()
    };
    let refused = SlotOutcome::Failed(Failure::InstallRefused {
        error: REFUSAL.into(),
    });
    let verified = SlotOutcome::Verified;
    blank(Some(Fault::Refuses));
    dropped_during_install(&bound, &lease).await;
    assert_eq!(census(1).await, [refused.clone(), verified.clone()]);
    // Verified, then blanked again without an install.
    *bound.host.fault.lock().unwrap() = None;
    dropped_during_install(&bound, &lease).await;
    blank(None);
    let unproved = SlotOutcome::Failed(Failure::RulesMismatch);
    assert_eq!(census(2).await, [unproved, verified.clone()]);
    blank(Some(Fault::Refuses));
    start(&bound.service, &lease, &bound.host.link(0))
        .await
        .unwrap_err();
    assert_eq!(census(3).await, [refused, verified]);
}

/// `generation`'s pass outcomes once its run waits for a start to release a
/// slot it left for the end.
async fn deferred(service: &NodeManagerService, generation: u64) -> Vec<(u32, Option<Outcome>)> {
    let sync = service.firewall_sync.clone().unwrap();
    // The handoff's only subscribers are the pass waiting for a held slot and
    // starts waiting for theirs, so with no start waiting a receiver is the
    // pass's wait. A new subscriber would need another signal here.
    let mut wanted = sync.wanted.subscribe();
    bounded(async {
        loop {
            let waiting = sync.handoff.receiver_count() > 0;
            let ours = wanted.borrow_and_update().as_ref().is_some_and(|wanted| {
                wanted.generation == generation && matches!(wanted.pass, Some(Ok(_)))
            });
            if waiting && ours {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    let wanted = sync.wanted.borrow();
    let Some(Ok(items)) = &wanted.as_ref().unwrap().pass else {
        unreachable!()
    };
    let outcome = |item: &Item| (item.slot_id, item.dispatch.as_ref().map(|d| d.outcome()));
    items.iter().map(outcome).collect()
}

/// Two slots leased in slot order before any acceptance, so a pass lists both
/// at their leases.
async fn two_leases() -> (Bound, SlotInfo, SlotInfo) {
    let bound = bind_all(None, None).await;
    let (first, second) = (pooled(&bound.service).await, pooled(&bound.service).await);
    assert_eq!((first.slot, second.slot), (0, 1));
    (bound, first, second)
}

/// Spawns a start of `lease` into its own slot's namespace entry.
fn spawn_start(bound: &Bound, lease: &SlotInfo) -> Starting {
    let (service, leased, link) = (
        bound.service.clone(),
        lease.clone(),
        bound.host.link(lease.slot),
    );
    tokio::spawn(async move { start(&service, &leased, &link).await })
}

// Catches a start that waits for the rest of the node-wide pass, as one did
// for the whole sweep, refused once that outlasted its wait, rather than only
// for its own slot.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_does_not_wait_for_other_slots() {
    let (mut bound, _, lease) = two_leases().await;
    let launched = launcher(&mut bound, &lease, acknowledged);
    // The pass is held in slot 0's install, past the start's wait.
    let (entered, release) = gate(&bound.host.installed);
    sync_all(&bound.service, 12).await;
    bounded(entered).await.unwrap();
    start(&bound.service, &lease, &bound.host.link(1))
        .await
        .unwrap();
    assert_eq!(
        *launched.lock().unwrap(),
        [(Some(12), Some(installed(12)), true)]
    );
    release.send(()).unwrap();
    let matched = Some(Outcome::Matched);
    assert_eq!(
        passed(&bound.service, 12).await.unwrap(),
        [(0, matched), (1, matched)]
    );
    // The pass then only read slot 1.
    assert_eq!(bound.host.installs(), bound.namespaces);
}

// Catches a start that takes its slot while the pass is applying it, so one of
// them reads it busy: the start refused, or the pass leaving it unapplied; or
// a pass whose release of the slot doesn't wake the start waiting for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_waits_for_the_pass_on_its_slot() {
    let (mut bound, _, lease) = two_leases().await;
    let launched = launcher(&mut bound, &lease, acknowledged);
    let binding = bound.service.firewall_sync.clone().unwrap();
    // Slot 0 already matches, so the pass's only install is slot 1, its last:
    // nothing after its release could wake the start instead.
    let first = bound.namespaces[0];
    bound
        .host
        .tables
        .lock()
        .unwrap()
        .insert(first, installed(12));
    let (entered, release) = gate(&bound.host.installed);
    sync_all(&bound.service, 12).await;
    bounded(entered).await.unwrap();
    let starting = spawn_start(&bound, &lease);
    // Nothing else subscribes to the handoff here, so a receiver is the start
    // waiting for its slot.
    bounded(async {
        while binding.handoff.receiver_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(!starting.is_finished());
    assert_eq!(*launched.lock().unwrap(), []);
    release.send(()).unwrap();
    bounded(starting).await.unwrap().unwrap();
    assert_eq!(
        *launched.lock().unwrap(),
        [(Some(12), Some(installed(12)), true)]
    );
    let matched = Some(Outcome::Matched);
    assert_eq!(
        passed(&bound.service, 12).await.unwrap(),
        [(0, matched), (1, matched)]
    );
    // The start then only read slot 1.
    assert_eq!(bound.host.installs(), [bound.namespaces[1]]);
}

// Catches a pass that applies a slot while a start's job holds it, reading it
// busy and leaving it unapplied, or that stops for it before other slots.
#[tokio::test(flavor = "multi_thread")]
async fn the_pass_leaves_a_started_slot_for_last() {
    let (mut bound, _, lease) = two_leases().await;
    let launched = launcher(&mut bound, &lease, acknowledged);
    let (entered, release) = gate(&bound.host.installed);
    sync_all(&bound.service, 12).await;
    bounded(entered).await.unwrap();
    // The start's install of slot 1 is held while the pass finishes slot 0.
    let (started, proceed) = gate(&bound.host.installed);
    let starting = spawn_start(&bound, &lease);
    bounded(started).await.unwrap();
    release.send(()).unwrap();
    let matched = Some(Outcome::Matched);
    assert_eq!(
        deferred(&bound.service, 12).await,
        [(0, matched), (1, None)]
    );
    proceed.send(()).unwrap();
    bounded(starting).await.unwrap().unwrap();
    assert_eq!(
        *launched.lock().unwrap(),
        [(Some(12), Some(installed(12)), true)]
    );
    assert_eq!(
        passed(&bound.service, 12).await.unwrap(),
        [(0, matched), (1, matched)]
    );
    assert_eq!(bound.host.installs(), bound.namespaces);
}

// Catches a pass that spins while it waits for a start's job, or churns the
// handoff, waking every waiting start, though nothing released it.
#[tokio::test(flavor = "multi_thread")]
async fn a_deferred_pass_waits_without_churning_the_handoff() {
    let (mut bound, _, lease) = two_leases().await;
    let _launched = launcher(&mut bound, &lease, acknowledged);
    let (entered, release) = gate(&bound.host.installed);
    sync_all(&bound.service, 12).await;
    bounded(entered).await.unwrap();
    let (started, proceed) = gate(&bound.host.installed);
    let starting = spawn_start(&bound, &lease);
    bounded(started).await.unwrap();
    release.send(()).unwrap();
    let matched = Some(Outcome::Matched);
    assert_eq!(
        deferred(&bound.service, 12).await,
        [(0, matched), (1, None)]
    );
    let binding = bound.service.firewall_sync.clone().unwrap();
    let mut handoff = binding.handoff.subscribe();
    handoff.borrow_and_update();
    let mut changes = 0;
    let window = tokio::time::sleep(Duration::from_millis(200));
    tokio::pin!(window);
    loop {
        tokio::select! {
            () = &mut window => break,
            changed = handoff.changed() => {
                changed.unwrap();
                handoff.borrow_and_update();
                changes += 1;
            }
        }
    }
    assert_eq!(
        changes, 0,
        "the handoff changed {changes} times with nothing released"
    );
    proceed.send(()).unwrap();
    bounded(starting).await.unwrap().unwrap();
    assert_eq!(
        passed(&bound.service, 12).await.unwrap(),
        [(0, matched), (1, matched)]
    );
}

// Catches a pass waiting for a dropped start's job after a newer generation is
// accepted, so the newer pass waits behind that job too.
#[tokio::test(flavor = "multi_thread")]
async fn a_newer_generation_does_not_wait_behind_a_deferred_slot() {
    let (bound, _, lease) = two_leases().await;
    let (entered, release) = gate(&bound.host.installed);
    sync_all(&bound.service, 12).await;
    bounded(entered).await.unwrap();
    let (started, proceed) = gate(&bound.host.installed);
    let starting = spawn_start(&bound, &lease);
    bounded(started).await.unwrap();
    release.send(()).unwrap();
    let matched = Some(Outcome::Matched);
    assert_eq!(
        deferred(&bound.service, 12).await,
        [(0, matched), (1, None)]
    );
    // Dropped, its job keeps slot 1 and frees the order for 13.
    starting.abort();
    assert!(bounded(starting).await.unwrap_err().is_cancelled());
    sync_all(&bound.service, 13).await;
    assert_eq!(
        deferred(&bound.service, 13).await,
        [(0, matched), (1, None)]
    );
    proceed.send(()).unwrap();
    assert_eq!(
        passed(&bound.service, 13).await.unwrap(),
        [(0, matched), (1, matched)]
    );
    let [first, second] = bound.namespaces[..] else {
        unreachable!()
    };
    let expected = [(first, 12), (second, 12), (first, 13), (second, 13)]
        .map(|(namespace, generation)| (namespace, installed(generation)));
    assert_eq!(bound.host.submissions(), expected);
}
