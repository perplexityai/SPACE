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
        (Some(WAIT * 3 / 5), "pass is still running"),
    ] {
        let mut bound = bind_all(None, held.is_none().then_some(12)).await;
        let mut pass = None;
        if held.is_some() {
            let (entered, release) = gate(&bound.host.installed);
            sync_all(&bound.service, 12).await;
            bounded(entered).await.unwrap();
            pass = Some(release);
        }
        let lease = pooled(&bound.service).await;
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
    let expected = [(first, 12), (second, 12), (first, 13), (second, 13)]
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
// or a slot that dropped start's job kept on 12 that a redelivery of 13 leaves.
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
    // The detached job still holds slot 0, which it then leaves on 12.
    let (matched, not_run) = (Some(Outcome::Matched), Some(Outcome::NotRun));
    assert_eq!(
        passed(&bound.service, 13).await.unwrap(),
        [(0, not_run), (1, matched)]
    );
    release.send(()).unwrap();
    applied(&bound.service).await;
    sync_all(&bound.service, 13).await;
    assert_eq!(
        passed(&bound.service, 13).await.unwrap(),
        [(0, matched), (1, matched)]
    );

    let link = |lease: &SlotInfo| bound.host.link(lease.slot);
    start(&bound.service, &lease, &link(&lease))
        .await
        .unwrap_err();
    let other = pooled(&bound.service).await;
    start(&bound.service, &other, &link(&other)).await.unwrap();
    let seen = (Some(13), Some(installed(13)), true);
    assert_eq!(*launched.lock().unwrap(), [seen.clone(), seen]);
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
