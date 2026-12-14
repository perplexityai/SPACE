//! `SyncFirewallRules` through the real handler, peer check, assignment store
//! and slot apply, against the slot apply's fake nft. Slot 0 is as eligible as
//! the bound slot, so an apply there would show. `linux` repeats one delivery
//! against nftables.

use std::sync::atomic::{AtomicBool, Ordering};

use pplx_space_host_layout::identities::users;
use pplx_space_uds_peer_auth::{LocalRole, PeerIdentity, UdsPeerAccount, UdsPeerAuthorizer};
use tempfile::TempDir;
use tokio::sync::oneshot;
use tonic::{Code, Request, Response};

use super::*;
use crate::firewall::assignment::tests::make_unavailable;
use crate::firewall::rules::install::InstallOutcome;
use crate::proto::{FirewallRulesAssignment, FirewallRulesCensus, FirewallRulesSlotOutcome};
use crate::service::tests::service_tests::service_for_unit_tests;
use crate::slot_pool::firewall_rules::tests::{
    BOUND, FakeHost, Fault, Hook, NODE, REFUSAL, bounded, busy, document, fake_nft, heal,
    hold_store, hook, installed, poison, set_slot,
};
use crate::slot_pool::{
    NamespaceIdentity, NetworkPoolConfig, NotRun, SlotFirewallAttempt, SlotState, SlotStoreError,
    Stale,
};

mod delivery;
mod linux;
mod observe;
mod ready;
mod start;

const SLOT: u32 = 1;
/// Within `BOUND`, so a reply always comes before the test gives up.
const WAIT: Duration = Duration::from_secs(5);
/// The binding's agreed manager epoch.
const EPOCH: u64 = pplx_space_firewall_rules_model::MILESTONE_ONE_MANAGER_EPOCH;

struct Bound {
    _dir: TempDir,
    path: PathBuf,
    host: Arc<FakeHost>,
    /// Each slot's namespace.
    namespaces: Vec<NamespaceIdentity>,
    service: NodeManagerService,
}

impl Bound {
    /// The bound slot's namespace.
    fn namespace(&self) -> NamespaceIdentity {
        self.namespaces[SLOT as usize]
    }
}

/// Two leased slots, `SLOT` bound, and `accepted` already in the record and
/// its startup pass settled.
async fn bind(fault: Option<Fault>, accepted: Option<u64>, wait: Duration) -> Bound {
    let leased = [SlotState::Leased; 2];
    bind_slots(BoundSlots::One(SLOT), fault, accepted, wait, &leased).await
}

/// A healthy slot in each of `states`, each with its own namespace, and
/// `accepted`'s startup pass settled. A missing slot is left as a new pool's.
async fn bind_slots(
    slots: BoundSlots,
    fault: Option<Fault>,
    accepted: Option<u64>,
    wait: Duration,
    states: &[SlotState],
) -> Bound {
    let mut bound = unbound(fault, accepted, states).await;
    bound.service = rebind(bound.service, slots, &bound.path, &bound.host, wait);
    if accepted.is_some() {
        settled(&bound.service).await;
    }
    bound
}

/// As [`bind_slots`] leaves them, before the binding.
async fn unbound(fault: Option<Fault>, accepted: Option<u64>, states: &[SlotState]) -> Bound {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("assignment.json");
    if let Some(generation) = accepted {
        let document = document(generation);
        FirewallAssignments::open(&path)
            .unwrap()
            .accept(NODE, incoming(generation, &document))
            .unwrap();
    }
    let host = FakeHost::new(fault);
    let mut service = service_for_unit_tests().await;
    let count = u32::try_from(states.len()).unwrap();
    service.pool = NetworkPool::open_in_memory_for_test(NetworkPoolConfig::new(count));
    let kinds = ["uts", "net", "ipc", "cgroup"];
    assert!(
        states.len() <= kinds.len(),
        "more slots than namespace kinds"
    );
    let mut namespaces = Vec::new();
    for ((slot, state), kind) in (0..).zip(states).zip(kinds) {
        namespaces.push(host.name(slot, kind));
        if *state != SlotState::Missing {
            set_slot(&service.pool, slot, *state, 1);
        }
    }
    Bound {
        _dir: dir,
        path,
        host,
        namespaces,
        service,
    }
}

/// `service` bound to the record at `path` through `host`.
fn rebind(
    service: NodeManagerService,
    slots: BoundSlots,
    path: &Path,
    host: &Arc<FakeHost>,
    wait: Duration,
) -> NodeManagerService {
    service.with_firewall_sync(FirewallSyncFixture {
        slots,
        assignment_path: path.to_owned(),
        host: host.clone(),
        nft: fake_nft(host),
        wait,
        manager_epoch: EPOCH,
    })
}

fn incoming(generation: u64, document: &str) -> IncomingAssignment<'_> {
    IncomingAssignment {
        node_id: NODE,
        generation,
        revision_id: Uuid::from_u128(generation.into()),
        document,
    }
}

fn delivery(generation: u64) -> SyncFirewallRulesRequest {
    SyncFirewallRulesRequest {
        node_id: NODE.to_string(),
        assignment: Some(FirewallRulesAssignment {
            generation,
            revision_id: Uuid::from_u128(generation.into()).to_string(),
            revision: document(generation),
        }),
        question: None,
    }
}

/// Asks `round` about `generation`.
fn ask(round: u64, generation: u64) -> Option<FirewallRulesQuestion> {
    Some(FirewallRulesQuestion {
        round: Some(round),
        assignment_generation: Some(generation),
    })
}

fn node_ctl() -> PeerIdentity {
    let user = users::SPACE_NODECTL;
    PeerIdentity::new(user.uid, user.primary_group.gid, None)
}

async fn sync(
    service: &NodeManagerService,
    body: SyncFirewallRulesRequest,
) -> Result<SyncFirewallRulesResponse, Status> {
    let mut request = Request::new(body);
    request.extensions_mut().insert(node_ctl());
    bounded(service.sync_firewall_rules(request))
        .await
        .map(Response::into_inner)
}

/// Acceptance and dispatch as one comparable value.
fn reply(
    result: Result<SyncFirewallRulesResponse, Status>,
) -> (u64, FirewallAssignmentAcceptance, Outcome) {
    let reply = result.unwrap();
    assert_eq!(reply.observation, None, "nothing asked a question");
    let outcome = reply.dispatch.as_ref().unwrap().outcome();
    (
        reply.accepted_generation.unwrap(),
        reply.acceptance(),
        outcome,
    )
}

/// One gate on `hook`: fires `entered`, then waits until `release` is sent or dropped.
fn gate(slot: &Hook) -> (oneshot::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let (enter, entered) = oneshot::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    hook(slot, move || {
        let _ = enter.send(());
        let _ = released.recv_timeout(BOUND);
    });
    (entered, release)
}

/// Waits until `generation` is the one armed.
async fn armed(service: &NodeManagerService, generation: u64) {
    let sync = service.firewall_sync.clone().unwrap();
    let mut wanted = sync.wanted.subscribe();
    bounded(wanted.wait_for(|wanted| wanted.as_ref().is_some_and(|w| w.generation == generation)))
        .await
        .unwrap();
}

/// Waits until the armed pass, if any, has settled.
async fn settled(service: &NodeManagerService) {
    let sync = service.firewall_sync.clone().unwrap();
    let mut wanted = sync.wanted.subscribe();
    let idle = |wanted: &Option<Wanted>| {
        wanted
            .as_ref()
            .is_none_or(|wanted| wanted.claimed && wanted.settled())
    };
    bounded(wanted.wait_for(idle)).await.unwrap();
}

fn nothing_armed(service: &NodeManagerService) -> bool {
    let sync = service.firewall_sync.clone().unwrap();
    sync.wanted.borrow().is_none()
}

/// Until the slot apply's job returns.
async fn applied(service: &NodeManagerService) {
    service.pool.task_tracker.close();
    bounded(service.pool.task_tracker.wait()).await;
}

// Catches a delivery accepted from any peer but node-ctl, or without a binding.
#[tokio::test]
async fn only_node_ctl_reaches_the_binding() {
    let bound = bind(None, None, WAIT).await;
    let unbound = service_for_unit_tests().await;
    // Unbound, so an admin let through fails later with FAILED_PRECONDITION.
    let mut admin = service_for_unit_tests().await;
    let admin_uid = 4242;
    let account =
        UdsPeerAccount::role_with_fallback_uid("space-test-admin", LocalRole::Admin, admin_uid);
    admin.peer_authorizer = UdsPeerAuthorizer::new("space-node-manager", [account]);
    let ctl_group = users::SPACE_NODECTL.primary_group.gid;
    let peer = |uid, gid| Some(PeerIdentity::new(uid, gid, None));
    for (service, peer, code) in [
        (&bound.service, None, Code::Unauthenticated),
        (&bound.service, peer(0, 0), Code::PermissionDenied),
        // In the broader node-api list.
        (
            &bound.service,
            peer(users::SPACE_NODEAPI.uid, ctl_group),
            Code::PermissionDenied,
        ),
        // Shares node-ctl's group.
        (
            &bound.service,
            peer(users::SPACE_SBXMGR.uid, ctl_group),
            Code::PermissionDenied,
        ),
        (&admin, peer(admin_uid, admin_uid), Code::PermissionDenied),
        (&unbound, Some(node_ctl()), Code::FailedPrecondition),
    ] {
        let mut request = Request::new(delivery(12));
        if let Some(peer) = peer.clone() {
            request.extensions_mut().insert(peer);
        }
        let error = bounded(service.sync_firewall_rules(request))
            .await
            .unwrap_err();
        assert_eq!(error.code(), code, "{peer:?}");
    }
    assert!(!bound.path.exists(), "a refused delivery was written");
    assert_eq!(bound.host.calls(), []);
}

// Catches a binding on by default or for an unrecognized value, or one that
// binds fewer than every slot, keeps its record elsewhere, answers under
// another epoch or waits another time.
#[test]
fn only_a_truthy_setting_binds_the_node() {
    use pplx_space_host_layout::paths::NODE_MANAGER_FIREWALL_ASSIGNMENT_FILE as RECORD;

    use super::super::LAUNCH_WAIT;
    for (raw, binds) in [
        (None, false),
        (Some("false"), false),
        (Some("maybe"), false),
        (Some("true"), true),
    ] {
        let bound = super::super::binding(raw).map(|binding| {
            let all = matches!(binding.slots, BoundSlots::All);
            (
                all,
                binding.assignment_path,
                binding.manager_epoch,
                binding.wait,
            )
        });
        let production = (true, PathBuf::from(RECORD), EPOCH, LAUNCH_WAIT);
        assert_eq!(bound, binds.then_some(production), "{raw:?}");
    }
}

// Catches an invalid, foreign, stale, conflicting or unwritten delivery
// written or applied, a malformed question let its assignment through, or a
// node other than the first accepted one's admitted, before or after a restart.
#[tokio::test]
async fn refused_deliveries_neither_write_nor_apply() {
    let bound = bind(None, None, WAIT).await;
    let node = |node_id: String| SyncFirewallRulesRequest {
        node_id,
        ..delivery(12)
    };
    let assignment = |edit: fn(&mut FirewallRulesAssignment)| {
        let mut body = delivery(12);
        edit(body.assignment.as_mut().unwrap());
        body
    };
    let missing = SyncFirewallRulesRequest {
        assignment: None,
        ..delivery(12)
    };
    let malformed = SyncFirewallRulesRequest {
        question: Some(FirewallRulesQuestion {
            round: None,
            assignment_generation: Some(12),
        }),
        ..delivery(12)
    };
    let unstored_round = SyncFirewallRulesRequest {
        question: ask(i64::MAX.cast_unsigned() + 1, 12),
        ..delivery(12)
    };
    let refused = [
        (missing, Code::InvalidArgument),
        (malformed, Code::InvalidArgument),
        (unstored_round, Code::InvalidArgument),
        (
            node(NODE.as_uuid().simple().to_string()),
            Code::InvalidArgument,
        ),
        (
            assignment(|a| a.revision_id = a.revision_id.to_uppercase()),
            Code::InvalidArgument,
        ),
        (
            assignment(|a| a.revision = "{}".into()),
            Code::InvalidArgument,
        ),
    ];
    for (body, code) in refused {
        let error = sync(&bound.service, body.clone()).await.unwrap_err();
        assert_eq!(error.code(), code, "{body:?}");
    }
    assert!(!bound.path.exists(), "a refused delivery was written");
    assert!(
        nothing_armed(&bound.service),
        "a refused delivery was dispatched"
    );

    // The first accepted assignment binds its node.
    sync(&bound.service, delivery(12)).await.unwrap();
    let record = std::fs::read(&bound.path).unwrap();
    let conflicting = assignment(|a| a.revision = document(13));
    let other = || Uuid::from_u128(2).to_string();
    let foreign_question = SyncFirewallRulesRequest {
        node_id: other(),
        assignment: None,
        question: ask(7, 12),
    };
    let foreign = |generation| SyncFirewallRulesRequest {
        node_id: other(),
        ..delivery(generation)
    };
    for (body, code) in [
        (delivery(11), Code::Aborted),
        (conflicting, Code::FailedPrecondition),
        (foreign(13), Code::FailedPrecondition),
        (foreign_question, Code::FailedPrecondition),
    ] {
        assert_eq!(sync(&bound.service, body).await.unwrap_err().code(), code);
    }
    assert_eq!(std::fs::read(&bound.path).unwrap(), record);
    assert_eq!(bound.host.installs().len(), 1);

    // A restart over the same record keeps the binding.
    let restarted = rebind(
        service_for_unit_tests().await,
        BoundSlots::One(SLOT),
        &bound.path,
        &bound.host,
        WAIT,
    );
    let refused = sync(&restarted, foreign(13)).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert_eq!(std::fs::read(&bound.path).unwrap(), record);
    let committed = FirewallAssignmentAcceptance::Committed;
    assert_eq!(reply(sync(&restarted, delivery(13)).await).1, committed);

    let unwritable = bind(None, None, WAIT).await;
    std::fs::remove_dir(unwritable.path.parent().unwrap()).unwrap();
    let error = sync(&unwritable.service, delivery(12)).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{error}");
    assert!(nothing_armed(&unwritable.service));
}

// Catches a record that can't be read, as a newer format after a rollback,
// failing the binding open, or one a later delivery doesn't read again.
#[tokio::test]
async fn an_unreadable_record_refuses_deliveries_until_reread() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("assignment.json");
    std::fs::write(&path, br#"{"format_version":2}"#).unwrap();
    let (slots, host) = (BoundSlots::One(SLOT), FakeHost::new(None));
    let service = rebind(service_for_unit_tests().await, slots, &path, &host, WAIT);
    let refused = sync(&service, delivery(12)).await.unwrap_err();
    assert_eq!(refused.code(), Code::Internal, "{refused}");
    std::fs::remove_file(&path).unwrap();
    let accepted = sync(&service, delivery(12)).await.unwrap();
    assert_eq!(accepted.accepted_generation, Some(12));
}

// Catches a reopened store that keeps the lost record's pass, or lets that
// pass's run fill in the fresh one, so none reaches an older generation or
// another node's, in an emptied record or a replaced one.
#[tokio::test]
async fn a_reopened_record_runs_its_own_pass() {
    let other = NodeId::from_uuid(Uuid::from_u128(2));
    // Whether the delivery that reopens the store replays its record or
    // follows an emptied one.
    let cases = [
        (false, NODE, 11),
        (false, other, 12),
        (true, NODE, 11),
        (true, other, 12),
    ];
    for (replaced, node, generation) in cases {
        let leased = [SlotState::Leased; 2];
        let bound = bind_slots(BoundSlots::All, None, Some(12), WAIT, &leased).await;
        let binding = bound.service.firewall_sync.clone().unwrap();
        // A redelivered 12's run then lists, held on the pool's store lock.
        let release = hold_store(&bound.service.pool);
        sync(&bound.service, delivery(12)).await.unwrap();
        let mut wanted = binding.wanted.subscribe();
        bounded(wanted.wait_for(|wanted| wanted.as_ref().is_some_and(|w| w.claimed)))
            .await
            .unwrap();
        make_unavailable(&binding.assignments);
        std::fs::remove_file(&bound.path).unwrap();
        let document = document(generation);
        if replaced {
            let incoming = IncomingAssignment {
                node_id: node,
                ..incoming(generation, &document)
            };
            let store = FirewallAssignments::open(&bound.path).unwrap();
            store.accept(node, incoming).unwrap();
        }
        let request = SyncFirewallRulesRequest {
            node_id: node.to_string(),
            ..delivery(generation)
        };
        // Its acceptance lists the pool for an idle slot to prove it on.
        let service = bound.service.clone();
        let accepting = tokio::spawn(async move { sync(&service, request).await });
        // Re-armed by the reread before the held run can list.
        bounded(wanted.wait_for(|wanted| wanted.as_ref().is_none_or(|w| !w.claimed)))
            .await
            .unwrap();
        drop(release);
        bounded(accepting).await.unwrap().unwrap();
        let matched = Some(Outcome::Matched);
        let swept = passed(&bound.service, generation).await.unwrap();
        assert_eq!(
            swept,
            [(0, matched), (1, matched)],
            "{replaced} {node} {generation}"
        );
    }
}

// Catches a restart that leaves the bound slot on older rules until a
// delivery: per-slot results die with the process, so the record's pass runs
// again.
#[tokio::test]
async fn a_restart_over_a_readable_record_runs_its_pass() {
    let bound = bind(None, Some(12), WAIT).await;
    let tables = bound.host.tables.lock().unwrap().clone();
    assert_eq!(tables.get(&bound.namespace()), Some(&installed(12)));
    assert_eq!(bound.host.installs(), [bound.namespace()]);
}

// Catches an apply before the record is durable, one to a slot other than the
// bound one, or acceptance reported as installation.
#[tokio::test]
async fn a_fresh_assignment_is_durable_before_the_bound_slot_applies_it() {
    let bound = bind(None, None, WAIT).await;
    let (path, (durable, seen)) = (bound.path.clone(), oneshot::channel());
    hook(&bound.host.looked_up, move || {
        let reopened = FirewallAssignments::open(&path).unwrap();
        let _ = durable.send(
            reopened
                .current()
                .unwrap()
                .map(|current| current.generation),
        );
    });
    let replied = reply(sync(&bound.service, delivery(12)).await);
    assert_eq!(bounded(seen).await.unwrap(), Some(12));
    assert_eq!(
        replied,
        (
            12,
            FirewallAssignmentAcceptance::Committed,
            Outcome::Matched
        )
    );
    assert_eq!(bound.host.installs(), [bound.namespace()]);
}

// Catches a dispatch tied to its caller, a joining delivery that starts a
// second attempt, an unbounded wait, or a completed attempt submitted again.
#[tokio::test]
async fn deliveries_of_a_generation_share_its_one_attempt() {
    let bound = bind(None, None, Duration::from_millis(100)).await;
    let (entered, release) = gate(&bound.host.installed);
    let mut request = Request::new(delivery(12));
    request.extensions_mut().insert(node_ctl());
    // Polled past its trial until the acceptance is written, then dropped.
    {
        let mut first = std::pin::pin!(bound.service.sync_firewall_rules(request));
        let written = std::future::poll_fn(|cx| {
            if bound.path.exists() {
                return std::task::Poll::Ready(());
            }
            assert!(first.as_mut().poll(cx).is_pending());
            std::task::Poll::Pending
        });
        bounded(written).await;
    }
    // No caller waits, yet the accepted generation reaches nft.
    bounded(entered).await.unwrap();
    let record = std::fs::read(&bound.path).unwrap();

    let replayed = FirewallAssignmentAcceptance::Replayed;
    let waiting = reply(sync(&bound.service, delivery(12)).await);
    assert_eq!(waiting, (12, replayed, Outcome::Pending));
    release.send(()).unwrap();
    applied(&bound.service).await;
    let finished = reply(sync(&bound.service, delivery(12)).await);
    assert_eq!(finished, (12, replayed, Outcome::Matched));
    assert_eq!(bound.host.installs(), [bound.namespace()]);
    assert_eq!(std::fs::read(&bound.path).unwrap(), record);
}

// Catches a replay taken as proof of an attempt, a busy slot reported as
// attempted, or one not retried on redelivery.
#[tokio::test]
async fn a_busy_slot_runs_nothing_until_redelivery() {
    // Accepted by an earlier owner, so every delivery here is a replay. Its
    // startup pass applied it, so take the slot off it for the retry to repair.
    let bound = bind(None, Some(12), WAIT).await;
    bound.host.tables.lock().unwrap().remove(&bound.namespace());
    let calls = bound.host.calls();
    let held = busy(&bound.service.pool, SLOT);
    let refused = sync(&bound.service, delivery(12)).await.unwrap();
    assert_eq!(refused.acceptance(), FirewallAssignmentAcceptance::Replayed);
    let dispatch = refused.dispatch.unwrap();
    assert_eq!(dispatch.outcome(), Outcome::NotRun);
    assert!(
        dispatch.detail.contains("owned by other work"),
        "{dispatch:?}"
    );
    assert_eq!(bound.host.calls(), calls);

    drop(held);
    let retried = reply(sync(&bound.service, delivery(12)).await);
    assert_eq!(
        retried,
        (12, FirewallAssignmentAcceptance::Replayed, Outcome::Matched)
    );
    assert_eq!(bound.host.installs(), [bound.namespace(); 2]);
}

fn attempted(readback: Verification, current: Result<(), Stale>) -> SlotFirewallReport {
    SlotFirewallReport::Attempted(Box::new(SlotFirewallAttempt {
        sequence: 0,
        node_id: NODE,
        assignment_generation: 12,
        revision_id: Uuid::from_u128(12),
        slot_id: SLOT,
        slot_generation: 1,
        sandbox_id: None,
        namespace: NamespaceIdentity {
            device: 1,
            inode: 1,
        },
        submitted: Some(InstallOutcome::Committed),
        readback,
        current,
    }))
}

// Catches an outcome misreported.
#[tokio::test]
async fn each_report_is_one_outcome() {
    let cancelled = tokio::spawn(std::future::pending::<()>());
    cancelled.abort();
    let unknown = cancelled.await.unwrap_err();
    let not_run = |not_run| Ok(SlotFirewallReport::NotRun(not_run));
    let attempt = |readback, current| Ok(attempted(readback, current));
    let current = |readback| attempt(readback, Ok(()));
    let stale = |stale| attempt(Verification::Match, Err(stale));
    let mismatch = || Verification::Mismatch(String::new());
    let inconclusive = || Verification::Inconclusive(String::new());
    let rows = [
        (Outcome::Unknown, vec![Err(unknown)]),
        (
            Outcome::NotRun,
            vec![not_run(NotRun::Busy), not_run(NotRun::Changed)],
        ),
        (Outcome::Matched, vec![current(Verification::Match)]),
        (Outcome::Mismatched, vec![current(mismatch())]),
        (
            Outcome::Inconclusive,
            vec![
                current(inconclusive()),
                attempt(inconclusive(), Err(Stale::Slot)),
            ],
        ),
        (
            Outcome::Stale,
            vec![
                stale(Stale::Slot),
                stale(Stale::SlotStore(SlotStoreError::LockPoisoned)),
                attempt(mismatch(), Err(Stale::Slot)),
            ],
        ),
    ];
    for (outcome, reports) in rows {
        for report in reports {
            assert_eq!(dispatch(&report).outcome(), outcome, "{report:?}");
        }
    }
}

// Catches older work run or reported after a newer generation is accepted.
#[tokio::test]
async fn a_newer_generation_supersedes_older_work() {
    let bound = bind(None, None, WAIT).await;
    let (entered, release) = gate(&bound.host.installed);
    let deliver = |generation| {
        let service = bound.service.clone();
        tokio::spawn(async move { reply(sync(&service, delivery(generation)).await) })
    };
    // 11 is submitted, 12 waits behind it, then 13 replaces 12.
    let running = deliver(11);
    bounded(entered).await.unwrap();
    let queued = deliver(12);
    armed(&bound.service, 12).await;
    let newest = deliver(13);
    armed(&bound.service, 13).await;
    release.send(()).unwrap();

    let committed = FirewallAssignmentAcceptance::Committed;
    let expected = [
        (running, Outcome::Superseded),
        (queued, Outcome::Superseded),
        (newest, Outcome::Matched),
    ];
    for (generation, (delivered, outcome)) in (11..).zip(expected) {
        let replied = bounded(delivered).await.unwrap();
        assert_eq!(replied, (generation, committed, outcome));
    }
    assert_eq!(bound.host.installs(), [bound.namespace(); 2]);
    let tables = bound.host.tables.lock().unwrap();
    assert_eq!(tables[&bound.namespace()], installed(13));
}

/// Each listed slot and its outcome once `generation`'s pass settles or the
/// binding ends, or the inventory error.
async fn passed(
    service: &NodeManagerService,
    generation: u64,
) -> Result<Vec<(u32, Option<Outcome>)>, String> {
    let sync = service.firewall_sync.clone().unwrap();
    let mut wanted = sync.wanted.subscribe();
    let settled = wanted.wait_for(|wanted| {
        wanted.as_ref().is_some_and(|wanted| {
            wanted.generation == generation && wanted.claimed && wanted.settled()
        })
    });
    tokio::select! {
        biased;
        () = sync.ended.cancelled() => {}
        settled = bounded(settled) => drop(settled.unwrap()),
    }
    let wanted = sync.wanted.borrow();
    let wanted = wanted.as_ref().unwrap();
    assert_eq!(wanted.generation, generation);
    let outcome = |item: &Item| (item.slot_id, item.dispatch.as_ref().map(|d| d.outcome()));
    match wanted.pass.as_ref().unwrap() {
        Ok(items) => Ok(items.iter().map(outcome).collect()),
        Err(error) => Err(error.clone()),
    }
}

/// A node-wide delivery's acceptance; its reply never carries a dispatch.
async fn sync_all(service: &NodeManagerService, generation: u64) -> FirewallAssignmentAcceptance {
    let reply = sync(service, delivery(generation)).await.unwrap();
    assert_eq!(reply.accepted_generation, Some(generation));
    assert_eq!(reply.dispatch, None);
    reply.acceptance()
}

// Catches a duplicate delivery that starts a second pass, an inconclusive slot
// that ends or stops the pass, a redelivery that doesn't reapply a slot left
// unproved or rewrites a matching one, or a census taken before that pass.
#[tokio::test]
async fn a_redelivery_reapplies_every_slot_without_a_conclusive_match() {
    use SlotState::{Leased, Ready};
    let states = [Leased, Leased, Ready];
    let bound = bind_slots(BoundSlots::All, None, None, WAIT, &states).await;
    let [first, held, ready] = bound.namespaces[..] else {
        unreachable!()
    };
    // Slot 0 then lists what nft can't be read as, so its readback is
    // inconclusive; armed at the pass's lookup, after the proof on slot 2.
    let (fake, (enter, entered)) = (bound.host.clone(), oneshot::channel());
    let (release, released) = std::sync::mpsc::channel::<()>();
    hook(&bound.host.looked_up, move || {
        let next = fake.clone();
        hook(&next.installed, move || {
            let unreadable = vec![serde_json::json!({"table": {}, "chain": {}})];
            fake.tables.lock().unwrap().insert(first, unreadable);
            let _ = enter.send(());
            let _ = released.recv_timeout(BOUND);
        });
    });
    let busy = busy(&bound.service.pool, 1);
    let committed = FirewallAssignmentAcceptance::Committed;
    let replayed = FirewallAssignmentAcceptance::Replayed;
    assert_eq!(sync_all(&bound.service, 12).await, committed);
    bounded(entered).await.unwrap();
    assert_eq!(sync_all(&bound.service, 12).await, replayed);
    release.send(()).unwrap();
    let first_pass = [
        (0, Some(Outcome::Inconclusive)),
        (1, Some(Outcome::NotRun)),
        (2, Some(Outcome::Matched)),
    ];
    assert_eq!(passed(&bound.service, 12).await.unwrap(), first_pass);
    assert_eq!(bound.host.installs(), [ready, first]);

    // Held on slot 0's lookup: the round waits for the pass it armed.
    drop(busy);
    let (entered, release) = gate(&bound.host.looked_up);
    let observed = Arc::new(AtomicBool::new(false));
    let seen = observed.clone();
    hook(&bound.host.observed, move || {
        seen.store(true, Ordering::SeqCst)
    });
    let binding = bound.service.firewall_sync.clone().unwrap();
    let waiters = binding.wanted.receiver_count();
    let service = bound.service.clone();
    let asked = tokio::spawn(async move {
        let request = SyncFirewallRulesRequest {
            question: ask(7, 12),
            ..delivery(12)
        };
        sync(&service, request).await
    });
    bounded(entered).await.unwrap();
    bounded(async {
        while binding.wanted.receiver_count() == waiters && !observed.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(!observed.load(Ordering::SeqCst), "observed during the pass");
    release.send(()).unwrap();
    let reply = bounded(asked).await.unwrap().unwrap();
    assert_eq!(reply.acceptance(), replayed);
    let observation = reply.observation.unwrap();
    assert_eq!(observation.census(), FirewallRulesCensus::Complete);
    let outcomes: Vec<_> = observation
        .slots
        .iter()
        .map(|slot| slot.outcome())
        .collect();
    assert_eq!(outcomes, [FirewallRulesSlotOutcome::Verified; 3]);
    assert_eq!(bound.host.installs(), [ready, first, first, held]);
}

// Catches a pass that writes an occupant it didn't list, a redelivery that
// doesn't list again, so a slot changed before or while nft ran stays on its
// old ruleset, or a store failure while nft ran that ends the binding.
#[tokio::test]
async fn a_redelivery_lists_again_and_repairs_changed_slots() {
    use SlotState::{Dirty, Leased, Ready};
    let states = [Leased, Dirty, Leased, Ready];
    let bound = bind_slots(BoundSlots::All, None, None, WAIT, &states).await;
    let [first, _, _, ready] = bound.namespaces[..] else {
        unreachable!()
    };
    let matched = Some(Outcome::Matched);
    // On slot 0's lookup, after listing and before slot 2's.
    let (pool, fake) = (bound.service.pool.clone(), bound.host.clone());
    let (named, replacement) = oneshot::channel();
    hook(&bound.host.looked_up, move || {
        set_slot(&pool, 2, Leased, 2);
        let _ = named.send(fake.name(2, "mnt"));
    });
    sync_all(&bound.service, 12).await;
    let outcomes = [(0, matched), (2, Some(Outcome::NotRun)), (3, matched)];
    assert_eq!(passed(&bound.service, 12).await.unwrap(), outcomes);
    // Acceptance proves each generation on idle slot 3 first.
    assert_eq!(bound.host.installs(), [ready, first]);
    let replacement = replacement.await.unwrap();
    sync_all(&bound.service, 12).await;
    let outcomes = [(0, matched), (2, matched), (3, matched)];
    assert_eq!(passed(&bound.service, 12).await.unwrap(), outcomes);
    let mut installs = vec![ready, first, replacement];
    assert_eq!(bound.host.installs(), installs);

    // In 13, slot 0's sandbox is deleted while its nft runs, then slot 2's
    // namespace is replaced while its own runs.
    let (pool, fake) = (bound.service.pool.clone(), bound.host.clone());
    let (named, moved) = oneshot::channel();
    hook(&bound.host.looked_up, move || {
        let host = fake.clone();
        hook(&host.installed, move || {
            set_slot(&pool, 0, Dirty, 1);
            let next = fake.clone();
            hook(&fake.installed, move || {
                let _ = named.send(next.name(2, "pid"));
            });
        });
    });
    sync_all(&bound.service, 13).await;
    let stale = Some(Outcome::Stale);
    let outcomes = [(0, stale), (2, stale), (3, matched)];
    assert_eq!(passed(&bound.service, 13).await.unwrap(), outcomes);
    installs.extend([ready, first, replacement]);
    let moved = moved.await.unwrap();
    sync_all(&bound.service, 13).await;
    let outcomes = [(2, matched), (3, matched)];
    assert_eq!(passed(&bound.service, 13).await.unwrap(), outcomes);
    installs.push(moved);
    assert_eq!(bound.host.installs(), installs);

    // 14's store fails while slot 2's nft runs, so nothing confirms it, and
    // slot 3 can't be read; once the store reads again, so does the binding.
    let (pool, fake) = (bound.service.pool.clone(), bound.host.clone());
    hook(&bound.host.looked_up, move || {
        hook(&fake.installed, move || poison(&pool));
    });
    sync_all(&bound.service, 14).await;
    let outcomes = [(2, stale), (3, Some(Outcome::NotRun))];
    assert_eq!(passed(&bound.service, 14).await.unwrap(), outcomes);
    heal(&bound.service.pool);
    sync_all(&bound.service, 14).await;
    let outcomes = [(2, matched), (3, matched)];
    assert_eq!(passed(&bound.service, 14).await.unwrap(), outcomes);
    installs.extend([ready, moved]);
    assert_eq!(bound.host.installs(), installs);
}

// Catches an older pass that installs its revision after a newer generation is
// accepted, or a newer pass that doesn't list the pool afresh.
#[tokio::test]
async fn a_newer_generation_refuses_an_older_pass_and_lists_again() {
    use SlotState::{Leased, Ready};
    let bound = bind_slots(BoundSlots::All, None, None, WAIT, &[Leased, Leased, Ready]).await;
    // 12 pauses between slot 0's lookup and ownership.
    let (entered, release) = gate(&bound.host.looked_up);
    sync_all(&bound.service, 12).await;
    bounded(entered).await.unwrap();
    sync_all(&bound.service, 13).await;
    // A create takes the ready slot 12 listed.
    set_slot(&bound.service.pool, 2, Leased, 2);
    let leased = bound.host.name(2, "cgroup");
    release.send(()).unwrap();

    let matched = Some(Outcome::Matched);
    let outcomes = [(0, matched), (1, matched), (2, matched)];
    assert_eq!(passed(&bound.service, 13).await.unwrap(), outcomes);
    let [first, second, ready] = bound.namespaces[..] else {
        unreachable!()
    };
    let expected = [first, second, leased].map(|namespace| (namespace, installed(13)));
    // Each acceptance first proves its generation on slot 2 while idle.
    let proofs = [(ready, installed(12)), (ready, installed(13))];
    assert_eq!(bound.host.submissions(), [&proofs[..], &expected].concat());
    let tables = bound.host.tables.lock().unwrap();
    assert!(
        expected
            .iter()
            .all(|(namespace, _)| tables[namespace] == installed(13))
    );
}

// Catches an unreadable inventory reported as an empty, finished pass, or an
// unreadable or empty one not listed again on redelivery.
#[tokio::test]
async fn an_unreadable_or_empty_inventory_is_listed_again() {
    let bound = bind_slots(BoundSlots::All, None, None, WAIT, &[SlotState::Leased]).await;
    poison(&bound.service.pool);
    sync_all(&bound.service, 12).await;
    passed(&bound.service, 12).await.unwrap_err();
    let sync = bound.service.firewall_sync.clone().unwrap();
    assert!(
        !sync.ended.is_cancelled(),
        "a retryable failure ended the binding"
    );
    assert_eq!(bound.host.calls(), []);

    heal(&bound.service.pool);
    set_slot(&bound.service.pool, 0, SlotState::Dirty, 1);
    sync_all(&bound.service, 12).await;
    assert_eq!(passed(&bound.service, 12).await.unwrap(), []);
    set_slot(&bound.service.pool, 0, SlotState::Leased, 1);
    sync_all(&bound.service, 12).await;
    let matched = [(0, Some(Outcome::Matched))];
    assert_eq!(passed(&bound.service, 12).await.unwrap(), matched);
}
