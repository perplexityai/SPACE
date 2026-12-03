//! One delivery through nftables in disposable network namespaces. Needs
//! root, iproute2 and nftables; listed in the nextest privileged group.

use std::fs::File;
use std::sync::Mutex;

use super::*;
use crate::firewall::rules::{PRIORITY, render};
use crate::netns_tests::{TestNamespace, contained, inside, link_guest};
use crate::proto::{FirewallRulesCensus, FirewallRulesSlotOutcome, FirewallRulesSlotReason};
use crate::runtime_supervisor_client::tests::{SupervisorScript, scripted_in_process_client};
use crate::slot_pool::firewall_rules::tests::claimed;
use crate::slot_pool::firewall_rules::tests::linux::{Redirected, list, owned, owned_table};

// Catches a delivery that misses the bound slot's namespace or touches another.
#[test]
fn a_delivery_applies_only_to_the_bound_namespace() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    let target = TestNamespace::create();
    let sibling = TestNamespace::create();
    let sibling_before = list(&sibling, &["-j", "list", "ruleset"]);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("assignment.json");
    // A blocking thread the runtime starts inherits this contained namespace.
    let replied = contained(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let mut service = service_for_unit_tests().await;
                service.pool = NetworkPool::open_in_memory_for_test(NetworkPoolConfig::new(2));
                set_slot(&service.pool, SLOT, SlotState::Leased, 1);
                let service = service.with_firewall_sync(FirewallSyncFixture {
                    slots: BoundSlots::One(SLOT),
                    assignment_path: path.clone(),
                    host: Arc::new(Redirected(vec![
                        sibling.name().to_string(),
                        target.name().to_string(),
                    ])),
                    nft: Arc::new(crate::firewall::rules::nft),
                    wait: WAIT,
                    manager_epoch: EPOCH,
                });
                reply(sync(&service, delivery(12)).await)
            })
    });
    let committed = FirewallAssignmentAcceptance::Committed;
    assert_eq!(replied, (12, committed, Outcome::Matched));
    let reopened = FirewallAssignments::open(&path).unwrap();
    assert_eq!(reopened.current().unwrap().unwrap().generation, 12);
    assert_eq!(owned_table(&target), installed(12));
    assert_eq!(list(&sibling, &["-j", "list", "ruleset"]), sibling_before);
}

// Catches a first node-wide delivery, which binds the node, that misses a
// leased or the idle slot's namespace, or touches an ineligible one; or a
// redelivery that rewrites a table nft lists as matching, or leaves one a
// reset removed.
#[test]
fn a_delivery_applies_to_every_eligible_namespace() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    let eligible = [(); 3].map(|()| TestNamespace::create());
    let dirty = TestNamespace::create();
    let dirty_before = list(&dirty, &["-j", "list", "ruleset"]);
    let names = eligible
        .iter()
        .chain([&dirty])
        .map(|namespace| namespace.name().to_string());
    let host = Arc::new(Redirected(names.collect()));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("assignment.json");
    // A blocking thread the runtime starts inherits this contained namespace.
    let passed = contained(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let mut service = service_for_unit_tests().await;
                service.pool = NetworkPool::open_in_memory_for_test(NetworkPoolConfig::new(4));
                let states = [SlotState::Leased, SlotState::Leased, SlotState::Ready];
                for (slot, state) in (0..).zip(states.into_iter().chain([SlotState::Dirty])) {
                    set_slot(&service.pool, slot, state, 1);
                }
                let service = service.with_firewall_sync(FirewallSyncFixture {
                    slots: BoundSlots::All,
                    assignment_path: path.clone(),
                    host,
                    nft: Arc::new(crate::firewall::rules::nft),
                    wait: WAIT,
                    manager_epoch: EPOCH,
                });
                sync_all(&service, 12).await;
                let first = passed(&service, 12).await;
                // The idle slot is reset, which leaves its namespace without the table.
                let idle = File::open(format!("/run/netns/{}", eligible[2].name())).unwrap();
                let budget = crate::host_command::PROBE_BUDGET;
                let reset = b"delete table ip space_firewall_rules";
                let reset = crate::firewall::rules::nft(&idle, &["-f", "-"], reset, budget);
                assert!(reset.unwrap().status.success());
                // With its handle, which a rewrite changes.
                let table = ["-j", "list", "table", "ip", "space_firewall_rules"];
                let leased = list(&eligible[0], &table);
                sync_all(&service, 12).await;
                let again = passed(&service, 12).await;
                let unchanged = list(&eligible[0], &table);
                (first, again, unchanged == leased)
            })
    });
    let (first, again, unchanged) = passed;
    let matched = Some(Outcome::Matched);
    assert_eq!(first.unwrap(), [(0, matched), (1, matched), (2, matched)]);
    assert_eq!(again.unwrap(), [(0, matched), (1, matched), (2, matched)]);
    assert!(unchanged, "a matching table was rewritten");
    for namespace in &eligible {
        assert_eq!(owned_table(namespace), installed(12), "{namespace:?}");
    }
    assert_eq!(list(&dirty, &["-j", "list", "ruleset"]), dirty_before);
}

/// Each counter in the probe table, by comment.
fn counters(namespace: &TestNamespace) -> std::collections::HashMap<String, u64> {
    let listed = list(namespace, &["-j", "list", "table", "ip", "probe"]);
    let rules = listed["nftables"].as_array().unwrap().iter();
    let counted = rules.filter_map(|object| {
        let rule = object.get("rule")?;
        let counter = rule["expr"]
            .as_array()?
            .iter()
            .find_map(|e| e.get("counter"))?;
        Some((
            rule["comment"].as_str()?.to_string(),
            counter["packets"].as_u64()?,
        ))
    });
    counted.collect()
}

// Catches a start whose guest's first packets meet the namespace's earlier
// table, not the accepted assignment: port 12 is open under 11 and closed under 12.
#[test]
fn a_start_s_first_guest_traffic_meets_the_accepted_assignment() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    // Slot 0 is leased during 12's sweep; slot 1 is dirty then, and keeps 11.
    let (leased, fresh, guest) = (
        TestNamespace::create(),
        TestNamespace::create(),
        TestNamespace::create(),
    );
    let (f, g) = (fresh.name(), guest.name());
    // A veth named tap0 replaces the dummy, so the guest side can send.
    link_guest(&fresh, &guest);
    let entry = format!("/run/netns/{f}");
    let netns = File::open(&entry).unwrap();
    let budget = crate::host_command::PROBE_BUDGET;
    let earlier = pplx_space_firewall_rules_protocol::decode_revision(&document(11)).unwrap();
    let outcome = contained(|| crate::firewall::rules::install::install(&render(&earlier), &netns));
    assert!(matches!(outcome, InstallOutcome::Committed), "{outcome:?}");
    // Counts tap0 packets just before and just after the owned chain.
    let (before, after) = (PRIORITY - 1, PRIORITY + 1);
    let probe = format!(
        r#"table ip probe {{
        chain before {{ type filter hook prerouting priority {before};
            iifname "tap0" tcp dport 12 counter comment "before-12"
            iifname "tap0" tcp dport 13 counter comment "before-13"
        }}
        chain after {{ type filter hook prerouting priority {after};
            iifname "tap0" tcp dport 12 counter comment "after-12"
            iifname "tap0" tcp dport 13 counter comment "after-13"
        }}
    }}"#
    );
    let added =
        contained(|| crate::firewall::rules::nft(&netns, &["-f", "-"], probe.as_bytes(), budget));
    assert!(added.unwrap().status.success());
    let control = inside(f, || std::net::TcpListener::bind("10.0.0.1:13").unwrap());

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("assignment.json");
    let host = Arc::new(Redirected(vec![leased.name().to_string(), f.to_string()]));
    let launches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let launched = launches.clone();
    let guest = g.to_string();
    // A blocking thread the runtime starts inherits this contained namespace.
    let connected = contained(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let mut service = service_for_unit_tests().await;
                service.pool = NetworkPool::open_in_memory_for_test(NetworkPoolConfig::new(2));
                set_slot(&service.pool, 0, SlotState::Leased, 1);
                set_slot(&service.pool, 1, SlotState::Dirty, 1);
                let mut service = service.with_firewall_sync(FirewallSyncFixture {
                    slots: BoundSlots::All,
                    assignment_path: path.clone(),
                    host,
                    nft: Arc::new(crate::firewall::rules::nft),
                    wait: WAIT,
                    manager_epoch: EPOCH,
                });
                sync_all(&service, 12).await;
                assert_eq!(
                    passed(&service, 12).await.unwrap(),
                    [(0, Some(Outcome::Matched))]
                );
                set_slot(&service.pool, 1, SlotState::Ready, 1);
                let lease = super::start::pooled(&service).await;
                assert_eq!(lease.slot, 1);
                // The guest's first packets: the denied SYN, then the control.
                let (connected, sent) = (Arc::new(Mutex::new(None)), launched);
                let reached = connected.clone();
                let launch = move |_| {
                    sent.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let reply = inside(&guest, || {
                        use socket2::{Domain, Socket, Type};
                        let denied = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
                        denied.set_nonblocking(true).unwrap();
                        let target = std::net::SocketAddr::from(([10, 0, 0, 1], 12));
                        let _ = denied.connect(&target.into());
                        let target = std::net::SocketAddr::from(([10, 0, 0, 1], 13));
                        let allowed = std::net::TcpStream::connect_timeout(&target, BOUND);
                        (denied, allowed.map(drop).map_err(|error| error.kind()))
                    });
                    *reached.lock().unwrap() = Some(reply);
                    super::start::acknowledged()
                };
                service.runtime_supervisor = scripted_in_process_client(SupervisorScript {
                    launch: Some(Arc::new(launch)),
                    ..Default::default()
                });
                super::start::start(&service, &lease, Path::new(&entry))
                    .await
                    .unwrap();
                let (_denied, allowed) = connected.lock().unwrap().take().unwrap();
                allowed
            })
    });
    assert_eq!(connected, Ok(()));
    assert_eq!(launches.load(std::sync::atomic::Ordering::SeqCst), 1);
    control.accept().unwrap();
    let counted = counters(&fresh);
    assert!(counted["before-12"] >= 1, "{counted:?}");
    assert_eq!(counted["after-12"], 0, "{counted:?}");
    assert!(counted["after-13"] >= 1, "{counted:?}");
    assert_eq!(owned_table(&fresh), installed(12));
}

/// One pause: after the first nft call into the namespace, a submission if
/// `submit`, fires `entered` and waits for `release`.
type Pause = (
    u64,
    bool,
    oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

/// Real nft, with at most one pause armed at a time.
#[derive(Clone, Default)]
struct Paused(Arc<Mutex<Option<Pause>>>);

impl Paused {
    fn arm(&self, namespace: &TestNamespace, submit: bool) -> Held {
        let (enter, entered) = oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        *self.0.lock().unwrap() = Some((inode(namespace), submit, enter, released));
        Held { entered, release }
    }

    fn nft(&self) -> Arc<crate::firewall::rules::Nft<'static>> {
        let pause = self.0.clone();
        Arc::new(move |netns: &File, args: &[&str], stdin: &[u8], budget| {
            let output = crate::firewall::rules::nft(netns, args, stdin, budget);
            let ino = std::os::unix::fs::MetadataExt::ino(&netns.metadata().unwrap());
            let submit = args == ["-j", "-f", "-"];
            let mut armed = pause.lock().unwrap();
            if armed
                .as_ref()
                .is_some_and(|(at, only, ..)| *at == ino && (submit || !only))
            {
                let (_, _, enter, released) = armed.take().unwrap();
                drop(armed);
                let _ = enter.send(());
                let _ = released.recv_timeout(BOUND);
            }
            output
        })
    }
}

struct Held {
    entered: oneshot::Receiver<()>,
    release: std::sync::mpsc::Sender<()>,
}

fn inode(namespace: &TestNamespace) -> u64 {
    let entry = std::fs::metadata(format!("/run/netns/{}", namespace.name())).unwrap();
    std::os::unix::fs::MetadataExt::ino(&entry)
}

/// Until nft lists `generation`'s table in `namespace`.
async fn installed_in(namespace: &str, generation: u64) {
    let (namespace, wanted) = (namespace.to_string(), Some(installed(generation)));
    bounded(async {
        loop {
            let name = namespace.clone();
            if tokio::task::spawn_blocking(move || owned(&name))
                .await
                .unwrap()
                == wanted
            {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
}

/// Creates the slot as the pool does, under a claim.
fn created(pool: &Arc<NetworkPool>, slot: u32) {
    let claim = claimed(pool, slot);
    set_slot(pool, slot, SlotState::Ready, 1);
    drop(claim);
}

/// `round`'s answer about `generation`, each slot's outcome checked against
/// what nft lists in its namespace: matched only if `generation`'s table is there.
async fn answered(
    service: &NodeManagerService,
    host: &Redirected,
    round: u64,
    generation: u64,
) -> Vec<(FirewallRulesSlotOutcome, FirewallRulesSlotReason)> {
    let request = SyncFirewallRulesRequest {
        node_id: NODE.to_string(),
        assignment: None,
        question: ask(round, generation),
    };
    let observation = sync(service, request).await.unwrap().observation.unwrap();
    assert_eq!(observation.census(), FirewallRulesCensus::Complete);
    let names = &host.0;
    let slots = observation.slots.iter();
    let outcomes: Vec<_> = slots.map(|slot| (slot.outcome(), slot.reason())).collect();
    for (name, (outcome, _)) in names.iter().zip(&outcomes) {
        let name = name.clone();
        let listed = tokio::task::spawn_blocking(move || owned(&name))
            .await
            .unwrap();
        if *outcome == FirewallRulesSlotOutcome::Verified {
            assert_eq!(
                listed,
                Some(installed(generation)),
                "matched without its rules"
            );
        }
    }
    outcomes
}

/// A slot per namespace, the first ready, bound node-wide through real nft.
async fn bind_real(
    namespaces: &[TestNamespace],
    path: &Path,
    paused: &Paused,
) -> (NodeManagerService, Arc<Redirected>) {
    let names = namespaces
        .iter()
        .map(|namespace| namespace.name().to_string());
    let host = Arc::new(Redirected(names.collect()));
    let mut service = service_for_unit_tests().await;
    let count = u32::try_from(namespaces.len()).unwrap();
    service.pool = NetworkPool::open_in_memory_for_test(NetworkPoolConfig::new(count));
    set_slot(&service.pool, 0, SlotState::Ready, 1);
    let service = service.with_firewall_sync(FirewallSyncFixture {
        slots: BoundSlots::All,
        assignment_path: path.to_owned(),
        host: host.clone(),
        nft: paused.nft(),
        wait: WAIT,
        manager_epoch: EPOCH,
    });
    (service, host)
}

fn run<T: Send>(test: impl Future<Output = T> + Send) -> T {
    // A blocking thread the runtime starts inherits this contained namespace.
    contained(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(test)
    })
}

const VERIFIED: (FirewallRulesSlotOutcome, FirewallRulesSlotReason) = (
    FirewallRulesSlotOutcome::Verified,
    FirewallRulesSlotReason::Unspecified,
);

// Catches a slot created after the pass listed its slots, while the pass still
// runs, after it, or with others in one top-up, left without the accepted
// rules until another delivery.
#[test]
fn a_slot_created_after_the_pass_listed_gets_the_accepted_rules() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    let namespaces = [(); 5].map(|()| TestNamespace::create());
    let name = |slot: usize| namespaces[slot].name().to_string();
    let dir = tempfile::tempdir().unwrap();
    let paused = Paused::default();
    let outcomes = run(async {
        let (service, host) = bind_real(&namespaces, &dir.path().join("a.json"), &paused).await;
        let pool = &service.pool;
        // Held at its first read, once the pass has listed.
        let held = paused.arm(&namespaces[0], false);
        sync_all(&service, 12).await;
        bounded(held.entered).await.unwrap();
        created(pool, 1);
        held.release.send(()).unwrap();
        installed_in(&name(1), 12).await;
        created(pool, 2);
        installed_in(&name(2), 12).await;
        created(pool, 3);
        created(pool, 4);
        installed_in(&name(3), 12).await;
        installed_in(&name(4), 12).await;
        // The catch-up reaches slots in order, so slot 4 last.
        reached(&service.firewall_sync.clone().unwrap(), pool, 4).await;
        answered(&service, &host, 7, 12).await
    });
    assert_eq!(outcomes, [VERIFIED; 5]);
}

// Catches a slot created just before a newer delivery left on the older
// rules, or left uncounted once the newer pass applies it, as when the pass
// doesn't record each slot's seq: its install of 12 is held until 13 is accepted.
#[test]
fn a_newer_delivery_during_a_created_slot_s_install_wins() {
    if !pplx_space_test_env::root_or_skip("create network namespaces and nftables tables") {
        return;
    }
    let namespaces = [(); 2].map(|()| TestNamespace::create());
    let dir = tempfile::tempdir().unwrap();
    let paused = Paused::default();
    let outcomes = run(async {
        let (service, host) = bind_real(&namespaces, &dir.path().join("b.json"), &paused).await;
        sync_all(&service, 12).await;
        passed(&service, 12).await.unwrap();
        let held = paused.arm(&namespaces[1], true);
        created(&service.pool, 1);
        bounded(held.entered).await.unwrap();
        sync_all(&service, 13).await;
        held.release.send(()).unwrap();
        installed_in(namespaces[1].name(), 13).await;
        passed(&service, 13).await.unwrap();
        answered(&service, &host, 7, 13).await
    });
    assert_eq!(outcomes, [VERIFIED; 2]);
}
