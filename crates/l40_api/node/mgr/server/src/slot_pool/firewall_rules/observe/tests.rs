//! Observation against the slot apply's fake nft, through the fake host's
//! namespace links.

use super::*;
use crate::slot_pool::SlotState;
use crate::slot_pool::firewall_rules::NamespaceIdentity;
use crate::slot_pool::firewall_rules::tests::{
    FakeHost, Fault, NODE, accept, bounded, busy, fake_nft, heal, hook, installed, poison, pool,
    set_slot, store,
};

mod linux;

/// Starts no read.
const PAST_DEADLINE: Sweep = Sweep {
    budget: Duration::ZERO,
    ..SWEEP
};

/// Judged on its first final checks alone.
const ONE_PASS: Sweep = Sweep { passes: 0, ..SWEEP };

async fn observe(
    pool: &Arc<NetworkPool>,
    store: &Arc<FirewallAssignments>,
    host: Arc<dyn SlotHost>,
    nft: &Arc<Nft<'static>>,
    sweep: Sweep,
) -> Result<FirewallObservation, Refusal> {
    let not_applying = |_: u32, _: &SlotTarget| None;
    let observed =
        pool.observe_firewall_rules_with(store, (NODE, 12), host, nft.clone(), not_applying, sweep);
    bounded(observed).await
}

fn slot(
    slot_id: u32,
    leased: bool,
    namespace: Option<NamespaceIdentity>,
    outcome: SlotOutcome,
) -> SlotEvidence {
    let target = SlotTarget {
        slot_generation: 1,
        sandbox_id: leased.then(|| format!("sandbox-{slot_id}")),
        namespace,
    };
    SlotEvidence {
        slot_id,
        target,
        outcome,
    }
}

// Catches a census that ignores a missing or unreadable namespace, a failed
// inventory or the deadline, a record left out, a slot mid-deletion,
// unlistable or busy misreported, or nft written.
#[tokio::test]
async fn the_census_accounts_for_every_record() {
    use SlotState::{Dirty, Leased, Missing, Ready};
    let (pool, _jobs) = pool(6);
    let (_dir, store) = store(Some(12));
    let host = FakeHost::new(None);
    for (slot_id, state) in (0..).zip([Leased, Leased, Ready, Dirty, Missing, Leased]) {
        set_slot(&pool, slot_id, state, 1);
    }
    let verified = host.name(0, "net");
    host.tables.lock().unwrap().insert(verified, installed(12));
    // Slot 1 has no namespace; slot 2's entry is mid-deletion, a plain file.
    std::fs::write(host.link(2), b"").unwrap();
    // A transitional or setup-interrupted slot keeps its namespace.
    host.name(3, "uts");
    host.name(4, "ipc");
    // Slot 5's entry can't be opened at all.
    std::os::unix::fs::symlink(host.link(5), host.link(5)).unwrap();
    let _busy = busy(&pool, 0);
    let nft = fake_nft(&host);

    let ineligible = SlotOutcome::Unknown(Unknown::Ineligible);
    let missing = SlotOutcome::Unknown(Unknown::NamespaceMissing);
    let slots = |first: SlotOutcome| {
        vec![
            slot(0, true, Some(verified), first),
            slot(1, true, None, missing.clone()),
            slot(2, false, None, missing.clone()),
            slot(3, true, None, ineligible.clone()),
            slot(4, true, None, ineligible.clone()),
            slot(
                5,
                true,
                None,
                SlotOutcome::Unknown(Unknown::NamespaceUnreadable),
            ),
        ]
    };
    let observed = observe(&pool, &store, host.clone(), &nft, SWEEP).await;
    let expected = FirewallObservation {
        node_id: NODE,
        generation: 12,
        revision_id: Uuid::from_u128(12),
        census: Census {
            gaps: vec![
                CensusGap::Missing { slot_id: 1 },
                CensusGap::Missing { slot_id: 2 },
                CensusGap::Unread { slot_id: 5 },
            ],
        },
        slots: slots(SlotOutcome::Verified),
        reread: 0,
        passes: 0,
        stop: Stop::Converged,
        provisional: 0,
    };
    assert_eq!(observed.unwrap(), expected);

    let unlistable = fake_nft(&FakeHost::new(Some(Fault::Unlistable)));
    let observed = observe(&pool, &store, host.clone(), &unlistable, SWEEP).await;
    let observed = observed.unwrap();
    let gaps = &expected.census.gaps;
    let unreadable = SlotOutcome::Unknown(Unknown::TableUnreadable);
    assert_eq!(
        (&observed.census.gaps, observed.slots),
        (gaps, slots(unreadable))
    );

    // Past the deadline, no eligible slot is read.
    let observed = observe(&pool, &store, host.clone(), &nft, PAST_DEADLINE).await;
    let observed = observed.unwrap();
    let unconfirmed = SlotOutcome::Unknown(Unknown::Unconfirmed);
    let unreached = [
        slot(0, true, None, unconfirmed.clone()),
        slot(1, true, None, unconfirmed.clone()),
        slot(2, false, None, unconfirmed.clone()),
        slot(3, true, None, ineligible.clone()),
        slot(4, true, None, ineligible),
        slot(5, true, None, unconfirmed),
    ];
    let gaps = [0, 1, 2, 5].map(|slot_id| CensusGap::Unread { slot_id });
    assert_eq!(
        (observed.census.gaps, observed.slots),
        (gaps.to_vec(), unreached.to_vec())
    );

    poison(&pool);
    let observed = observe(&pool, &store, host.clone(), &nft, SWEEP).await;
    let observed = observed.unwrap();
    let failed = (vec![CensusGap::InventoryFailed], Vec::new());
    assert_eq!((observed.census.gaps, observed.slots), failed);
    assert_eq!(host.installs(), []);
}

/// Sets a slot's health in place, at the same lifecycle.
fn set_health(pool: &NetworkPool, slot_id: u32, health: &str) {
    let conn = pool.db.lock().unwrap();
    let update = "UPDATE network_slots SET health = ?1 WHERE slot_id = ?2";
    let rows = conn
        .raw()
        .execute(update, rusqlite::params![health, slot_id]);
    assert_eq!(rows.unwrap(), 1);
}

// Catches a census judged on a namespace no slot names, as a host's CNI ones
// are, an unreadable namespace that vanished before the final check not
// called missing, or a reading that stood relabeled for its slot's health.
#[tokio::test]
async fn only_known_slots_decide_the_census() {
    use SlotState::{Leased, Ready};
    let (pool, _jobs) = pool(2);
    let (_dir, store) = store(Some(12));
    let host = FakeHost::new(None);
    let namespaces = [(0, Leased, "net"), (1, Ready, "uts")].map(|(slot_id, state, kind)| {
        set_slot(&pool, slot_id, state, 1);
        let namespace = host.name(slot_id, kind);
        host.tables.lock().unwrap().insert(namespace, installed(12));
        namespace
    });
    // An entry beside the slots' that none of them names.
    host.name(9, "ipc");
    let nft = fake_nft(&host);
    let observed = observe(&pool, &store, host.clone(), &nft, SWEEP).await;
    let observed = observed.unwrap();
    let verified = [
        slot(0, true, Some(namespaces[0]), SlotOutcome::Verified),
        slot(1, false, Some(namespaces[1]), SlotOutcome::Verified),
    ];
    let complete = Census { gaps: Vec::new() };
    assert_eq!(
        (observed.census, observed.slots),
        (complete, verified.to_vec())
    );

    // Degraded since its read, at the lifecycle read, so the reading stands.
    let degraded = pool.clone();
    hook(&host.observed, move || set_health(&degraded, 1, "degraded"));
    let observed = observe(&pool, &store, host.clone(), &nft, SWEEP).await;
    assert_eq!(observed.unwrap().slots, verified);
    set_health(&pool, 1, "healthy");

    // Its pin fails as unreadable, and its entry is gone by the final check.
    std::fs::remove_file(host.link(1)).unwrap();
    std::os::unix::fs::symlink(host.link(1), host.link(1)).unwrap();
    let fake = host.clone();
    hook(&host.observed, move || {
        std::fs::remove_file(fake.link(1)).unwrap()
    });
    let observed = observe(&pool, &store, host.clone(), &nft, SWEEP).await;
    let observed = observed.unwrap();
    let missing = SlotOutcome::Unknown(Unknown::NamespaceMissing);
    let vanished = [verified[0].clone(), slot(1, false, None, missing)];
    let gaps = vec![CensusGap::Missing { slot_id: 1 }];
    assert_eq!(
        (observed.census.gaps, observed.slots),
        (gaps, vanished.to_vec())
    );
}

// Catches a reading kept or counted after its namespace or slot changed, a
// namespace removed since its read not called missing, a slot gap whose slot
// gives another reason, a census judged before the last
// read, or a superseded generation's readings returned.
#[tokio::test]
async fn changes_before_finalizing_leave_no_reading_standing() {
    use SlotState::{Dirty, Leased, Ready};
    let (pool, _jobs) = pool(4);
    let (_dir, store) = store(Some(12));
    let host = FakeHost::new(None);
    for (slot_id, state) in (0..).zip([Leased, Leased, Dirty, Leased]) {
        set_slot(&pool, slot_id, state, 1);
    }
    let namespaces = [(0, "net"), (1, "uts"), (2, "ipc"), (3, "cgroup")]
        .map(|(slot_id, kind)| host.name(slot_id, kind));
    for (namespace, generation) in namespaces.iter().zip([12, 11, 12, 12]) {
        host.tables
            .lock()
            .unwrap()
            .insert(*namespace, installed(generation));
    }
    let (slots, fake) = (pool.clone(), host.clone());
    hook(&host.observed, move || {
        fake.name(0, "mnt");
        set_slot(&slots, 1, Leased, 2);
        // Reset after the read.
        set_slot(&slots, 2, Ready, 1);
        std::fs::remove_file(fake.link(3)).unwrap();
    });
    let nft = fake_nft(&host);
    let observed = observe(&pool, &store, host.clone(), &nft, ONE_PASS).await;
    let observed = observed.unwrap();
    let unconfirmed = SlotOutcome::Unknown(Unknown::Unconfirmed);
    let outcomes: Vec<_> = observed
        .slots
        .iter()
        .map(|slot| (slot.outcome.clone(), slot.target.slot_generation))
        .collect();
    let missing = SlotOutcome::Unknown(Unknown::NamespaceMissing);
    // Each slot gap's slot at its final lifecycle.
    let final_lifecycles = [
        (unconfirmed.clone(), 1),
        (unconfirmed.clone(), 2),
        (unconfirmed, 1),
        (missing, 1),
    ];
    assert_eq!(outcomes, final_lifecycles);
    let gaps = [
        CensusGap::Unread { slot_id: 0 },
        CensusGap::Unread { slot_id: 1 },
        CensusGap::Unread { slot_id: 2 },
        CensusGap::Missing { slot_id: 3 },
    ];
    assert_eq!(observed.census.gaps, gaps);

    let later = store.clone();
    hook(&host.observed, move || accept(&later, 13));
    let superseded = observe(&pool, &store, host.clone(), &nft, SWEEP).await;
    assert!(
        matches!(
            superseded,
            Err(Refusal::Assignment(NotRunnable::NotCurrent {
                accepted: 13
            }))
        ),
        "{superseded:?}"
    );
    assert_eq!(host.installs(), []);
}

// Catches an unread slot that names no slot entry, or one at a lifecycle
// other than its final one or with another reason, when only the final
// inventory lists it.
#[tokio::test]
async fn a_slot_only_the_final_inventory_lists_is_unknown_with_its_gap() {
    use SlotState::{Dirty, Leased, Ready};
    let (pool, _jobs) = pool(3);
    let (_dir, store) = store(Some(12));
    let host = FakeHost::new(None);
    for ((slot_id, state), generation) in (0..).zip([Leased, Dirty, Ready]).zip([3, 1, 4]) {
        set_slot(&pool, slot_id, state, generation);
        host.name(slot_id, ["net", "uts", "ipc"][slot_id as usize]);
    }
    // The first inventory read fails, and the final one succeeds.
    poison(&pool);
    let healed = pool.clone();
    hook(&host.observed, move || heal(&healed));
    let nft = fake_nft(&host);
    let observed = observe(&pool, &store, host.clone(), &nft, ONE_PASS).await;
    let observed = observed.unwrap();
    let unread = |slot_id, slot_generation, sandbox_id: Option<&str>| SlotEvidence {
        slot_id,
        target: SlotTarget {
            slot_generation,
            sandbox_id: sandbox_id.map(str::to_owned),
            namespace: None,
        },
        outcome: SlotOutcome::Unknown(Unknown::Unconfirmed),
    };
    let gaps = [
        CensusGap::Unread { slot_id: 0 },
        CensusGap::Unread { slot_id: 2 },
    ];
    assert_eq!(observed.census.gaps, gaps);
    assert_eq!(
        observed.slots,
        [unread(0, 3, Some("sandbox-0")), unread(2, 4, None)]
    );
}

/// Runs `change` at each of an observation's final checks, numbered from 1.
fn at_each_check(host: &Arc<FakeHost>, change: impl Fn(usize) + Send + Sync + 'static) {
    fn arm(host: &Arc<FakeHost>, change: Arc<dyn Fn(usize) + Send + Sync>, check: usize) {
        // Weak, so the host's own hook doesn't keep it alive.
        let fake = Arc::downgrade(host);
        hook(&host.observed, move || {
            change(check);
            if let Some(host) = fake.upgrade() {
                arm(&host, change, check + 1);
            }
        });
    }
    arm(host, Arc::new(change), 1);
}

/// Each slot's outcome and the lifecycle generation it names.
fn outcomes(observed: &FirewallObservation) -> Vec<(SlotOutcome, u64)> {
    let slots = observed.slots.iter();
    slots
        .map(|slot| (slot.outcome.clone(), slot.target.slot_generation))
        .collect()
}

// Catches a census left incomplete by slots that changed while it read, though
// each was read again at its final lifecycle, or a slot released meanwhile
// left unconfirmed rather than ineligible, which a store never counts proven.
#[tokio::test]
async fn a_census_rereads_the_slots_that_changed_while_it_read() {
    use SlotState::{Dirty, Leased, Ready};
    let (pool, _jobs) = pool(5);
    let (_dir, store) = store(Some(12));
    let host = FakeHost::new(None);
    for (slot_id, kind) in (0..).zip(["net", "uts", "ipc", "cgroup", "mnt"]) {
        set_slot(&pool, slot_id, Leased, 1);
        let namespace = host.name(slot_id, kind);
        host.tables.lock().unwrap().insert(namespace, installed(12));
    }
    let (slots, fake) = (pool.clone(), Arc::downgrade(&host));
    at_each_check(&host, move |check| match check {
        // A relaunch in a new namespace, a release, and a reset in place.
        1 => {
            set_slot(&slots, 0, Leased, 2);
            let host = fake.upgrade().unwrap();
            let relaunched = host.name(0, "user");
            host.tables
                .lock()
                .unwrap()
                .insert(relaunched, installed(12));
            set_slot(&slots, 1, Dirty, 1);
            set_slot(&slots, 2, Ready, 1);
        }
        // One more during the reread.
        2 => set_slot(&slots, 3, Leased, 2),
        _ => {}
    });
    let nft = fake_nft(&host);
    let observed = observe(&pool, &store, host.clone(), &nft, SWEEP).await;
    let observed = observed.unwrap();
    assert_eq!(observed.census.gaps, []);
    let (verified, ineligible) = (
        SlotOutcome::Verified,
        SlotOutcome::Unknown(Unknown::Ineligible),
    );
    let expected = [
        (verified.clone(), 2),
        (ineligible, 1),
        (verified.clone(), 1),
        (verified.clone(), 2),
        (verified, 1),
    ];
    assert_eq!(outcomes(&observed), expected);
    assert_eq!(observed.reread, 3);
    assert_eq!(host.installs(), []);
}

// Catches a reread that calls a slot failed when it was leased into a new
// namespace whose launch hadn't installed rules yet, as an ephemeral lease's
// hasn't until its launch's own install.
#[tokio::test]
async fn a_reread_waits_out_a_launch_install() {
    use SlotState::Leased;
    let (pool, _jobs) = pool(2);
    let (_dir, store) = store(Some(12));
    let host = FakeHost::new(None);
    for (slot_id, kind) in (0..).zip(["net", "uts"]) {
        set_slot(&pool, slot_id, Leased, 1);
        let namespace = host.name(slot_id, kind);
        host.tables.lock().unwrap().insert(namespace, installed(12));
    }
    let (slots, fake) = (pool.clone(), Arc::downgrade(&host));
    at_each_check(&host, move |check| {
        let host = fake.upgrade().unwrap();
        match check {
            1 => {
                set_slot(&slots, 0, Leased, 2);
                host.name(0, "ipc");
            }
            // The launch installs after the first reread.
            2 => {
                let namespace = host.name(0, "ipc");
                host.tables.lock().unwrap().insert(namespace, installed(12));
            }
            _ => {}
        }
    });
    let nft = fake_nft(&host);
    let observed = observe(&pool, &store, host.clone(), &nft, SWEEP).await;
    let observed = observed.unwrap();
    assert_eq!(observed.census.gaps, []);
    let expected = [(SlotOutcome::Verified, 2), (SlotOutcome::Verified, 1)];
    assert_eq!(outcomes(&observed), expected);
    let passes = (observed.reread, observed.passes, observed.stop);
    assert_eq!(passes, (2, 2, Stop::Converged));
    assert_eq!(observed.provisional, 0);
    assert_eq!(host.installs(), []);
}

// Catches a reread that counts a slot proven without a reading at its final
// lifecycle that stood, or calls one failed on a reread: one relaunched on
// older rules, which no reread proves, or one whose namespace entry changes
// at every check, each of its readings a match.
#[tokio::test]
async fn a_reread_proves_only_a_reading_that_stood() {
    use SlotState::Leased;
    let (pool, _jobs) = pool(3);
    let (_dir, store) = store(Some(12));
    let host = FakeHost::new(None);
    for (slot_id, kind) in (0..).zip(["net", "uts", "ipc"]) {
        set_slot(&pool, slot_id, Leased, 1);
        let namespace = host.name(slot_id, kind);
        host.tables.lock().unwrap().insert(namespace, installed(12));
    }
    for kind in ["mnt", "user"] {
        let namespace = host.name(9, kind);
        host.tables.lock().unwrap().insert(namespace, installed(12));
    }
    let (slots, fake) = (pool.clone(), Arc::downgrade(&host));
    at_each_check(&host, move |check| {
        let host = fake.upgrade().unwrap();
        if check == 1 {
            // Relaunched where nothing installed this generation.
            set_slot(&slots, 0, Leased, 2);
            let older = host.name(0, "cgroup");
            host.tables.lock().unwrap().insert(older, installed(11));
        }
        host.name(1, ["mnt", "user"][check % 2]);
    });
    let nft = fake_nft(&host);
    let two = Sweep { passes: 2, ..SWEEP };
    let observed = observe(&pool, &store, host.clone(), &nft, two).await;
    let observed = observed.unwrap();
    let gaps = [0, 1].map(|slot_id| CensusGap::Unread { slot_id });
    assert_eq!(observed.census.gaps, gaps);
    let unconfirmed = SlotOutcome::Unknown(Unknown::Unconfirmed);
    let expected = [
        (unconfirmed.clone(), 2),
        (unconfirmed, 1),
        (SlotOutcome::Verified, 1),
    ];
    assert_eq!(outcomes(&observed), expected);
    let passes = (observed.reread, observed.passes, observed.stop);
    assert_eq!(passes, (4, 2, Stop::Passes));
    // Slot 0's older rules, told apart from slot 1's churn.
    assert_eq!(observed.provisional, 1);
    assert_eq!(host.installs(), []);
}
