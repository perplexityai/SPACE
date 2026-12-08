//! Pool slots created, reset and revalidated under a node-wide binding, with
//! their host networking taken as built, against the fake nft.

use std::sync::atomic::Ordering;

use crate::slot_pool::SlotOutcome;
use crate::slot_pool::firewall_rules::observe::Failure;
use crate::slot_pool::firewall_rules::tests::{
    REFUSAL, adopt, awaiting_decision, busy, create, degraded, fill, recoverable, reset, restarted,
    revalidate, undecided,
};

use super::start::pooled;
use super::*;

/// Two missing slots under a node-wide binding, with `accepted` in the
/// record and its startup pass settled.
async fn bind_missing(accepted: Option<u64>) -> Bound {
    let missing = [SlotState::Missing; 2];
    bind_slots(BoundSlots::All, None, accepted, WAIT, &missing).await
}

/// Each slot's outcome in `round`'s census of `generation`.
async fn census(bound: &Bound, round: u64, generation: u64) -> Vec<SlotOutcome> {
    let sync = bound.service.firewall_sync.clone().unwrap();
    let observed = bounded(
        sync.observe(&bound.service.pool, generation, round)
            .unwrap(),
    )
    .await;
    let slots = &observed.answer.as_ref().unwrap().slots;
    slots.iter().map(|slot| slot.outcome.clone()).collect()
}

/// Leases slot 0 to a pooled sandbox and releases it, so it awaits a reset.
async fn released(bound: &Bound) {
    let lease = pooled(&bound.service).await;
    assert_eq!(lease.slot, 0);
    bound
        .service
        .pool
        .release(&lease.sandbox_id)
        .unwrap()
        .unwrap();
}

fn state(bound: &Bound, slot_id: u32) -> SlotState {
    let records = bound.service.pool.all_records().unwrap();
    records[slot_id as usize].state
}

fn ineligible() -> SlotOutcome {
    SlotOutcome::Unknown(crate::slot_pool::firewall_rules::observe::Unknown::Ineligible)
}

// Catches a create or pooled reset that goes Ready on the ruleset it installed
// after a newer one was accepted and that one's pass listed without the slot.
#[tokio::test]
async fn a_slot_made_ready_as_a_newer_ruleset_is_accepted_ends_on_it() {
    let bound = bind_missing(Some(12)).await;
    // The create's install of 12, then the reset's of 13, is held while the
    // next generation is accepted and passes.
    for (held, next) in [(12, 13), (13, 14)] {
        let (entered, release) = gate(&bound.host.installed);
        let pool = bound.service.pool.clone();
        let making = if held == 12 {
            tokio::spawn(async move {
                create(&pool).await;
            })
        } else {
            released(&bound).await;
            tokio::spawn(async move { reset(&pool, 0).await })
        };
        bounded(entered).await.unwrap();
        sync_all(&bound.service, next).await;
        assert_eq!(passed(&bound.service, next).await.unwrap(), []);
        release.send(()).unwrap();
        bounded(making).await.unwrap();
        let verified = [SlotOutcome::Verified, ineligible()];
        assert_eq!(census(&bound, next, next).await, verified, "{held}");
    }
}

// Catches an install job that panics keeping its slot from going ready, so a
// panic every time would stall every create and reset, or keep revalidation
// retrying, which holds back the whole fill at startup.
#[tokio::test]
async fn a_panicked_install_still_makes_the_slot_ready() {
    let bound = bind_missing(Some(12)).await;
    let pool = &bound.service.pool;
    *bound.host.fault.lock().unwrap() = Some(Fault::Panics);
    create(pool).await;
    assert_eq!(state(&bound, 0), SlotState::Ready);
    restarted(pool);
    assert!(!adopt(pool).await, "revalidation retries");
}

// Catches a create that fails or runs nft with no ruleset accepted or the
// store unreadable, or an ephemeral reset that installs one.
#[tokio::test]
async fn a_slot_with_no_ruleset_to_install_is_left_alone() {
    for unavailable in [false, true] {
        let bound = bind_missing(unavailable.then_some(12)).await;
        if unavailable {
            let sync = bound.service.firewall_sync.clone().unwrap();
            crate::firewall::assignment::tests::make_unavailable(&sync.assignments);
        }
        create(&bound.service.pool).await;
        assert_eq!(state(&bound, 0), SlotState::Ready, "{unavailable}");
        assert_eq!(bound.host.calls(), [], "{unavailable}");
    }
    let bound = bind_missing(Some(12)).await;
    set_slot(&bound.service.pool, 0, SlotState::Dirty, 1);
    reset(&bound.service.pool, 0).await;
    assert_eq!(state(&bound, 0), SlotState::Missing);
    assert_eq!(bound.host.calls(), []);
}

// Catches a refused install at create that keeps the slot out of the pool or
// goes unremembered, so a census reads a mismatch, a pass that only finds the
// slot matching forgetting it, or a reset whose install then verifies that
// leaves the refusal remembered.
#[tokio::test]
async fn a_refused_install_is_remembered_until_a_reset_verifies() {
    let bound = bind_missing(Some(12)).await;
    *bound.host.fault.lock().unwrap() = Some(Fault::Refuses);
    create(&bound.service.pool).await;
    let refused = SlotOutcome::Failed(Failure::InstallRefused {
        error: REFUSAL.into(),
    });
    assert_eq!(census(&bound, 1, 12).await, [refused.clone(), ineligible()]);
    *bound.host.fault.lock().unwrap() = None;
    let set = |generation| {
        let rules = installed(generation);
        let mut tables = bound.host.tables.lock().unwrap();
        tables.insert(bound.namespaces[0], rules);
    };
    // A redelivery's pass reads slot 0 matching and installs nothing.
    set(12);
    sync_all(&bound.service, 12).await;
    passed(&bound.service, 12).await.unwrap();
    let verified = [SlotOutcome::Verified, ineligible()];
    assert_eq!(census(&bound, 2, 12).await, verified);
    set(11);
    assert_eq!(census(&bound, 3, 12).await, [refused, ineligible()]);
    released(&bound).await;
    reset(&bound.service.pool, 0).await;
    // Older rules after the verified reset: a mismatch, not a refusal.
    set(11);
    let mismatched = SlotOutcome::Failed(Failure::RulesMismatch);
    assert_eq!(census(&bound, 4, 12).await, [mismatched, ineligible()]);
}

// Catches a create or revalidation whose install job panics after a newer
// ruleset is accepted mid-install taking it as the newer one's, so its slot
// goes Ready on the older one.
#[tokio::test]
async fn a_panicked_install_counts_as_the_generation_it_tried() {
    let verified = [SlotOutcome::Verified, ineligible()];
    for revalidated in [false, true] {
        let bound = bind_missing(Some(12)).await;
        let pool = bound.service.pool.clone();
        if revalidated {
            degraded(&pool, 0);
        }
        // The install of 12 commits, then panics once 13 has passed.
        let (enter, entered) = oneshot::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        hook(&bound.host.installed, move || {
            let _ = enter.send(());
            let _ = released.recv_timeout(BOUND);
            panic!("injected install panic");
        });
        let making = tokio::spawn(async move {
            if revalidated {
                revalidate(&pool, recoverable(&pool)).await
            } else {
                create(&pool).await;
                false
            }
        });
        bounded(entered).await.unwrap();
        sync_all(&bound.service, 13).await;
        assert_eq!(passed(&bound.service, 13).await.unwrap(), []);
        release.send(()).unwrap();
        let retried = bounded(making).await.unwrap();
        if revalidated {
            assert!(retried, "skipped on 12");
            assert_eq!(state(&bound, 0), SlotState::Missing);
            let pool = &bound.service.pool;
            assert!(!revalidate(pool, recoverable(pool)).await);
        }
        assert_eq!(census(&bound, 1, 13).await, verified, "{revalidated}");
    }
}

// Catches a pass's result for a slot, recorded after a later reset's install
// there, replacing that reset's result, or a newer verified install leaving a
// refusal.
#[tokio::test]
async fn a_pass_result_recorded_late_keeps_a_newer_refusal() {
    let bound = bind_missing(Some(12)).await;
    let pool = &bound.service.pool;
    create(pool).await;
    // A redelivery reruns the pass, whose verified read of slot 0 is held
    // after it releases the slot.
    let (entered, release) = gate(&bound.host.applied);
    sync_all(&bound.service, 12).await;
    bounded(entered).await.unwrap();
    released(&bound).await;
    // As a scrub leaves it.
    bound.host.tables.lock().unwrap().clear();
    *bound.host.fault.lock().unwrap() = Some(Fault::Refuses);
    reset(pool, 0).await;
    release.send(()).unwrap();
    passed(&bound.service, 12).await.unwrap();
    let refused = SlotOutcome::Failed(Failure::InstallRefused {
        error: REFUSAL.into(),
    });
    assert_eq!(census(&bound, 1, 12).await, [refused, ineligible()]);
    *bound.host.fault.lock().unwrap() = None;
    released(&bound).await;
    reset(pool, 0).await;
    // Older rules after the verified reset: a mismatch, not a refusal.
    let older = installed(11);
    bound
        .host
        .tables
        .lock()
        .unwrap()
        .insert(bound.namespaces[0], older);
    let mismatched = SlotOutcome::Failed(Failure::RulesMismatch);
    assert_eq!(census(&bound, 2, 12).await, [mismatched, ineligible()]);
    // The pass's refusal is held while a later reset verifies.
    *bound.host.fault.lock().unwrap() = Some(Fault::Refuses);
    let (entered, release) = gate(&bound.host.applied);
    sync_all(&bound.service, 12).await;
    bounded(entered).await.unwrap();
    *bound.host.fault.lock().unwrap() = None;
    released(&bound).await;
    reset(pool, 0).await;
    release.send(()).unwrap();
    passed(&bound.service, 12).await.unwrap();
    // Older rules again: a mismatch, not the pass's late refusal.
    let older = installed(11);
    bound
        .host
        .tables
        .lock()
        .unwrap()
        .insert(bound.namespaces[0], older);
    let mismatched = SlotOutcome::Failed(Failure::RulesMismatch);
    assert_eq!(census(&bound, 3, 12).await, [mismatched, ineligible()]);
}

// Catches startup recovery or a create writing a slot Ready, with nothing
// installed, before the binding over a readable record is registered, or
// holding recovery up once sync is decided off.
#[tokio::test]
async fn startup_recovery_waits_for_the_binding_to_be_decided() {
    for (on, created) in [(true, false), (true, true), (false, false)] {
        let mut bound = unbound(None, Some(12), &[SlotState::Missing; 2]).await;
        let pool = bound.service.pool.clone();
        if !created {
            degraded(&pool, 0);
        }
        undecided(&pool);
        let (making, read) = (pool.clone(), recoverable(&pool));
        let making = tokio::spawn(async move {
            if created {
                create(&making).await;
                false
            } else {
                revalidate(&making, read).await
            }
        });
        bounded(async {
            while !awaiting_decision(&pool) && !making.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(!making.is_finished(), "held until decided");
        let (service, path, host) = (bound.service, &bound.path, &bound.host);
        bound.service = match on {
            true => rebind(service, BoundSlots::All, path, host, WAIT),
            false => service.with_firewall_rules_sync(None),
        };
        assert!(!bounded(making).await.unwrap(), "{on}");
        assert_eq!(state(&bound, 0), SlotState::Ready, "{on}");
        let ns = bound.namespaces[0];
        let installs = if on {
            vec![(ns, installed(12))]
        } else {
            vec![]
        };
        assert_eq!(bound.host.submissions(), installs, "{on}");
        if on {
            let verified = [SlotOutcome::Verified, ineligible()];
            assert_eq!(census(&bound, 1, 12).await, verified);
        }
    }
}

// Catches a create, pooled reset or startup recovery that makes a slot ready
// when its namespace couldn't be opened, so nft never ran and a pass that
// already listed leaves it blank, or one that never retries it.
#[tokio::test]
async fn a_slot_whose_namespace_cannot_be_opened_goes_ready_only_once_installed() {
    let verified = [SlotOutcome::Verified, ineligible()];
    let unpinnable = |bound: &Bound| bound.host.unpinnable.store(true, Ordering::SeqCst);
    let bound = bind_missing(Some(12)).await;
    let pool = &bound.service.pool;
    unpinnable(&bound);
    assert_eq!(fill(pool, false).await, (0, false));
    assert_eq!(state(&bound, 0), SlotState::Missing);
    assert_eq!(fill(pool, true).await, (0, true));
    assert_eq!(census(&bound, 1, 12).await, verified);
    released(&bound).await;
    // As a scrub leaves it.
    bound.host.tables.lock().unwrap().clear();
    unpinnable(&bound);
    reset(pool, 0).await;
    assert_eq!(state(&bound, 0), SlotState::Dirty);
    reset(pool, 0).await;
    assert_eq!(census(&bound, 2, 12).await, verified);

    let bound = bind_missing(Some(12)).await;
    let pool = &bound.service.pool;
    degraded(pool, 0);
    unpinnable(&bound);
    assert!(revalidate(pool, recoverable(pool)).await, "retried");
    assert_eq!(state(&bound, 0), SlotState::Missing);
    assert!(!revalidate(pool, recoverable(pool)).await);
    assert_eq!(census(&bound, 1, 12).await, verified);
}

// Catches a revalidation whose install never pins the namespace retrying the
// slot every cycle without charging its retries, so it's never rebuilt.
#[tokio::test]
async fn a_slot_whose_namespace_never_opens_is_marked_for_rebuild() {
    let bound = bind_missing(Some(12)).await;
    let pool = &bound.service.pool;
    degraded(pool, 0);
    for attempt in 1.. {
        assert!(attempt <= 10, "never marked for rebuild");
        bound.host.unpinnable.store(true, Ordering::SeqCst);
        if !revalidate(pool, recoverable(pool)).await {
            break;
        }
    }
    let error = pool.all_records().unwrap()[0].last_error.clone().unwrap();
    assert!(
        error.contains("cannot pin the sandbox network namespace"),
        "{error}"
    );
}

// Catches a slot revalidated after a restart's pass listed that is written
// healthy without the accepted ruleset, or on one superseded mid-install, or
// an install into a slot other work holds, as a lease can a missing one.
#[tokio::test]
async fn a_revalidated_slot_goes_healthy_only_on_the_accepted_ruleset() {
    let bound = bind_missing(Some(12)).await;
    let pool = bound.service.pool.clone();
    // As a restart leaves it after a reset that predates this binding.
    set_slot(&pool, 0, SlotState::Ready, 1);
    restarted(&pool);
    let held = busy(&pool, 0);
    assert!(adopt(&pool).await, "no retry for a held slot");
    assert_eq!(bound.host.calls(), []);
    drop(held);
    let (entered, release) = gate(&bound.host.installed);
    let adopting = tokio::spawn(async move { adopt(&pool).await });
    bounded(entered).await.unwrap();
    sync_all(&bound.service, 13).await;
    assert_eq!(passed(&bound.service, 13).await.unwrap(), []);
    release.send(()).unwrap();
    assert!(bounded(adopting).await.unwrap(), "no retry after 13");
    assert_eq!(census(&bound, 1, 13).await, [ineligible(), ineligible()]);
    assert!(!adopt(&bound.service.pool).await);
    let verified = [SlotOutcome::Verified, ineligible()];
    assert_eq!(census(&bound, 2, 13).await, verified);
}

// Catches a revalidation installing into a slot an ephemeral lease took
// after startup recovery read it, which could refuse that sandbox's launch.
#[tokio::test]
async fn a_slot_leased_after_recovery_read_it_is_left_alone() {
    let bound = bind_missing(Some(12)).await;
    let pool = &bound.service.pool;
    degraded(pool, 0);
    let read = recoverable(pool);
    set_slot(pool, 0, SlotState::Leased, 2);
    revalidate(pool, read).await;
    assert_eq!(bound.host.calls(), []);
}
