use std::collections::BTreeSet;
use std::fs;
use std::num::NonZeroUsize;

use super::support::{Call, FENCE, Fault, Volume, id, layer, six};
use crate::act::Outcome;
use crate::job::WRITES_LEFT;
use crate::{
    ActKind, Committed, Decision, Discarded, Done, Error, HelperGate, JOB_FILE, Offer,
    RegisterOutcome, Stage, Status, TakeUp, UploadOutcome, discard, merged_file_name,
};

#[tokio::test]
async fn a_cut_into_the_run_or_a_drop_ends_the_job_in_every_state() {
    for (stage, clears) in [
        (Stage::Planned, 0),
        (Stage::Built, 0),
        (Stage::Registered, 1),
        (Stage::Stored, 1),
    ] {
        for by_cut in [true, false] {
            let mut v = Volume::new(six());
            v.to(stage).await;
            let merged = v.merge().job().unwrap().1;
            if by_cut {
                v.list.truncate(4);
                v.merge().list_cut(&[id(5), id(6)]).unwrap();
            } else {
                v.merge().drop_job().unwrap();
            }
            assert!(v.merge().pinned_layers().is_empty(), "{stage:?}");
            assert_eq!(v.merge().ready_merge().unwrap(), None);
            // A new job may follow the dropped one; look before it can.
            if clears == 1 {
                assert_eq!(v.step().await, Some(Committed::Cleared { refused: None }));
            }
            assert_eq!(v.merge().job(), None, "{stage:?}");
            assert_eq!(v.world.clears(), vec![merged; clears], "{stage:?}");
            assert!(v.files().is_empty(), "{stage:?}");
            assert!(v.world.seen().rows.is_empty(), "{stage:?}");
        }
    }
}

#[tokio::test]
async fn a_cut_above_or_below_the_run_keeps_the_job() {
    let mut v = Volume::new(six());
    v.to(Stage::Built).await;
    let job = v.merge().job();
    for removed in [6, 1] {
        v.list.retain(|l| l.id != id(removed));
        v.merge().list_cut(&[id(removed)]).unwrap();
        assert_eq!(v.merge().job(), job);
    }
    v.to(Stage::Stored).await;
}

#[tokio::test]
async fn no_cut_or_drop_while_the_layer_is_offered() {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    v.merge().ready_merge().unwrap().unwrap();
    for removed in [3, 6] {
        assert!(matches!(
            v.merge().list_cut(&[id(removed)]),
            Err(Error::CutWhileOffered)
        ));
    }
    assert!(matches!(v.merge().drop_job(), Err(Error::DropWhileOffered)));
    assert_eq!(v.merge().job().unwrap().0, Stage::Offered);
}

#[tokio::test]
async fn an_offer_that_was_not_taken_lets_a_cut_end_the_job() {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    let merged = v.merge().ready_merge().unwrap().unwrap().merged;
    assert_eq!(v.merge().not_taken(merged).unwrap(), Status::Ready);
    v.list.truncate(4);
    v.merge().list_cut(&[id(5), id(6)]).unwrap();
    assert_eq!(v.step().await, Some(Committed::Cleared { refused: None }));
    assert_eq!(v.world.clears(), [merged]);
    assert_eq!(v.files(), BTreeSet::from([merged_file_name(merged)]));
}

#[tokio::test]
async fn an_offer_that_was_not_taken_is_given_again() {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    let offer = v.merge().ready_merge().unwrap().unwrap();
    v.merge().not_taken(offer.merged).unwrap();
    assert_eq!(v.merge().ready_merge().unwrap(), Some(offer));
}

#[tokio::test]
async fn not_taken_with_no_such_offer_is_an_error() {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    let merged = v.merge().job().unwrap().1;
    assert!(matches!(
        v.merge().not_taken(merged),
        Err(Error::NotOffered { .. })
    ));
    v.merge().ready_merge().unwrap().unwrap();
    assert!(matches!(
        v.merge().not_taken(id(2)),
        Err(Error::NotOffered { .. })
    ));
    assert_eq!(v.merge().job(), Some((Stage::Offered, merged)));
}

#[tokio::test]
async fn a_stop_after_not_taken_takes_up_as_stored() {
    for cut in [false, true] {
        let mut v = Volume::new(six());
        v.to(Stage::Stored).await;
        let merged = v.merge().ready_merge().unwrap().unwrap().merged;
        v.merge().not_taken(merged).unwrap();
        assert_eq!(v.job_file().unwrap()["state"]["name"], "stored");
        // With the offer still in the file, a cut here would be a lost offer.
        let expected = if cut {
            v.list.truncate(3);
            TakeUp::Dropped
        } else {
            TakeUp::Goes(Stage::Stored)
        };
        assert_eq!(v.restart().unwrap(), expected);
    }
}

#[tokio::test]
async fn decide_drops_a_stored_job_after_a_cut_that_was_not_told() {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    let merged = v.merge().job().unwrap().1;
    v.list.truncate(3);
    let act = v.decide().unwrap();
    assert!(matches!(
        act.kind(),
        ActKind::Clear(call) if call.merged == merged && call.fence == FENCE
    ));
    assert_eq!(v.merge().ready_merge().unwrap(), None);
    let done = v.run(act).await;
    v.merge().commit(done).unwrap();
    assert!(v.files().is_empty());
    assert!(v.world.seen().rows.is_empty());
}

#[tokio::test]
async fn a_result_that_comes_after_a_drop_is_thrown_away() {
    for (stage, clears) in [
        (Stage::Planned, 0),
        (Stage::Built, 1),
        (Stage::Registered, 1),
    ] {
        for by_cut in [true, false] {
            let mut v = Volume::new(six());
            v.to(stage).await;
            let act = v.decide().unwrap();
            if by_cut {
                v.list.truncate(3);
                v.merge().list_cut(&[id(4), id(5), id(6)]).unwrap();
            } else {
                v.merge().drop_job().unwrap();
            }
            assert!(v.decide().is_none(), "one act at a time");
            assert!(v.merge().pinned_layers().is_empty());
            let done = v.run(act).await;
            assert_eq!(
                v.merge().commit(done).unwrap(),
                (Committed::Discarded, Status::NoJob)
            );
            // A new job may follow the dropped one; look before it can.
            if clears == 1 {
                assert_eq!(v.step().await, Some(Committed::Cleared { refused: None }));
            }
            assert_eq!(v.world.clears().len(), clears, "{stage:?}");
            assert!(v.world.seen().rows.is_empty(), "{stage:?}");
            assert_eq!(v.merge().job(), None, "{stage:?}");
            assert!(v.files().is_empty(), "{stage:?}");
        }
    }
}

#[tokio::test]
async fn a_refused_adopt_keeps_the_merged_file_and_calls_nothing() {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    let merged = v.merge().ready_merge().unwrap().unwrap().merged;
    let calls = v.world.seen().calls.len();
    v.merge().refused(merged).unwrap();
    assert_eq!(v.files(), BTreeSet::from([merged_file_name(merged)]));
    assert_eq!(v.merge().job(), None);
    assert_eq!(v.world.seen().calls.len(), calls);
}

#[tokio::test]
async fn an_offer_with_neither_the_layer_nor_its_run_is_an_error() {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    let merged = v.merge().ready_merge().unwrap().unwrap().merged;
    v.list = vec![layer(1, 10, true), layer(2, 10, false), layer(9, 10, false)];
    let before = v.job_file();
    assert!(matches!(v.restart(), Err(Error::OfferLost { merged: m }) if m == merged));
    assert_eq!(v.job_file(), before);
    assert!(v.files().contains(&merged_file_name(merged)));

    assert_eq!(
        discard(v.directory.path(), false).unwrap(),
        Discarded::Dropping
    );
    assert_eq!(v.restart().unwrap(), TakeUp::Dropped);
    // One step clears the row. More steps would plan a new job.
    assert_eq!(v.step().await, Some(Committed::Cleared { refused: None }));
    assert_eq!(v.world.clears(), [merged]);
    assert_eq!(v.files(), BTreeSet::from([merged_file_name(merged)]));
}

#[tokio::test]
async fn a_take_up_after_a_cut_that_was_not_told_drops_the_job() {
    for stage in [
        Stage::Planned,
        Stage::Built,
        Stage::Registered,
        Stage::Stored,
    ] {
        let mut v = Volume::new(six());
        v.to(stage).await;
        v.list.truncate(3);
        assert_eq!(v.restart().unwrap(), TakeUp::Dropped, "{stage:?}");
        v.drain().await;
        assert!(v.files().is_empty(), "{stage:?}");
        assert!(v.world.seen().rows.is_empty(), "{stage:?}");
    }
}

#[tokio::test]
async fn a_take_up_never_removes_a_file_that_is_a_layer() {
    for stage in [Stage::Built, Stage::Stored] {
        let mut v = Volume::new(six());
        v.to(stage).await;
        let merged = v.merge().job().unwrap().1;
        v.swap_in(&[id(2), id(3), id(4), id(5)], merged);
        let list = v.list.clone();
        assert!(matches!(
            v.merge().decide(&list, 1),
            Err(Error::MergedNotOffered { .. })
        ));
        assert_eq!(v.restart().unwrap(), TakeUp::Adopted(merged));
        assert_eq!(v.files(), BTreeSet::from([merged_file_name(merged)]));
    }
}

/// Stages before the offer, and whether a row has to be cleared at each.
const BEFORE_THE_OFFER: [(Stage, bool); 4] = [
    (Stage::Planned, false),
    (Stage::Built, false),
    (Stage::Registered, true),
    (Stage::Stored, true),
];

/// Puts a new layer in the place of the second layer of the run, and does not
/// tell the job.
fn replace_in_the_run(v: &mut Volume) {
    v.list[2] = layer(99, 10, false);
}

#[tokio::test]
async fn another_layer_in_the_middle_of_the_run_drops_the_job_at_take_up() {
    for (stage, row) in BEFORE_THE_OFFER {
        let mut v = Volume::new(six());
        v.to(stage).await;
        let merged = v.merge().job().unwrap().1;
        replace_in_the_run(&mut v);
        assert_eq!(v.restart().unwrap(), TakeUp::Dropped, "{stage:?}");
        if row {
            assert_eq!(v.merge().job(), Some((Stage::Dropping, merged)));
            assert_eq!(v.step().await, Some(Committed::Cleared { refused: None }));
        }
        assert_eq!(v.merge().job(), None, "{stage:?}");
        assert!(v.files().is_empty(), "{stage:?}");
        assert!(v.world.seen().rows.is_empty(), "{stage:?}");
    }
}

#[tokio::test]
async fn another_layer_in_the_middle_of_the_run_drops_the_job_at_decide() {
    for (stage, row) in BEFORE_THE_OFFER {
        let mut v = Volume::new(six());
        v.to(stage).await;
        let merged = v.merge().job().unwrap().1;
        replace_in_the_run(&mut v);
        match v.decision() {
            Decision::Act(act) if row => {
                assert!(
                    matches!(act.kind(), ActKind::Clear(call) if call.merged == merged),
                    "{stage:?}: {act:?}"
                );
            }
            Decision::Dropped if !row => assert!(v.files().is_empty(), "{stage:?}"),
            other => panic!("{stage:?}: {other:?}"),
        }
    }
}

#[tokio::test]
async fn a_restart_of_an_offered_job_writes_it_back_as_stored() {
    for by_drop in [false, true] {
        let mut v = Volume::new(six());
        v.to(Stage::Stored).await;
        let merged = v.merge().ready_merge().unwrap().unwrap().merged;
        assert_eq!(v.restart().unwrap(), TakeUp::Goes(Stage::Stored));
        assert_eq!(v.merge().job(), Some((Stage::Stored, merged)));
        assert_eq!(v.job_file().unwrap()["state"]["name"], "stored");
        if by_drop {
            v.merge().drop_job().unwrap();
        } else {
            v.list.truncate(5);
            v.merge().list_cut(&[id(6)]).unwrap();
        }
    }
}

#[tokio::test]
async fn a_result_of_another_object_never_reaches_the_job() {
    for stage in [Stage::Planned, Stage::Registered] {
        for another_volume in [false, true] {
            let context = format!("{stage:?}, another volume: {another_volume}");
            let mut v = Volume::new(six());
            v.to(stage).await;
            let mut done = if another_volume {
                let gate = HelperGate::new(NonZeroUsize::MIN);
                let mut other = Volume::with(six(), gate, v.world.clone(), 901);
                other.to(stage).await;
                let act = other.decide().unwrap();
                other.run(act).await
            } else {
                let act = v.decide().unwrap();
                v.restart().unwrap();
                v.run(act).await
            };
            if stage == Stage::Registered {
                done.outcome = Outcome::Upload(UploadOutcome::Stored {
                    key: "of-another-object".to_owned(),
                });
            }
            let path = v.directory.path().join(JOB_FILE);
            let before = (fs::read(&path).unwrap(), v.merge().job());
            assert_eq!(
                v.merge().commit(done).unwrap().0,
                Committed::Discarded,
                "{context}"
            );
            assert_eq!(
                (fs::read(&path).unwrap(), v.merge().job()),
                before,
                "{context}"
            );
            // The job goes on, and its offer has its own key.
            v.drain().await;
            let offer = v.merge().ready_merge().unwrap().unwrap();
            assert_eq!(offer.key, format!("stored/{}", offer.merged), "{context}");
        }
    }
}

#[tokio::test]
async fn discard_drops_the_job_of_another_volume_which_alone_can_end_it() {
    let mut v = Volume::new(six());
    v.to(Stage::Built).await;
    v.stop();
    assert_eq!(
        discard(v.directory.path(), false).unwrap(),
        Discarded::Dropping
    );

    let owner = v.volume;
    v.volume = id(901);
    assert!(matches!(v.restart(), Err(Error::OtherVolume { found }) if found == owner));
    v.volume = owner;
    assert_eq!(v.restart().unwrap(), TakeUp::Dropped);
    assert!(v.files().is_empty());
}

#[tokio::test]
async fn a_dropped_job_whose_act_is_lost_ends_at_the_next_decide() {
    let mut v = Volume::new(six());
    let act = v.decide().unwrap();
    v.merge().drop_job().unwrap();
    // The helper wrote its file, and the result is never committed.
    drop(v.run(act).await);
    assert_eq!(v.merge().job().unwrap().0, Stage::Dropping);
    assert!(matches!(v.decision(), Decision::Dropped));
    assert_eq!(v.merge().job(), None);
    assert!(v.files().is_empty());
}

#[tokio::test]
async fn a_result_that_does_not_fit_the_stage_is_thrown_away() {
    let mut v = Volume::new(six());
    let act = v.decide().unwrap();
    let mut done = v.run(act).await;
    done.outcome = Outcome::Register(RegisterOutcome::Done {
        list_version: Some(1),
    });
    let before = v.job_file();
    assert_eq!(
        v.merge().commit(done).unwrap(),
        (Committed::Discarded, Status::Working(crate::Step::Planned))
    );
    assert_eq!(v.job_file(), before);
    assert!(v.decide().is_some());
}

#[tokio::test]
async fn a_dropped_job_leaves_no_temporary_file_of_the_helper() {
    let mut v = Volume::new(six());
    v.to(Stage::Built).await;
    let merged = v.merge().job().unwrap().1;
    // What a helper that was killed in a later try leaves behind.
    let temporary = format!("{}.tmp", merged_file_name(merged));
    fs::write(v.directory.path().join(temporary), b"part").unwrap();
    v.merge().drop_job().unwrap();
    assert!(v.files().is_empty(), "{:?}", v.files());
}

/// What happens after the first write of a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Then {
    /// The process stops, and a new one takes the volume up.
    Stops,
    /// A second write fails, and the same object goes on.
    WriteFails,
}

/// Commits `done`, which gives up the job, with one write of it let through.
/// No step but a clear may come after, and the job must end.
async fn give_up_with_one_write(v: &mut Volume, done: Done, then: Then, clears: usize) {
    let calls = v.world.seen().calls.len();
    WRITES_LEFT.set(Some(1));
    // A second write would fail here, and the commit with it.
    drop(v.merge().commit(done));
    WRITES_LEFT.set(None);
    if then == Then::Stops {
        v.restart().unwrap();
    }
    assert!(matches!(v.merge().job(), None | Some((Stage::Dropping, _))));
    // No list, so that no new job is planned once this one ends.
    v.list.clear();
    v.drain().await;
    let after = v.world.seen().calls.split_off(calls);
    assert!(
        after.iter().all(|call| matches!(call, Call::Clear { .. })),
        "{after:?}"
    );
    assert_eq!(after.len(), clears, "{after:?}");
    assert_eq!(v.merge().job(), None);
    assert!(v.files().is_empty());
}

async fn the_last_counted_try(then: Then) {
    for (stage, clears) in [
        (Stage::Planned, 0),
        (Stage::Built, 1),
        (Stage::Registered, 1),
    ] {
        let mut v = Volume::new(six());
        v.to(stage).await;
        for _ in 1..3 {
            v.world.fail_next(Fault::Fail);
            v.step().await;
        }
        v.world.fail_next(Fault::Fail);
        let act = v.decide().unwrap();
        let done = v.run(act).await;
        give_up_with_one_write(&mut v, done, then, clears).await;
    }
}

async fn a_refused_register(then: Then) {
    let mut v = Volume::new(six());
    v.to(Stage::Built).await;
    v.world.fail_next(Fault::Refuse);
    let act = v.decide().unwrap();
    let done = v.run(act).await;
    give_up_with_one_write(&mut v, done, then, 0).await;
}

#[tokio::test]
async fn a_stop_after_the_last_counted_try_gives_no_more_try() {
    the_last_counted_try(Then::Stops).await;
}

#[tokio::test]
async fn a_failed_write_after_the_last_counted_try_gives_no_more_try() {
    the_last_counted_try(Then::WriteFails).await;
}

#[tokio::test]
async fn a_stop_after_a_refused_register_gives_no_more_register() {
    a_refused_register(Then::Stops).await;
}

#[tokio::test]
async fn a_failed_write_after_a_refused_register_gives_no_more_register() {
    a_refused_register(Then::WriteFails).await;
}

#[tokio::test]
async fn a_try_that_never_answers_is_counted() {
    for (stage, clears) in [
        (Stage::Planned, false),
        (Stage::Built, true),
        (Stage::Registered, true),
    ] {
        let mut v = Volume::new(six());
        v.to(stage).await;
        // The process ends while the act runs, at each try the job has.
        for _ in 0..3 {
            drop(v.decide().expect("an act"));
            v.restart().unwrap();
        }
        let next = v.decide();
        if clears {
            let next = next.expect("the clear");
            assert!(matches!(next.kind(), ActKind::Clear(_)), "{stage:?}");
        } else {
            assert!(next.is_none(), "{stage:?}: one more try");
            assert_eq!(v.merge().job(), None, "{stage:?}");
        }
    }
}

#[tokio::test]
async fn a_stop_during_an_act_costs_one_try_and_a_full_gate_none() {
    let mut v = Volume::new(six());
    v.to(Stage::Planned).await;
    let held = v.gate.try_enter();
    assert!(matches!(v.decision(), Decision::GateFull));
    drop(held);
    drop(v.decide().expect("a build"));
    v.restart().unwrap();
    v.world.fail_next(Fault::Fail);
    let committed = v.step().await;
    assert!(
        matches!(committed, Some(Committed::Retry { tries: 2, .. })),
        "{committed:?}"
    );
}

#[tokio::test]
async fn the_clear_of_a_given_up_job_counts_its_tries_from_zero() {
    let mut v = Volume::new(six());
    v.to(Stage::Registered).await;
    for _ in 0..2 {
        v.world.fail_next(Fault::Fail);
        assert!(matches!(v.step().await, Some(Committed::Retry { .. })));
    }
    v.world.fail_next(Fault::Fail);
    assert!(matches!(v.step().await, Some(Committed::Dropped { .. })));
    v.world.fail_next(Fault::Fail);
    assert!(matches!(
        v.step().await,
        Some(Committed::Retry { tries: 1, .. })
    ));
}

/// A stored job whose layer the caller has as an offer.
async fn offered() -> (Volume, Offer) {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    let offer = v.merge().ready_merge().unwrap().unwrap();
    (v, offer)
}

/// The job is gone, with its clear and what a helper left, and the merged file
/// of the offer is not.
fn assert_only_the_job_went(v: &mut Volume, offer: &Offer, context: &str) {
    assert_eq!(v.merge().job(), None, "{context}");
    assert_eq!(v.files(), BTreeSet::from([offer.file.clone()]), "{context}");
}

/// The seal took the offer, and the caller's list does not show it yet.
#[tokio::test]
async fn a_discard_after_an_offer_keeps_the_merged_file() {
    for without_field in [false, true] {
        for answer in [None, Some(Fault::Refuse)] {
            let context = format!("without the field {without_field}, clear {answer:?}");
            let (mut v, offer) = offered().await;
            v.stop();
            if without_field {
                let mut job = v.job_file().unwrap();
                job.as_object_mut().unwrap().remove("offered");
                let path = v.directory.path().join(JOB_FILE);
                fs::write(path, serde_json::to_vec(&job).unwrap()).unwrap();
            }

            let dropped = discard(v.directory.path(), false).unwrap();
            assert_eq!(dropped, Discarded::Dropping, "{context}");
            assert_eq!(v.restart().unwrap(), TakeUp::Dropped, "{context}");
            if let Some(fault) = answer {
                v.world.fail_next(fault);
            }
            assert!(v.step().await.is_some(), "{context}");

            assert_eq!(v.world.clears(), [offer.merged], "{context}");
            assert_only_the_job_went(&mut v, &offer, &context);
        }
    }
}

/// An offer that is given back may have landed all the same.
#[tokio::test]
async fn a_drop_of_a_job_given_back_keeps_the_merged_file() {
    for by_take_up in [false, true] {
        for by_cut in [false, true] {
            let context = format!("by take_up {by_take_up}, by cut {by_cut}");
            let (mut v, offer) = offered().await;
            if by_take_up {
                assert_eq!(v.restart().unwrap(), TakeUp::Goes(Stage::Stored));
            } else {
                v.merge().not_taken(offer.merged).unwrap();
            }

            if by_cut {
                v.merge().list_cut(&offer.run).unwrap();
            } else {
                v.merge().drop_job().unwrap();
            }
            assert!(v.step().await.is_some(), "{context}");

            assert_only_the_job_went(&mut v, &offer, &context);
        }
    }
}

#[tokio::test]
async fn a_refusal_of_a_listed_offer_keeps_the_merged_file() {
    let (mut v, offer) = offered().await;
    v.swap_in(&offer.run, offer.merged);
    let temporary = format!("{}.tmp", offer.file);
    fs::write(v.directory.path().join(temporary), b"part").unwrap();

    v.merge().refused(offer.merged).unwrap();

    assert_only_the_job_went(&mut v, &offer, "refused");
}

/// Without the field it is not known whether a list names the file.
#[tokio::test]
async fn a_job_file_that_does_not_say_whether_it_was_offered_keeps_the_merged_file() {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    let merged = v.merge().job().unwrap().1;
    v.stop();
    let mut job = v.job_file().unwrap();
    job.as_object_mut().unwrap().remove("offered");
    let path = v.directory.path().join(JOB_FILE);
    fs::write(path, serde_json::to_vec(&job).unwrap()).unwrap();
    v.restart().unwrap();

    v.merge().drop_job().unwrap();
    assert!(v.step().await.is_some(), "the clear");

    assert_eq!(v.merge().job(), None);
    assert_eq!(v.files(), BTreeSet::from([merged_file_name(merged)]));
}
