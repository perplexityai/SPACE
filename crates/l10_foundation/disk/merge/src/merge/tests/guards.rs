//! What a job must not touch: a source file under one of its own names, and
//! the directory of a build that an earlier object handed out.

use std::fs;
use std::future::Future;
use std::num::NonZeroUsize;
use std::os::unix::fs::symlink;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use super::support::{FENCE, Fault, Volume, id, six};
use crate::act::claim_build;
use crate::{
    ActKind, BuildOutcome, BuildRequest, Committed, Decision, Discarded, Error, Helper, HelperGate,
    JOB_FILE, Stage, VolumeMerge, discard, merged_file_name, merged_temporary_name,
};
use pplx_space_disk_engine::lsmt_file::{MAX_STAND_INS, StandIns};

const SOURCE: &[u8] = b"a source layer";

/// The id that the first job of a test gives its merged layer.
const FIRST_MERGED: u128 = 1_000_001;

fn job_names() -> [String; 5] {
    let file = merged_file_name(id(FIRST_MERGED));
    [
        format!("{JOB_FILE}.tmp"),
        format!("./{JOB_FILE}.tmp"),
        JOB_FILE.to_owned(),
        merged_temporary_name(&file),
        file,
    ]
}

/// A volume whose gate lets two builds run.
fn with_two_places() -> Volume {
    let gate = HelperGate::new(NonZeroUsize::new(2).unwrap());
    Volume::with(six(), gate, Arc::default(), 900)
}

#[test]
fn a_source_under_a_name_of_the_job_is_refused_before_any_write() {
    for name in job_names() {
        // The pick takes layers 2 to 5: the first is not in the run.
        for at in [0, 2] {
            let context = format!("{name}, layer {at}");
            let mut v = Volume::new(six());
            v.list[at].file = Some(name.clone());
            let path = v.directory.path().join(&name);
            fs::write(&path, SOURCE).unwrap();
            let list = v.list.clone();
            let got = v.merge().decide(&list, FENCE);
            assert_eq!(fs::read(&path).ok().as_deref(), Some(SOURCE), "{context}");
            let got = format!("{got:?}");
            let layer = list[at].id;
            assert_eq!(
                got,
                format!("Err(SourceNameTaken {{ id: {layer} }})"),
                "{context}"
            );
            assert_eq!(v.merge().job(), None, "{context}");
            assert_eq!(v.files().len(), 1, "{context}");
        }
    }
}

#[tokio::test]
async fn a_later_layer_under_a_name_of_the_job_stops_the_next_write() {
    let name = format!("{JOB_FILE}.tmp");
    let mut v = Volume::new(six());
    v.to(Stage::Built).await;
    let mut newest = super::support::layer(7, 10, false);
    newest.file = Some(name.clone());
    v.list.push(newest);
    let path = v.directory.path().join(&name);
    fs::write(&path, SOURCE).unwrap();
    let list = v.list.clone();
    let got = v.merge().decide(&list, FENCE);
    assert_eq!(fs::read(&path).ok().as_deref(), Some(SOURCE));
    assert!(got.is_err(), "{got:?}");
    let got = v.restart();
    assert!(got.is_err(), "{got:?}");
    assert_eq!(fs::read(&path).unwrap(), SOURCE);
}

/// Two objects of one directory can both pass the look of `decide` before
/// either has its claim.
#[test]
fn a_directory_gives_one_build_claim_at_a_time() {
    let v = Volume::new(six());
    let directory = v.directory.path();
    let first = claim_build(directory);
    assert!(first.is_some());
    assert!(claim_build(directory).is_none());
    drop(first);
    assert!(claim_build(directory).is_some());
}

#[tokio::test]
async fn a_reopen_hands_out_no_second_build_while_the_first_can_write() {
    let mut v = with_two_places();
    let first = v.decide().unwrap();
    v.restart().unwrap();
    let got = v.decision();
    assert!(matches!(got, Decision::InFlight), "{got:?}");

    // Once the first is over, the job goes on and keeps what it builds.
    v.world.fail_next(Fault::Mismatch);
    let done = v.run(first).await;
    assert_eq!(v.merge().commit(done).unwrap().0, Committed::Discarded);
    v.to(Stage::Stored).await;
    let merged = v.merge().job().unwrap().1;
    assert!(v.files().contains(&merged_file_name(merged)));
}

#[tokio::test]
async fn a_reopen_keeps_a_dropped_job_until_the_old_build_ends() {
    for way in ["drop_job", "discard", "take_up"] {
        let mut v = with_two_places();
        let first = v.decide().unwrap();
        match way {
            "drop_job" => {
                v.restart().unwrap();
                v.merge().drop_job().unwrap();
            }
            "discard" => {
                v.stop();
                discard(v.directory.path(), false).unwrap();
                v.restart().unwrap();
            }
            // A layer of the run left the list.
            _ => {
                v.list.remove(2);
                v.restart().unwrap();
            }
        }
        let stage = v.merge().job().map(|job| job.0);
        assert_eq!(stage, Some(Stage::Dropping), "{way}");
        let got = v.decision();
        assert!(matches!(got, Decision::InFlight), "{way}: {got:?}");
        drop(v.run(first).await);
        assert!(matches!(v.decision(), Decision::Dropped), "{way}");
        assert!(v.files().is_empty(), "{way}: {:?}", v.files());
    }
}

#[test]
fn a_reopen_under_another_spelling_waits_too() {
    let mut v = with_two_places();
    let _first = v.decide().unwrap();
    v.stop();
    let other = tempfile::tempdir().unwrap();
    let link = other.path().join("link");
    symlink(v.directory.path(), &link).unwrap();
    for directory in [v.directory.path().join("."), link] {
        let (mut merge, _, _) = VolumeMerge::take_up(
            v.volume,
            directory.clone(),
            v.config,
            Arc::clone(&v.gate),
            v.world.clone(),
            &v.list,
            false,
        )
        .unwrap();
        let got = merge.decide(&v.list, FENCE).unwrap();
        assert!(matches!(got, Decision::InFlight), "{directory:?}: {got:?}");
    }
}

#[tokio::test]
async fn a_finished_build_not_yet_put_back_frees_the_directory() {
    let mut v = with_two_places();
    let first = v.decide().unwrap();
    v.restart().unwrap();
    let _done = v.run(first).await;
    let next = v.decide().expect("a build");
    assert!(matches!(next.kind(), ActKind::Build(_)));
}

/// A helper that never answers, or that panics.
struct Broken {
    panics: bool,
}

impl Helper for Broken {
    async fn build(&self, _: &BuildRequest) -> BuildOutcome {
        assert!(!self.panics, "the helper panics");
        std::future::pending().await
    }
}

#[test]
fn a_cancelled_or_panicked_build_does_not_hold_its_directory() {
    for end in ["never run", "cancelled", "panicked"] {
        let mut v = with_two_places();
        let act = v.decide().unwrap();
        v.restart().unwrap();
        assert!(matches!(v.decision(), Decision::InFlight), "{end}");
        if end == "never run" {
            drop(act);
        } else {
            let panics = end == "panicked";
            let helper = Broken { panics };
            let ended = catch_unwind(AssertUnwindSafe(|| {
                let mut run = pin!(act.run(&helper, &*v.world, &*v.world));
                let polled = run.as_mut().poll(&mut Context::from_waker(Waker::noop()));
                assert!(matches!(polled, Poll::Pending));
            }));
            assert_eq!(ended.is_err(), panics);
        }
        let next = v.decide().expect("a build");
        assert!(matches!(next.kind(), ActKind::Build(_)), "{end}");
    }
}

#[tokio::test]
async fn a_discard_starts_the_count_of_the_clears_again() {
    let mut v = Volume::new(six());
    v.to(Stage::Registered).await;
    // An upload that the process never heard of is a try.
    drop(v.decide().unwrap());
    v.stop();
    let directory = v.directory.path().to_owned();
    assert_eq!(discard(&directory, false).unwrap(), Discarded::Dropping);
    v.restart().unwrap();
    for expected in [1, 2] {
        v.world.fail_next(Fault::Fail);
        let got = v.step().await;
        assert!(
            matches!(got, Some(Committed::Retry { tries, .. }) if tries == expected),
            "{got:?}"
        );
        // A second discard of a dropped job keeps the count.
        v.stop();
        assert_eq!(discard(&directory, false).unwrap(), Discarded::Dropping);
        v.restart().unwrap();
    }
}

#[tokio::test]
async fn an_offered_job_with_no_record_of_the_offer_is_broken() {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    v.merge().ready_merge().unwrap().unwrap();
    v.stop();
    let mut job = v.job_file().unwrap();
    job["offered"] = serde_json::Value::Bool(false);
    fs::write(
        v.directory.path().join(JOB_FILE),
        serde_json::to_vec(&job).unwrap(),
    )
    .unwrap();
    let before = v.files();
    let got = v.restart();
    assert!(matches!(got, Err(Error::BrokenJob { .. })), "{got:?}");
    assert_eq!(v.files(), before);
}

#[tokio::test]
async fn an_offer_given_back_that_had_landed_is_adopted_at_the_next_decide() {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    let offer = v.merge().ready_merge().unwrap().unwrap();
    v.merge().not_taken(offer.merged).unwrap();
    v.swap_in(&offer.run, offer.merged);
    let list = v.list.clone();
    let got = v.merge().decide(&list, FENCE);
    let merged = offer.merged;
    assert_eq!(format!("{got:?}"), format!("Ok(Adopted({merged}))"));
    assert_eq!(v.merge().job(), None);
    assert_eq!(v.files(), [merged_file_name(merged)].into());
}

/// The merged layer answers to the newest layer of its run and to every id of
/// that one, and a layer file holds at most `MAX_STAND_INS` of them. Such a
/// layer may still be in a run below its newest.
#[test]
fn no_run_ends_at_a_layer_whose_ids_fill_a_merged_layer() {
    // The pick takes the layers 2 to 5 of the six.
    for (full, held, run) in [
        (4, MAX_STAND_INS - 1, 2..=5),
        (4, MAX_STAND_INS, 2..=4),
        (2, MAX_STAND_INS, 2..=5),
    ] {
        let context = format!("layer {} answers to {held} more", full + 1);
        let mut v = Volume::new(six());
        v.list[full].stands_for = (0..held as u128).map(|n| id(100 + n)).collect();

        let act = v.decide().unwrap();

        let ActKind::Build(request) = act.kind() else {
            panic!("{:?}", act.kind());
        };
        let picked: Vec<_> = request.run.iter().map(|layer| layer.id).collect();
        assert_eq!(picked, run.map(id).collect::<Vec<_>>(), "{context}");
        let ids = StandIns::new(&request.stands_for);
        assert!(ids.is_ok(), "{context}: {ids:?}");
    }
}

/// The proof of a layer is no reason to have no run, when the only run that
/// would take it ends at a layer whose ids fill a merged layer.
#[test]
fn a_run_that_cannot_end_at_a_layer_is_not_reported_as_unproven() {
    let mut v = Volume::new(six());
    v.list[1].digest = None;
    v.list[2].stands_for = (0..MAX_STAND_INS as u128).map(|n| id(100 + n)).collect();
    v.list[3].holds_point = true;

    let got = v.decision();

    assert!(matches!(got, Decision::NoRun), "{got:?}");
}
