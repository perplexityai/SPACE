//! The proof and the mappings of the sources, the start by mappings, the stop
//! rule, the key's form and a volume that moved.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs;

use super::support::{Call, FENCE, Fault, Volume, config, digest_of, id, layer, six};
use crate::act::Outcome;
use crate::{
    Act, ActKind, BuildOutcome, BuildRequest, Committed, Config, Decision, Error, JOB_FILE,
    LeastGain, ListLayer, MappingsStart, PickError, RegisterOutcome, RegistryOutcome, Stage,
    Status, TakeUp, UploadOutcome, discard,
};

/// Three layers with 60 mappings each and no point: the pick takes 1 and 2.
fn three() -> Vec<ListLayer> {
    (1..=3)
        .map(|n| ListLayer {
            mappings: 60,
            ..layer(n, 10, false)
        })
        .collect()
}

fn by_mappings(start_above_layers: usize) -> Config {
    let mut config = config();
    config.pick.start_above = start_above_layers;
    config.pick.size_rule_off_from = 12;
    config.pick.mappings = Some(MappingsStart {
        start_above: 100,
        least_gain_per_cent: 30,
    });
    config
}

fn volume(list: Vec<ListLayer>, config: Config) -> Volume {
    let mut v = Volume::new(list);
    v.config = config;
    v.restart().unwrap();
    v
}

fn request(act: &Act) -> BuildRequest {
    match act.kind() {
        ActKind::Build(request) => request.clone(),
        other => panic!("{other:?}"),
    }
}

/// Runs a build and commits `outcome` as its result.
async fn commit_as(v: &mut Volume, act: Act, outcome: Outcome) -> Committed {
    let mut done = v.run(act).await;
    done.outcome = outcome;
    v.merge().commit(done).unwrap().0
}

fn low_gain() -> Outcome {
    Outcome::Build(BuildOutcome::LowGain { mappings: 100 })
}

#[tokio::test]
async fn mappings_that_sum_to_the_most_a_u64_holds_are_merged() {
    let mut v = Volume::new(six());
    v.config.pick.start_above = 6;
    v.config.pick.mappings = Some(MappingsStart {
        start_above: 1,
        least_gain_per_cent: 30,
    });
    v.restart().unwrap();
    // The run holds all the mappings of the list.
    v.list[1].mappings = u64::MAX - 1;
    v.list[2].mappings = 1;
    let act = v.decide().expect("a build");
    let ActKind::Build(request) = act.kind() else {
        panic!("not a build");
    };
    assert_eq!(request.least_gain.unwrap().run_mappings, u64::MAX);
}

#[tokio::test]
async fn the_mappings_and_the_digest_reach_the_build_request() {
    let mut list = six();
    for (mappings, layer) in (100..).zip(&mut list) {
        layer.mappings = mappings;
    }
    list[3].file = None;
    let mut v = Volume::new(list);
    let run = request(&v.decide().unwrap()).run;
    let got: Vec<(Option<u64>, Option<String>)> = run
        .iter()
        .map(|layer| (layer.mappings, layer.digest.clone()))
        .collect();
    assert_eq!(
        got,
        [
            (Some(101), Some(digest_of(id(2)))),
            (Some(102), Some(digest_of(id(3)))),
            (Some(103), Some(digest_of(id(4)))),
            (Some(104), Some(digest_of(id(5)))),
        ]
    );
}

/// Each way to spoil a layer is refused at the plan and at a build request,
/// and nothing is written.
fn refused_at_both(spoil: impl Fn(&mut ListLayer), expected: impl Fn(&Error) -> bool) {
    let mut v = Volume::new(six());
    spoil(&mut v.list[2]);
    let list = v.list.clone();
    let error = v.merge().decide(&list, 1).unwrap_err();
    assert!(expected(&error), "{error}");
    assert!(v.files().is_empty());

    let mut v = Volume::new(six());
    drop(v.decide().unwrap());
    let before = fs::read(v.directory.path().join(JOB_FILE)).unwrap();
    spoil(&mut v.list[2]);
    let list = v.list.clone();
    let error = v.merge().decide(&list, 1).unwrap_err();
    assert!(expected(&error), "{error}");
    assert_eq!(fs::read(v.directory.path().join(JOB_FILE)).unwrap(), before);
    assert_eq!(v.files(), BTreeSet::from([JOB_FILE.to_owned()]));
    assert!(v.world.seen().calls.is_empty());
    // The refused call took no place at the gate.
    v.list = six();
    assert!(v.decide().is_some());
}

#[test]
fn a_source_digest_of_another_form_is_refused() {
    let good = digest_of(id(3));
    for digest in [
        String::new(),
        "a".repeat(63),
        format!("{good}0"),
        "A".repeat(64),
        "g".repeat(64),
    ] {
        refused_at_both(
            |layer| layer.digest = Some(digest.clone()),
            |error| matches!(error, Error::SourceDigestForm { id: found } if *found == id(3)),
        );
    }
    assert_eq!(
        Error::SourceDigestForm { id: id(3) }.to_string(),
        "layer 00000000-0000-0000-0000-000000000003 has a digest that is not \
         64 lower-case hex characters"
    );
}

#[test]
fn a_layer_with_neither_a_file_nor_a_key_is_refused() {
    for digest in [Some(digest_of(id(3))), None] {
        refused_at_both(
            |layer| {
                layer.file = None;
                layer.key = None;
                layer.digest = digest.clone();
            },
            |error| matches!(error, Error::LayerNowhere { id: found } if *found == id(3)),
        );
    }
    assert_eq!(
        Error::LayerNowhere { id: id(3) }.to_string(),
        "layer 00000000-0000-0000-0000-000000000003 has neither a file nor a key"
    );
}

#[test]
fn mappings_past_u64_are_refused_at_a_build_request_too() {
    let mut v = Volume::new(six());
    drop(v.decide().unwrap());
    let before = fs::read(v.directory.path().join(JOB_FILE)).unwrap();
    v.list[0].mappings = u64::MAX;
    v.list[5].mappings = 1;
    let list = v.list.clone();
    assert!(matches!(
        v.merge().decide(&list, 1),
        Err(Error::Pick(PickError::MappingsOverflow))
    ));
    assert_eq!(fs::read(v.directory.path().join(JOB_FILE)).unwrap(), before);
}

/// Takes the file and the digest of these layers away. Each keeps a key.
fn unprove(list: &mut [ListLayer], ids: &[u128]) {
    for layer in list {
        if ids.iter().any(|&n| layer.id == id(n)) {
            layer.file = None;
            layer.key = Some("key".to_owned());
            layer.digest = None;
        }
    }
}

#[test]
fn a_run_that_only_unproven_layers_stop_is_named() {
    let mut v = Volume::new(six());
    // 1 holds a point, so its lack of proof changes nothing.
    unprove(&mut v.list, &[1, 3, 5]);
    let Decision::Unproven { layers } = v.decision() else {
        panic!("not named");
    };
    assert_eq!(layers, [id(3), id(5)]);
    assert!(v.files().is_empty());

    // With a digest the store can prove the bytes.
    for layer in &mut v.list {
        layer.digest = Some(digest_of(layer.id));
    }
    assert_eq!(request(&v.decide().unwrap()).run.len(), 4);
}

#[test]
fn an_unproven_layer_is_left_out_of_the_run() {
    let mut v = Volume::new(six());
    unprove(&mut v.list, &[3]);
    let run = request(&v.decide().unwrap()).run;
    assert_eq!(run.iter().map(|l| l.id).collect::<Vec<_>>(), [id(4), id(5)]);
}

#[tokio::test]
async fn a_node_file_with_no_digest_is_never_merged() {
    let mut v = Volume::new(six());
    v.list[2].digest = None;
    let run = request(&v.decide().unwrap()).run;
    assert_eq!(run.iter().map(|l| l.id).collect::<Vec<_>>(), [id(4), id(5)]);

    // A planned job whose run lost a digest is dropped, the file or not.
    let mut v = Volume::new(six());
    drop(v.decide().unwrap());
    v.list[3].digest = None;
    assert!(matches!(v.decision(), Decision::Dropped));
    assert!(v.files().is_empty());
}

#[test]
fn a_list_with_nothing_to_merge_is_no_run() {
    // Too short to start, and a run that no proof would give.
    for list in [three(), vec![six().remove(0), layer(2, 10, false)]] {
        let mut v = Volume::new(list);
        unprove(&mut v.list, &[1, 2]);
        assert!(matches!(v.decision(), Decision::NoRun));
    }
}

#[tokio::test]
async fn a_planned_job_whose_run_gained_a_point_is_dropped() {
    let mut v = Volume::new(six());
    drop(v.decide().unwrap());
    // A checkpoint taken while the job waited names a layer of the run.
    v.list[3].holds_point = true;
    assert!(matches!(v.decision(), Decision::Dropped));
    assert!(v.files().is_empty());
    assert!(v.world.seen().calls.is_empty());
}

#[tokio::test]
async fn a_planned_job_whose_run_lost_its_proof_is_dropped() {
    let mut v = Volume::new(six());
    drop(v.decide().unwrap());
    unprove(&mut v.list, &[3, 5]);
    assert!(matches!(v.decision(), Decision::Dropped));
    assert!(v.files().is_empty());
    assert!(v.world.seen().calls.is_empty());
}

#[tokio::test]
async fn a_planned_job_whose_first_layer_lost_its_proof_is_dropped() {
    let mut v = Volume::new(six());
    // Layer 1 holds a point, so the run starts at layer 2.
    drop(v.decide().unwrap());
    unprove(&mut v.list, &[2]);
    assert!(matches!(v.decision(), Decision::Dropped));
    assert!(v.files().is_empty());
    assert!(v.world.seen().calls.is_empty());
}

#[test]
fn a_least_gain_is_asked_of_a_short_list_only() {
    // Three layers, at most `start_above`: started by the mappings.
    let mut v = volume(three(), by_mappings(3));
    assert_eq!(
        request(&v.decide().unwrap()).least_gain,
        Some(LeastGain {
            run_mappings: 120,
            per_cent: 30
        })
    );

    // Six layers, more than `start_above`: merged for the count.
    let mut list = six();
    for layer in &mut list {
        layer.mappings = 60;
    }
    let mut v = volume(list, by_mappings(3));
    assert_eq!(request(&v.decide().unwrap()).least_gain, None);

    // The same job, taken up when the count no longer starts it.
    v.config = by_mappings(6);
    v.restart().unwrap();
    assert_eq!(
        request(&v.decide().unwrap()).least_gain,
        Some(LeastGain {
            run_mappings: 240,
            per_cent: 30
        })
    );

    // And with the setting off.
    v.config = config();
    v.config.pick.start_above = 6;
    v.restart().unwrap();
    assert_eq!(request(&v.decide().unwrap()).least_gain, None);
}

#[tokio::test]
async fn a_run_that_gains_too_little_is_held_back() {
    let mut v = volume(three(), by_mappings(10));
    let act = v.decide().unwrap();
    assert_eq!(
        commit_as(&mut v, act, low_gain()).await,
        Committed::HeldBack { mappings: 100 }
    );
    assert_eq!(v.merge().job(), None);
    assert!(v.files().is_empty());
    for _ in 0..2 {
        assert!(matches!(v.decision(), Decision::HeldBack));
        assert!(v.files().is_empty());
    }
    // Only the build ran: no row was asked and none is cleared.
    assert_eq!(v.world.seen().calls.len(), 1);

    v.list.push(ListLayer {
        mappings: 60,
        ..layer(4, 10, false)
    });
    assert_eq!(request(&v.decide().unwrap()).run.len(), 3);
}

#[tokio::test]
async fn another_list_or_a_restart_forgets_what_was_held_back() {
    for restart in [false, true] {
        let mut v = volume(three(), by_mappings(10));
        let act = v.decide().unwrap();
        commit_as(&mut v, act, low_gain()).await;
        if restart {
            v.restart().unwrap();
        } else {
            // A list with nothing to merge, then the old one again.
            v.list.truncate(1);
            assert!(matches!(v.decision(), Decision::NoRun));
            v.list = three();
        }
        assert!(v.decide().is_some(), "restart {restart}");
    }
}

#[tokio::test]
async fn the_same_layers_in_another_order_are_another_list() {
    let mut v = volume(three(), by_mappings(10));
    let act = v.decide().unwrap();
    commit_as(&mut v, act, low_gain()).await;
    v.list.swap(0, 1);
    assert!(v.decide().is_some());
}

#[tokio::test]
async fn a_low_gain_that_was_not_asked_for_is_a_failed_try() {
    let mut v = Volume::new(six());
    for tries in 1..=2 {
        let act = v.decide().unwrap();
        assert_eq!(
            commit_as(&mut v, act, low_gain()).await,
            Committed::Retry {
                tries,
                reason: "a low gain, and no least gain was asked".to_owned()
            }
        );
    }
    let act = v.decide().unwrap();
    assert!(matches!(
        commit_as(&mut v, act, low_gain()).await,
        Committed::Dropped { .. }
    ));
    assert!(v.files().is_empty());
    assert!(v.decide().is_some(), "nothing is held back");
}

#[tokio::test]
async fn a_key_of_another_form_is_a_failed_try() {
    let stored = |key: String| Outcome::Upload(UploadOutcome::Stored { key });
    for (key, good) in [
        (String::new(), false),
        ("k".to_owned(), true),
        ("k".repeat(1024), true),
        ("k".repeat(1025), false),
        // 513 characters in 1,026 bytes.
        ("\u{e9}".repeat(513), false),
        ("a\nb".to_owned(), false),
        ("a\u{7f}".to_owned(), false),
    ] {
        let mut v = Volume::new(six());
        v.to(Stage::Registered).await;
        let act = v.decide().unwrap();
        let committed = commit_as(&mut v, act, stored(key.clone())).await;
        if good {
            assert_eq!(committed, Committed::Advanced, "{key:?}");
            assert_eq!(v.merge().ready_merge().unwrap().unwrap().key, key);
        } else {
            assert_eq!(
                committed,
                Committed::Retry {
                    tries: 1,
                    reason: "the key is not 1 to 1,024 bytes without a control character"
                        .to_owned()
                },
                "{key:?}"
            );
            assert_eq!(v.merge().job().unwrap().0, Stage::Registered);
        }
    }
}

/// The volume is marked moved: no act, no offer, and no byte changes.
fn assert_stays(v: &mut Volume, context: &str) {
    let file = |v: &Volume| fs::read(v.directory.path().join(JOB_FILE)).ok();
    let before = (file(v), v.files(), v.merge().job());
    let calls: Vec<Call> = v.world.seen().calls.clone();
    v.merge().moved();
    for _ in 0..2 {
        assert!(matches!(v.decision(), Decision::Moved), "{context}");
        assert_eq!(v.merge().ready_merge().unwrap(), None, "{context}");
    }
    assert_eq!(v.merge().status(), Status::NoJob, "{context}");
    assert_eq!((file(v), v.files(), v.merge().job()), before, "{context}");
    assert_eq!(v.world.seen().calls, calls, "{context}");
}

#[tokio::test]
async fn a_moved_volume_gets_no_act() {
    assert_stays(&mut Volume::new(six()), "no job");
    for stage in [
        Stage::Planned,
        Stage::Built,
        Stage::Registered,
        Stage::Stored,
        Stage::Offered,
    ] {
        let mut v = Volume::new(six());
        if stage == Stage::Offered {
            v.to(Stage::Stored).await;
            v.merge().ready_merge().unwrap().unwrap();
        } else {
            v.to(stage).await;
        }
        assert_eq!(v.merge().job().unwrap().0, stage);
        assert_stays(&mut v, &format!("{stage:?}"));
    }
}

#[tokio::test]
async fn a_moved_volume_clears_no_row_and_ends_no_dropped_job() {
    // A dropped job with a row to clear.
    let mut v = Volume::new(six());
    v.to(Stage::Registered).await;
    v.merge().drop_job().unwrap();
    assert_eq!(v.merge().job().unwrap().0, Stage::Dropping);
    assert_stays(&mut v, "with a row");

    // A dropped job with no row, which waits for its act.
    let mut v = Volume::new(six());
    let act = v.decide().unwrap();
    v.merge().drop_job().unwrap();
    assert_eq!(v.merge().job().unwrap().0, Stage::Dropping);
    assert_stays(&mut v, "without a row");
    drop(act);
    assert_stays(&mut v, "without a row, act gone");
}

/// The act that is in flight when the volume moves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InFlight {
    Build,
    /// The build of a job that was dropped meanwhile and has no row.
    DroppedBuild,
    Register,
    Upload,
    Clear,
}

#[tokio::test]
async fn the_result_of_an_act_in_flight_is_thrown_away_after_a_move() {
    let failed = || {
        Outcome::Build(BuildOutcome::Failed {
            reason: "no".to_owned(),
        })
    };
    let built = |merged| {
        Outcome::Build(BuildOutcome::Built {
            size: 40,
            digest: digest_of(merged),
        })
    };
    let refused = RegisterOutcome::Refused {
        reason: "a point".to_owned(),
    };
    let differs = UploadOutcome::Differs {
        reason: "not the file".to_owned(),
    };
    let stored = UploadOutcome::Stored {
        key: "stored".to_owned(),
    };
    let cases = [
        (InFlight::Build, built(id(1_000_001))),
        (InFlight::Build, Outcome::Build(BuildOutcome::Mismatch)),
        // The last try.
        (InFlight::Build, failed()),
        (InFlight::DroppedBuild, built(id(1_000_001))),
        (
            InFlight::Register,
            Outcome::Register(RegisterOutcome::Done {
                list_version: Some(1),
            }),
        ),
        (InFlight::Register, Outcome::Register(refused)),
        (InFlight::Upload, Outcome::Upload(stored)),
        (InFlight::Upload, Outcome::Upload(differs)),
        (InFlight::Clear, Outcome::Clear(RegistryOutcome::Done)),
    ];
    for (kind, outcome) in cases {
        let context = format!("{kind:?} {outcome:?}");
        let mut v = Volume::new(six());
        match kind {
            InFlight::Build => {
                // With these two, the act below is the last try.
                for _ in 0..2 {
                    let act = v.decide().unwrap();
                    commit_as(&mut v, act, failed()).await;
                }
            }
            InFlight::DroppedBuild => {}
            InFlight::Register => v.to(Stage::Built).await,
            InFlight::Upload => v.to(Stage::Registered).await,
            InFlight::Clear => {
                v.to(Stage::Registered).await;
                v.merge().drop_job().unwrap();
            }
        }
        let act = v.decide().unwrap();
        if kind == InFlight::DroppedBuild {
            v.merge().drop_job().unwrap();
        }
        let stage = v.merge().job().unwrap().0;
        let mut other = Volume::with(six(), v.gate.clone(), v.world.clone(), 901);
        let builds = matches!(act.kind(), ActKind::Build(_));
        if builds {
            assert!(matches!(other.decision(), Decision::GateFull), "{context}");
        }

        let mut watched = v.merge().watch_status();
        let told = v.merge().status() != Status::NoJob;
        v.merge().moved();
        assert_eq!(watched.has_changed().unwrap(), told, "{context}");
        assert_eq!(*watched.borrow_and_update(), Status::NoJob, "{context}");
        v.merge().moved();

        let mut done = v.run(act).await;
        done.outcome = outcome;
        let file = |v: &Volume| fs::read(v.directory.path().join(JOB_FILE)).unwrap();
        let before = (file(&v), bytes_of(&v));
        assert_eq!(
            v.merge().commit(done).unwrap(),
            (Committed::Moved, Status::NoJob),
            "{context}"
        );
        assert_eq!((file(&v), bytes_of(&v)), before, "{context}");
        assert_eq!(v.merge().status(), Status::NoJob, "{context}");
        assert!(!watched.has_changed().unwrap(), "{context}");
        if builds {
            assert!(other.decide().is_some(), "{context}");
        }

        // The mark is not kept over a restart: the file says where to go on.
        v.restart().unwrap();
        if kind == InFlight::DroppedBuild {
            assert_eq!(v.merge().job(), None, "{context}");
        } else if kind == InFlight::Build {
            // That was the last try, and it counts with no result.
            assert!(v.decide().is_none(), "{context}");
            assert_eq!(v.merge().job(), None, "{context}");
        } else {
            assert_eq!(v.merge().job().unwrap().0, stage, "{context}");
            assert!(v.decide().is_some(), "{context}");
        }
    }
}

#[tokio::test]
async fn a_moved_volume_refuses_a_drop_and_changes_no_file() {
    for (register_asked, by_take_up) in [(false, false), (false, true), (true, false), (true, true)]
    {
        let context = format!("register asked {register_asked}, by take_up {by_take_up}");
        let mut v = Volume::new(six());
        v.to(Stage::Built).await;
        if register_asked {
            // The call may have made a prepared row.
            v.world.fail_next(Fault::Fail);
            v.step().await;
        }
        assert_eq!(
            v.job_file().unwrap()["register_asked"],
            register_asked,
            "{context}"
        );
        if by_take_up {
            assert_eq!(v.restart_moved().unwrap(), TakeUp::Moved, "{context}");
        } else {
            v.merge().moved();
        }
        let job = v.merge().job();
        let before = bytes_of(&v);

        let dropped = v.merge().drop_job();
        assert!(matches!(dropped, Err(Error::DropAfterMove)), "{context}");
        // A cut of the run drops the job, so it is refused too.
        let cut = v.merge().list_cut(&[id(5), id(6)]);
        assert!(matches!(cut, Err(Error::DropAfterMove)), "{context}");

        assert_eq!(v.merge().job(), job, "{context}");
        assert_eq!(bytes_of(&v), before, "{context}");
    }
}

#[tokio::test]
async fn a_list_whose_mappings_sum_to_the_largest_u64_gets_a_job() {
    let mut list = six();
    list[0].mappings = u64::MAX - 1;
    list[1].mappings = 1;
    let mut v = Volume::new(list);
    assert!(v.decide().is_some());
}

/// Where the job stands when the volume moves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum At {
    NoJob,
    Planned,
    Built,
    RegisterAsked,
    Registered,
    Stored,
    Offered,
    /// Dropped, with a row to clear.
    Clearing,
    /// Dropped with no row, while its build still runs.
    Waiting,
}

/// A call of the merge that can write or remove a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verb {
    Decide,
    Commit,
    ReadyMerge,
    Adopted,
    AdoptedOther,
    Refused,
    NotTaken,
    ListCut,
    DropJob,
    Discard,
    TakeUp,
}

/// The list of a moved volume may name the merged file, so each case runs with
/// the list as it was and with the merged layer in its run's place.
#[tokio::test]
async fn no_call_of_a_moved_volume_changes_a_file() {
    use At::*;
    use Verb::*;
    let mut wrong = Vec::new();
    for at in [
        NoJob,
        Planned,
        Built,
        RegisterAsked,
        Registered,
        Stored,
        Offered,
        Clearing,
        Waiting,
    ] {
        for verb in [
            Decide,
            Commit,
            ReadyMerge,
            Adopted,
            AdoptedOther,
            Refused,
            NotTaken,
            ListCut,
            DropJob,
            Discard,
            TakeUp,
        ] {
            // A result needs an act that was handed out before the move.
            if verb == Commit && matches!(at, NoJob | Stored | Offered) {
                continue;
            }
            for (by_take_up, named) in [(false, false), (false, true), (true, false), (true, true)]
            {
                if named && at == NoJob {
                    continue;
                }
                if let Some(what) = after_a_move(at, verb, by_take_up, named).await {
                    wrong.push(format!(
                        "{verb:?} at {at:?}, by take_up {by_take_up}, named {named}: {what}"
                    ));
                }
            }
        }
    }
    // A job file that cannot be read stays too.
    let v = Volume::new(six());
    fs::write(v.directory.path().join(JOB_FILE), b"no job").unwrap();
    let before = bytes_of(&v);
    let dropped = discard(v.directory.path(), true);
    if !matches!(dropped, Err(Error::DropAfterMove)) || bytes_of(&v) != before {
        wrong.push(format!("Discard of a broken job file: {dropped:?}"));
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Moves the volume and makes the call twice. Says what was wrong, if anything.
async fn after_a_move(at: At, verb: Verb, by_take_up: bool, named: bool) -> Option<String> {
    let mut v = Volume::new(six());
    let mut act = None;
    match at {
        At::NoJob => {}
        At::Planned => v.to(Stage::Planned).await,
        At::Built => v.to(Stage::Built).await,
        At::RegisterAsked => {
            v.to(Stage::Built).await;
            v.world.fail_next(Fault::Fail);
            v.step().await;
        }
        At::Registered => v.to(Stage::Registered).await,
        At::Stored => v.to(Stage::Stored).await,
        At::Offered => {
            v.to(Stage::Stored).await;
            v.merge().ready_merge().unwrap().unwrap();
        }
        At::Clearing => {
            v.to(Stage::Registered).await;
            v.merge().drop_job().unwrap();
        }
        At::Waiting => {
            act = Some(v.decide().unwrap());
            v.merge().drop_job().unwrap();
        }
    }
    let mut done = None;
    if verb == Verb::Commit {
        let act = act.take().or_else(|| v.decide()).unwrap();
        done = Some(v.run(act).await);
    }
    let merged = v.merge().job().map_or(id(999), |job| job.1);
    let run: Vec<uuid::Uuid> = v.job_file().map_or_else(Vec::new, |job| {
        serde_json::from_value(job["run"].clone()).unwrap()
    });
    if named {
        v.swap_in(&run, merged);
    }
    // Taken before the mark, which is a call that must change nothing too.
    let job = v.merge().job();
    let stage = job.map(|job| job.0);
    let before = bytes_of(&v);
    if by_take_up {
        let got = v.restart_moved();
        if !matches!(got, Ok(TakeUp::Moved)) || bytes_of(&v) != before {
            return Some(format!("the take-up with the mark answered {got:?}"));
        }
    } else {
        v.merge().moved();
    }
    if bytes_of(&v) != before || v.merge().job() != job {
        return Some("the mark changed a file or the job".to_owned());
    }

    for _ in 0..2 {
        let merge = v.merge();
        let (right, answer) = match verb {
            Verb::Decide => {
                let list = v.list.clone();
                let merge = v.merge();
                let got = merge.decide(&list, FENCE);
                let answer = format!("{:?}", v.merge().status());
                (matches!(got, Ok(Decision::Moved)), answer)
            }
            Verb::Commit => {
                // A result can be given once.
                let Some(done) = done.take() else { break };
                let got = merge.commit(done);
                (
                    matches!(got, Ok((Committed::Moved, Status::NoJob))),
                    format!("{got:?}"),
                )
            }
            Verb::ReadyMerge => {
                let got = merge.ready_merge();
                (matches!(got, Ok(None)), format!("{got:?}"))
            }
            Verb::Adopted | Verb::AdoptedOther => {
                let same = verb == Verb::Adopted && stage == Some(Stage::Offered);
                let got = merge.adopted(if verb == Verb::Adopted {
                    merged
                } else {
                    id(999)
                });
                let right = if same {
                    matches!(got, Ok(Status::NoJob))
                } else {
                    matches!(got, Err(Error::NotOffered { .. }))
                };
                (right, format!("{got:?}"))
            }
            Verb::Refused => {
                let got = merge.refused(merged);
                (matches!(got, Err(Error::DropAfterMove)), format!("{got:?}"))
            }
            Verb::NotTaken => {
                let got = merge.not_taken(merged);
                (
                    matches!(got, Err(Error::NotTakenAfterMove)),
                    format!("{got:?}"),
                )
            }
            Verb::ListCut => {
                let got = merge.list_cut(&run);
                let other = merge.list_cut(&[id(999)]);
                let right = matches!(other, Ok(Status::NoJob))
                    && match stage {
                        Some(_) => matches!(got, Err(Error::DropAfterMove)),
                        None => matches!(got, Ok(Status::NoJob)),
                    };
                (right, format!("{got:?}, of another layer {other:?}"))
            }
            Verb::DropJob => {
                let got = merge.drop_job();
                (matches!(got, Err(Error::DropAfterMove)), format!("{got:?}"))
            }
            Verb::Discard => {
                let got = discard(v.directory.path(), true);
                (matches!(got, Err(Error::DropAfterMove)), format!("{got:?}"))
            }
            Verb::TakeUp => {
                let got = v.restart_moved();
                (matches!(got, Ok(TakeUp::Moved)), format!("{got:?}"))
            }
        };
        if bytes_of(&v) != before {
            return Some(format!("a file changed, answer {answer}"));
        }
        if v.merge().job() != job {
            return Some(format!("the job changed, answer {answer}"));
        }
        if !right {
            return Some(format!("answer {answer}"));
        }
    }
    None
}

/// The job file stays when a moved volume's offer is adopted, so a take-up
/// without the mark still ends the job.
#[tokio::test]
async fn an_offer_adopted_after_a_move_ends_at_a_later_take_up() {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    let offer = v.merge().ready_merge().unwrap().unwrap();
    v.merge().moved();
    v.swap_in(&offer.run, offer.merged);
    for _ in 0..2 {
        assert_eq!(v.merge().adopted(offer.merged).unwrap(), Status::NoJob);
    }

    assert_eq!(v.restart().unwrap(), TakeUp::Adopted(offer.merged));
    assert_eq!(v.merge().job(), None);
    assert!(v.files().contains(&offer.file));
}

/// An offer given back although it had landed: the drop of its job must not
/// take the file that the list names.
#[tokio::test]
async fn a_dropped_job_whose_merged_layer_is_listed_keeps_its_file() {
    for by_cut in [true, false] {
        let mut v = Volume::new(six());
        v.to(Stage::Stored).await;
        let offer = v.merge().ready_merge().unwrap().unwrap();
        v.swap_in(&offer.run, offer.merged);
        v.merge().not_taken(offer.merged).unwrap();
        if by_cut {
            v.merge().list_cut(&offer.run).unwrap();
        } else {
            v.merge().drop_job().unwrap();
        }
        let calls = v.world.seen().calls.clone();

        let decision = v.decision();

        assert!(matches!(decision, Decision::Dropped), "{decision:?}");
        assert_eq!(v.merge().job(), None);
        assert!(v.files().contains(&offer.file), "by cut {by_cut}");
        assert_eq!(v.world.seen().calls, calls);
    }
}

/// Every file of the volume's directory, with its bytes.
fn bytes_of(v: &Volume) -> BTreeMap<OsString, Vec<u8>> {
    fs::read_dir(v.directory.path())
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (entry.file_name(), fs::read(entry.path()).unwrap())
        })
        .collect()
}

#[tokio::test]
async fn a_take_up_of_a_moved_volume_changes_no_file() {
    for (offered, whole) in [(true, true), (true, false), (false, false)] {
        let context = format!("offered {offered}, run whole {whole}");
        let mut v = Volume::new(six());
        if offered {
            v.to(Stage::Stored).await;
            assert!(v.merge().ready_merge().unwrap().is_some());
        } else {
            v.to(Stage::Built).await;
        }
        if !whole {
            v.list.clear();
        }
        let before = bytes_of(&v);
        let calls = v.world.seen().calls.clone();

        let found = v.restart_moved().unwrap();

        assert_eq!(bytes_of(&v), before, "{context}");
        assert_eq!(found, TakeUp::Moved, "{context}");
        assert_eq!(v.merge().status(), Status::NoJob, "{context}");
        assert_eq!(*v.merge().watch_status().borrow(), Status::NoJob);
        assert!(matches!(v.decision(), Decision::Moved), "{context}");
        assert_eq!(v.merge().ready_merge().unwrap(), None, "{context}");
        assert_eq!(bytes_of(&v), before, "{context}");
        assert_eq!(v.world.seen().calls, calls, "{context}");
    }
}
