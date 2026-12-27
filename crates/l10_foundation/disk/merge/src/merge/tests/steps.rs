use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::task::JoinHandle;

use super::support::{ATTACHMENT, Call, FENCE, Fault, Volume, digest_of, id, six};
use crate::act::Outcome;
use crate::{
    ActKind, BuildOutcome, Committed, Decision, Discarded, Error, HelperGate, JOB_FILE, Stage,
    Status, Step, TakeUp, discard, merged_file_name,
};

fn state(volume: &Volume) -> String {
    volume.job_file().unwrap()["state"]["name"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn the_straight_path_writes_each_step() {
    let mut v = Volume::new(six());
    let run = vec![id(2), id(3), id(4), id(5), id(6)];

    let act = v.decide().unwrap();
    let ActKind::Build(build) = act.kind() else {
        panic!("{act:?}");
    };
    let merged = build.merged;
    assert_eq!(build.under, Some(id(1)));
    assert_eq!(build.file, merged_file_name(merged));
    assert_eq!(build.run[0].file.as_deref(), Some("2.layer"));
    assert_eq!(build.run[0].key.as_deref(), Some("key-2"));
    let planned = v.job_file().unwrap();
    assert_eq!(state(&v), "planned");
    assert_eq!(planned["run"], serde_json::json!(run));
    assert_eq!(planned["merged"], serde_json::json!(merged));
    assert_eq!(planned["volume"], serde_json::json!(v.volume));

    let done = v.run(act).await;
    assert_eq!(v.merge().commit(done).unwrap().0, Committed::Advanced);
    assert_eq!(state(&v), "built");
    assert_eq!(v.job_file().unwrap()["state"]["built"]["size"], 50);

    v.step().await;
    assert_eq!(state(&v), "registered");
    v.step().await;
    assert_eq!(state(&v), "stored");
    assert!(v.decide().is_none());

    let offer = v.ready_merge().unwrap().unwrap();
    assert_eq!(state(&v), "offered");
    assert_eq!(
        (offer.run.clone(), offer.merged, offer.size),
        (run.clone(), merged, 50)
    );
    assert_eq!(offer.digest, digest_of(merged));
    assert_eq!(offer.key, format!("stored/{merged}"));
    assert_eq!(v.ready_merge().unwrap(), Some(offer));
    assert!(v.decide().is_none());
    assert_eq!(
        v.merge().pinned_layers(),
        [id(2), id(3), id(4), id(5), id(6), merged]
    );

    v.swap_in(&run, merged);
    v.merge().adopted(merged).unwrap();
    assert_eq!(v.files(), BTreeSet::from([merged_file_name(merged)]));
    assert!(v.merge().pinned_layers().is_empty());
    let calls = v.world.seen().calls.clone();
    assert_eq!(
        calls[1..],
        [
            Call::Register {
                volume: v.volume,
                attachment: ATTACHMENT,
                fence: FENCE,
                run,
                merged,
                size: 50,
                sha256: digest_of(merged)
            },
            Call::Upload {
                volume: v.volume,
                merged,
                size: 50,
                digest: digest_of(merged)
            },
        ]
    );
}

/// Stops the process at one point and counts the points that come after.
struct Stop {
    at: usize,
    passed: usize,
}

impl Stop {
    fn here(&mut self) -> bool {
        self.passed += 1;
        self.passed == self.at
    }
}

#[tokio::test]
async fn a_stop_at_any_point_loses_no_step() {
    // decide, act and commit of three acts, the offer and the swap.
    for at in 1..=11 {
        let mut v = Volume::new(six());
        v.world.seen().twice = true;
        let mut stop = Stop { at, passed: 0 };
        let merged = loop {
            if let Some(act) = v.decide() {
                if stop.here() {
                    v.restart().unwrap();
                    continue;
                }
                let done = v.run(act).await;
                if stop.here() {
                    drop(done);
                    v.restart().unwrap();
                    continue;
                }
                v.merge().commit(done).unwrap();
                if stop.here() {
                    v.restart().unwrap();
                }
                continue;
            }
            let offer = v.ready_merge().unwrap().unwrap();
            if stop.here() {
                // The seal did not happen.
                assert_eq!(v.restart().unwrap(), TakeUp::Goes(Stage::Stored));
                continue;
            }
            v.swap_in(&offer.run, offer.merged);
            if stop.here() {
                assert_eq!(v.restart().unwrap(), TakeUp::Adopted(offer.merged));
            } else {
                v.merge().adopted(offer.merged).unwrap();
            }
            break offer.merged;
        };
        assert!(stop.passed >= at, "point {at} was not reached");
        assert_eq!(
            v.files(),
            BTreeSet::from([merged_file_name(merged)]),
            "{at}"
        );
        assert_eq!(v.world.seen().rows, BTreeSet::from([merged]), "{at}");
        assert_eq!(v.world.seen().stored, BTreeSet::from([merged]), "{at}");
        assert!(v.world.clears().is_empty(), "{at}");
    }
}

#[tokio::test]
async fn the_layer_is_not_offered_before_it_is_stored() {
    let mut v = Volume::new(six());
    assert_eq!(v.ready_merge().unwrap(), None);
    for stage in [Stage::Planned, Stage::Built, Stage::Registered] {
        v.to(stage).await;
        assert_eq!(v.ready_merge().unwrap(), None, "{stage:?}");
        let act = v.decide().unwrap();
        assert_eq!(v.ready_merge().unwrap(), None, "{stage:?} in flight");
        drop(act);
    }
    let merged = v.merge().job().unwrap().1;
    assert!(matches!(
        v.merge().adopted(merged),
        Err(Error::NotOffered { .. })
    ));
    assert!(matches!(
        v.merge().refused(merged),
        Err(Error::NotOffered { .. })
    ));
}

#[tokio::test]
async fn a_refused_register_drops_the_job_with_no_clear() {
    let mut v = Volume::new(six());
    v.to(Stage::Built).await;
    v.world.fail_next(Fault::Refuse);
    assert_eq!(
        v.step().await,
        Some(Committed::Dropped {
            reason: "a point".to_owned()
        })
    );
    assert_eq!(v.merge().job(), None);
    assert!(v.files().is_empty());
    assert!(v.world.clears().is_empty());
}

#[tokio::test]
async fn a_mismatch_drops_the_job_and_the_file() {
    let mut v = Volume::new(six());
    v.world.fail_next(Fault::Mismatch);
    assert!(matches!(v.step().await, Some(Committed::Dropped { .. })));
    assert_eq!(v.merge().job(), None);
    assert!(v.files().is_empty());
}

#[tokio::test]
async fn a_stop_before_the_upload_answers_sends_the_same_request_again() {
    let mut v = Volume::new(six());
    v.to(Stage::Registered).await;
    let merged = v.merge().job().unwrap().1;
    let first = v.decide().unwrap().kind().clone();
    v.restart().unwrap();
    let again = v.decide().unwrap();
    assert_eq!(again.kind(), &first);
    assert!(matches!(
        again.kind(),
        ActKind::Upload(request) if request.size == 50 && request.digest == digest_of(merged)
    ));
}

#[tokio::test]
async fn an_upload_that_differs_drops_the_job_at_once() {
    let mut v = Volume::new(six());
    v.to(Stage::Registered).await;
    let merged = v.merge().job().unwrap().1;
    v.world.fail_next(Fault::Differs);
    assert_eq!(
        v.step().await,
        Some(Committed::Dropped {
            reason: "not the file".to_owned()
        })
    );
    assert_eq!(v.step().await, Some(Committed::Cleared { refused: None }));
    assert_eq!(v.merge().job(), None);
    assert_eq!(v.world.clears(), [merged]);
    assert!(v.files().is_empty());
    let seen = v.world.seen();
    assert!(seen.calls.contains(&Call::Clear {
        volume: v.volume,
        fence: FENCE,
        merged
    }));
    assert!(seen.rows.is_empty());
    let uploads = seen
        .calls
        .iter()
        .filter(|call| matches!(call, Call::Upload { .. }));
    assert_eq!(uploads.count(), 1);
}

#[test]
fn a_digest_is_64_lower_case_hex_characters() {
    let good = "0123456789abcdef".repeat(4);
    let short: String = good.chars().skip(1).collect();
    let cases = [
        (good.clone(), true),
        (short.clone(), false),
        (format!("{good}0"), false),
        (good.to_uppercase(), false),
        (format!("g{short}"), false),
        (String::new(), false),
    ];
    for (digest, expected) in cases {
        assert_eq!(crate::job::is_digest(&digest), expected, "{digest}");
    }
}

#[tokio::test]
async fn a_build_with_a_digest_of_another_form_is_a_failed_try() {
    let mut v = Volume::new(six());
    for tries in 1..=3 {
        let act = v.decide().unwrap();
        let mut done = v.run(act).await;
        done.outcome = Outcome::Build(BuildOutcome::Built {
            size: 40,
            digest: "ABC".to_owned(),
        });
        let committed = v.merge().commit(done).unwrap().0;
        if tries < 3 {
            assert!(matches!(committed, Committed::Retry { tries: t, .. } if t == tries));
            assert_eq!(v.merge().job().unwrap().0, Stage::Planned);
            assert_eq!(state(&v), "planned");
        } else {
            assert!(matches!(committed, Committed::Dropped { .. }));
        }
    }
    assert_eq!(v.merge().job(), None);
    assert!(v.files().is_empty());
}

#[tokio::test]
async fn a_job_file_with_a_digest_of_another_form_is_broken() {
    let mut v = Volume::new(six());
    v.to(Stage::Built).await;
    let mut file = v.job_file().unwrap();
    file["state"]["built"]["digest"] = "ABC".into();
    v.stop();
    fs::write(v.directory.path().join(JOB_FILE), file.to_string()).unwrap();
    assert!(matches!(v.restart(), Err(Error::BrokenJob { .. })));
}

#[tokio::test]
async fn a_step_that_keeps_failing_drops_the_job_at_the_limit() {
    for (stage, clears) in [
        (Stage::Planned, 0),
        (Stage::Built, 1),
        (Stage::Registered, 1),
    ] {
        let mut v = Volume::new(six());
        v.to(stage).await;
        let merged = v.merge().job().unwrap().1;
        for tries in 1..3 {
            v.world.fail_next(Fault::Fail);
            assert!(
                matches!(v.step().await, Some(Committed::Retry { tries: t, .. }) if t == tries)
            );
            v.restart().unwrap();
            assert_eq!(v.merge().job(), Some((stage, merged)));
        }
        v.world.fail_next(Fault::Fail);
        assert!(matches!(v.step().await, Some(Committed::Dropped { .. })));
        assert!(v.merge().pinned_layers().is_empty());
        if clears == 1 {
            assert_eq!(v.step().await, Some(Committed::Cleared { refused: None }));
        }
        assert_eq!(v.world.clears().len(), clears, "{stage:?}");
        assert!(v.files().is_empty(), "{stage:?}");
    }
}

#[tokio::test]
async fn the_count_of_tries_starts_again_at_each_step() {
    let mut v = Volume::new(six());
    for stage in [Stage::Built, Stage::Registered, Stage::Stored] {
        v.world.fail_next(Fault::Fail);
        v.world.fail_next(Fault::Fail);
        v.step().await;
        v.step().await;
        v.to(stage).await;
    }
}

#[tokio::test]
async fn the_clear_is_tried_until_it_gets_through() {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    v.merge().drop_job().unwrap();
    for tries in 1..10 {
        v.world.fail_next(Fault::Fail);
        assert!(matches!(v.step().await, Some(Committed::Retry { tries: t, .. }) if t == tries));
    }
    assert_eq!(v.step().await, Some(Committed::Cleared { refused: None }));
    assert!(v.files().is_empty());
}

#[tokio::test]
async fn the_clear_of_a_job_that_was_given_up_counts_its_tries_from_zero() {
    let mut v = Volume::new(six());
    v.to(Stage::Built).await;
    for _ in 1..3 {
        v.world.fail_next(Fault::Fail);
        v.step().await;
    }
    v.world.fail_next(Fault::Fail);
    assert!(matches!(v.step().await, Some(Committed::Dropped { .. })));

    v.world.fail_next(Fault::Fail);
    let cleared = v.step().await;
    assert!(
        matches!(cleared, Some(Committed::Retry { tries: 1, .. })),
        "{cleared:?}"
    );
}

#[tokio::test]
async fn a_refused_clear_ends_the_job() {
    let mut v = Volume::new(six());
    v.to(Stage::Registered).await;
    v.merge().drop_job().unwrap();
    v.world.fail_next(Fault::Refuse);
    assert_eq!(
        v.step().await,
        Some(Committed::Cleared {
            refused: Some("not yours".to_owned())
        })
    );
    assert!(v.files().is_empty());
}

#[tokio::test]
async fn a_lost_act_is_given_again_and_frees_the_gate() {
    let mut v = Volume::new(six());
    let first = v.decide().unwrap();
    assert!(v.decide().is_none());
    let kind = first.kind().clone();
    drop(first);
    assert_eq!(v.decide().unwrap().kind(), &kind);
}

#[tokio::test]
async fn a_gate_of_one_runs_one_helper_across_volumes() {
    let gate = Arc::new(HelperGate::default());
    let world = Arc::default();
    let mut a = Volume::with(six(), gate.clone(), Arc::clone(&world), 901);
    let mut b = Volume::with(six(), gate, world, 902);

    let act = a.decide().unwrap();
    assert!(matches!(a.decision(), Decision::InFlight));
    assert!(matches!(b.decision(), Decision::GateFull));
    assert_eq!(b.merge().job().unwrap().0, Stage::Planned);
    let done = a.run(act).await;
    assert!(b.decide().is_none(), "the result is not committed");
    a.merge().commit(done).unwrap();
    let act = b.decide().unwrap();

    // A dropped job whose helper still runs keeps its place.
    b.merge().drop_job().unwrap();
    a.merge().drop_job().unwrap();
    assert!(a.decide().is_none());
    assert!(a.merge().job().is_some());
    let done = b.run(act).await;
    b.merge().commit(done).unwrap();
    assert!(a.decide().is_some());
}

#[tokio::test]
async fn a_second_job_for_a_volume_is_refused() {
    let mut v = Volume::new(six());
    let (mut other, ..) = crate::VolumeMerge::take_up(
        v.volume,
        v.directory.path().to_owned(),
        super::support::config(),
        v.gate.clone(),
        v.world.clone(),
        &v.list,
        false,
    )
    .unwrap();
    drop(v.decide());
    let before = v.job_file();
    assert!(matches!(
        other.decide(&v.list, FENCE, ATTACHMENT),
        Err(Error::JobExists)
    ));
    assert_eq!(v.job_file(), before);
}

#[tokio::test]
async fn the_job_of_another_volume_is_refused() {
    let mut v = Volume::new(six());
    drop(v.decide());
    v.volume = id(901);
    assert!(matches!(v.restart(), Err(Error::OtherVolume { .. })));
}

#[tokio::test]
async fn a_bad_job_file_is_an_error_until_discarded() {
    let cases = [
        ("not json", false),
        ("{}", false),
        (r#"{"version":5}"#, false),
        (r#"{"version":6,"new":true}"#, true),
    ];
    for (content, unknown) in cases {
        let mut v = Volume::new(six());
        let path = v.directory.path().join(JOB_FILE);
        v.stop();
        fs::write(&path, content).unwrap();
        match v.restart() {
            Err(Error::UnknownVersion { version: 6 }) => assert!(unknown, "{content}"),
            Err(Error::BrokenJob { .. }) => assert!(!unknown, "{content}"),
            other => panic!("{content}: {other:?}"),
        }
        assert!(path.exists());
        assert_eq!(
            discard(v.directory.path(), false).unwrap(),
            Discarded::Removed
        );
        assert_eq!(v.restart().unwrap(), TakeUp::NoJob);
        assert_eq!(
            discard(v.directory.path(), false).unwrap(),
            Discarded::NoJob
        );
    }
}

/// Every file of the volume's directory, with its bytes.
fn contents(volume: &Volume) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(volume.directory.path())
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            (name, fs::read(entry.path()).unwrap())
        })
        .collect()
}

/// A stopped volume with a stored job, the temporary files that a killed
/// process can leave, and a job file that says `version` and has no `absent`
/// fields.
async fn stored_as(version: u64, absent: &[&str]) -> Volume {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    let merged = v.merge().job().unwrap().1;
    v.stop();
    let mut job = v.job_file().unwrap();
    job["version"] = version.into();
    for field in absent {
        assert!(job.as_object_mut().unwrap().remove(*field).is_some());
    }
    let directory = v.directory.path();
    fs::write(directory.join(JOB_FILE), serde_json::to_vec(&job).unwrap()).unwrap();
    for name in [JOB_FILE.to_owned(), merged_file_name(merged)] {
        fs::write(directory.join(format!("{name}.tmp")), b"part").unwrap();
    }
    assert!(directory.join(merged_file_name(merged)).exists());
    v
}

#[tokio::test]
async fn a_version_1_job_file_is_refused_and_nothing_is_deleted() {
    let mut v = stored_as(1, &["offered"]).await;
    let before = contents(&v);

    let refused = v.restart();

    assert!(
        matches!(refused, Err(Error::UnknownVersion { version: 1 })),
        "{refused:?}"
    );
    assert_eq!(contents(&v), before);
}

#[tokio::test]
async fn a_discard_of_a_version_1_job_file_removes_that_file_only() {
    let v = stored_as(1, &["offered"]).await;
    let mut kept = contents(&v);

    let discarded = discard(v.directory.path(), false).unwrap();

    assert_eq!(discarded, Discarded::Removed);
    kept.remove(JOB_FILE);
    assert_eq!(contents(&v), kept);
}

#[tokio::test]
async fn a_version_2_job_file_is_refused_and_nothing_is_deleted() {
    let mut v = stored_as(2, &[]).await;
    let before = contents(&v);

    let refused = v.restart();

    assert!(
        matches!(refused, Err(Error::UnknownVersion { version: 2 })),
        "{refused:?}"
    );
    assert_eq!(contents(&v), before);
}

#[tokio::test]
async fn a_discard_of_a_version_2_job_file_removes_that_file_only() {
    let v = stored_as(2, &[]).await;
    let mut kept = contents(&v);

    let discarded = discard(v.directory.path(), false).unwrap();

    assert_eq!(discarded, Discarded::Removed);
    kept.remove(JOB_FILE);
    assert_eq!(contents(&v), kept);
}

#[tokio::test]
async fn a_job_file_without_the_offer_record_is_broken() {
    let mut v = stored_as(5, &["offered"]).await;
    let before = contents(&v);

    let refused = v.restart();

    assert!(
        matches!(refused, Err(Error::BrokenJob { .. })),
        "{refused:?}"
    );
    assert_eq!(contents(&v), before);
}

#[tokio::test]
async fn the_status_follows_each_step() {
    let mut v = Volume::new(six());
    assert_eq!(v.merge().status(), Status::NoJob);
    let act = v.decide().unwrap();
    assert_eq!(v.merge().status(), Status::Working(Step::Planned));
    let done = v.run(act).await;
    assert_eq!(
        v.merge().commit(done).unwrap().1,
        Status::Working(Step::Built)
    );
    v.step().await;
    assert_eq!(v.merge().status(), Status::Working(Step::Registered));
    v.step().await;
    assert_eq!(v.merge().status(), Status::Ready);
    assert!(matches!(v.decision(), Decision::Ready));
    let merged = v.ready_merge().unwrap().unwrap().merged;
    assert_eq!(v.merge().status(), Status::Ready);
    assert_eq!(v.merge().adopted(merged).unwrap(), Status::NoJob);
}

#[tokio::test]
async fn a_list_with_no_run_says_so() {
    let mut v = Volume::new(six().split_off(3));
    assert!(matches!(v.decision(), Decision::NoRun));
    assert_eq!(v.merge().status(), Status::NoJob);
}

/// Waits for a waiter with a limit, so that a lost wake fails and does not
/// hang.
async fn woken(waiter: JoinHandle<Status>) -> Status {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !waiter.is_finished() {
        assert!(Instant::now() < deadline, "the waiter was not woken");
        tokio::task::yield_now().await;
    }
    waiter.await.unwrap()
}

#[tokio::test]
async fn a_waiter_is_woken_by_the_upload_and_by_a_drop() {
    let mut v = Volume::new(six());
    v.to(Stage::Registered).await;
    let act = v.decide().unwrap();
    let done = v.run(act).await;
    let mut status = v.merge().watch_status();
    let waiter = tokio::spawn(async move {
        *status
            .wait_for(|status| *status == Status::Ready)
            .await
            .unwrap()
    });
    tokio::task::yield_now().await;
    assert!(!waiter.is_finished());
    v.merge().commit(done).unwrap();
    assert_eq!(woken(waiter).await, Status::Ready);
    assert!(v.ready_merge().unwrap().is_some());

    let mut v = Volume::new(six());
    v.to(Stage::Built).await;
    let mut status = v.merge().watch_status();
    let waiter = tokio::spawn(async move {
        status.changed().await.unwrap();
        *status.borrow()
    });
    tokio::task::yield_now().await;
    assert!(!waiter.is_finished());
    assert_eq!(v.merge().drop_job().unwrap(), Status::NoJob);
    assert_eq!(woken(waiter).await, Status::NoJob);
}

#[test]
fn the_default_job_gets_five_tries() {
    assert_eq!(crate::Config::default().max_tries.get(), 5);
}

#[test]
fn the_gate_has_the_places_it_is_given_and_one_by_default() {
    let two = HelperGate::new(NonZeroUsize::MIN.saturating_add(1));
    for (gate, places) in [(Arc::new(HelperGate::default()), 1), (two, 2)] {
        let mut held: Vec<_> = (0..places).map(|_| gate.try_enter()).collect();
        assert!(held.iter().all(Option::is_some), "{places}");
        assert!(gate.try_enter().is_none(), "{places}");
        held.pop();
        assert!(gate.try_enter().is_some(), "{places}");
    }
}

#[test]
fn the_merged_file_is_named_after_its_layer() {
    assert_eq!(
        merged_file_name(id(7)),
        "merge-00000000-0000-0000-0000-000000000007.layer"
    );
}

#[tokio::test]
async fn a_job_file_whose_run_holds_the_merged_id_is_broken() {
    let mut v = Volume::new(six());
    drop(v.decide().unwrap());
    let mut job = v.job_file().unwrap();
    job["run"][1] = job["merged"].clone();
    v.stop();
    fs::write(v.directory.path().join(JOB_FILE), job.to_string()).unwrap();
    assert!(matches!(v.restart(), Err(Error::BrokenJob { .. })));
}

#[tokio::test]
async fn a_repeat_of_the_register_keeps_one_row() {
    let mut v = Volume::new(six());
    v.to(Stage::Built).await;
    let merged = v.merge().job().unwrap().1;
    // The row is made and the answer is lost.
    v.world.fail_next(Fault::Lose);
    assert!(matches!(v.step().await, Some(Committed::Retry { .. })));
    // The answer comes, and the process stops before the commit.
    let act = v.decide().unwrap();
    drop(v.run(act).await);
    v.restart().unwrap();
    v.to(Stage::Stored).await;
    let seen = v.world.seen();
    let registers = seen
        .calls
        .iter()
        .filter(|call| matches!(call, Call::Register { .. }))
        .count();
    assert_eq!(registers, 3);
    assert_eq!(seen.rows.iter().copied().collect::<Vec<_>>(), [merged]);
}
