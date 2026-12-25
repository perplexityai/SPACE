use std::fs;

use super::support::{Call, Fault, Volume, six, version_of};
use crate::{ActKind, Committed, JOB_FILE, Stage, TakeUp};

fn kept(volume: &Volume) -> serde_json::Value {
    volume.job_file().unwrap()["list_version"].clone()
}

fn registers(volume: &Volume) -> usize {
    let seen = volume.world.seen();
    let calls = seen.calls.iter();
    calls
        .filter(|call| matches!(call, Call::Register { .. }))
        .count()
}

fn offered_version(volume: &mut Volume) -> u64 {
    volume.merge().ready_merge().unwrap().unwrap().list_version
}

#[tokio::test]
async fn the_offer_carries_the_version_of_the_register_answer() {
    let mut v = Volume::new(six());
    v.to(Stage::Built).await;
    let merged = v.merge().job().unwrap().1;
    assert_eq!(kept(&v), serde_json::Value::Null);
    v.to(Stage::Stored).await;
    assert_eq!(offered_version(&mut v), version_of(merged));
}

#[tokio::test]
async fn the_version_outlives_a_restart() {
    let mut v = Volume::new(six());
    v.to(Stage::Registered).await;
    let merged = v.merge().job().unwrap().1;
    for stage in [Stage::Registered, Stage::Stored] {
        v.to(stage).await;
        assert_eq!(v.restart().unwrap(), TakeUp::Goes(stage));
        assert_eq!(kept(&v), version_of(merged), "{stage:?}");
    }
    assert_eq!(offered_version(&mut v), version_of(merged));
    // The seal did not happen.
    assert_eq!(v.restart().unwrap(), TakeUp::Goes(Stage::Stored));
    assert_eq!(offered_version(&mut v), version_of(merged));
    assert_eq!(registers(&v), 1);
}

#[tokio::test]
async fn a_job_file_with_no_version_asks_the_register_again() {
    for stage in [Stage::Registered, Stage::Stored, Stage::Offered] {
        let mut v = Volume::new(six());
        v.to(if stage == Stage::Offered {
            Stage::Stored
        } else {
            stage
        })
        .await;
        if stage == Stage::Offered {
            offered_version(&mut v);
        }
        let merged = v.merge().job().unwrap().1;
        let mut file = v.job_file().unwrap();
        assert!(
            file.as_object_mut()
                .unwrap()
                .remove("list_version")
                .is_some()
        );
        v.stop();
        fs::write(v.directory.path().join(JOB_FILE), file.to_string()).unwrap();

        assert_eq!(
            v.restart().unwrap(),
            TakeUp::Goes(Stage::Built),
            "{stage:?}"
        );
        assert_eq!(kept(&v), serde_json::Value::Null);
        assert_eq!(v.job_file().unwrap()["state"]["name"], "built");
        assert_eq!(v.merge().ready_merge().unwrap(), None);
        let act = v.decide().unwrap();
        assert!(matches!(act.kind(), ActKind::Register(_)), "{stage:?}");
        drop(act);
        v.to(Stage::Stored).await;
        assert_eq!(offered_version(&mut v), version_of(merged), "{stage:?}");
        assert_eq!(registers(&v), 2, "{stage:?}");
    }
}

#[tokio::test]
async fn a_job_file_with_no_version_whose_layer_is_in_the_list_is_adopted() {
    let mut v = Volume::new(six());
    v.to(Stage::Stored).await;
    let offer = v.merge().ready_merge().unwrap().unwrap();
    let mut file = v.job_file().unwrap();
    file.as_object_mut().unwrap().remove("list_version");
    v.stop();
    fs::write(v.directory.path().join(JOB_FILE), file.to_string()).unwrap();
    v.swap_in(&offer.run, offer.merged);
    assert_eq!(v.restart().unwrap(), TakeUp::Adopted(offer.merged));
    assert_eq!(registers(&v), 1);
}

#[tokio::test]
async fn an_answer_with_no_version_is_a_failed_try() {
    let mut v = Volume::new(six());
    v.to(Stage::Built).await;
    let merged = v.merge().job().unwrap().1;
    for tries in 1..3 {
        v.world.fail_next(Fault::NoVersion);
        assert!(matches!(v.step().await, Some(Committed::Retry { tries: t, .. }) if t == tries));
        assert_eq!(v.merge().job(), Some((Stage::Built, merged)));
        assert_eq!(kept(&v), serde_json::Value::Null);
        assert_eq!(v.merge().ready_merge().unwrap(), None);
    }
    v.world.fail_next(Fault::NoVersion);
    assert!(matches!(v.step().await, Some(Committed::Dropped { .. })));
    // The answer said that there is a row.
    assert_eq!(v.step().await, Some(Committed::Cleared { refused: None }));
    assert_eq!(v.world.clears(), [merged]);
    assert!(v.files().is_empty());
}

#[tokio::test]
async fn a_repeat_of_the_register_gives_the_same_version() {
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
    assert_eq!(offered_version(&mut v), version_of(merged));
    assert_eq!(registers(&v), 3);
    assert_eq!(
        v.world.seen().rows.iter().copied().collect::<Vec<_>>(),
        [merged]
    );
}

/// No path of the crate leaves a built job with a version, so the job file is
/// written by hand.
fn save_version(volume: &mut Volume, number: u64) {
    let mut file = volume.job_file().unwrap();
    file["list_version"] = number.into();
    volume.stop();
    fs::write(volume.directory.path().join(JOB_FILE), file.to_string()).unwrap();
    assert_eq!(volume.restart().unwrap(), TakeUp::Goes(Stage::Built));
}

#[tokio::test]
async fn an_answer_with_another_version_is_refused_and_the_saved_one_stays() {
    let mut v = Volume::new(six());
    v.to(Stage::Built).await;
    let merged = v.merge().job().unwrap().1;
    save_version(&mut v, 5);
    let refused = format!(
        "OtherListVersion {{ saved: 5, answered: {} }}",
        version_of(merged)
    );
    for _ in 0..3 {
        let committed = v.step().await.unwrap();
        assert_eq!(kept(&v), 5);
        assert_eq!(v.merge().job(), Some((Stage::Built, merged)));
        assert_eq!(format!("{committed:?}"), refused);
    }
    // The tries are used up, so the job goes as after any failed step.
    assert_eq!(v.step().await, Some(Committed::Cleared { refused: None }));
    assert_eq!(registers(&v), 3);
    assert_eq!(v.world.clears(), [merged]);
}

#[tokio::test]
async fn an_answer_is_taken_with_no_saved_version_or_the_same_one() {
    for saved in [false, true] {
        let mut v = Volume::new(six());
        v.to(Stage::Built).await;
        let merged = v.merge().job().unwrap().1;
        if saved {
            save_version(&mut v, version_of(merged));
        } else {
            assert_eq!(kept(&v), serde_json::Value::Null);
        }
        assert_eq!(v.step().await, Some(Committed::Advanced), "{saved}");
        assert_eq!(kept(&v), version_of(merged), "{saved}");
    }
}
