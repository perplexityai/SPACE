use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use std::{fs, io};

use pplx_space_disk_merge::{
    BuildOutcome, BuildRequest, Config, Helper, HelperGate, JOB_FILE, MAX_LAYERS,
};
use pplx_space_metrics_emit::test_capture::{CounterCaptureGuard, capture_counters_guard};
use pplx_space_observability::test_capture::ensure_scoped_capture_safe;
use tokio::sync::Notify;
use tokio::time::sleep;
use tracing_subscriber::fmt::MakeWriter;
use uuid::Uuid;

use crate::stand_in::{Call, LIST_VERSION, Mode, Process, World, volume};
use crate::{ALARM_LAYERS, ALARM_METRIC, CALL_LIMIT, Driver, Error, Reason, ServedLists};

const MINUTE: Duration = Duration::from_secs(60);

async fn pass(time: Duration) {
    tokio::time::sleep(time).await;
}

/// The reasons of the alarms counted since the capture began.
fn alarms(capture: CounterCaptureGuard) -> Vec<String> {
    capture
        .finish()
        .into_iter()
        .filter(|counter| counter.name == ALARM_METRIC)
        .map(|counter| counter.tags.join(","))
        .collect()
}

/// Serves one volume, lets `set` shape it, runs one process for `time` and
/// gives the alarms.
async fn alarms_of(layers: usize, time: Duration, set: impl FnOnce(&World)) -> Vec<String> {
    let world = World::new();
    world.serve(volume(1), layers);
    set(&world);
    let capture = capture_counters_guard();
    let process = world.start();
    pass(time).await;
    process.stop().await;
    alarms(capture)
}

#[derive(Clone, Default)]
struct Lines(Arc<Mutex<Vec<u8>>>);

impl io::Write for Lines {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Lines {
    type Writer = Self;

    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

#[tokio::test(start_paused = true)]
async fn five_stops_at_each_act_still_merge_before_255() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 65);
    let mut jobs = Vec::new();
    for stopped in [Call::Build, Call::Register, Call::Upload] {
        world.set(one, stopped, Mode::Hang);
        for stop in 1..=5 {
            let before = world.times(one, stopped).len();
            let process = world.start();
            world.until(one, stopped, before + 1).await;
            process.stop().await;
            let (merged, tries) = world.job(one);
            // One job takes all five stops of an act.
            assert_eq!(tries, stop, "{stopped:?}");
            if stop == 1 {
                assert!(!jobs.contains(&merged), "{stopped:?} has the old job");
                jobs.push(merged);
            } else {
                assert_eq!(jobs.last(), Some(&merged));
            }
            // About an hour of seals.
            world.seal(one, 11);
        }
        world.set(one, stopped, Mode::Answer);
    }
    assert_eq!(world.layers(one), 230);

    let process = world.start();
    let mut adopted = false;
    for _ in 0..10 {
        pass(MINUTE).await;
        assert!(world.layers(one) < MAX_LAYERS);
        if world.adopt(&process, one) {
            adopted = true;
            break;
        }
    }
    assert!(adopted);
    assert!(world.layers(one) < 64, "{}", world.layers(one));
}

#[tokio::test(start_paused = true)]
async fn after_a_job_ran_out_of_tries_the_next_starts_its_count_anew() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 65);
    world.set(one, Call::Build, Mode::Hang);
    for stop in 1..=5 {
        let process = world.start();
        world.until(one, Call::Build, stop).await;
        process.stop().await;
    }
    let (dropped, tries) = world.job(one);
    assert_eq!(tries, 5);

    let process = world.start();
    world.until(one, Call::Build, 6).await;
    process.stop().await;
    let (next, tries) = world.job(one);
    assert_ne!(next, dropped);
    assert_eq!(tries, 1);
}

#[tokio::test(start_paused = true)]
async fn the_fullest_list_is_asked_first() {
    let world = World::new();
    world.serve(volume(1), 70);
    world.serve(volume(2), 100);
    world.set(volume(2), Call::Build, Mode::Hang);
    let process = world.start();
    pass(MINUTE).await;
    process.stop().await;
    assert_eq!(world.times(volume(2), Call::Build).len(), 1);
    assert!(world.times(volume(1), Call::Build).is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_stop_in_every_build_raises_the_alarm_at_200() {
    // Keeps a test on another thread from turning the log line off.
    ensure_scoped_capture_safe();
    let lines = Lines::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(lines.clone())
        .with_ansi(false)
        .finish();
    let _log = tracing::subscriber::set_default(subscriber);
    let world = World::new();
    let one = volume(1);
    world.serve(one, 65);
    world.set(one, Call::Build, Mode::Hang);
    let mut raised_at = None;
    while raised_at.is_none() && world.layers(one) < MAX_LAYERS - 11 {
        let capture = capture_counters_guard();
        let process = world.start();
        pass(2 * MINUTE).await;
        process.stop().await;
        let sent = alarms(capture);
        if world.layers(one) < ALARM_LAYERS {
            assert_eq!(sent, Vec::<String>::new(), "at {}", world.layers(one));
        } else {
            assert_eq!(sent, ["reason:stops"]);
            raised_at = Some(world.layers(one));
        }
        world.seal(one, 11);
    }
    let layers = raised_at.unwrap();
    let log = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
    let line = log
        .lines()
        .find(|line| line.contains("space_volume_merge_stuck"))
        .unwrap();
    for part in [
        "ERROR".to_owned(),
        format!("volume={one}"),
        format!("layers={layers}"),
        "reason=\"stops\"".to_owned(),
    ] {
        assert!(line.contains(&part), "{part} is not in {line}");
    }
}

#[tokio::test(start_paused = true)]
async fn dropped_jobs_are_asked_again_later_and_the_third_raises_the_alarm() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    world.set(one, Call::Build, Mode::Fail);
    let capture = capture_counters_guard();
    let process = world.start();
    // Two jobs of five tries each, and most of the third.
    world.until(one, Call::Build, 14).await;
    assert_eq!(alarms(capture), Vec::<String>::new());
    let capture = capture_counters_guard();
    world.until(one, Call::Build, 35).await;
    process.stop().await;
    assert_eq!(alarms(capture).first().unwrap(), "reason:helper");

    let times = world.times(one, Call::Build);
    let gaps: Vec<u64> = times
        .windows(2)
        .map(|pair| (pair[1] - pair[0]).as_secs() / 60)
        .collect();
    let between_tries = gaps.iter().enumerate().filter(|(n, _)| n % 5 != 4);
    assert!(between_tries.map(|(_, gap)| *gap).all(|gap| gap == 1));
    let after_drops: Vec<u64> = gaps.iter().skip(4).step_by(5).copied().collect();
    assert_eq!(after_drops, [1, 2, 4, 8, 15, 15]);
}

#[tokio::test(start_paused = true)]
async fn a_clear_with_no_answer_raises_the_alarm() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 210);
    world.set(one, Call::Register, Mode::Fail);
    world.set(one, Call::Clear, Mode::Hang);
    let capture = capture_counters_guard();
    let process = world.start();
    pass(120 * MINUTE).await;
    process.stop().await;
    let sent = alarms(capture);
    assert_eq!(sent.last().unwrap(), "reason:clear_waits", "{sent:?}");
    // It goes on asking, and plans no new job meanwhile.
    assert!(world.times(one, Call::Clear).len() > 20);
    assert_eq!(world.times(one, Call::Build).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_moved_volume_is_taken_up_as_moved_and_no_file_changes() {
    let world = World::new();
    let (one, two) = (volume(1), volume(2));
    world.serve(one, 220);
    world.set(one, Call::Build, Mode::Hang);
    let process = world.start();
    world.until(one, Call::Build, 1).await;
    process.stop().await;
    let files = world.files(one);
    assert!(!files.is_empty());

    world.mark_moved(one);
    let capture = capture_counters_guard();
    let process = world.start();
    pass(120 * MINUTE).await;
    assert_eq!(world.files(one), files);
    assert_eq!(world.times(one, Call::Build).len(), 1);
    assert_eq!(alarms(capture), Vec::<String>::new());

    // One that moves while its build runs gives up the helper's place.
    world.serve(two, 220);
    world.set(two, Call::Build, Mode::Hang);
    world.until(two, Call::Build, 1).await;
    let files = world.files(two);
    world.serve(volume(3), 100);
    pass(MINUTE).await;
    assert!(world.times(volume(3), Call::Build).is_empty());
    world.mark_moved(two);
    world.until(volume(3), Call::Upload, 1).await;
    assert_eq!(world.files(two), files);
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn saves_that_wrote_nothing_do_not_wake_the_driver() {
    let world = World::new();
    let (short, held) = (volume(1), volume(2));
    world.serve(short, 64);
    world.serve(held, 70);
    world.edit(held, |layer| layer.holds_point = true);
    let capture = capture_counters_guard();
    let process = world.start();
    pass(MINUTE).await;
    let passes = world.passes();
    for _ in 0..48 {
        world.seal(short, 0);
        world.seal(held, 0);
        pass(5 * MINUTE).await;
    }
    assert_eq!(world.passes(), passes);
    for one in [short, held] {
        assert!(world.files(one).is_empty());
        assert!(world.times(one, Call::Build).is_empty());
    }
    assert_eq!(alarms(capture), Vec::<String>::new());

    // A save that wrote something does wake it.
    world.seal(short, 1);
    world.until(short, Call::Build, 1).await;
    assert!(world.passes() > passes);
    process.stop().await;
}

// Which of the two wakes the task takes first is left to chance, so it is
// tried many times.
#[tokio::test(start_paused = true)]
async fn a_change_that_comes_with_a_call_is_not_lost() {
    for round in 0..64 {
        let world = World::new();
        let one = volume(1);
        world.serve(one, 64);
        let process = world.start();
        pass(MINUTE).await;
        // A call for a volume that is not served only wakes the task.
        process.moved(volume(2), 0).unwrap();
        world.seal(one, 1);
        pass(MINUTE).await;
        process.stop().await;
        assert!(!world.times(one, Call::Build).is_empty(), "round {round}");
    }
}

#[tokio::test(start_paused = true)]
async fn one_stuck_volume_holds_no_other() {
    let world = World::new();
    let [hung, broken, healthy] = [volume(1), volume(2), volume(3)];
    world.serve(hung, 220);
    world.set(hung, Call::Build, Mode::Hang);
    world.serve(broken, 150);
    world.write_job_file(broken, b"not a job");
    world.serve(healthy, 100);
    let process = world.start();
    pass(59 * MINUTE).await;
    assert!(world.times(healthy, Call::Build).is_empty());
    // At the limit of the hung build the gate goes to the next one.
    pass(3 * MINUTE).await;
    assert!(world.adopt(&process, healthy));
    assert!(world.times(broken, Call::Build).is_empty());
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_hung_upload_is_dropped_after_an_hour_and_sent_whole_again() {
    let world = World::new();
    let [one, two] = [volume(1), volume(2)];
    world.serve(one, 70);
    world.set(one, Call::Upload, Mode::Hang);
    let process = world.start();
    world.until(one, Call::Upload, 1).await;
    let sent = world.times(one, Call::Upload)[0];
    let files = world.files(one);

    // It holds no place at the helper gate.
    world.serve(two, 100);
    pass(5 * MINUTE).await;
    assert!(world.adopt(&process, two));

    pass(54 * MINUTE).await;
    assert_eq!(world.dropped(one, Call::Upload), Vec::new());
    world.set(one, Call::Upload, Mode::Answer);
    pass(MINUTE + Duration::from_secs(30)).await;
    let dropped = world.dropped(one, Call::Upload);
    assert_eq!(dropped.len(), 1);
    assert_eq!((dropped[0] - sent).as_secs(), 60 * 60);
    // Nothing came of it: no offer, and only the try is counted.
    assert_eq!(world.files(one), files);
    assert_eq!(world.job(one).1, 1);
    assert_eq!(process.offer(one, world.epoch(one)), None);
    assert_eq!(world.times(one, Call::Upload).len(), 1);

    world.until(one, Call::Upload, 2).await;
    let again = world.times(one, Call::Upload)[1];
    assert_eq!((again - dropped[0]).as_secs(), 60);
    // The same whole file, and no second register before or after it.
    let uploads = world.uploads(one);
    assert_eq!(uploads[1], uploads[0]);
    pass(MINUTE).await;
    assert_eq!(world.times(one, Call::Build).len(), 1);
    assert_eq!(world.times(one, Call::Register).len(), 1);
    assert!(world.adopt(&process, one));
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_volume_that_left_gives_up_its_act() {
    let world = World::new();
    world.serve(volume(1), 220);
    world.set(volume(1), Call::Build, Mode::Hang);
    world.serve(volume(2), 100);
    let process = world.start();
    world.until(volume(1), Call::Build, 1).await;
    world.unserve(volume(1));
    pass(MINUTE).await;
    assert!(world.adopt(&process, volume(2)));
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn an_adopted_merge_ends_the_alarm() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    world.set(one, Call::Build, Mode::Fail);
    let process = world.start();
    pass(30 * MINUTE).await;
    world.set(one, Call::Build, Mode::Answer);
    pass(30 * MINUTE).await;
    let offer = process.driver.ready_merge(one, 0).unwrap().unwrap();
    process.not_taken(one, 0, offer.merged).unwrap();
    pass(MINUTE).await;
    assert!(world.adopt(&process, one));
    world.seal(one, 70);
    world.set(one, Call::Build, Mode::Fail);
    let capture = capture_counters_guard();
    // One new drop is one, not one more.
    world
        .until(one, Call::Build, world.times(one, Call::Build).len() + 6)
        .await;
    process.stop().await;
    assert_eq!(alarms(capture), Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn an_offer_given_back_that_lands_is_followed_by_the_next_merge() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    let process = world.start();
    world.until(one, Call::Upload, 1).await;
    pass(MINUTE).await;
    let offer = process.driver.ready_merge(one, 0).unwrap().unwrap();
    process.not_taken(one, 0, offer.merged).unwrap();
    // Enough layers for a next merge once this one has landed.
    world.seal(one, 100);
    pass(MINUTE).await;
    let built = world.times(one, Call::Build).len();
    world.land(one, &offer);
    pass(MINUTE).await;
    assert!(world.times(one, Call::Build).len() > built);
    let merged = pplx_space_disk_merge::merged_file_name(offer.merged);
    assert!(world.files(one).contains_key(&merged));
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_drop_that_the_caller_asked_for_is_not_counted() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    world.set(one, Call::Build, Mode::Hang);
    let capture = capture_counters_guard();
    let process = world.start();
    for n in 1..=4 {
        world.until(one, Call::Build, n).await;
        process.drop_job(one, 0).unwrap();
        pass(ACT_PAST).await;
    }
    process.stop().await;
    assert_eq!(alarms(capture), Vec::<String>::new());
}

/// Longer than a build has.
const ACT_PAST: Duration = Duration::from_secs(61 * 60);

#[tokio::test(start_paused = true)]
async fn a_built_file_that_differs_is_named_mismatch() {
    let sent = alarms_of(70, 60 * MINUTE, |w| {
        w.set(volume(1), Call::Build, Mode::Differ);
    })
    .await;
    assert_eq!(sent.last().unwrap(), "reason:mismatch");
}

#[tokio::test(start_paused = true)]
async fn an_upload_that_differs_is_named_mismatch() {
    let sent = alarms_of(70, 60 * MINUTE, |w| {
        w.set(volume(1), Call::Upload, Mode::Differ);
    })
    .await;
    assert_eq!(sent.last().unwrap(), "reason:mismatch");
}

#[tokio::test(start_paused = true)]
async fn refused_registers_are_named_points() {
    let sent = alarms_of(70, 60 * MINUTE, |w| {
        w.set(volume(1), Call::Register, Mode::Refuse);
    })
    .await;
    assert_eq!(sent.first().unwrap(), "reason:points");
}

#[tokio::test(start_paused = true)]
async fn a_list_that_points_hold_is_named_points_at_once() {
    let sent = alarms_of(220, MINUTE, |w| {
        w.edit(volume(1), |layer| layer.holds_point = true);
    })
    .await;
    assert_eq!(sent, ["reason:points"]);
}

#[tokio::test(start_paused = true)]
async fn a_list_with_no_proof_is_named_no_digest() {
    let sent = alarms_of(220, MINUTE, |w| {
        w.edit(volume(1), |layer| layer.digest = None);
    })
    .await;
    assert_eq!(sent, ["reason:no_digest"]);
}

#[tokio::test(start_paused = true)]
async fn builds_with_no_answer_drop_jobs_and_are_named_helper() {
    let sent = alarms_of(70, 17 * 60 * MINUTE, |w| {
        w.set(volume(1), Call::Build, Mode::Hang);
    })
    .await;
    assert_eq!(sent.first().unwrap(), "reason:helper");
}

#[tokio::test(start_paused = true)]
async fn an_upload_with_no_answer_is_named_store() {
    let sent = alarms_of(70, 60 * MINUTE, |w| {
        w.set(volume(1), Call::Upload, Mode::Fail);
    })
    .await;
    assert_eq!(sent.first().unwrap(), "reason:store");
}

#[tokio::test(start_paused = true)]
async fn an_offer_that_is_not_taken_is_named_store() {
    let sent = alarms_of(220, 40 * MINUTE, |_| {}).await;
    // Raised by the count alone, then sent again every 15 minutes.
    assert_eq!(sent.last().unwrap(), "reason:store");
    assert!((3..=6).contains(&sent.len()), "{sent:?}");
}

#[tokio::test(start_paused = true)]
async fn another_list_version_is_logged_refused_and_counted_as_one_drop() {
    ensure_scoped_capture_safe();
    let lines = Lines::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(lines.clone())
        .with_ansi(false)
        .finish();
    let _log = tracing::subscriber::set_default(subscriber);
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    world.set(one, Call::Register, Mode::Hang);
    let process = world.start();
    world.until(one, Call::Register, 1).await;
    process.stop().await;
    world.save_list_version(one, 5);
    world.set(one, Call::Register, Mode::Answer);

    // Two refusals are two drops: no alarm yet.
    let capture = capture_counters_guard();
    let process = world.start();
    world.until(one, Call::Register, 3).await;
    assert_eq!(alarms(capture), Vec::<String>::new());
    // The third is the third.
    let capture = capture_counters_guard();
    world.until(one, Call::Register, 4).await;
    pass(MINUTE).await;
    process.stop().await;
    assert_eq!(alarms(capture), ["reason:list_version"]);
    assert!(world.job_text(one).contains("\"list_version\":5,"));
    assert!(world.times(one, Call::Upload).is_empty());

    let log = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
    let line = log
        .lines()
        .find(|line| line.contains("another list version"))
        .unwrap();
    for part in [
        "ERROR".to_owned(),
        format!("volume={one}"),
        "saved=5".to_owned(),
        format!("answered={LIST_VERSION}"),
    ] {
        assert!(line.contains(&part), "{part} is not in {line}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_panic_in_an_act_frees_the_gate_and_is_counted() {
    for call in [Call::Build, Call::Register, Call::Upload] {
        let world = World::new();
        let (bad, good) = (volume(1), volume(2));
        world.serve(bad, 150);
        world.set(bad, call, Mode::Panic);
        world.serve(good, 100);
        let capture = capture_counters_guard();
        let process = world.start();
        pass(5 * MINUTE).await;
        assert!(world.adopt(&process, good), "{call:?}");
        // Each panic costs a try, so jobs are dropped and the alarm counts.
        pass(60 * MINUTE).await;
        let tries = world.times(bad, call).len();
        assert!(tries >= 15, "{call:?}: {tries}");
        assert!(!alarms(capture).is_empty(), "{call:?}");
        // The one task still serves a volume that comes now.
        world.serve(volume(3), 100);
        world.seal(volume(3), 0);
        pass(30 * MINUTE).await;
        assert!(world.adopt(&process, volume(3)), "{call:?}");
        process.stop().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_volume_served_anew_between_two_looks_is_taken_up_again() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    world.set(one, Call::Build, Mode::Hang);
    let process = world.start();
    world.until(one, Call::Build, 1).await;
    world.serve_anew(one);
    pass(MINUTE).await;
    // The old build is given up and the new serving gets its own.
    assert_eq!(world.times(one, Call::Build).len(), 2);
    assert_eq!(world.job(one).1, 1);

    // A stored layer of the old serving is not offered to the new one.
    world.set(one, Call::Build, Mode::Answer);
    pass(2 * ACT_PAST).await;
    let epoch = world.epoch(one);
    assert!(process.driver.ready_merge(one, epoch).unwrap().is_some());
    world.serve_anew(one);
    assert_eq!(process.driver.ready_merge(one, epoch + 1).unwrap(), None);
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_volume_that_always_fails_holds_no_good_one_back() {
    let world = World::new();
    let bad = volume(1);
    world.serve(bad, 150);
    world.set(bad, Call::Build, Mode::Fail);
    let good: Vec<_> = (2..10).map(volume).collect();
    for &one in &good {
        world.serve(one, 100);
    }
    let process = world.start();
    pass(10 * MINUTE).await;
    for &one in &good {
        assert!(world.adopt(&process, one), "{one}");
    }
    let before = world.times(bad, Call::Build).len();
    pass(60 * MINUTE).await;
    assert!(world.times(bad, Call::Build).len() > before);
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_list_at_or_below_64_is_not_asked_without_end() {
    let world = World::new();
    let (short, cut) = (volume(1), volume(2));
    world.serve(short, 64);
    world.serve(cut, 70);
    world.set(cut, Call::Build, Mode::Fail);
    let process = world.start();
    world.until(cut, Call::Build, 1).await;
    world.cut(cut, 64);
    pass(24 * 60 * MINUTE).await;
    let asked = world.times(cut, Call::Build).len();
    assert!(asked <= 5, "{asked}");
    pass(24 * 60 * MINUTE).await;
    assert_eq!(world.times(cut, Call::Build).len(), asked);
    assert!(world.times(short, Call::Build).is_empty());
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_retry_that_falls_due_inside_a_pass_is_still_asked() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    world.set(one, Call::Build, Mode::Fail);
    let process = world.start();
    world.until(one, Call::Build, 1).await;
    pass(Duration::from_secs(1)).await;
    world.jump_in_the_next_pass(one, 2 * MINUTE);
    pass(60 * MINUTE).await;
    assert!(world.times(one, Call::Build).len() > 1);
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn an_alarm_that_falls_due_inside_a_pass_is_still_sent() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, ALARM_LAYERS);
    // No run to merge: only the alarm has a time to wake for.
    world.edit(one, |layer| layer.holds_point = true);
    let process = world.start();
    pass(Duration::from_secs(1)).await;
    let capture = capture_counters_guard();
    world.jump_in_the_next_pass(one, 20 * MINUTE);
    pass(MINUTE).await;
    // The jump ended the sleep above too: give the driver its turn.
    pass(MINUTE).await;
    assert_eq!(alarms(capture), ["reason:points"]);
    process.stop().await;
}

/// A volume served a second time, with a build of that stay in flight.
async fn second_stay(world: &Arc<World>, one: Uuid) -> Process {
    world.serve(one, 70);
    world.set(one, Call::Build, Mode::Hang);
    let process = world.start();
    world.until(one, Call::Build, 1).await;
    world.serve_anew(one);
    world.until(one, Call::Build, 2).await;
    process
}

/// The second stay ends its merge as if nothing was said.
async fn still_merges(world: &World, process: &Process, one: Uuid) {
    world.set(one, Call::Build, Mode::Answer);
    pass(2 * ACT_PAST).await;
    assert!(world.adopt(process, one));
}

fn other_epoch(one: Uuid) -> Result<(), String> {
    Err(format!("OtherEpoch {{ volume: {one}, held: 1, given: 0 }}"))
}

#[tokio::test(start_paused = true)]
async fn a_late_moved_of_an_earlier_stay_is_refused() {
    let world = World::new();
    let one = volume(1);
    let process = second_stay(&world, one).await;
    assert_eq!(process.moved(one, 0), other_epoch(one));
    still_merges(&world, &process, one).await;
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_late_drop_of_an_earlier_stay_is_refused() {
    let world = World::new();
    let one = volume(1);
    let process = second_stay(&world, one).await;
    let merged = world.job(one).0;
    assert_eq!(process.drop_job(one, 0), other_epoch(one));
    assert_eq!(world.job(one).0, merged);
    still_merges(&world, &process, one).await;
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_late_cut_of_an_earlier_stay_is_refused() {
    let world = World::new();
    let one = volume(1);
    let process = second_stay(&world, one).await;
    let merged = world.job(one).0;
    assert_eq!(process.list_cut(one, 0, &world.ids(one)), other_epoch(one));
    assert_eq!(world.job(one).0, merged);
    still_merges(&world, &process, one).await;
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_late_seal_answer_of_an_earlier_stay_is_refused() {
    let world = World::new();
    let one = volume(1);
    let process = second_stay(&world, one).await;
    world.set(one, Call::Build, Mode::Answer);
    pass(2 * ACT_PAST).await;
    let merged = process.offer(one, 1).unwrap();
    assert_eq!(process.refused(one, 0, merged), other_epoch(one));
    assert_eq!(process.not_taken(one, 0, merged), other_epoch(one));
    assert_eq!(process.adopted(one, 0, merged), other_epoch(one));
    assert!(world.adopt(&process, one));
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_moved_told_before_the_look_at_a_new_stay_is_kept() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    world.set(one, Call::Build, Mode::Hang);
    let process = world.start();
    world.until(one, Call::Build, 1).await;
    // The driver has not run since: it still holds the first stay.
    world.serve_anew(one);
    assert_eq!(process.moved(one, 1), Ok(()));
    pass(60 * MINUTE).await;
    assert_eq!(world.times(one, Call::Build).len(), 1);
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_moved_told_before_the_first_look_is_kept() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    // The task of the driver has not run yet.
    let process = world.start();
    assert_eq!(process.moved(one, 0), Ok(()));
    pass(60 * MINUTE).await;
    assert!(world.times(one, Call::Build).is_empty());
    process.stop().await;
}

fn ended(one: Uuid) -> Result<(), String> {
    Err(format!("ServingEnded {{ volume: {one}, given: 0 }}"))
}

/// The first stay has a stored layer that no seal has asked for.
async fn stored(world: &Arc<World>, one: Uuid) -> Process {
    world.serve(one, 70);
    let process = world.start();
    world.until(one, Call::Upload, 1).await;
    pass(MINUTE).await;
    process
}

// In the tests below the driver has not run since the stay ended.

#[tokio::test(start_paused = true)]
async fn an_ended_stay_is_given_no_offer() {
    let world = World::new();
    let one = volume(1);
    let process = stored(&world, one).await;
    world.serve_again_in_place(one);
    let job = world.job_text(one);
    assert_eq!(process.offer(one, 0), None);
    assert_eq!(world.job_text(one), job);
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_seal_answer_of_an_ended_stay_is_refused_at_once() {
    let world = World::new();
    let one = volume(1);
    let process = stored(&world, one).await;
    let merged = process.offer(one, 0).unwrap();
    world.serve_again_in_place(one);
    let job = world.job_text(one);
    assert_eq!(process.refused(one, 0, merged), ended(one));
    assert_eq!(process.not_taken(one, 0, merged), ended(one));
    assert_eq!(process.adopted(one, 0, merged), ended(one));
    assert_eq!(world.job_text(one), job);
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_drop_cut_or_moved_of_an_ended_stay_is_refused_at_once() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    world.set(one, Call::Build, Mode::Hang);
    let process = world.start();
    world.until(one, Call::Build, 1).await;
    world.serve_again_in_place(one);
    let job = world.job_text(one);
    assert_eq!(process.drop_job(one, 0), ended(one));
    assert_eq!(process.list_cut(one, 0, &world.ids(one)), ended(one));
    assert_eq!(process.moved(one, 0), ended(one));
    assert_eq!(world.job_text(one), job);
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn an_answer_that_comes_after_its_stay_ended_is_not_written() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    world.set(one, Call::Register, Mode::EndsTheStay);
    let process = world.start();
    pass(10 * MINUTE).await;
    // The new stay finds the job still built and registers it itself.
    assert_eq!(world.times(one, Call::Register).len(), 2);
    assert!(process.offer(one, 1).is_some());
    process.stop().await;
}

/// Waits for another thread, for 10 seconds at most.
fn wait_for(done: impl Fn() -> bool) {
    for _ in 0..10_000 {
        if done() {
            return;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    panic!("the driver did not get there");
}

// The driver runs on its own thread, so that this one can hold the lock of the
// lists, as a caller does while it ends a serving.
#[test]
fn an_answer_is_not_written_while_the_caller_holds_the_list_lock() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    world.set(one, Call::Register, Mode::Held);
    let stop = Arc::new(Notify::new());
    let driver = std::thread::spawn({
        let (world, stop) = (Arc::clone(&world), Arc::clone(&stop));
        move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            runtime.block_on(async {
                let process = world.start();
                stop.notified().await;
                process.stop().await;
            });
        }
    });
    wait_for(|| !world.times(one, Call::Register).is_empty());
    let job = world.job_path(one);
    let lists = world.hold_lists();
    let before = fs::read_to_string(&job).unwrap();
    let (reached, passes) = (world.reached(), world.passes());

    world.release();
    // The driver asks for the lock, at the latest once it has written.
    wait_for(|| world.reached() > reached);
    let while_held = fs::read_to_string(&job).unwrap();
    lists.end(one);
    drop(lists);
    wait_for(|| world.passes() > passes);
    let after = fs::read_to_string(&job).unwrap();
    stop.notify_one();
    driver.join().unwrap();

    assert_eq!(while_held, before, "written under the caller's lock");
    assert_eq!(after, before, "written after the serving ended");
}

// In the tests below the flag is set and the serving stays in the list.

/// What an ended serving may not change: its calls and its files, the job file
/// among them.
fn traces(world: &World, one: Uuid) -> (Vec<usize>, BTreeMap<String, Vec<u8>>) {
    let calls = [Call::Build, Call::Register, Call::Upload, Call::Clear];
    let made = calls.map(|call| world.times(one, call).len());
    (made.to_vec(), world.files(one))
}

#[tokio::test(start_paused = true)]
async fn an_ended_serving_that_stays_listed_is_driven_no_more() {
    let world = World::new();
    let (one, two) = (volume(1), volume(2));
    world.serve(one, 150);
    world.set(one, Call::Build, Mode::Hang);
    let process = world.start();
    world.until(one, Call::Build, 1).await;
    world.set_ended(one);
    let before = traces(&world, one);
    // Its build is stopped, so another volume gets the place at the gate.
    world.serve(two, 100);
    pass(5 * MINUTE).await;
    assert!(world.adopt(&process, two));
    let passes = world.passes();
    for _ in 0..3 {
        world.seal(one, 1);
        pass(120 * MINUTE).await;
    }
    assert_eq!(traces(&world, one), before);
    assert!(world.passes() - passes <= 10);
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_retry_that_falls_due_on_an_ended_serving_does_nothing() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    world.set(one, Call::Build, Mode::Fail);
    let process = world.start();
    world.until(one, Call::Build, 1).await;
    pass(Duration::from_secs(1)).await;
    // No change is sent: the next look is the retry's.
    world.set_ended(one);
    let before = traces(&world, one);
    let passes = world.passes();
    pass(120 * MINUTE).await;
    assert_eq!(traces(&world, one), before);
    assert_eq!(world.passes() - passes, 1);
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_serving_given_a_flag_that_is_set_is_not_driven() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    world.set(one, Call::Build, Mode::Hang);
    let process = world.start();
    world.until(one, Call::Build, 1).await;
    world.set_ended(one);
    let before = traces(&world, one);
    world.next_epoch_with_the_same_flag(one);
    pass(180 * MINUTE).await;
    assert_eq!(traces(&world, one), before);
    process.stop().await;
}

// The acts run on a runtime that only this test turns, so a stopped act ends
// when the test says so.
#[tokio::test(start_paused = true)]
async fn nothing_starts_for_a_volume_until_its_stopped_act_has_ended() {
    // Leaked: a failed assert must not drop a runtime inside this one.
    let acts: &'static _ = Box::leak(Box::new(
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap(),
    ));
    let turn = || {
        std::thread::scope(|scope| {
            scope.spawn(|| {
                acts.block_on(async {
                    for _ in 0..10 {
                        tokio::task::yield_now().await;
                    }
                });
            });
        });
    };
    let world = World::new();
    let (one, two) = (volume(1), volume(2));
    world.serve(one, 70);
    world.set(one, Call::Register, Mode::Hang);
    let process = world.start_with_acts_on(Some(acts.handle().clone()));
    // The build, then the register that hangs.
    for _ in 0..2 {
        pass(SECOND).await;
        turn();
    }
    assert_eq!(world.times(one, Call::Register).len(), 1);

    world.serve_anew(one);
    world.serve(two, 100);
    pass(SECOND).await;
    // The new serving has no job yet; the other volume has.
    assert!(world.files(one).is_empty());
    assert!(!world.files(two).is_empty());
    assert_eq!(process.driver.stuck(one), None);

    pass(CALL_LIMIT).await;
    assert_eq!(process.driver.stuck(one), Some(Reason::OldAct));
    assert!(world.files(one).is_empty());

    for _ in 0..2 {
        turn();
        pass(SECOND).await;
    }
    turn();
    assert_eq!(world.dropped(one, Call::Register).len(), 1);
    assert_eq!(world.times(one, Call::Build).len(), 2);
    assert_eq!(process.driver.stuck(one), None);
    process.stop().await;
}

const SECOND: Duration = Duration::from_secs(1);
const TWO_HOURS: Duration = Duration::from_secs(7200);

// The act must end at the move, long before its own limit of 1 minute or 1
// hour would end it.
#[tokio::test(start_paused = true)]
async fn a_move_ends_the_running_act_at_once() {
    for by_record in [true, false] {
        for call in [Call::Build, Call::Register, Call::Upload] {
            let world = World::new();
            let one = volume(1);
            world.serve(one, 220);
            world.set(one, call, Mode::Hang);
            let process = world.start();
            world.until(one, call, 1).await;
            let files = world.files(one);
            assert!(world.dropped(one, call).is_empty());

            if by_record {
                world.mark_moved(one);
            } else {
                process.moved(one, 0).unwrap();
            }
            sleep(5 * SECOND).await;
            let ended = world.dropped(one, call).len();
            assert_eq!(ended, 1, "{call:?}, told by the record: {by_record}");

            sleep(TWO_HOURS).await;
            assert_eq!(world.times(one, call).len(), 1, "{call:?}");
            assert_eq!(world.files(one), files, "{call:?}");
            process.stop().await;
        }
    }
}

// The step failed before the move and would work after it.
#[tokio::test(start_paused = true)]
async fn a_move_in_the_record_ends_the_retries() {
    for call in [Call::Build, Call::Register, Call::Upload] {
        let world = World::new();
        let one = volume(1);
        world.serve(one, 220);
        world.set(one, call, Mode::Fail);
        let process = world.start();
        world.until(one, call, 1).await;
        sleep(SECOND).await;
        let files = world.files(one);
        let uploads = world.times(one, Call::Upload).len();

        world.mark_moved(one);
        world.set(one, call, Mode::Answer);
        sleep(TWO_HOURS).await;
        assert_eq!(world.times(one, call).len(), 1, "{call:?}");
        assert_eq!(world.times(one, Call::Upload).len(), uploads, "{call:?}");
        assert_eq!(world.files(one), files, "{call:?}");
        assert_eq!(process.offer(one, 0), None, "{call:?}");
        process.stop().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_move_in_the_record_takes_the_offer_back() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 220);
    let process = world.start();
    world.until(one, Call::Upload, 1).await;
    sleep(SECOND).await;
    assert!(process.offer(one, 0).is_some());
    let files = world.files(one);

    world.mark_moved(one);
    sleep(5 * SECOND).await;
    assert_eq!(process.offer(one, 0), None);
    assert_eq!(world.files(one), files);
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_second_run_goes_on_where_the_first_was_dropped() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 100);
    world.set(one, Call::Build, Mode::Hang);
    let process = world.start();
    world.until(one, Call::Build, 1).await;
    let driver = Arc::clone(&process.driver);
    process.stop().await;

    world.set(one, Call::Build, Mode::Answer);
    let again = Arc::clone(&driver);
    let task = tokio::spawn(async move { again.run().await });
    sleep(600 * SECOND).await;
    assert_eq!(world.times(one, Call::Build).len(), 2);
    assert!(driver.ready_merge(one, 0).unwrap().is_some());
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_clear_that_fails_is_asked_again_later_and_later() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 100);
    world.set(one, Call::Register, Mode::Fail);
    world.set(one, Call::Clear, Mode::Fail);
    let process = world.start();
    sleep(TWO_HOURS).await;
    let times = world.times(one, Call::Clear);
    let gaps: Vec<u64> = times
        .windows(2)
        .map(|pair| (pair[1] - pair[0]).as_secs())
        .collect();
    assert!(gaps.len() > 3, "{gaps:?}");
    assert!(gaps.is_sorted(), "{gaps:?}");
    assert!(gaps[0] >= 60, "{gaps:?}");
    assert!((900..=901).contains(gaps.last().unwrap()), "{gaps:?}");
    assert_eq!(world.times(one, Call::Build).len(), 1);

    world.set(one, Call::Register, Mode::Answer);
    world.set(one, Call::Clear, Mode::Answer);
    sleep(TWO_HOURS).await;
    assert!(process.offer(one, 0).is_some());
    process.stop().await;
}

/// Its first build leaves a directory in the place of the job file, so no
/// write of the job goes through.
struct Breaks {
    world: Arc<World>,
    done: AtomicBool,
}

impl Helper for Breaks {
    async fn build(&self, request: &BuildRequest) -> BuildOutcome {
        let outcome = self.world.build(request).await;
        if !self.done.swap(true, Ordering::Relaxed) {
            let path = request.directory.join(JOB_FILE);
            fs::remove_file(&path).unwrap();
            fs::create_dir(&path).unwrap();
            fs::write(path.join("x"), b"x").unwrap();
        }
        outcome
    }
}

// The write fails first at the commit of the build, then at each decide.
#[tokio::test(start_paused = true)]
async fn a_job_file_that_takes_no_write_is_tried_again() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 100);
    let helper = Breaks {
        world: Arc::clone(&world),
        done: AtomicBool::new(false),
    };
    let driver = Arc::new(Driver::new(
        Arc::clone(&world),
        Arc::new(helper),
        Arc::clone(&world),
        Arc::clone(&world),
        world.clone(),
        HelperGate::new(NonZeroUsize::MIN),
        Config::default(),
    ));
    let running = Arc::clone(&driver);
    let task = tokio::spawn(async move { running.run().await });
    sleep(600 * SECOND).await;
    assert_eq!(world.times(one, Call::Build).len(), 1);
    assert!(world.times(one, Call::Register).is_empty());

    let mut directory = None;
    world.with_served(one, &mut |served| {
        directory = Some(served.directory.to_owned());
    });
    fs::remove_dir_all(directory.unwrap().join(JOB_FILE)).unwrap();
    sleep(600 * SECOND).await;
    assert_eq!(world.times(one, Call::Build).len(), 2);
    assert!(driver.ready_merge(one, 0).unwrap().is_some());
    task.abort();
}

#[tokio::test(start_paused = true)]
async fn a_drop_of_a_moved_volume_is_refused_and_changes_no_file() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 100);
    world.set(one, Call::Build, Mode::Hang);
    let process = world.start();
    world.until(one, Call::Build, 1).await;
    let files = world.files(one);

    process.moved(one, 0).unwrap();
    assert!(matches!(
        process.driver.drop_job(one, 0),
        Err(Error::Merge(pplx_space_disk_merge::Error::DropAfterMove))
    ));
    sleep(TWO_HOURS).await;
    assert_eq!(world.files(one), files);
    assert!(world.times(one, Call::Clear).is_empty());
    process.stop().await;
}

#[tokio::test(start_paused = true)]
async fn after_a_move_each_seal_answer_and_cut_is_answered_as_the_merge_says() {
    let world = World::new();
    let one = volume(1);
    let process = stored(&world, one).await;
    let offer = process.driver.ready_merge(one, 0).unwrap().unwrap();
    let merged = offer.merged;
    let other = world
        .ids(one)
        .into_iter()
        .find(|id| !offer.run.contains(id))
        .unwrap();
    let files = world.files(one);
    process.moved(one, 0).unwrap();

    let refused = |error: &str| Err(format!("Merge({error})"));
    assert_eq!(process.refused(one, 0, merged), refused("DropAfterMove"));
    assert_eq!(
        process.not_taken(one, 0, merged),
        refused("NotTakenAfterMove")
    );
    assert_eq!(process.drop_job(one, 0), refused("DropAfterMove"));
    assert_eq!(
        process.list_cut(one, 0, &offer.run),
        refused("DropAfterMove")
    );
    assert_eq!(process.list_cut(one, 0, &[other]), Ok(()));
    assert_eq!(process.adopted(one, 0, merged), Ok(()));
    assert_eq!(process.adopted(one, 0, merged), Ok(()));
    sleep(TWO_HOURS).await;
    assert_eq!(world.files(one), files);
    assert!(world.times(one, Call::Clear).is_empty());
    process.stop().await;
}
