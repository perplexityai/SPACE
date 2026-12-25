use std::io;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use pplx_space_disk_merge::MAX_LAYERS;
use pplx_space_metrics_emit::test_capture::{CounterCaptureGuard, capture_counters_guard};
use pplx_space_observability::test_capture::ensure_scoped_capture_safe;
use tracing_subscriber::fmt::MakeWriter;

use crate::stand_in::{Call, LIST_VERSION, Mode, World, volume};
use crate::{ALARM_LAYERS, ALARM_METRIC};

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
    process.driver.not_taken(one, offer.merged).unwrap();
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
async fn a_drop_that_the_caller_asked_for_is_not_counted() {
    let world = World::new();
    let one = volume(1);
    world.serve(one, 70);
    world.set(one, Call::Build, Mode::Hang);
    let capture = capture_counters_guard();
    let process = world.start();
    for n in 1..=4 {
        world.until(one, Call::Build, n).await;
        process.driver.drop_job(one).unwrap();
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
    assert!(world.job_text(one).contains("\"list_version\":5}"));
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
