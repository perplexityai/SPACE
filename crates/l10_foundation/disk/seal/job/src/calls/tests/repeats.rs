//! Calls given again, and calls given late: no name comes back and no newer
//! point is lost.

use std::path::Path;

use super::removal_at;
use crate::file::{self, Loaded, TEMPORARY_NAME};
use crate::queue::Entry;
use crate::test_support::{
    NOW, fill_with_names, id, inode, input, job_dir, layer, name, order, point_at, sandbox,
    set_rows_in, take_synced,
};
use crate::{
    Act, Durability, Error, InputError, JobDir, LayerId, MAX_POINTS, Report, Step, UnsentPoint,
    VolumeInput, acknowledge_dropped, decide, drop_points, left, list_cut, note, unsent,
};

fn outcome(result: Result<Report, Error>) -> &'static str {
    match result {
        Ok(_) => "ok",
        Err(Error::Input(InputError::PointRemoved { .. })) => "owed",
        Err(Error::Input(InputError::PointNotKnown { .. })) => "not known",
        Err(Error::Input(InputError::PointChanged { .. })) => "changed",
        Err(Error::Input(InputError::PointNotNewest { .. })) => "not newest",
        Err(Error::Full) => "full",
        Err(Error::Io(_)) => "io",
        Err(other) => panic!("unexpected {other:?}"),
    }
}

fn give(
    dir: &JobDir,
    input: &VolumeInput<'_>,
    at: u64,
    text: &str,
    layer: Option<u128>,
) -> &'static str {
    let new = point_at(at, text, layer.map(id));
    outcome(note(dir, input, Some(new), NOW))
}

fn remove(dir: &JobDir, input: &VolumeInput<'_>, at: u64, text: &str) -> &'static str {
    outcome(drop_points(dir, input, &[removal_at(at, 1, text)], NOW))
}

/// The waiting names with their orders, then the owed removals with theirs.
fn owing(dir: &JobDir, input: &VolumeInput<'_>) -> (Vec<String>, Vec<String>) {
    let answer = unsent(dir, input, NOW).unwrap();
    let points = answer.points.iter();
    let drops = answer.drops.iter();
    (
        points.map(|p| format!("{}/{}", p.name, p.order)).collect(),
        drops.map(|d| format!("{}/{}", d.name, d.order)).collect(),
    )
}

/// Takes the names and removals out of the file, as answers to their acts will.
fn answered(dir: &JobDir, input: &VolumeInput<'_>) {
    let loaded = file::load(dir, input.volume, input.bind_counter).unwrap();
    let Loaded::Job(mut job) = loaded else {
        panic!("no job");
    };
    job.queue
        .retain(|entry| matches!(entry, Entry::Layer(_) | Entry::Dropped(_)));
    file::store(dir, input.volume, input.bind_counter, job).unwrap();
}

#[derive(Debug, Clone, Copy)]
enum Given {
    Note(u64, Option<u128>),
    Remove(u64),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum How {
    Once,
    Reopened,
    /// The answer is lost, and the first repeat cannot write.
    Repeated,
    OtherThread,
}

impl Given {
    fn run(self, dir: &JobDir, input: &VolumeInput<'_>) -> &'static str {
        match self {
            Self::Note(at, layer) => give(dir, input, at, "k", layer),
            Self::Remove(at) => remove(dir, input, at, "k"),
        }
    }

    fn run_as(self, how: How, path: &Path, input: &VolumeInput<'_>) -> &'static str {
        let open = || JobDir::open(path, Durability::Ephemeral).unwrap();
        match how {
            How::Once | How::Reopened => self.run(&open(), input),
            How::OtherThread => {
                std::thread::scope(|scope| scope.spawn(|| self.run(&open(), input)).join().unwrap())
            }
            How::Repeated => {
                let first = self.run(&open(), input);
                let blocked = path.join(TEMPORARY_NAME);
                std::fs::create_dir(&blocked).unwrap();
                assert_eq!(self.run(&open(), input), first, "{self:?}");
                std::fs::remove_dir(&blocked).unwrap();
                assert_eq!(self.run(&open(), input), first, "{self:?}");
                first
            }
        }
    }
}

#[test]
fn a_repeat_never_brings_a_name_back_or_takes_a_newer_one() {
    use Given::{Note, Remove};
    type Row = (
        &'static str,
        &'static [u128],
        &'static [(Given, &'static str)],
    );
    let rows: [Row; 5] = [
        (
            "removed, no layer",
            &[],
            &[
                (Note(1, None), "ok"),
                (Remove(1), "ok"),
                (Note(1, None), "owed"),
            ],
        ),
        (
            "removed, own layer",
            &[1],
            &[
                (Note(1, Some(1)), "ok"),
                (Remove(1), "ok"),
                (Note(1, Some(1)), "owed"),
            ],
        ),
        (
            "old note after a newer one",
            &[],
            &[
                (Note(1, Some(40)), "ok"),
                (Remove(1), "ok"),
                (Note(2, Some(41)), "ok"),
                (Note(1, Some(40)), "owed"),
            ],
        ),
        (
            "old removal after a newer name, no layer",
            &[],
            &[
                (Note(1, None), "ok"),
                (Remove(1), "ok"),
                (Note(2, None), "ok"),
                (Remove(1), "ok"),
            ],
        ),
        (
            "old removal after a newer name, other layers",
            &[],
            &[
                (Note(1, Some(40)), "ok"),
                (Remove(1), "ok"),
                (Note(2, Some(41)), "ok"),
                (Remove(1), "ok"),
            ],
        ),
    ];
    for how in [How::Once, How::Reopened, How::Repeated, How::OtherThread] {
        for (row, listed, given) in rows {
            let (temporary, dir) = job_dir();
            let layers: Vec<_> = listed.iter().copied().map(layer).collect();
            let input = input(&layers);
            for &(call, expected) in given {
                let got = call.run_as(how, temporary.path(), &input);
                assert_eq!(got, expected, "{row}, {how:?}, {call:?}");
            }
            let newer = given.iter().any(|(call, _)| matches!(call, Note(2, _)));
            let points: &[&str] = if newer { &["k/2"] } else { &[] };
            let (waiting, drops) = owing(&dir, &input);
            assert_eq!(waiting, points, "{row}, {how:?}");
            assert_eq!(drops, ["k/1"], "{row}, {how:?}");
            if listed.is_empty() {
                let step = decide(&dir, &input, NOW).unwrap().step;
                let first =
                    matches!(step, Step::Act(Act::DropPoint { order: at, .. }) if at == order(1));
                assert!(first, "{row}, {how:?}: {step:?}");
            }
        }
    }
}

#[test]
fn a_dropped_name_given_again_stays_dropped() {
    for cut in [false, true] {
        let (temporary, dir) = job_dir();
        let one = [layer(1)];
        let none = input(&[]);
        let before = if cut { none } else { input(&one) };
        let number = if cut { 40 } else { 1 };
        assert_eq!(give(&dir, &before, 1, "k", Some(number)), "ok");
        if cut {
            list_cut(&dir, &none, &[id(number)], NOW).unwrap();
        } else {
            note(&dir, &none, None, NOW).unwrap();
        }
        let record = [UnsentPoint {
            sandbox: sandbox(1),
            name: name("k"),
            order: order(1),
            layer: Some(id(number)),
        }];
        let reopened = JobDir::open(temporary.path(), Durability::Ephemeral).unwrap();
        let written = inode(&temporary);
        let again = give(&reopened, &none, 1, "k", Some(number));
        assert_eq!(again, "owed", "cut: {cut}");
        assert_eq!(inode(&temporary), written, "cut: {cut}");
        let report = unsent(&dir, &none, NOW).unwrap().report;
        assert_eq!(report.dropped_points, record, "cut: {cut}");
        assert_eq!(owing(&dir, &none).0, [] as [String; 0], "cut: {cut}");
        // Only the same four values are the record.
        assert_eq!(give(&dir, &none, 1, "k", Some(41)), "not known");
        assert_eq!(give(&dir, &none, 1, "k", None), "not known");
        // Once acknowledged, the name stays out and no second record comes.
        acknowledge_dropped(&dir, &none, &record, NOW).unwrap();
        assert_eq!(give(&reopened, &none, 1, "k", Some(number)), "not known");
        list_cut(&dir, &none, &[id(number)], NOW).unwrap();
        let report = acknowledge_dropped(&dir, &none, &record, NOW).unwrap();
        assert_eq!(report.dropped_points, [], "cut: {cut}");
    }
}

#[test]
fn a_repeated_cut_takes_out_a_name_given_for_the_cut_layer() {
    let (_temporary, dir) = job_dir();
    let one = [layer(1)];
    note(&dir, &input(&one), None, NOW).unwrap();
    let none = input(&[]);
    list_cut(&dir, &none, &[id(1)], NOW).unwrap();
    // The crate cannot tell that the layer was cut, so it takes the name.
    assert_eq!(give(&dir, &none, 1, "k", Some(1)), "ok");
    assert_eq!(owing(&dir, &none).0, ["k/1"]);
    let report = list_cut(&dir, &none, &[id(1)], NOW).unwrap();
    let taken = [UnsentPoint {
        sandbox: sandbox(1),
        name: name("k"),
        order: order(1),
        layer: Some(id(1)),
    }];
    assert_eq!(report.dropped_points, taken);
    assert_eq!(owing(&dir, &none).0, [] as [String; 0]);
}

#[test]
fn an_older_list_undoes_a_newer_one() {
    let (_temporary, dir) = job_dir();
    let two = [layer(1), layer(2)];
    let one = [layer(1)];
    assert_eq!(give(&dir, &input(&two), 1, "k", Some(2)), "ok");
    // A call that only reads reports the loss and leaves the file as it was.
    let read = unsent(&dir, &input(&one), NOW).unwrap().report;
    assert_eq!(read.dropped_layers, [id(2)]);
    assert_eq!(owing(&dir, &input(&two)).0, ["k/1"]);
    let report = note(&dir, &input(&one), None, NOW).unwrap();
    assert_eq!(report.dropped_layers, [id(2)]);
    let lost = [UnsentPoint {
        sandbox: sandbox(1),
        name: name("k"),
        order: order(1),
        layer: Some(id(2)),
    }];
    assert_eq!(report.dropped_points, lost);
    // The newer list again: the layer is new to the file and the name is gone.
    let again = left(&dir, &input(&two), NOW + 10).unwrap();
    assert_eq!(again.layers[1].since_ms, NOW + 10);
    assert_eq!(owing(&dir, &input(&two)).0, [] as [String; 0]);

    // The other way round: a list from before a cut brings the layer back.
    let (_temporary, dir) = job_dir();
    assert_eq!(give(&dir, &input(&two), 1, "k", Some(2)), "ok");
    list_cut(&dir, &input(&one), &[id(2)], NOW).unwrap();
    set_rows_in(&dir, &input(&one), &[id(1)]);
    answered(&dir, &input(&one));
    let asked = decide(&dir, &input(&two), NOW).unwrap();
    assert!(
        matches!(asked.step, Step::Act(Act::Commit { layer, .. }) if layer == id(2)),
        "{:?}",
        asked.step
    );
    assert_eq!(asked.report.dropped_points, lost);
    assert_eq!(owing(&dir, &input(&two)).0, [] as [String; 0]);
    // The current list takes it out again.
    let report = note(&dir, &input(&one), None, NOW).unwrap();
    assert_eq!(report.dropped_layers, [id(2)]);
    assert_eq!(report.dropped_points, lost);
}

#[test]
fn a_name_dropped_by_the_call_that_repeats_it_refuses_the_whole_call() {
    let (temporary, dir) = job_dir();
    let one = [layer(1)];
    assert_eq!(give(&dir, &input(&one), 1, "k", Some(1)), "ok");
    let written = inode(&temporary);
    // Layer 1 has left and layer 2 is new.
    let two = [layer(2)];
    assert_eq!(give(&dir, &input(&two), 1, "k", Some(1)), "owed");
    assert_eq!(inode(&temporary), written);
    let report = note(&dir, &input(&two), None, NOW).unwrap();
    assert_eq!(report.dropped_points.len(), 1);
    assert_eq!(report.dropped_layers, [id(1)]);
    let answer = unsent(&dir, &input(&two), NOW).unwrap();
    assert_eq!(answer.points, []);
    assert_eq!(answer.layers.len(), 1);
}

#[test]
fn a_name_noted_before_its_layer_was_listed_goes_with_the_layer() {
    let (_temporary, dir) = job_dir();
    let none = input(&[]);
    assert_eq!(give(&dir, &none, 1, "k", Some(1)), "ok");
    let one = [layer(1)];
    note(&dir, &input(&one), None, NOW).unwrap();
    let report = note(&dir, &none, None, NOW).unwrap();
    assert_eq!(report.dropped_points.len(), 1);
    assert_eq!(owing(&dir, &none).0, [] as [String; 0]);
}

#[test]
fn a_truly_new_point_and_a_new_removal_still_work() {
    let (_temporary, dir) = job_dir();
    let none = input(&[]);
    // Two names at two layers, and the first given again: both wait once.
    assert_eq!(give(&dir, &none, 1, "k", Some(40)), "ok");
    assert_eq!(give(&dir, &none, 2, "k", Some(41)), "ok");
    assert_eq!(give(&dir, &none, 1, "k", Some(40)), "ok");
    assert_eq!(owing(&dir, &none).0, ["k/1", "k/2"]);
    // A removal of the older one leaves the newer one, and the act says so.
    remove(&dir, &none, 1, "k");
    assert_eq!(owing(&dir, &none), (vec!["k/2".into()], vec!["k/1".into()]));
    // A removal of the newer one covers both, and an older removal after it
    // writes nothing and does not lower the order.
    remove(&dir, &none, 2, "k");
    assert_eq!(owing(&dir, &none), (vec![], vec!["k/2".into()]));
    let mut other = point_at(3, "k", None);
    other.sandbox = sandbox(2);
    note(&dir, &none, Some(other), NOW).unwrap();
    assert_eq!(give(&dir, &none, 4, "m", None), "ok");
    remove(&dir, &none, 1, "k");
    assert_eq!(
        owing(&dir, &none),
        (vec!["k/3".into(), "m/4".into()], vec!["k/2".into()])
    );
}

#[test]
fn a_removal_is_owed_whatever_the_highest_order_is() {
    let (_temporary, dir) = job_dir();
    let none = input(&[]);
    assert_eq!(give(&dir, &none, 1, "k", None), "ok");
    assert_eq!(give(&dir, &none, 5, "j", None), "ok");
    answered(&dir, &none);
    remove(&dir, &none, 5, "j");
    remove(&dir, &none, 1, "k");
    assert_eq!(owing(&dir, &none).1, ["j/5", "k/1"]);
    remove(&dir, &none, 3, "k");
    assert_eq!(owing(&dir, &none).1, ["j/5", "k/3"]);
    // A newer name stays under an older removal.
    assert_eq!(give(&dir, &none, 10, "n", None), "ok");
    remove(&dir, &none, 9, "n");
    assert_eq!(owing(&dir, &none).0, ["n/10"]);
    // Every older point of the name goes with a newer removal.
    assert_eq!(give(&dir, &none, 11, "p", Some(40)), "ok");
    assert_eq!(give(&dir, &none, 12, "p", Some(41)), "ok");
    remove(&dir, &none, 12, "p");
    assert_eq!(owing(&dir, &none).0, ["n/10"]);
}

#[test]
fn a_removal_of_a_name_never_noted_refuses_its_late_note() {
    let (_temporary, dir) = job_dir();
    let none = input(&[]);
    remove(&dir, &none, 1, "k");
    assert_eq!(give(&dir, &none, 1, "k", None), "owed");
    // One call with two removals takes the higher of the two orders.
    let both = [removal_at(5, 1, "j"), removal_at(3, 1, "h")];
    drop_points(&dir, &none, &both, NOW).unwrap();
    assert_eq!(give(&dir, &none, 4, "m", None), "not known");
    assert_eq!(give(&dir, &none, 5, "m", None), "not known");
    assert_eq!(give(&dir, &none, 6, "m", None), "ok");
}

#[test]
fn a_waiting_name_stays_waiting_under_a_higher_order() {
    let (_temporary, dir) = job_dir();
    let none = input(&[]);
    assert_eq!(give(&dir, &none, 4, "l", None), "ok");
    assert_eq!(give(&dir, &none, 5, "j", None), "ok");
    remove(&dir, &none, 5, "j");
    assert_eq!(give(&dir, &none, 4, "l", None), "ok");
    assert_eq!(owing(&dir, &none).0, ["l/4"]);
}

#[test]
fn the_two_limits_of_one_number() {
    let (_temporary, dir) = job_dir();
    let none = input(&[]);
    assert_eq!(give(&dir, &none, 1, "k", None), "ok");
    remove(&dir, &none, 1, "k");
    answered(&dir, &none);
    // The point left the file, so its note is not known.
    assert_eq!(give(&dir, &none, 1, "k", None), "not known");
    assert_eq!(give(&dir, &none, 2, "k", None), "ok");
    // The removal left the file, so it is queued again, with its own order.
    remove(&dir, &none, 1, "k");
    assert_eq!(owing(&dir, &none), (vec!["k/2".into()], vec!["k/1".into()]));
}

#[test]
fn rounds_of_note_and_removal_never_fill_the_queue() {
    let (temporary, dir) = job_dir();
    let none = input(&[]);
    for round in 1..=2000 {
        assert_eq!(give(&dir, &none, round, "k", None), "ok");
        assert_eq!(remove(&dir, &none, round, "k"), "ok");
    }
    assert_eq!(owing(&dir, &none), (vec![], vec!["k/2000".into()]));
    let size = std::fs::metadata(temporary.path().join(file::FILE_NAME))
        .unwrap()
        .len();
    assert!(size < 512, "{size}");
}

#[test]
fn a_call_that_is_refused_or_cannot_write_takes_no_order() {
    let (temporary, dir) = job_dir();
    let one = [layer(1)];
    let two = [layer(1), layer(2)];
    assert_eq!(give(&dir, &input(&one), 1, "n", Some(1)), "ok");
    assert_eq!(give(&dir, &input(&two), 9, "n", Some(1)), "changed");
    assert_eq!(give(&dir, &input(&two), 9, "m", Some(1)), "not newest");
    assert_eq!(give(&dir, &input(&two), 5, "m", Some(2)), "ok");
    let blocked = temporary.path().join(TEMPORARY_NAME);
    std::fs::create_dir(&blocked).unwrap();
    assert_eq!(give(&dir, &input(&two), 9, "l", None), "io");
    assert_eq!(remove(&dir, &input(&two), 9, "l"), "io");
    std::fs::remove_dir(&blocked).unwrap();
    assert_eq!(give(&dir, &input(&two), 6, "l", None), "ok");
}

#[test]
fn a_full_queue_takes_no_order() {
    let (_temporary, dir) = job_dir();
    let none = input(&[]);
    fill_with_names(&dir, &none, MAX_POINTS - 1);
    assert_eq!(give(&dir, &none, 2, "one", None), "ok");
    assert_eq!(give(&dir, &none, 9, "l", None), "full");
    assert_eq!(remove(&dir, &none, 9, "l"), "full");
    // Room is made with a removal of an old point.
    assert_eq!(remove(&dir, &none, 1, "p0"), "ok");
    assert_eq!(remove(&dir, &none, 2, "one"), "ok");
    answered(&dir, &none);
    assert_eq!(give(&dir, &none, 5, "l", None), "ok");
}

/// A write that lands before its directory sync fails has taken the order.
#[cfg(target_os = "linux")]
#[test]
fn a_note_repeated_after_a_failed_directory_sync_waits_once() {
    use std::os::unix::fs::OpenOptionsExt as _;

    const O_PATH: i32 = 0o10_000_000;
    let temporary = tempfile::tempdir().unwrap();
    let mut dir = JobDir::open(temporary.path(), Durability::Durable).unwrap();
    let working = std::mem::replace(
        &mut dir.directory,
        std::fs::File::options()
            .read(true)
            .custom_flags(O_PATH)
            .open(temporary.path())
            .unwrap(),
    );
    let none = input(&[]);
    assert_eq!(give(&dir, &none, 9, "l", None), "io");
    dir.directory = working;
    assert_eq!(give(&dir, &none, 9, "l", None), "ok");
    assert_eq!(owing(&dir, &none).0, ["l/9"]);
    assert_eq!(give(&dir, &none, 9, "m", None), "not known");
    take_synced();
}

#[test]
fn the_highest_order_is_kept_in_the_file_and_lost_with_it() {
    let (temporary, dir) = job_dir();
    let none = input(&[]);
    assert_eq!(give(&dir, &none, 5, "k", None), "ok");
    answered(&dir, &none);
    let reopened = JobDir::open(temporary.path(), Durability::Ephemeral).unwrap();
    assert_eq!(give(&reopened, &none, 4, "m", None), "not known");
    let rebound = VolumeInput {
        bind_counter: none.bind_counter + 1,
        ..none
    };
    assert_eq!(give(&dir, &rebound, 4, "m", None), "ok");
    std::fs::write(temporary.path().join(file::FILE_NAME), "not a file of ours").unwrap();
    assert_eq!(give(&dir, &rebound, 1, "m", None), "ok");
    std::fs::remove_file(temporary.path().join(file::FILE_NAME)).unwrap();
    assert_eq!(give(&dir, &rebound, 0, "m", None), "ok");
}

#[test]
fn the_lowest_and_the_highest_number_are_orders() {
    let (_temporary, dir) = job_dir();
    let none = input(&[]);
    assert_eq!(give(&dir, &none, 0, "k", None), "ok");
    assert_eq!(give(&dir, &none, 0, "k", None), "ok");
    assert_eq!(give(&dir, &none, 0, "m", None), "not known");
    assert_eq!(give(&dir, &none, u64::MAX, "j", None), "ok");
    assert_eq!(give(&dir, &none, u64::MAX, "j", None), "ok");
    assert_eq!(give(&dir, &none, u64::MAX, "m", None), "not known");
    let waiting = owing(&dir, &none).0;
    assert_eq!(waiting, ["k/0".into(), format!("j/{}", u64::MAX)]);
}

/// A call that answers `Ok` without adding its name still keeps its layers, and
/// one that is refused leaves them to the next call.
#[test]
fn the_layers_of_a_repeated_call_are_kept() {
    let (temporary, dir) = job_dir();
    let none = input(&[]);
    let one = [layer(1)];
    let listed: [LayerId; 1] = [id(1)];
    assert_eq!(give(&dir, &none, 1, "k", None), "ok");
    assert_eq!(give(&dir, &none, 2, "j", None), "ok");
    remove(&dir, &none, 2, "j");
    let written = inode(&temporary);
    assert_eq!(give(&dir, &input(&one), 2, "j", None), "owed");
    assert_eq!(inode(&temporary), written);
    assert_eq!(give(&dir, &input(&one), 1, "k", None), "ok");
    assert_ne!(inode(&temporary), written);
    let kept = left(&dir, &input(&one), NOW + 1).unwrap().layers;
    assert_eq!(kept.iter().map(|l| l.id).collect::<Vec<_>>(), listed);
    assert_eq!(kept[0].since_ms, NOW);
}

#[test]
fn a_removal_of_a_lower_order_never_lowers_the_highest_one() {
    let (_temporary, dir) = job_dir();
    let none = input(&[]);
    assert_eq!(give(&dir, &none, 9, "k", None), "ok");
    assert_eq!(give(&dir, &none, 10, "m", None), "ok");
    answered(&dir, &none);
    assert_eq!(remove(&dir, &none, 9, "k"), "ok");
    assert_eq!(give(&dir, &none, 10, "j", None), "not known");
    assert_eq!(owing(&dir, &none).0, [] as [String; 0]);
}
