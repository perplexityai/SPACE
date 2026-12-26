use crate::file::{FILE_NAME, TEMPORARY_NAME};
use crate::test_support::{
    NOW, fill_with_names, id, inode, input, job_dir, layer, name, order, point, point_at, sandbox,
    set_rows_in, take_synced,
};
use crate::{
    Act, Durability, Error, InputError, JobDir, LeftLayer, MAX_POINTS, NewPoint, PointName,
    PointOrder, Report, SandboxId, Step, UnsentDrop, UnsentPoint, VolumeInput, acknowledge_dropped,
    decide, drop_points, left, list_cut, note, unsent,
};

#[test]
fn the_name_of_a_new_seal_is_a_point_of_its_own() {
    let (_temporary, dir) = job_dir();
    let layers = [layer(1)];
    let input = input(&layers);
    note(&dir, &input, Some(point("seal", Some(id(1)))), NOW).unwrap();
    let answer = unsent(&dir, &input, NOW).unwrap();
    assert_eq!(answer.layers[0].size, 4097);
    assert_eq!(
        answer.points,
        [UnsentPoint {
            sandbox: sandbox(1),
            name: name("seal"),
            order: order(1),
            layer: Some(id(1)),
        }]
    );
}

#[test]
fn a_name_must_point_at_the_newest_of_the_listed_layers() {
    let (temporary, dir) = job_dir();
    let layers = [layer(1), layer(2)];
    let input = input(&layers);
    let result = note(&dir, &input, Some(point("old", Some(id(1)))), NOW);
    assert!(matches!(
        result,
        Err(Error::Input(InputError::PointNotNewest { layer })) if layer == id(1)
    ));
    assert!(!temporary.path().join(crate::file::FILE_NAME).exists());
    note(&dir, &input, Some(point("newest", Some(id(2)))), NOW).unwrap();
    note(
        &dir,
        &input,
        Some(point_at(2, "elsewhere", Some(id(40)))),
        NOW,
    )
    .unwrap();
    note(&dir, &input, Some(point_at(3, "bare", None)), NOW).unwrap();
    assert_eq!(unsent(&dir, &input, NOW).unwrap().points.len(), 3);
}

#[test]
fn names_for_a_layer_elsewhere_or_for_no_layer_are_queued() {
    let (_temporary, dir) = job_dir();
    let input = input(&[]);
    note(&dir, &input, Some(point("elsewhere", Some(id(40)))), NOW).unwrap();
    note(&dir, &input, Some(point_at(2, "bare", None)), NOW).unwrap();
    assert_eq!(unsent(&dir, &input, NOW).unwrap().points.len(), 2);
}

#[test]
fn the_same_name_twice_is_queued_once() {
    let (temporary, dir) = job_dir();
    let input = input(&[]);
    note(&dir, &input, Some(point("once", None)), NOW).unwrap();
    let written = inode(&temporary);
    note(&dir, &input, Some(point("once", None)), NOW).unwrap();
    assert_eq!(unsent(&dir, &input, NOW).unwrap().points.len(), 1);
    assert_eq!(inode(&temporary), written);
}

#[test]
fn a_full_queue_is_an_error_and_nothing_is_written() {
    let (temporary, dir) = job_dir();
    let empty = input(&[]);
    fill_with_names(&dir, &empty, MAX_POINTS);
    let written = inode(&temporary);
    let layers = [layer(1)];
    let result = note(&dir, &input(&layers), Some(point("one more", None)), NOW);
    assert!(matches!(result, Err(Error::Full)));
    assert_eq!(inode(&temporary), written);
}

#[test]
fn a_call_with_nothing_new_writes_nothing() {
    let (temporary, dir) = job_dir();
    let layers = [layer(1)];
    let input = input(&layers);
    note(&dir, &input, None, NOW).unwrap();
    let written = inode(&temporary);
    note(&dir, &input, None, NOW).unwrap();
    assert_eq!(inode(&temporary), written);
    decide(&dir, &input, 0).unwrap();
    assert_eq!(inode(&temporary), written);
    list_cut(&dir, &input, &[id(40)], NOW).unwrap();
    assert_eq!(inode(&temporary), written);
}

#[test]
fn decide_writes_what_sync_changed() {
    let (temporary, dir) = job_dir();
    let layers = [layer(1)];
    let answer = decide(&dir, &input(&layers), 0).unwrap();
    assert!(matches!(answer.step, Step::Act(Act::Commit { .. })));
    assert!(temporary.path().join(crate::file::FILE_NAME).exists());
}

#[test]
fn unsent_and_left_read_without_writing_and_can_repeat() {
    let (temporary, dir) = job_dir();
    let layers = [layer(2), layer(1)];
    let input = input(&layers);
    let first = unsent(&dir, &input, NOW).unwrap();
    assert_eq!(unsent(&dir, &input, NOW).unwrap(), first);
    let owed = left(&dir, &input, NOW).unwrap();
    assert_eq!(left(&dir, &input, NOW).unwrap(), owed);
    assert_eq!(
        owed.layers.iter().map(|l| l.id).collect::<Vec<_>>(),
        [id(2), id(1)]
    );
    assert!(!temporary.path().join(crate::file::FILE_NAME).exists());
}

#[test]
fn list_cut_removes_layers_and_every_name_for_them_and_can_repeat() {
    let (temporary, dir) = job_dir();
    let both = [layer(1), layer(2)];
    // Queued before layer 1 is in the input, so the name is not its own.
    note(&dir, &input(&[]), Some(point("early", Some(id(1)))), NOW).unwrap();
    note(
        &dir,
        &input(&[layer(1)]),
        Some(point_at(2, "own", Some(id(1)))),
        NOW,
    )
    .unwrap();
    note(&dir, &input(&both), None, NOW).unwrap();
    let after = [layer(2)];
    let report = list_cut(&dir, &input(&after), &[id(1)], NOW).unwrap();
    assert_eq!(report.dropped_layers, [id(1)]);
    let taken = |text, at| UnsentPoint {
        sandbox: sandbox(1),
        name: name(text),
        order: order(at),
        layer: Some(id(1)),
    };
    assert_eq!(report.dropped_points, [taken("early", 1), taken("own", 2)]);
    let written = inode(&temporary);
    list_cut(&dir, &input(&after), &[id(1)], NOW).unwrap();
    assert_eq!(inode(&temporary), written);
    assert!(unsent(&dir, &input(&after), NOW).unwrap().points.is_empty());
    let owed = left(&dir, &input(&after), NOW).unwrap();
    assert_eq!(
        owed.layers.iter().map(|l| l.id).collect::<Vec<_>>(),
        [id(2)]
    );
}

#[test]
fn since_ms_is_the_first_sight_and_survives_reloads() {
    let (temporary, dir) = job_dir();
    let one = [layer(1)];
    note(&dir, &input(&one), None, NOW).unwrap();
    let two = [layer(1), layer(2)];
    decide(&dir, &input(&two), NOW + 10).unwrap();
    set_rows_in(&dir, &input(&two), &[id(1)]);
    let reopened = JobDir::open(temporary.path(), Durability::Ephemeral).unwrap();
    let owed = left(&reopened, &input(&two), NOW + 30).unwrap();
    assert_eq!(
        owed.layers,
        [
            LeftLayer {
                id: id(1),
                row_in: true,
                since_ms: NOW
            },
            LeftLayer {
                id: id(2),
                row_in: false,
                since_ms: NOW + 10
            },
        ]
    );
    assert_eq!(owed.oldest_since_ms(), Some(NOW));
}

#[test]
fn a_read_stamps_an_unseen_layer_with_the_time_of_the_call() {
    let (_temporary, dir) = job_dir();
    let layers = [layer(1)];
    let first = left(&dir, &input(&layers), NOW).unwrap();
    assert_eq!(first.oldest_since_ms(), Some(NOW));
    let later = left(&dir, &input(&layers), NOW + 40).unwrap();
    assert_eq!(later.oldest_since_ms(), Some(NOW + 40));
    assert_eq!(
        left(&dir, &input(&[]), NOW).unwrap().oldest_since_ms(),
        None
    );
}

#[test]
fn a_lost_file_restarts_since_ms_at_the_next_write() {
    let (temporary, dir) = job_dir();
    let layers = [layer(1)];
    note(&dir, &input(&layers), None, NOW).unwrap();
    std::fs::remove_file(temporary.path().join(crate::file::FILE_NAME)).unwrap();
    note(&dir, &input(&layers), None, NOW + 50).unwrap();
    let owed = left(&dir, &input(&layers), NOW + 60).unwrap();
    assert_eq!(owed.oldest_since_ms(), Some(NOW + 50));
}

#[test]
fn list_cut_refuses_a_layer_that_is_still_listed_and_writes_nothing() {
    let (temporary, dir) = job_dir();
    note(&dir, &input(&[layer(1), layer(2)]), None, NOW).unwrap();
    let written = inode(&temporary);
    // A new layer gives the call something it would otherwise write.
    let three = [layer(1), layer(2), layer(3)];
    let result = list_cut(&dir, &input(&three), &[id(40), id(2)], NOW);
    assert!(matches!(
        result,
        Err(Error::Input(InputError::StillListed { layer })) if layer == id(2)
    ));
    assert_eq!(inode(&temporary), written);
}

#[test]
fn a_waiting_name_given_again_after_a_newer_layer_is_accepted() {
    let (temporary, dir) = job_dir();
    let one = [layer(1)];
    note(&dir, &input(&one), Some(point("seal", Some(id(1)))), NOW).unwrap();
    let two = [layer(1), layer(2)];
    note(&dir, &input(&two), None, NOW).unwrap();
    let written = inode(&temporary);
    note(&dir, &input(&two), Some(point("seal", Some(id(1)))), NOW).unwrap();
    assert_eq!(inode(&temporary), written);
    assert_eq!(unsent(&dir, &input(&two), NOW).unwrap().points.len(), 1);
}

fn removal(number: u128, text: &str) -> (SandboxId, PointName, PointOrder) {
    removal_at(1, number, text)
}

fn removal_at(at: u64, number: u128, text: &str) -> (SandboxId, PointName, PointOrder) {
    (sandbox(number), name(text), order(at))
}

fn owed(number: u128, text: &str) -> UnsentDrop {
    owed_at(1, number, text)
}

fn owed_at(at: u64, number: u128, text: &str) -> UnsentDrop {
    UnsentDrop {
        order: order(at),
        sandbox: sandbox(number),
        name: name(text),
    }
}

#[test]
fn a_waiting_name_is_dropped_and_never_sent() {
    let (_temporary, dir) = job_dir();
    let layers = [layer(1)];
    let input = input(&layers);
    note(&dir, &input, Some(point("gone", Some(id(1)))), NOW).unwrap();
    note(&dir, &input, Some(point_at(2, "gone", None)), NOW).unwrap();
    note(&dir, &input, Some(point_at(3, "kept", None)), NOW).unwrap();
    drop_points(&dir, &input, &[removal_at(2, 1, "gone")], NOW).unwrap();
    let answer = unsent(&dir, &input, NOW).unwrap();
    assert_eq!(
        answer.points,
        [UnsentPoint {
            sandbox: sandbox(1),
            name: name("kept"),
            order: order(3),
            layer: None,
        }]
    );
    assert_eq!(answer.drops, [owed_at(2, 1, "gone")]);
}

#[test]
fn a_name_never_noted_still_queues_a_removal() {
    let (_temporary, dir) = job_dir();
    let input = input(&[]);
    drop_points(&dir, &input, &[removal(1, "unknown")], NOW).unwrap();
    assert_eq!(
        decide(&dir, &input, NOW).unwrap().step,
        Step::Act(Act::DropPoint {
            volume: input.volume,
            node_counter: 7,
            list_version: 11,
            sandbox: sandbox(1),
            name: name("unknown"),
            order: order(1),
        })
    );
}

#[test]
fn removals_are_listed_once_for_each_sandbox_and_name_in_queue_order() {
    let (temporary, dir) = job_dir();
    let input = input(&[]);
    let pairs = [removal(2, "n"), removal(1, "n"), removal(2, "n")];
    drop_points(&dir, &input, &pairs, NOW).unwrap();
    let written = inode(&temporary);
    drop_points(&dir, &input, &pairs, NOW).unwrap();
    // Checked after each call: a second write could get the first inode back.
    assert_eq!(inode(&temporary), written);
    drop_points(&dir, &input, &[], NOW).unwrap();
    assert_eq!(inode(&temporary), written);
    let answer = unsent(&dir, &input, NOW).unwrap();
    assert_eq!(answer.drops, [owed(2, "n"), owed(1, "n")]);
}

#[test]
fn a_drop_with_no_names_takes_in_the_layers() {
    let (_temporary, dir) = job_dir();
    let layers = [layer(1)];
    drop_points(&dir, &input(&layers), &[], NOW).unwrap();
    let owed = left(&dir, &input(&layers), NOW + 5).unwrap();
    assert_eq!(owed.oldest_since_ms(), Some(NOW));
}

#[test]
fn removals_outlive_a_lost_layer_and_a_cut_of_the_list() {
    let (_temporary, dir) = job_dir();
    let both = [layer(1), layer(2)];
    // Layer 40 is never listed, so only the cut takes this name out.
    note(&dir, &input(&[]), Some(point("early", Some(id(40)))), NOW).unwrap();
    drop_points(&dir, &input(&both), &[removal(1, "n")], NOW).unwrap();
    let one = [layer(2)];
    note(&dir, &input(&one), None, NOW).unwrap();
    let waiting = unsent(&dir, &input(&one), NOW).unwrap();
    assert_eq!(waiting.points.len(), 1);
    assert_eq!(waiting.drops.len(), 1);
    let report = list_cut(&dir, &input(&one), &[id(1), id(40)], NOW).unwrap();
    assert_eq!(report.dropped_points.len(), 1);
    let answer = unsent(&dir, &input(&one), NOW).unwrap();
    assert!(answer.points.is_empty());
    assert_eq!(answer.drops, [owed(1, "n")]);
}

fn filled_with_names(dir: &JobDir) {
    fill_with_names(dir, &input(&[]), MAX_POINTS);
}

#[test]
fn a_removal_over_the_entry_limit_writes_nothing() {
    let (temporary, dir) = job_dir();
    filled_with_names(&dir);
    let written = inode(&temporary);
    // The new layer would be written if the call were not refused as a whole.
    let layers = [layer(1)];
    let result = drop_points(&dir, &input(&layers), &[removal(1, "new")], NOW);
    assert!(matches!(result, Err(Error::Full)));
    assert_eq!(inode(&temporary), written);
}

#[test]
fn dropping_a_waiting_name_works_on_a_full_queue() {
    let (_temporary, dir) = job_dir();
    filled_with_names(&dir);
    drop_points(&dir, &input(&[]), &[removal(1, "p7")], NOW).unwrap();
    let answer = unsent(&dir, &input(&[]), NOW).unwrap();
    assert_eq!(answer.points.len(), MAX_POINTS - 1);
    assert_eq!(answer.drops.len(), 1);
}

#[test]
fn one_removal_too_many_refuses_every_name_of_the_call() {
    let (temporary, dir) = job_dir();
    filled_with_names(&dir);
    let written = inode(&temporary);
    // The first pair fits, because it takes a waiting name out.
    let pairs = [removal(1, "p7"), removal(1, "new")];
    let result = drop_points(&dir, &input(&[]), &pairs, NOW);
    assert!(matches!(result, Err(Error::Full)));
    assert_eq!(inode(&temporary), written);
    assert!(unsent(&dir, &input(&[]), NOW).unwrap().drops.is_empty());
}

#[test]
fn removals_over_the_byte_budget_write_nothing() {
    let (temporary, dir) = job_dir();
    // Control characters take six bytes each once written.
    let long = |number: usize| removal(1, &format!("{}{number:05}", "\u{1}".repeat(250)));
    let first: Vec<_> = (0..200).map(long).collect();
    drop_points(&dir, &input(&[]), &first, NOW).unwrap();
    let written = inode(&temporary);
    let second: Vec<_> = (200..400).map(long).collect();
    let result = drop_points(&dir, &input(&[]), &second, NOW);
    assert!(matches!(result, Err(Error::Full)));
    assert_eq!(inode(&temporary), written);
}

#[test]
fn the_same_name_with_another_order_is_refused_and_nothing_is_written() {
    let (temporary, dir) = job_dir();
    let one = [layer(1)];
    note(&dir, &input(&one), Some(point("n", Some(id(1)))), NOW).unwrap();
    let written = inode(&temporary);
    // A newer layer is there, which would otherwise be written.
    let two = [layer(1), layer(2)];
    let mut changed = point("n", Some(id(1)));
    changed.order = order(2);
    let result = note(&dir, &input(&two), Some(changed), NOW);
    assert!(matches!(
        result,
        Err(Error::Input(InputError::PointChanged { name: refused })) if refused == name("n")
    ));
    assert_eq!(inode(&temporary), written);
}

#[test]
fn the_same_name_of_another_sandbox_is_queued_and_outlives_the_drop_of_the_first() {
    let (_temporary, dir) = job_dir();
    let input = input(&[]);
    note(&dir, &input, Some(point("n", None)), NOW).unwrap();
    let mut other = point("n", None);
    other.sandbox = sandbox(2);
    other.order = order(2);
    note(&dir, &input, Some(other), NOW).unwrap();
    assert_eq!(unsent(&dir, &input, NOW).unwrap().points.len(), 2);
    drop_points(&dir, &input, &[removal_at(3, 1, "n")], NOW).unwrap();
    let kept = unsent(&dir, &input, NOW).unwrap().points;
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].sandbox, sandbox(2));
}

#[test]
fn the_sandbox_and_order_of_a_name_arrive_unchanged() {
    let (_temporary, dir) = job_dir();
    let input = input(&[]);
    let new = NewPoint {
        sandbox: sandbox(9),
        name: name("n"),
        order: order(u64::MAX),
        layer: Some(id(40)),
    };
    note(&dir, &input, Some(new), NOW).unwrap();
    assert_eq!(
        unsent(&dir, &input, NOW).unwrap().points,
        [UnsentPoint {
            sandbox: sandbox(9),
            name: name("n"),
            order: order(u64::MAX),
            layer: Some(id(40)),
        }]
    );
    assert_eq!(
        decide(&dir, &input, NOW).unwrap().step,
        Step::Act(Act::Point {
            volume: input.volume,
            node_counter: 7,
            list_version: 11,
            layer: Some(id(40)),
            sandbox: sandbox(9),
            name: name("n"),
            order: order(u64::MAX),
        })
    );
}

#[test]
fn names_that_go_with_their_layer_are_reported_whole_and_in_queue_order() {
    let (_temporary, dir) = job_dir();
    let one = [layer(1)];
    let went = [(3, "b", 10), (2, "a", 20)];
    for (number, text, at) in went {
        let new = NewPoint {
            sandbox: sandbox(number),
            name: name(text),
            order: order(at),
            layer: Some(id(1)),
        };
        note(&dir, &input(&one), Some(new), NOW).unwrap();
    }
    let report = note(&dir, &input(&[]), None, NOW).unwrap();
    let expected = went.map(|(number, text, at)| UnsentPoint {
        sandbox: sandbox(number),
        name: name(text),
        order: order(at),
        layer: Some(id(1)),
    });
    assert_eq!(report.dropped_points, expected);
}

/// A call finds the file of a higher bind counter, with a waiting
/// name and a removal in it: it is refused and the file is not touched.
fn is_refused_over_a_newer_file<T: std::fmt::Debug>(
    call: impl FnOnce(&JobDir, &VolumeInput<'_>) -> Result<T, Error>,
) {
    let (temporary, dir) = job_dir();
    let newer = VolumeInput {
        bind_counter: 4,
        ..input(&[])
    };
    note(&dir, &newer, Some(point("waiting", None)), NOW).unwrap();
    drop_points(&dir, &newer, &[removal(1, "removed")], NOW).unwrap();
    let path = temporary.path().join(FILE_NAME);
    let written = (std::fs::read(&path).unwrap(), inode(&temporary));
    // A call that went on would have this layer to write.
    let layers = [layer(1)];
    let result = call(&dir, &input(&layers));
    assert!(
        matches!(
            result,
            Err(Error::Input(InputError::NewerBindCounter { found: 4 }))
        ),
        "{result:?}"
    );
    assert_eq!((std::fs::read(&path).unwrap(), inode(&temporary)), written);
}

#[test]
fn note_leaves_the_file_of_a_higher_bind_counter() {
    is_refused_over_a_newer_file(|dir, input| note(dir, input, Some(point("n", None)), NOW));
}

#[test]
fn drop_points_leaves_the_file_of_a_higher_bind_counter() {
    is_refused_over_a_newer_file(|dir, input| drop_points(dir, input, &[removal(1, "n")], NOW));
}

#[test]
fn decide_leaves_the_file_of_a_higher_bind_counter() {
    is_refused_over_a_newer_file(|dir, input| decide(dir, input, NOW));
}

#[test]
fn list_cut_leaves_the_file_of_a_higher_bind_counter() {
    is_refused_over_a_newer_file(|dir, input| list_cut(dir, input, &[id(40)], NOW));
}

#[test]
fn unsent_refuses_the_file_of_a_higher_bind_counter() {
    is_refused_over_a_newer_file(|dir, input| unsent(dir, input, NOW));
}

#[test]
fn left_refuses_the_file_of_a_higher_bind_counter() {
    is_refused_over_a_newer_file(|dir, input| left(dir, input, NOW));
}

#[test]
fn list_cut_names_a_name_whose_layer_was_never_listed() {
    let (_temporary, dir) = job_dir();
    note(&dir, &input(&[]), Some(point("early", Some(id(40)))), NOW).unwrap();
    let report = list_cut(&dir, &input(&[]), &[id(40)], NOW).unwrap();
    assert_eq!(report.dropped_layers, []);
    assert_eq!(
        report.dropped_points,
        [UnsentPoint {
            sandbox: sandbox(1),
            name: name("early"),
            order: order(1),
            layer: Some(id(40)),
        }]
    );
    assert_eq!(unsent(&dir, &input(&[]), NOW).unwrap().points, []);
}

#[test]
fn a_layer_file_may_not_take_the_progress_file_s_name_or_its_temporary_s() {
    let spellings = [
        FILE_NAME.to_owned(),
        TEMPORARY_NAME.to_owned(),
        FILE_NAME.to_ascii_uppercase(),
        TEMPORARY_NAME.to_ascii_uppercase(),
        "Seal-Job".to_owned(),
        ".Seal-Job.Tmp".to_owned(),
    ];
    for taken in spellings {
        let (temporary, dir) = job_dir();
        let mut odd = layer(1);
        odd.file_name = taken.clone();
        let layers = [odd];
        let input = input(&layers);
        for (call, run) in CALLS {
            let error = run(&dir, &input).err();
            assert!(
                matches!(
                    error,
                    Some(Error::Input(InputError::FileName { layer })) if layer == id(1)
                ),
                "{taken} {call}: {error:?}"
            );
        }
        assert_eq!(std::fs::read_dir(temporary.path()).unwrap().count(), 0);
    }
}

#[test]
fn a_cut_takes_out_a_name_of_a_layer_that_was_never_listed() {
    let (_temporary, dir) = job_dir();
    let input = input(&[]);
    let new = point("elsewhere", Some(id(40)));
    note(&dir, &input, Some(new), NOW).unwrap();
    // The layers did not change, so the name alone makes this call write.
    list_cut(&dir, &input, &[id(40)], NOW).unwrap();
    assert!(unsent(&dir, &input, NOW).unwrap().points.is_empty());
    assert_eq!(decide(&dir, &input, NOW).unwrap().step, Step::Nothing);
}

#[test]
fn a_name_given_again_for_a_newer_layer_waits_beside_the_first() {
    let (_temporary, dir) = job_dir();
    let one = [layer(1)];
    let first = point("latest", Some(id(1)));
    note(&dir, &input(&one), Some(first), NOW).unwrap();
    let two = [layer(1), layer(2)];
    let second = point_at(2, "latest", Some(id(2)));
    note(&dir, &input(&two), Some(second), NOW).unwrap();
    let answer = unsent(&dir, &input(&two), NOW).unwrap();
    let layers: Vec<_> = answer.points.iter().map(|p| p.layer).collect();
    assert_eq!(layers, [Some(id(1)), Some(id(2))]);
}

#[test]
fn a_newer_name_given_after_a_removal_is_taken_out_by_its_own_drop() {
    let (_temporary, dir) = job_dir();
    let input = input(&[]);
    drop_points(&dir, &input, &[removal(1, "n")], NOW).unwrap();
    note(&dir, &input, Some(point_at(2, "n", None)), NOW).unwrap();
    // The removal already waits, and now covers the newer point too.
    drop_points(&dir, &input, &[removal_at(2, 1, "n")], NOW).unwrap();
    let answer = unsent(&dir, &input, NOW).unwrap();
    assert!(answer.points.is_empty());
    assert_eq!(answer.drops, [owed_at(2, 1, "n")]);
}

#[test]
fn unsent_lists_the_rows_oldest_first() {
    let (_temporary, dir) = job_dir();
    let layers = [layer(2), layer(1)];
    let answer = unsent(&dir, &input(&layers), NOW).unwrap();
    let ids: Vec<_> = answer.layers.iter().map(|l| l.id).collect();
    assert_eq!(ids, [id(2), id(1)]);
}

/// A descriptor opened with this flag can name files but cannot be synced, so
/// a write through it fails if, and only if, the directory is synced.
#[cfg(target_os = "linux")]
#[test]
fn a_durable_write_syncs_the_directory_and_an_ephemeral_one_does_not() {
    use std::os::unix::fs::OpenOptionsExt as _;

    const O_PATH: i32 = 0o10_000_000;
    let synced = |durability| {
        let temporary = tempfile::tempdir().unwrap();
        let mut dir = JobDir::open(temporary.path(), durability).unwrap();
        dir.directory = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(O_PATH)
            .open(temporary.path())
            .unwrap();
        match note(&dir, &input(&[layer(1)]), None, NOW) {
            Ok(_) => false,
            Err(Error::Io(_)) => true,
            Err(other) => panic!("{other}"),
        }
    };
    assert!(synced(Durability::Durable));
    assert!(!synced(Durability::Ephemeral));
}

#[test]
fn a_write_that_fails_is_an_error_of_every_call_that_writes() {
    let (temporary, dir) = job_dir();
    // A directory in the place of the temporary file cannot be unlinked.
    let blocked = temporary.path().join(crate::file::TEMPORARY_NAME);
    std::fs::create_dir(blocked).unwrap();
    let layers = [layer(1)];
    let input = input(&layers);
    let failed = note(&dir, &input, None, NOW).unwrap_err();
    assert!(matches!(failed, Error::Io(_)), "note");
    let failed = drop_points(&dir, &input, &[], NOW).unwrap_err();
    assert!(matches!(failed, Error::Io(_)), "drop_points");
    let failed = decide(&dir, &input, NOW).unwrap_err();
    assert!(matches!(failed, Error::Io(_)), "decide");
    let failed = list_cut(&dir, &input, &[], NOW).unwrap_err();
    assert!(matches!(failed, Error::Io(_)), "list_cut");
    let failed = acknowledge_dropped(&dir, &input, &[], NOW).unwrap_err();
    assert!(matches!(failed, Error::Io(_)), "acknowledge_dropped");
}

#[test]
fn list_cut_reports_every_name_it_forgets() {
    let (_temporary, dir) = job_dir();
    // Queued before layer 1 is in the input, so the name is not its own.
    note(&dir, &input(&[]), Some(point("early", Some(id(1)))), NOW).unwrap();
    let one = [layer(1)];
    note(&dir, &input(&one), None, NOW).unwrap();
    let report = list_cut(&dir, &input(&[]), &[id(1)], NOW).unwrap();
    assert_eq!(report.dropped_layers, [id(1)]);
    let layers: Vec<_> = report.dropped_points.iter().map(|p| p.layer).collect();
    assert_eq!(layers, [Some(id(1))]);
}

/// The bytes of the progress file.
fn bytes(temporary: &tempfile::TempDir) -> Vec<u8> {
    std::fs::read(temporary.path().join(FILE_NAME)).unwrap()
}

/// What a write of the progress file changes besides its bytes.
fn stat(temporary: &tempfile::TempDir) -> (u64, u64, i64, i64, i64, i64) {
    use std::os::unix::fs::MetadataExt as _;

    let found = std::fs::metadata(temporary.path().join(FILE_NAME)).unwrap();
    (
        found.ino(),
        found.size(),
        found.mtime(),
        found.mtime_nsec(),
        found.ctime(),
        found.ctime_nsec(),
    )
}

#[test]
fn a_caller_with_a_lower_bind_counter_does_not_replace_the_file() {
    let (temporary, dir) = job_dir();
    let layers = [layer(1)];
    let older = input(&layers);
    let newer = VolumeInput {
        bind_counter: 5,
        ..older
    };
    drop_points(&dir, &newer, &[removal(1, "n")], NOW).unwrap();
    note(&dir, &newer, Some(point_at(2, "m", None)), NOW).unwrap();
    let before = stat(&temporary);
    let kept = bytes(&temporary);
    // Whatever the older caller is answered, it must not write.
    let _answer = decide(&dir, &older, NOW);
    let _answer = note(&dir, &older, Some(point_at(3, "late", None)), NOW);
    let _answer = drop_points(&dir, &older, &[removal(1, "late")], NOW);
    let _answer = list_cut(&dir, &older, &[id(40)], NOW);
    assert_eq!(stat(&temporary), before);
    assert_eq!(bytes(&temporary), kept);
    let owed = unsent(&dir, &newer, NOW).unwrap();
    assert_eq!(owed.drops.len(), 1);
    assert_eq!(owed.points.len(), 1);
}

#[test]
fn every_call_of_a_caller_with_a_lower_bind_counter_is_refused_by_name_and_writes_nothing() {
    let (temporary, dir) = job_dir();
    let layers = [layer(1)];
    let older = VolumeInput {
        bind_counter: 3,
        ..input(&layers)
    };
    let newer = VolumeInput {
        bind_counter: 5,
        ..older
    };
    drop_points(&dir, &newer, &[removal(1, "n")], NOW).unwrap();
    note(&dir, &newer, Some(point_at(2, "m", None)), NOW).unwrap();
    let kept = bytes(&temporary);
    // Each of these names another thing than a lower bind counter.
    let named_today = |error: &Error| {
        matches!(
            error,
            Error::Io(_)
                | Error::Full
                | Error::Input(
                    InputError::DuplicateLayer { .. }
                        | InputError::TooManyLayers { .. }
                        | InputError::OtherHome { .. }
                        | InputError::FileName { .. }
                        | InputError::Order
                        | InputError::StillListed { .. }
                        | InputError::PointChanged { .. }
                        | InputError::PointNotNewest { .. }
                        | InputError::PointRemoved { .. }
                        | InputError::PointNotKnown { .. }
                )
        )
    };
    // The six calls of `refusals`, in its order, one at a time.
    let calls = [
        "note",
        "drop_points",
        "decide",
        "unsent",
        "left",
        "list_cut",
    ];
    let mut wrong = Vec::new();
    let mut names = Vec::new();
    for (number, call) in calls.into_iter().enumerate() {
        // Every call meets the newer file, also after an earlier call replaced it.
        if bytes(&temporary) != kept {
            std::fs::write(temporary.path().join(FILE_NAME), &kept).unwrap();
        }
        let before = stat(&temporary);
        let refusal = match number {
            0 => note(&dir, &older, None, NOW).err(),
            1 => drop_points(&dir, &older, &[removal(1, "x")], NOW).err(),
            2 => decide(&dir, &older, NOW).err(),
            3 => unsent(&dir, &older, NOW).err(),
            4 => left(&dir, &older, NOW).err(),
            _ => list_cut(&dir, &older, &[id(40)], NOW).err(),
        };
        match refusal {
            None => wrong.push(format!("{call} answers")),
            Some(error) if named_today(&error) => {
                wrong.push(format!("{call} is refused as {error:?}"));
            }
            Some(error) => names.push(format!("{error:?}")),
        }
        if stat(&temporary) != before || bytes(&temporary) != kept {
            wrong.push(format!("{call} wrote the file"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    // One name for all six.
    assert!(
        names.iter().all(|text| Some(text) == names.first()),
        "{names:#?}"
    );
    // The newer caller still has what it is owed.
    let owed = unsent(&dir, &newer, NOW).unwrap();
    assert_eq!(owed.drops.len(), 1);
    assert_eq!(owed.points.len(), 1);
}

/// Each call, over the layer of the input.
type Call = fn(&JobDir, &VolumeInput<'_>) -> Result<(), Error>;

const CALLS: [(&str, Call); 7] = [
    ("note", |dir, input| note(dir, input, None, NOW).map(drop)),
    ("drop_points", |dir, input| {
        drop_points(dir, input, &[], NOW).map(drop)
    }),
    ("decide", |dir, input| decide(dir, input, NOW).map(drop)),
    ("unsent", |dir, input| unsent(dir, input, NOW).map(drop)),
    ("left", |dir, input| left(dir, input, NOW).map(drop)),
    ("list_cut", |dir, input| {
        list_cut(dir, input, &[], NOW).map(drop)
    }),
    ("acknowledge_dropped", |dir, input| {
        acknowledge_dropped(dir, input, &[], NOW).map(drop)
    }),
];

/// The first write lands the file and then fails to sync the directory. A
/// repeat finds nothing to write and must still not answer `Ok` before that
/// sync has worked. The `O_PATH` handle cannot be synced, as in
/// `a_durable_write_syncs_the_directory_and_an_ephemeral_one_does_not`.
#[cfg(target_os = "linux")]
#[test]
fn a_repeat_after_a_failed_directory_sync_syncs_before_it_answers() {
    use std::os::unix::fs::OpenOptionsExt as _;

    const O_PATH: i32 = 0o10_000_000;
    for (call, repeat) in CALLS {
        let temporary = tempfile::tempdir().unwrap();
        let mut dir = JobDir::open(temporary.path(), Durability::Durable).unwrap();
        let unsyncable = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(O_PATH)
            .open(temporary.path())
            .unwrap();
        let good = std::mem::replace(&mut dir.directory, unsyncable);
        let layers = [layer(1)];
        let input = input(&layers);
        let first = note(&dir, &input, None, NOW);
        assert!(matches!(first, Err(Error::Io(_))), "{call}");
        assert!(temporary.path().join(FILE_NAME).exists(), "{call}");
        assert!(matches!(repeat(&dir, &input), Err(Error::Io(_))), "{call}");
        dir.directory = good;
        repeat(&dir, &input).unwrap();
    }
}

#[test]
fn a_durable_call_that_writes_nothing_syncs_the_file_and_the_directory() {
    use std::os::unix::fs::MetadataExt as _;

    let layers = [layer(1)];
    let input = input(&layers);
    for (call, repeat) in CALLS {
        let temporary = tempfile::tempdir().unwrap();
        let dir = JobDir::open(temporary.path(), Durability::Durable).unwrap();
        take_synced();
        repeat(&dir, &self::input(&[])).unwrap();
        // With no file there is nothing to sync.
        assert_eq!(take_synced(), [] as [u64; 0], "{call}");
        note(&dir, &input, None, NOW).unwrap();
        take_synced();
        let written = inode(&temporary);
        repeat(&dir, &input).unwrap();
        assert_eq!(inode(&temporary), written, "{call}");
        let directory = std::fs::metadata(temporary.path()).unwrap().ino();
        assert_eq!(take_synced(), [written, directory], "{call}");
        let ephemeral = JobDir::open(temporary.path(), Durability::Ephemeral).unwrap();
        repeat(&ephemeral, &input).unwrap();
        assert_eq!(take_synced(), [] as [u64; 0], "{call}");
    }
}

fn forgotten(text: &str, layer: u128) -> UnsentPoint {
    UnsentPoint {
        sandbox: sandbox(1),
        name: name(text),
        order: order(if text == "own" { 2 } else { 1 }),
        layer: Some(id(layer)),
    }
}

/// Queues "early" for layer 1 before it is listed, and "own" once it is.
fn two_names_for_layer_1(dir: &JobDir) {
    note(dir, &input(&[]), Some(point("early", Some(id(1)))), NOW).unwrap();
    let one = [layer(1)];
    note(
        dir,
        &input(&one),
        Some(point_at(2, "own", Some(id(1)))),
        NOW,
    )
    .unwrap();
}

/// What every call that reports says is dropped.
fn reports(dir: &JobDir, input: &VolumeInput<'_>) -> [Report; 6] {
    [
        note(dir, input, None, NOW).unwrap(),
        drop_points(dir, input, &[], NOW).unwrap(),
        decide(dir, input, NOW).unwrap().report,
        unsent(dir, input, NOW).unwrap().report,
        left(dir, input, NOW).unwrap().report,
        list_cut(dir, input, &[], NOW).unwrap(),
    ]
}

#[test]
fn a_name_lost_with_its_layer_is_reported_until_acknowledged() {
    let (_temporary, dir) = job_dir();
    two_names_for_layer_1(&dir);
    note(&dir, &input(&[]), None, NOW).unwrap();
    for report in reports(&dir, &input(&[])) {
        assert_eq!(
            report.dropped_points,
            [forgotten("early", 1), forgotten("own", 1)]
        );
    }
}

#[test]
fn a_cut_name_is_reported_until_acknowledged_and_never_sent() {
    let (_temporary, dir) = job_dir();
    two_names_for_layer_1(&dir);
    let none = input(&[]);
    list_cut(&dir, &none, &[id(1)], NOW).unwrap();
    let both = [forgotten("early", 1), forgotten("own", 1)];
    for report in reports(&dir, &none) {
        assert_eq!(report.dropped_points, both);
    }
    assert!(unsent(&dir, &none, NOW).unwrap().points.is_empty());
    assert_eq!(decide(&dir, &none, NOW).unwrap().step, Step::Nothing);
}

#[test]
fn an_acknowledged_name_is_gone_and_acknowledging_it_again_writes_nothing() {
    let (temporary, dir) = job_dir();
    two_names_for_layer_1(&dir);
    let none = input(&[]);
    list_cut(&dir, &none, &[id(1)], NOW).unwrap();
    let seen = [forgotten("own", 1)];
    let report = acknowledge_dropped(&dir, &none, &seen, NOW).unwrap();
    assert_eq!(report.dropped_points, [forgotten("early", 1)]);
    let written = inode(&temporary);
    let again = acknowledge_dropped(&dir, &none, &seen, NOW).unwrap();
    assert_eq!(again, report);
    assert_eq!(inode(&temporary), written);
}

#[test]
fn an_acknowledgement_takes_only_the_record_it_names_in_full() {
    let (_temporary, dir) = job_dir();
    two_names_for_layer_1(&dir);
    let none = input(&[]);
    list_cut(&dir, &none, &[id(1)], NOW).unwrap();
    let other = |change: fn(&mut UnsentPoint)| {
        let mut point = forgotten("own", 1);
        change(&mut point);
        point
    };
    let near = [
        other(|point| point.sandbox = sandbox(2)),
        other(|point| point.name = name("other")),
        other(|point| point.order = order(3)),
        other(|point| point.layer = None),
    ];
    let report = acknowledge_dropped(&dir, &none, &near, NOW).unwrap();
    assert_eq!(report.dropped_points.len(), 2);
}

#[test]
fn dropped_names_take_room_until_acknowledged() {
    let (_temporary, dir) = job_dir();
    fill_with_names(&dir, &input(&[]), MAX_POINTS - 1);
    note(&dir, &input(&[]), Some(point("cut", Some(id(1)))), NOW).unwrap();
    let report = list_cut(&dir, &input(&[]), &[id(1)], NOW).unwrap();
    let more = || Some(point_at(2, "more", None));
    let refused = note(&dir, &input(&[]), more(), NOW);
    assert!(matches!(refused, Err(Error::Full)));
    acknowledge_dropped(&dir, &input(&[]), &report.dropped_points, NOW).unwrap();
    note(&dir, &input(&[]), more(), NOW).unwrap();
}

#[test]
fn a_directory_path_that_names_something_else_is_refused() {
    let layers = [layer(1)];
    let input = input(&layers);
    for (call, repeat) in CALLS {
        for replaced in [true, false] {
            let parent = tempfile::tempdir().unwrap();
            let path = parent.path().join("volume");
            std::fs::create_dir(&path).unwrap();
            let dir = JobDir::open(&path, Durability::Ephemeral).unwrap();
            note(&dir, &input, None, NOW).unwrap();
            let moved = parent.path().join("moved");
            std::fs::rename(&path, &moved).unwrap();
            if replaced {
                std::fs::create_dir(&path).unwrap();
            }
            let answer = repeat(&dir, &input);
            assert!(matches!(answer, Err(Error::Moved)), "{call} {replaced}");
            if replaced {
                assert_eq!(std::fs::read_dir(&path).unwrap().count(), 0, "{call}");
            }
        }
    }
}

#[test]
fn a_cut_leaves_the_names_of_other_layers_and_of_no_layer_waiting() {
    let (_temporary, dir) = job_dir();
    let one = [layer(1)];
    let both = [layer(1), layer(2)];
    note(&dir, &input(&one), Some(point("gone", Some(id(1)))), NOW).unwrap();
    let kept = Some(point_at(2, "kept", Some(id(2))));
    note(&dir, &input(&both), kept, NOW).unwrap();
    note(&dir, &input(&both), Some(point_at(3, "free", None)), NOW).unwrap();
    let after = [layer(2)];
    let report = list_cut(&dir, &input(&after), &[id(1)], NOW).unwrap();
    let taken: Vec<_> = report.dropped_points.iter().map(|p| p.layer).collect();
    assert_eq!(taken, [Some(id(1))]);
    let points = unsent(&dir, &input(&after), NOW).unwrap().points;
    let waiting: Vec<_> = points.iter().map(|p| p.layer).collect();
    assert_eq!(waiting, [Some(id(2)), None]);
}

#[test]
fn a_cut_that_takes_out_no_name_still_writes_that_the_layer_left() {
    let (_temporary, dir) = job_dir();
    let both = [layer(1), layer(2)];
    note(&dir, &input(&both), None, NOW).unwrap();
    let after = [layer(2)];
    let report = list_cut(&dir, &input(&after), &[id(1)], NOW).unwrap();
    assert_eq!(report.dropped_layers, [id(1)]);
    let again = unsent(&dir, &input(&after), NOW).unwrap().report;
    assert!(again.dropped_layers.is_empty());
}

#[test]
fn a_repeated_name_still_takes_in_a_newer_layer() {
    let (_temporary, dir) = job_dir();
    let one = [layer(1)];
    let seal = point("seal", Some(id(1)));
    note(&dir, &input(&one), Some(seal.clone()), NOW).unwrap();
    let two = [layer(1), layer(2)];
    note(&dir, &input(&two), Some(seal), NOW + 10).unwrap();
    let owed = left(&dir, &input(&two), NOW + 20).unwrap();
    assert_eq!(owed.layers[1].since_ms, NOW + 10);
}

#[test]
fn drop_points_reports_a_layer_that_left() {
    let (_temporary, dir) = job_dir();
    let both = [layer(1), layer(2)];
    note(&dir, &input(&both), None, NOW).unwrap();
    let after = [layer(2)];
    let report = drop_points(&dir, &input(&after), &[], NOW).unwrap();
    assert_eq!(report.dropped_layers, [id(1)]);
}

#[test]
fn a_cut_that_takes_a_name_keeps_the_removal_that_waits() {
    let one = [layer(1)];
    // The layer leaves the input with this cut, or was never in it.
    for before in [&one[..], &[]] {
        let (_temporary, dir) = job_dir();
        let named = Some(point("gone", Some(id(1))));
        note(&dir, &input(before), named, NOW).unwrap();
        drop_points(&dir, &input(before), &[removal(1, "n")], NOW).unwrap();
        let waiting = unsent(&dir, &input(before), NOW).unwrap().drops;
        assert_eq!(waiting.len(), 1);
        let report = list_cut(&dir, &input(&[]), &[id(1)], NOW).unwrap();
        assert_eq!(report.dropped_points.len(), 1);
        let after = unsent(&dir, &input(&[]), NOW).unwrap();
        assert_eq!(after.points, []);
        assert_eq!(after.drops, waiting);
    }
}

#[test]
fn a_name_found_dropped_is_acknowledged_by_the_same_call() {
    let (_temporary, dir) = job_dir();
    let one = [layer(1)];
    let own = Some(point_at(2, "own", Some(id(1))));
    note(&dir, &input(&one), own, NOW).unwrap();
    let none = input(&[]);
    let report = acknowledge_dropped(&dir, &none, &[forgotten("own", 1)], NOW).unwrap();
    assert!(report.dropped_points.is_empty());
    // The call wrote it: the next one finds nothing dropped.
    assert_eq!(unsent(&dir, &none, NOW).unwrap().report, Report::default());
}

mod repeats;
