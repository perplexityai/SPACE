use crate::test_support::{
    NOW, id, inode, input, job_dir, layer, name, order, point, sandbox, set_rows_in,
};
use crate::{
    Act, Durability, Error, InputError, JobDir, LeftLayer, MAX_POINTS, NewPoint, PointName,
    SandboxId, Step, UnsentDrop, UnsentPoint, decide, drop_points, left, list_cut, note, unsent,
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
            order: order("1"),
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
    note(&dir, &input, Some(point("elsewhere", Some(id(40)))), NOW).unwrap();
    note(&dir, &input, Some(point("bare", None)), NOW).unwrap();
    assert_eq!(unsent(&dir, &input, NOW).unwrap().points.len(), 3);
}

#[test]
fn names_for_a_layer_elsewhere_or_for_no_layer_are_queued() {
    let (_temporary, dir) = job_dir();
    let input = input(&[]);
    note(&dir, &input, Some(point("elsewhere", Some(id(40)))), NOW).unwrap();
    note(&dir, &input, Some(point("bare", None)), NOW).unwrap();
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
    for number in 0..MAX_POINTS {
        note(&dir, &empty, Some(point(&format!("p{number}"), None)), NOW).unwrap();
    }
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
        Some(point("own", Some(id(1)))),
        NOW,
    )
    .unwrap();
    note(&dir, &input(&both), None, NOW).unwrap();
    let after = [layer(2)];
    let report = list_cut(&dir, &input(&after), &[id(1)], NOW).unwrap();
    assert_eq!(report.dropped_layers, [id(1)]);
    assert_eq!(
        report.dropped_points,
        [UnsentPoint {
            sandbox: sandbox(1),
            name: name("own"),
            order: order("1"),
            layer: Some(id(1)),
        }]
    );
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

fn removal(number: u128, text: &str) -> (SandboxId, PointName) {
    (sandbox(number), name(text))
}

fn owed(number: u128, text: &str) -> UnsentDrop {
    UnsentDrop {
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
    note(&dir, &input, Some(point("gone", None)), NOW).unwrap();
    note(&dir, &input, Some(point("kept", None)), NOW).unwrap();
    drop_points(&dir, &input, &[removal(1, "gone")], NOW).unwrap();
    let answer = unsent(&dir, &input, NOW).unwrap();
    assert_eq!(
        answer.points,
        [UnsentPoint {
            sandbox: sandbox(1),
            name: name("kept"),
            order: order("1"),
            layer: None,
        }]
    );
    assert_eq!(answer.drops, [owed(1, "gone")]);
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
    drop_points(&dir, &input(&both), &[removal(1, "n")], NOW).unwrap();
    let one = [layer(2)];
    note(&dir, &input(&one), None, NOW).unwrap();
    assert_eq!(unsent(&dir, &input(&one), NOW).unwrap().drops.len(), 1);
    list_cut(&dir, &input(&one), &[id(1)], NOW).unwrap();
    assert_eq!(unsent(&dir, &input(&one), NOW).unwrap().drops.len(), 1);
}

fn filled_with_names(dir: &JobDir) {
    for number in 0..MAX_POINTS {
        let new = Some(point(&format!("p{number}"), None));
        note(dir, &input(&[]), new, NOW).unwrap();
    }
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
    changed.order = order("2");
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
    note(&dir, &input, Some(other), NOW).unwrap();
    assert_eq!(unsent(&dir, &input, NOW).unwrap().points.len(), 2);
    drop_points(&dir, &input, &[removal(1, "n")], NOW).unwrap();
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
        order: order("0007/b"),
        layer: Some(id(40)),
    };
    note(&dir, &input, Some(new), NOW).unwrap();
    assert_eq!(
        unsent(&dir, &input, NOW).unwrap().points,
        [UnsentPoint {
            sandbox: sandbox(9),
            name: name("n"),
            order: order("0007/b"),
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
            order: order("0007/b"),
        })
    );
}

#[test]
fn names_that_go_with_their_layer_are_reported_whole_and_in_queue_order() {
    let (_temporary, dir) = job_dir();
    let one = [layer(1)];
    let went = [(3, "b", "20"), (2, "a", "10")];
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
