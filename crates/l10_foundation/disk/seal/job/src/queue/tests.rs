use std::collections::HashSet;

use super::{Entry, Job, Refused, Row, Wait, drop_points, note, sync};
use crate::test_support::{
    NOW, VOLUME, id, input, job_dir, layer, name, order, point, point_at, sandbox, waiting_entry,
};
use crate::{Act, InputError, MAX_POINT_BYTES, MAX_POINTS, PointName, Step, UnsentPoint};

fn ids(queue: &[Entry]) -> Vec<crate::LayerId> {
    super::layers(queue).map(|layer| layer.id).collect()
}

fn synced(layers: &[crate::LocalLayer]) -> Job {
    let mut job = Job::default();
    sync(&mut job.queue, &input(layers), NOW).unwrap();
    job
}

/// Notes a name with the next order.
fn add(job: &mut Job, layers: &[crate::LocalLayer], text: &str, layer: Option<u128>) -> bool {
    let next = job.highest.map_or(1, |highest| highest.get() + 1);
    note(job, &input(layers), point_at(next, text, layer.map(id))).unwrap()
}

fn step(job: &Job, layers: &[crate::LocalLayer], now_ms: u64) -> Step {
    let (_temporary, dir) = job_dir();
    super::decide(job, &dir, &input(layers), now_ms)
}

fn set_row(job: &mut Job, number: u128, stored: bool) {
    for entry in &mut job.queue {
        if let Entry::Layer(entry) = entry
            && entry.id == id(number)
        {
            entry.row = Row::In;
            entry.stored = stored;
        }
    }
}

#[test]
fn new_layers_are_appended_in_order() {
    let mut job = synced(&[layer(5)]);
    let layers = [layer(5), layer(3), layer(9)];
    let report = sync(&mut job.queue, &input(&layers), NOW).unwrap();
    assert_eq!(ids(&job.queue), [id(5), id(3), id(9)]);
    assert_eq!(report.added, HashSet::from([id(3), id(9)]));
}

#[test]
fn a_layer_that_is_gone_takes_its_own_names_with_it() {
    let both = [layer(1), layer(2)];
    let mut job = synced(&both);
    add(&mut job, &both[..1], "own", Some(1));
    add(&mut job, &both, "elsewhere", Some(40));
    add(&mut job, &both, "bare", None);
    let report = sync(&mut job.queue, &input(&[layer(2)]), NOW).unwrap();
    assert_eq!(report.dropped_layers, [id(1)]);
    assert_eq!(
        report.dropped_points,
        [UnsentPoint {
            sandbox: sandbox(1),
            name: name("own"),
            order: order(1),
            layer: Some(id(1)),
        }]
    );
    assert_eq!(ids(&job.queue), [id(2)]);
    let kept: Vec<_> = super::points(&job.queue).map(|p| p.name.clone()).collect();
    assert_eq!(kept, [name("elsewhere"), name("bare")]);
}

#[test]
fn another_order_of_layers_is_an_error() {
    let mut job = synced(&[layer(1), layer(2)]);
    let swapped = [layer(2), layer(1)];
    assert_eq!(
        sync(&mut job.queue, &input(&swapped), NOW).unwrap_err(),
        InputError::Order
    );
}

#[test]
fn rows_go_oldest_first() {
    let layers = [layer(1), layer(2)];
    let job = synced(&layers);
    assert_eq!(
        step(&job, &layers, 0),
        Step::Act(Act::Commit {
            volume: VOLUME,
            node_counter: 7,
            list_version: 11,
            layer: id(1),
            size: 4097,
        })
    );
}

#[test]
fn the_name_of_a_new_seal_is_sent_after_its_row_and_before_the_next() {
    let first = [layer(1)];
    let mut job = synced(&first);
    add(&mut job, &first, "seal", Some(1));
    let both = [layer(1), layer(2)];
    sync(&mut job.queue, &input(&both), NOW).unwrap();
    assert!(matches!(
        step(&job, &both, 0),
        Step::Act(Act::Commit { layer, .. }) if layer == id(1)
    ));
    set_row(&mut job, 1, false);
    assert!(matches!(
        step(&job, &both, 0),
        Step::Act(Act::Point { layer, .. }) if layer == Some(id(1))
    ));
    job.queue.retain(|entry| !matches!(entry, Entry::Point(_)));
    assert!(matches!(
        step(&job, &both, 0),
        Step::Act(Act::Commit { layer, .. }) if layer == id(2)
    ));
}

#[test]
fn a_name_waits_for_the_rows_queued_before_it() {
    let layers = [layer(1), layer(2)];
    let mut job = synced(&layers);
    add(&mut job, &layers, "later", Some(2));
    set_row(&mut job, 1, false);
    assert!(matches!(
        step(&job, &layers, 0),
        Step::Act(Act::Commit { layer, .. }) if layer == id(2)
    ));
}

#[test]
fn a_name_goes_before_a_row_queued_after_it() {
    let first = [layer(1)];
    let mut job = synced(&first);
    set_row(&mut job, 1, false);
    add(&mut job, &first, "between", Some(1));
    let both = [layer(1), layer(2)];
    sync(&mut job.queue, &input(&both), NOW).unwrap();
    assert_eq!(
        step(&job, &both, 0),
        Step::Act(Act::Point {
            volume: VOLUME,
            node_counter: 7,
            list_version: 11,
            layer: Some(id(1)),
            sandbox: sandbox(1),
            name: name("between"),
            order: order(1),
        })
    );
}

#[test]
fn uploads_wait_for_every_row_and_name() {
    let layers = [layer(1), layer(2)];
    let mut job = synced(&layers);
    set_row(&mut job, 1, false);
    assert!(matches!(
        step(&job, &layers, 0),
        Step::Act(Act::Commit { .. })
    ));
    set_row(&mut job, 2, false);
    add(&mut job, &layers, "waiting", None);
    assert!(matches!(
        step(&job, &layers, 0),
        Step::Act(Act::Point { .. })
    ));
}

#[test]
fn uploads_go_oldest_first_and_then_nothing_is_left() {
    let layers = [layer(1), layer(2)];
    let mut job = synced(&layers);
    set_row(&mut job, 1, false);
    set_row(&mut job, 2, false);
    let (temporary, dir) = job_dir();
    assert_eq!(
        super::decide(&job, &dir, &input(&layers), 0),
        Step::Act(Act::Store {
            volume: VOLUME,
            layer: id(1),
            path: temporary.path().join("layer-1"),
            size: 4097,
        })
    );
    set_row(&mut job, 1, true);
    assert!(matches!(
        step(&job, &layers, 0),
        Step::Act(Act::Store { layer, .. }) if layer == id(2)
    ));
    set_row(&mut job, 2, true);
    assert_eq!(step(&job, &layers, 0), Step::Nothing);
}

#[test]
fn nothing_is_done_before_the_wait_ends() {
    let layers = [layer(1)];
    let mut job = synced(&layers);
    job.wait = Wait {
        tries: 2,
        not_before_ms: 500,
    };
    assert_eq!(step(&job, &layers, 499), Step::NotBefore(500));
    assert!(matches!(step(&job, &layers, 500), Step::Act(_)));
}

#[test]
fn a_name_over_the_count_limit_is_refused() {
    let mut job = Job::default();
    let waiting = |number| waiting_entry(point(&format!("p{number}"), None));
    job.queue = (0..MAX_POINTS).map(waiting).collect();
    let before = job.clone();
    let result = note(&mut job, &input(&[]), point("one more", None));
    assert_eq!(result, Err(Refused::Full));
    assert_eq!(job, before);
}

#[test]
fn names_over_the_byte_budget_are_refused() {
    let mut job = Job::default();
    let long =
        |number: usize| -> PointName { name(&format!("{}{number:05}", "\u{1}".repeat(250))) };
    // All but the last few names are put in the queue at once.
    let entry = |number: usize| waiting_entry(point(long(number).as_str(), None));
    let each = super::waiting_len(&entry(0)).unwrap();
    let mut queued = MAX_POINT_BYTES / each - 2;
    job.queue = (0..queued).map(entry).collect();
    let mut answer;
    while {
        let at = u64::try_from(queued).unwrap();
        let next = point_at(at, long(queued).as_str(), None);
        answer = note(&mut job, &input(&[]), next);
        answer == Ok(true)
    } {
        queued += 1;
        assert!(queued < MAX_POINTS, "the byte budget never refused");
    }
    let bytes: usize = super::points(&job.queue).map(super::encoded_len).sum();
    assert!(bytes <= MAX_POINT_BYTES);
    assert_eq!(answer, Err(Refused::Full));
}

fn remove(job: &mut Job, text: &str) {
    drop_points(job, &[(sandbox(1), name(text), order(1))]).unwrap();
}

#[test]
fn a_removal_and_a_later_name_are_sent_in_that_order() {
    let mut job = Job::default();
    add(&mut job, &[], "n", None);
    remove(&mut job, "n");
    add(&mut job, &[], "n", None);
    assert_eq!(job.queue.len(), 2);
    assert!(matches!(
        step(&job, &[], 0),
        Step::Act(Act::DropPoint { .. })
    ));
    job.queue.remove(0);
    assert!(matches!(step(&job, &[], 0), Step::Act(Act::Point { .. })));
}

#[test]
fn a_removal_waits_for_the_row_before_it_and_goes_before_uploads() {
    let layers = [layer(1)];
    let mut job = synced(&layers);
    remove(&mut job, "n");
    assert!(matches!(
        step(&job, &layers, 0),
        Step::Act(Act::Commit { .. })
    ));
    set_row(&mut job, 1, false);
    assert!(matches!(
        step(&job, &layers, 0),
        Step::Act(Act::DropPoint { .. })
    ));
}
