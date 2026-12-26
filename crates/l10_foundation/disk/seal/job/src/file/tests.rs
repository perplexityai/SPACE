use serde_json::{Value, json};
use uuid::Uuid;

use rustix::fs::FileType;

use super::{FILE_NAME, TEMPORARY_NAME, Unreadable, failed_open};
use crate::queue::{Entry, Job, LayerEntry, PointEntry, Row, Wait, over_limits};
use crate::test_support::{
    NOW, VOLUME, id, inode, input, job_dir, layer, name, order, point, point_at, sandbox,
    set_rows_in, waiting_entry,
};
use crate::{
    Durability, Error, InputError, JobDir, MAX_FILE_BYTES, MAX_NAME_BYTES, MAX_POINT_BYTES,
    MAX_POINTS, NewPoint, Report, VolumeId, VolumeInput, acknowledge_dropped, decide, drop_points,
    left, list_cut, note, unsent,
};

/// A file that says the row of layer 1 is in, so a reader that uses it shows
/// no unsent layer.
fn good() -> Value {
    json!({
        "version": 1,
        "volume": VOLUME,
        "bind_counter": 3,
        "highest": null,
        "queue": [{"layer": {"id": id(1), "row": "in", "stored": false, "since_ms": 5}}],
        "wait": {"tries": 0, "not_before_ms": 0},
    })
}

fn reads_as(bytes: &[u8], reason: Option<Unreadable>, unsent_layers: usize) {
    let (temporary, dir) = job_dir();
    std::fs::write(temporary.path().join(FILE_NAME), bytes).unwrap();
    let layers = [layer(1)];
    let answer = unsent(&dir, &input(&layers), NOW).unwrap();
    assert_eq!(answer.report.unreadable, reason);
    assert_eq!(answer.layers.len(), unsent_layers);
}

fn bytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).unwrap()
}

#[test]
fn no_file_is_an_empty_job() {
    let (_temporary, dir) = job_dir();
    let layers = [layer(1)];
    let answer = unsent(&dir, &input(&layers), NOW).unwrap();
    assert_eq!(answer.report, crate::Report::default());
    assert_eq!(answer.layers.len(), 1);
}

#[test]
fn what_is_written_is_read_back() {
    let (temporary, dir) = job_dir();
    let one = [layer(1)];
    note(&dir, &input(&one), Some(point("first", Some(id(1)))), NOW).unwrap();
    let layers = [layer(1), layer(2)];
    let input = input(&layers);
    note(&dir, &input, Some(point_at(2, "later", Some(id(2)))), NOW).unwrap();
    set_rows_in(&dir, &input, &[id(2)]);
    let reopened = JobDir::open(temporary.path(), Durability::Durable).unwrap();
    let answer = unsent(&reopened, &input, NOW).unwrap();
    assert_eq!(answer.report, crate::Report::default());
    assert_eq!(answer.layers.len(), 1);
    assert_eq!(answer.layers[0].id, id(1));
    let names: Vec<_> = answer.points.iter().map(|point| &point.name).collect();
    assert_eq!(names, [&name("first"), &name("later")]);
}

#[test]
fn a_good_file_written_by_hand_is_used() {
    reads_as(&bytes(&good()), None, 0);
}

#[test]
fn a_file_over_the_size_limit_is_unreadable() {
    let mut padded = bytes(&good());
    padded.resize(MAX_FILE_BYTES + 1, b' ');
    reads_as(&padded, Some(Unreadable::TooLarge), 1);
}

#[test]
fn a_file_that_is_not_json_or_is_cut_short_is_unreadable() {
    reads_as(b"not json", Some(Unreadable::Malformed), 1);
    let whole = bytes(&good());
    reads_as(&whole[..whole.len() - 4], Some(Unreadable::Malformed), 1);
}

#[test]
fn a_lower_version_is_unreadable() {
    let mut value = good();
    value["version"] = json!(0);
    reads_as(
        &bytes(&value),
        Some(Unreadable::UnknownVersion { found: 0 }),
        1,
    );
}

#[test]
fn a_file_of_another_volume_is_unreadable() {
    let other = VolumeId::new(Uuid::from_u128(0xbad));
    let mut value = good();
    value["volume"] = json!(other);
    reads_as(
        &bytes(&value),
        Some(Unreadable::OtherVolume { found: other }),
        1,
    );
}

fn is_refused_as_newer(bytes: &[u8], counter: u64) {
    let (temporary, dir) = job_dir();
    std::fs::write(temporary.path().join(FILE_NAME), bytes).unwrap();
    let result = unsent(&dir, &input(&[layer(1)]), NOW);
    assert!(matches!(
        result,
        Err(Error::Input(InputError::NewerBindCounter { found })) if found == counter
    ));
}

fn is_refused_as_newer_version(bytes: &[u8], version: u64) {
    let (temporary, dir) = job_dir();
    std::fs::write(temporary.path().join(FILE_NAME), bytes).unwrap();
    let result = unsent(&dir, &input(&[layer(1)]), NOW);
    assert!(
        matches!(result, Err(Error::NewerVersion { found }) if found == version),
        "{result:?}"
    );
}

/// A writing call under bind counter 3 on `value`: it is refused as lower than the
/// file, and the file is not touched.
fn is_left_to_bind_counter_4(value: &Value) {
    let (temporary, dir) = job_dir();
    let path = temporary.path().join(FILE_NAME);
    std::fs::write(&path, bytes(value)).unwrap();
    let written = (bytes(value), inode(&temporary));
    let result = note(&dir, &input(&[layer(1)]), Some(point("n", None)), NOW);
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
fn a_higher_bind_counter_of_a_lower_version_is_left_alone() {
    let mut value = good();
    value["version"] = json!(0);
    value["bind_counter"] = json!(4);
    is_left_to_bind_counter_4(&value);
}

#[test]
fn a_lower_version_of_no_higher_bind_counter_is_unreadable() {
    for counter in [2, 3] {
        let mut value = good();
        value["version"] = json!(0);
        value["bind_counter"] = json!(counter);
        let reason = Some(Unreadable::UnknownVersion { found: 0 });
        reads_as(&bytes(&value), reason, 1);
    }
}

#[test]
fn a_higher_bind_counter_with_an_unknown_field_is_left_alone() {
    let mut value = good();
    value["extra"] = json!(0);
    value["bind_counter"] = json!(4);
    is_left_to_bind_counter_4(&value);
}

/// A file under bind counter 4 that names another volume.
fn of_another_volume_and_bind_counter_4() -> (Value, VolumeId) {
    let other = VolumeId::new(uuid::Uuid::from_u128(1));
    let mut value = good();
    value["volume"] = json!(other);
    value["bind_counter"] = json!(4);
    (value, other)
}

#[test]
fn another_volume_counts_before_a_higher_bind_counter() {
    let (value, other) = of_another_volume_and_bind_counter_4();
    let reason = Some(Unreadable::OtherVolume { found: other });
    reads_as(&bytes(&value), reason, 1);
}

#[test]
fn a_lower_version_of_another_volume_is_unreadable_whatever_its_counter() {
    let (mut value, _) = of_another_volume_and_bind_counter_4();
    value["version"] = json!(0);
    let reason = Some(Unreadable::UnknownVersion { found: 0 });
    reads_as(&bytes(&value), reason, 1);
}

#[test]
fn a_higher_bind_counter_whose_volume_cannot_be_read_is_left_alone() {
    let mut value = good();
    value["version"] = json!(0);
    value["volume"] = json!("elsewhere");
    value["bind_counter"] = json!(4);
    is_left_to_bind_counter_4(&value);
}

#[test]
fn a_file_under_a_lower_bind_counter_is_ignored() {
    let mut value = good();
    value["bind_counter"] = json!(2);
    reads_as(&bytes(&value), None, 1);
}

#[test]
fn too_many_names_in_a_file_make_it_unreadable() {
    let mut value = good();
    let queue = value["queue"].as_array_mut().unwrap();
    for number in 0..1025 {
        queue.push(json!({"point": {
            "sandbox": sandbox(1), "name": format!("p{number}"), "order": 1,
            "layer": null, "own": false,
        }}));
    }
    reads_as(&bytes(&value), Some(Unreadable::TooManyPoints), 1);
}

#[test]
fn too_many_layers_in_a_file_make_it_unreadable() {
    let mut value = good();
    let queue = value["queue"].as_array_mut().unwrap();
    for number in 2..=256_u128 {
        queue.push(
            json!({"layer": {"id": id(number), "row": "in", "stored": false, "since_ms": 5}}),
        );
    }
    reads_as(&bytes(&value), Some(Unreadable::TooManyLayers), 1);
}

#[test]
fn a_layer_twice_in_a_file_makes_it_unreadable() {
    let mut value = good();
    let queue = value["queue"].as_array_mut().unwrap();
    queue.push(queue[0].clone());
    reads_as(&bytes(&value), Some(Unreadable::DuplicateLayer), 1);
}

#[test]
fn the_first_write_replaces_an_unreadable_file() {
    let (temporary, dir) = job_dir();
    std::fs::write(temporary.path().join(FILE_NAME), b"not json").unwrap();
    let first = decide(&dir, &input(&[]), 1).unwrap();
    assert_eq!(first.report.unreadable, Some(Unreadable::Malformed));
    let second = decide(&dir, &input(&[]), 1).unwrap();
    assert_eq!(second.report.unreadable, None);
}

#[test]
fn a_failed_open_of_a_regular_file_is_an_error_and_keeps_the_file() {
    let (temporary, _dir) = job_dir();
    let path = temporary.path().join(FILE_NAME);
    std::fs::write(&path, bytes(&good())).unwrap();
    let denied = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
    let seen = failed_open(denied, Ok(FileType::RegularFile));
    assert!(matches!(seen, Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied));
    assert_eq!(std::fs::read(&path).unwrap(), bytes(&good()));
}

#[test]
fn a_read_that_fails_is_an_error_and_not_an_empty_job() {
    let (temporary, dir) = job_dir();
    std::fs::create_dir(temporary.path().join(FILE_NAME)).unwrap();
    let seen = unsent(&dir, &input(&[]), NOW);
    assert!(matches!(seen, Err(crate::Error::Io(_))), "{seen:?}");
    let written = note(&dir, &input(&[]), Some(point("next", None)), NOW);
    assert!(matches!(written, Err(crate::Error::Io(_))), "{written:?}");
}

#[test]
fn a_leftover_of_a_crashed_write_is_not_read_and_the_next_write_removes_it() {
    let (temporary, dir) = job_dir();
    let layers = [layer(1)];
    let input = input(&layers);
    note(&dir, &input, Some(point("kept", None)), NOW).unwrap();
    // A crash between the temporary write and the rename leaves the file. This
    // one would read as a job with the row of layer 1 in and no name.
    let leftover = temporary.path().join(TEMPORARY_NAME);
    std::fs::write(&leftover, bytes(&good())).unwrap();
    let answer = unsent(&dir, &input, NOW).unwrap();
    assert_eq!(answer.report, crate::Report::default());
    assert_eq!(answer.layers.len(), 1);
    assert_eq!(answer.points.len(), 1);
    note(&dir, &input, Some(point_at(2, "next", None)), NOW).unwrap();
    assert!(!leftover.exists());
    assert_eq!(unsent(&dir, &input, NOW).unwrap().points.len(), 2);
}

#[test]
fn the_fullest_job_still_fits_in_a_readable_file() {
    let (temporary, dir) = job_dir();
    let layers: Vec<_> = (1..=255).map(layer).collect();
    let input = input(&layers);
    // Control characters take the most room once written.
    let longest = |number: u128| name(&format!("{}{number:05}", "\u{1}".repeat(250)));
    let mut job = crate::queue::Job::default();
    crate::queue::sync(&mut job.queue, &input, NOW).unwrap();
    let largest = |number: u128| NewPoint {
        sandbox: sandbox(1),
        name: longest(number),
        order: order(u64::MAX - 2000 + u64::try_from(number).unwrap()),
        layer: Some(id(255)),
    };
    let mut number = 0;
    let refused = loop {
        match crate::queue::note(&mut job, &input, largest(number)) {
            Ok(_) => number += 1,
            Err(refused) => break refused,
        }
    };
    // The byte cap answers, long before the count cap.
    assert_eq!(refused, crate::queue::Refused::Full);
    assert!(number < MAX_POINTS as u128);
    super::store(&dir, VOLUME, 3, job).unwrap();
    let size = std::fs::metadata(temporary.path().join(FILE_NAME))
        .unwrap()
        .len();
    assert!(size > MAX_POINT_BYTES as u64);
    let read = unsent(&dir, &input, NOW).unwrap();
    assert_eq!(read.report.unreadable, None);
    assert_eq!(read.points.len() as u128, number);
    let last = read.points.last().unwrap();
    assert_eq!(last.name, longest(number - 1));
    assert_eq!(last.order, largest(number - 1).order);
}

#[test]
fn a_file_of_the_wrong_shape_is_unreadable() {
    reads_as(b"{\"version\":1}", Some(Unreadable::Malformed), 1);
}

#[test]
fn an_open_that_fails_is_an_error_and_not_an_empty_job() {
    let (temporary, mut dir) = job_dir();
    let path = temporary.path().join("job");
    std::fs::write(&path, b"").unwrap();
    // Nothing can be opened below a regular file.
    dir.directory = std::fs::File::open(&path).unwrap();
    dir.path = path;
    assert!(matches!(
        unsent(&dir, &input(&[]), NOW),
        Err(crate::Error::Io(_))
    ));
}

/// The good file with the number at `parent`/`key` written as `text`, or with
/// the field left out.
fn with_number(parent: &str, key: &str, text: Option<&str>) -> Vec<u8> {
    let mut value = good();
    let object = value.pointer_mut(parent).unwrap().as_object_mut().unwrap();
    assert!(object.contains_key(key));
    match text {
        Some(_) => object.insert(key.to_owned(), json!("@")),
        None => object.remove(key),
    };
    // Some of the texts do not fit in a `Value`, so they go in afterwards.
    let file = String::from_utf8(bytes(&value)).unwrap();
    file.replace("\"@\"", text.unwrap_or_default()).into_bytes()
}

#[test]
fn numbers_in_the_file_must_be_whole_and_fit_in_64_bits() {
    let fields = [
        ("", "version"),
        ("", "bind_counter"),
        ("/queue/0/layer", "since_ms"),
        ("/wait", "tries"),
        ("/wait", "not_before_ms"),
    ];
    let refused = ["-1", "1.5", "\"1\"", "null", "18446744073709551616"];
    for (parent, key) in fields {
        for text in refused.map(Some).into_iter().chain([None]) {
            let file = with_number(parent, key, text);
            reads_as(&file, Some(Unreadable::Malformed), 1);
        }
        let file = with_number(parent, key, Some("18446744073709551615"));
        match key {
            "version" => is_refused_as_newer_version(&file, u64::MAX),
            // Read, and then refused as progress under a higher bind counter.
            "bind_counter" => is_refused_as_newer(&file, u64::MAX),
            _ => reads_as(&file, None, 0),
        }
    }
}

#[test]
fn an_unknown_field_anywhere_makes_the_file_unreadable() {
    let mut top = good();
    top["extra"] = json!(0);
    let mut in_layer = good();
    in_layer["queue"][0]["layer"]["extra"] = json!(0);
    let mut in_point = good();
    in_point["queue"]
        .as_array_mut()
        .unwrap()
        .push(json!({"point": {
            "sandbox": sandbox(1), "name": "p", "order": 1, "layer": null, "own": false,
            "extra": 0,
        }}));
    let mut in_wait = good();
    in_wait["wait"]["extra"] = json!(0);
    let removal = json!({"drop": {"sandbox": sandbox(1), "name": "n", "order": 1}});
    let mut plain_drop = good();
    plain_drop["queue"].as_array_mut().unwrap().push(removal);
    // Reads as good, so the extra field below is the only fault.
    reads_as(&bytes(&plain_drop), None, 0);
    let mut in_drop = plain_drop;
    in_drop["queue"][1]["drop"]["extra"] = json!(0);
    for value in [top, in_layer, in_point, in_wait, in_drop] {
        reads_as(&bytes(&value), Some(Unreadable::Malformed), 1);
    }
}

#[test]
fn a_repeated_field_makes_the_file_unreadable() {
    let file = String::from_utf8(bytes(&good())).unwrap();
    let twice = file.replacen("\"tries\":0", "\"tries\":0,\"tries\":0", 1);
    assert_ne!(twice, file);
    reads_as(twice.as_bytes(), Some(Unreadable::Malformed), 1);
}

#[test]
fn a_file_that_is_a_list_is_unreadable() {
    let fields = json!([1, VOLUME, 3, [], {"tries": 0, "not_before_ms": 0}]);
    reads_as(&bytes(&fields), Some(Unreadable::Malformed), 1);
    // A list that starts like the header must not count as a later format.
    reads_as(b" [2, null, null]", Some(Unreadable::Malformed), 1);
}

#[test]
fn too_many_removals_in_a_file_make_it_unreadable() {
    let mut value = good();
    let queue = value["queue"].as_array_mut().unwrap();
    for number in 0..1025 {
        queue.push(json!({"drop": {
            "sandbox": sandbox(1), "name": format!("p{number}"), "order": 1,
        }}));
    }
    reads_as(&bytes(&value), Some(Unreadable::TooManyPoints), 1);
}

#[test]
fn a_stored_name_without_its_sandbox_or_order_makes_the_file_unreadable() {
    for missing in ["sandbox", "order"] {
        let mut value = good();
        let mut stored = json!({"point": {
            "sandbox": sandbox(1), "name": "p", "order": 1, "layer": null, "own": false,
        }});
        stored["point"].as_object_mut().unwrap().remove(missing);
        value["queue"].as_array_mut().unwrap().push(stored);
        reads_as(&bytes(&value), Some(Unreadable::Malformed), 1);
    }
}

/// A waiting name of a given length once written, made up with plain letters
/// and, past what they can fill, control characters, which take six bytes.
fn entry_of_len(number: usize, len: usize) -> Entry {
    let entry = |control: usize, plain: usize| PointEntry {
        sandbox: sandbox(1),
        name: name(&format!(
            "{number:04}{}{}",
            "\u{1}".repeat(control),
            "n".repeat(plain)
        )),
        order: order(1),
        layer: Some(id(255)),
        own: false,
    };
    let more = len - serde_json::to_vec(&entry(0, 0)).unwrap().len();
    let control = more.saturating_sub(MAX_NAME_BYTES - 4).div_ceil(5);
    let entry = entry(control, more - 6 * control);
    assert_eq!(serde_json::to_vec(&entry).unwrap().len(), len);
    Entry::Point(entry)
}

#[test]
fn the_largest_job_the_limits_allow_is_written_and_read_back() {
    let (temporary, dir) = job_dir();
    let layers: Vec<_> = (1..=255).map(layer).collect();
    let input = VolumeInput {
        bind_counter: u64::MAX,
        ..input(&layers)
    };
    let mut queue: Vec<_> = layers
        .iter()
        .map(|layer| {
            Entry::Layer(LayerEntry {
                id: layer.id,
                row: Row::Unsent,
                stored: false,
                since_ms: u64::MAX,
            })
        })
        .collect();
    let each = MAX_POINT_BYTES / MAX_POINTS;
    assert_eq!(each * MAX_POINTS, MAX_POINT_BYTES);
    queue.extend((0..MAX_POINTS).map(|number| entry_of_len(number, each)));
    assert!(!over_limits(queue.iter()));
    let wait = Wait {
        tries: u64::MAX,
        not_before_ms: u64::MAX,
    };
    // As long as an order gets, with one still left for the call below.
    let highest = Some(order(u64::MAX - 1));
    let job = Job {
        queue,
        wait,
        highest,
    };
    super::store(&dir, VOLUME, u64::MAX, job).unwrap();
    let written = std::fs::read(temporary.path().join(FILE_NAME)).unwrap();
    assert!(written.len() <= MAX_FILE_BYTES, "{}", written.len());
    let read = unsent(&dir, &input, NOW).unwrap();
    assert_eq!(read.report, Report::default());
    assert_eq!(
        (read.layers.len(), read.points.len()),
        (layers.len(), MAX_POINTS)
    );
    let q = point_at(u64::MAX, "q", None);
    let more = note(&dir, &input, Some(q), NOW);
    assert!(matches!(more, Err(Error::Full)), "{more:?}");
    let after = std::fs::read(temporary.path().join(FILE_NAME)).unwrap();
    assert_eq!(after, written);
}

/// Stores `count` long names with `pad` more bytes spread over them.
fn store_padded(dir: &JobDir, count: usize, pad: usize) -> std::io::Result<()> {
    let queue = (0..count)
        .map(|number| {
            let more = (pad.saturating_sub(number * 100)).min(100);
            entry_of_len(number, 450 + more)
        })
        .collect();
    let job = Job {
        queue,
        ..Job::default()
    };
    super::store(dir, VOLUME, 3, job)
}

#[test]
fn store_refuses_a_job_that_would_not_be_read_back() {
    let (temporary, dir) = job_dir();
    let path = temporary.path().join(FILE_NAME);
    let count = 2000;
    store_padded(&dir, count, 0).unwrap();
    let short = std::fs::metadata(&path).unwrap().len();
    let room = MAX_FILE_BYTES - usize::try_from(short).unwrap();
    // Exactly at the limit is written.
    store_padded(&dir, count, room).unwrap();
    let kept = std::fs::read(&path).unwrap();
    assert_eq!(kept.len(), MAX_FILE_BYTES);
    let refused = store_padded(&dir, count, room + 1).unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::FileTooLarge);
    assert_eq!(std::fs::read(&path).unwrap(), kept);
    assert!(!temporary.path().join(TEMPORARY_NAME).exists());
}

/// 400 of the longest names: under the size limit, over the byte budget.
fn over_the_budget() -> Job {
    let waiting = |number| {
        let text = format!("{}{number:03}", "\u{1}".repeat(252));
        waiting_entry(point(&text, None))
    };
    let job = Job {
        queue: (0..400).map(waiting).collect(),
        ..Job::default()
    };
    let used: usize = job.queue.iter().map(written_len).sum();
    assert!(used > MAX_POINT_BYTES);
    job
}

/// The bytes a waiting name counts for.
fn written_len(entry: &Entry) -> usize {
    let Entry::Point(point) = entry else {
        panic!("not a name");
    };
    serde_json::to_vec(point).unwrap().len()
}

#[test]
fn a_file_over_the_byte_budget_is_unreadable() {
    let (_temporary, dir) = job_dir();
    let none = input(&[]);
    super::store(&dir, none.volume, none.bind_counter, over_the_budget()).unwrap();
    let seen = unsent(&dir, &none, NOW).unwrap();
    assert!(
        seen.report.unreadable.is_some(),
        "{} names read",
        seen.points.len()
    );
    assert_eq!(seen.report.unreadable, Some(Unreadable::TooManyPoints));
    assert!(seen.points.is_empty());
}

#[test]
fn a_file_that_was_read_is_never_written_back_too_large_to_read() {
    let (temporary, dir) = job_dir();
    let none = input(&[]);
    // 330 of the longest names: under the size limit, far over the budget.
    let waiting = |number| {
        let text = format!("{}{number:03}", "\u{1}".repeat(252));
        let mut new = point(&text, None);
        new.order = order(u64::MAX);
        waiting_entry(new)
    };
    let job = Job {
        queue: (0..330).map(waiting).collect(),
        ..Job::default()
    };
    super::store(&dir, none.volume, none.bind_counter, job).unwrap();
    let size = || {
        std::fs::metadata(temporary.path().join(FILE_NAME))
            .unwrap()
            .len()
    };
    assert!(size() <= MAX_FILE_BYTES as u64);
    // The read refuses such a file, so no call can carry its names on. That the
    // write itself refuses a file over the size limit is the store's own test.
    let first = unsent(&dir, &none, NOW).unwrap();
    assert_eq!(first.report.unreadable, Some(Unreadable::TooManyPoints));
    assert!(first.points.is_empty());
    // 255 new layers took such a file over the size limit.
    let layers: Vec<_> = (1..=255).map(layer).collect();
    let _answer = note(&dir, &input(&layers), None, NOW);
    assert!(size() <= MAX_FILE_BYTES as u64);
    let seen = unsent(&dir, &input(&layers), NOW).unwrap();
    assert_eq!(seen.report.unreadable, None);
}

fn make_fifo(path: &std::path::Path) {
    let made = std::process::Command::new("mkfifo").arg(path).status();
    assert!(made.unwrap().success());
}

#[test]
fn a_fifo_at_the_file_name_is_not_opened_and_the_next_write_replaces_it() {
    for linked in [false, true] {
        let (temporary, dir) = job_dir();
        let path = temporary.path().join(FILE_NAME);
        if linked {
            let target = temporary.path().join("fifo");
            make_fifo(&target);
            std::os::unix::fs::symlink(target, &path).unwrap();
        } else {
            make_fifo(&path);
        }
        // On a thread, so that an open that waits fails the test and no more.
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let none = input(&[]);
            let seen = unsent(&dir, &none, NOW).map(|answer| answer.report.unreadable);
            let written = note(&dir, &none, Some(point("next", None)), NOW);
            let _gone = sender.send((seen, written, unsent(&dir, &none, NOW)));
        });
        // Long for a slow machine; a passing run takes the answer as it comes.
        let (seen, written, after) = receiver
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("a call waited on the FIFO");
        assert_eq!(seen.unwrap(), Some(Unreadable::NotAFile));
        assert_eq!(written.unwrap().unreadable, Some(Unreadable::NotAFile));
        let after = after.unwrap();
        assert_eq!(after.report.unreadable, None);
        assert_eq!(after.points.len(), 1);
        assert!(std::fs::symlink_metadata(&path).unwrap().is_file());
    }
}

#[test]
fn a_link_to_a_progress_file_is_not_followed() {
    let (temporary, dir) = job_dir();
    let target = temporary.path().join("elsewhere");
    let kept = bytes(&good());
    std::fs::write(&target, &kept).unwrap();
    let path = temporary.path().join(FILE_NAME);
    std::os::unix::fs::symlink(&target, &path).unwrap();
    let layers = [layer(1)];
    let answer = unsent(&dir, &input(&layers), NOW).unwrap();
    assert_eq!(answer.report.unreadable, Some(Unreadable::NotAFile));
    // The target says the row of layer 1 is in, and it was not read.
    assert_eq!(answer.layers.len(), 1);
    // The write replaces the link and leaves its target as it was.
    let _report = note(&dir, &input(&layers), Some(point("next", None)), NOW).unwrap();
    assert!(std::fs::symlink_metadata(&path).unwrap().is_file());
    assert_eq!(std::fs::read(&target).unwrap(), kept);
}

#[test]
fn a_link_to_nowhere_is_not_read_as_no_file() {
    let (temporary, dir) = job_dir();
    let target = temporary.path().join("nowhere");
    let path = temporary.path().join(FILE_NAME);
    std::os::unix::fs::symlink(&target, &path).unwrap();
    let seen = unsent(&dir, &input(&[]), NOW).unwrap();
    assert_eq!(seen.report.unreadable, Some(Unreadable::NotAFile));
    let _report = note(&dir, &input(&[]), Some(point("next", None)), NOW).unwrap();
    assert!(std::fs::symlink_metadata(&path).unwrap().is_file());
    assert!(!target.exists());
}

/// Every call, under bind counter 3, on a file of version 2.
fn is_refused_by_every_call_and_left(value: &Value) {
    let (temporary, dir) = job_dir();
    let path = temporary.path().join(FILE_NAME);
    std::fs::write(&path, bytes(value)).unwrap();
    let written = (bytes(value), inode(&temporary));
    let layers = [layer(1)];
    let input = input(&layers);
    let results = [
        note(&dir, &input, Some(point("n", None)), NOW).map(drop),
        drop_points(&dir, &input, &[(sandbox(1), name("n"), order(1))], NOW).map(drop),
        decide(&dir, &input, NOW).map(drop),
        unsent(&dir, &input, NOW).map(drop),
        left(&dir, &input, NOW).map(drop),
        list_cut(&dir, &input, &[id(2)], NOW).map(drop),
        acknowledge_dropped(&dir, &input, &[], NOW).map(drop),
    ];
    for result in results {
        let error = result.expect_err("a newer file was accepted");
        assert!(
            matches!(error, Error::NewerVersion { found: 2 }),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            "the progress file is of a newer version (2); nothing was written"
        );
    }
    assert_eq!((std::fs::read(&path).unwrap(), inode(&temporary)), written);
    assert!(!temporary.path().join(TEMPORARY_NAME).exists());
}

fn version_2(key: &str, field: Value) -> Value {
    let mut value = good();
    value["version"] = json!(2);
    value[key] = field;
    value
}

#[test]
fn a_newer_version_is_refused_by_every_call_and_left_as_it_is() {
    is_refused_by_every_call_and_left(&version_2("bind_counter", json!(3)));
    // A later format need not have any of today's other fields.
    is_refused_by_every_call_and_left(&json!({"version": 2, "steps": []}));
}

#[test]
fn a_newer_version_of_another_volume_is_refused_and_left_as_it_is() {
    let other = VolumeId::new(Uuid::from_u128(0xbad));
    is_refused_by_every_call_and_left(&version_2("volume", json!(other)));
}

#[test]
fn a_newer_version_under_a_lower_bind_counter_is_refused_and_left_as_it_is() {
    is_refused_by_every_call_and_left(&version_2("bind_counter", json!(2)));
}

#[test]
fn a_newer_version_under_a_higher_bind_counter_is_refused_and_left_as_it_is() {
    is_refused_by_every_call_and_left(&version_2("bind_counter", json!(4)));
}

#[test]
fn an_order_written_as_text_makes_the_file_unreadable() {
    let mut value = good();
    let stored = json!({"drop": {"sandbox": sandbox(1), "name": "p", "order": "1"}});
    value["queue"].as_array_mut().unwrap().push(stored);
    reads_as(&bytes(&value), Some(Unreadable::Malformed), 1);
}

#[test]
fn a_file_without_the_highest_order_is_unreadable() {
    let mut value = good();
    value.as_object_mut().unwrap().remove("highest");
    reads_as(&bytes(&value), Some(Unreadable::Malformed), 1);
}
