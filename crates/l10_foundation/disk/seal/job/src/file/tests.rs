use serde_json::{Value, json};
use uuid::Uuid;

use super::{FILE_NAME, TEMPORARY_NAME, Unreadable};
use crate::test_support::{
    NOW, VOLUME, id, input, job_dir, layer, name, order, point, sandbox, set_rows_in,
};
use crate::{
    Durability, JobDir, MAX_FILE_BYTES, MAX_ORDER_BYTES, MAX_POINT_BYTES, MAX_POINTS, NewPoint,
    VolumeId, decide, note, unsent,
};

/// A file that says the row of layer 1 is in, so a reader that uses it shows
/// no unsent layer.
fn good() -> Value {
    json!({
        "version": 1,
        "volume": VOLUME,
        "bind_counter": 3,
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
    note(&dir, &input, Some(point("later", Some(id(2)))), NOW).unwrap();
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
fn an_unknown_version_is_unreadable() {
    let mut value = good();
    value["version"] = json!(2);
    reads_as(
        &bytes(&value),
        Some(Unreadable::UnknownVersion { found: 2 }),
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

#[test]
fn a_file_from_another_attachment_is_ignored() {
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
            "sandbox": sandbox(1), "name": format!("p{number}"), "order": "1",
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
fn a_read_that_fails_is_an_error_and_not_an_empty_job() {
    let (temporary, dir) = job_dir();
    std::fs::create_dir(temporary.path().join(FILE_NAME)).unwrap();
    assert!(matches!(
        unsent(&dir, &input(&[]), NOW),
        Err(crate::Error::Io(_))
    ));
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
    note(&dir, &input, Some(point("next", None)), NOW).unwrap();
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
        order: order(&"\u{1}".repeat(MAX_ORDER_BYTES)),
        layer: Some(id(255)),
    };
    let mut number = 0;
    let refused = loop {
        match crate::queue::note(&mut job.queue, &input, largest(number)) {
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
    assert_eq!(last.order, largest(0).order);
}

#[test]
fn a_file_of_the_wrong_shape_is_unreadable() {
    reads_as(b"{\"version\":1}", Some(Unreadable::Malformed), 1);
}

#[test]
fn an_open_that_fails_is_an_error_and_not_an_empty_job() {
    let (temporary, dir) = job_dir();
    // A link to itself cannot be opened, and is not a missing file.
    std::os::unix::fs::symlink(FILE_NAME, temporary.path().join(FILE_NAME)).unwrap();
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
            "version" => reads_as(
                &file,
                Some(Unreadable::UnknownVersion { found: u64::MAX }),
                1,
            ),
            // Read, and then ignored as progress of another attachment.
            "bind_counter" => reads_as(&file, None, 1),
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
            "sandbox": sandbox(1), "name": "p", "order": "1", "layer": null, "own": false,
            "extra": 0,
        }}));
    let mut in_wait = good();
    in_wait["wait"]["extra"] = json!(0);
    let mut in_drop = good();
    in_drop["queue"]
        .as_array_mut()
        .unwrap()
        .push(json!({"drop": {"sandbox": sandbox(1), "name": "n", "extra": 0}}));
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
    // A list holding only a version must not count as a later format.
    reads_as(b" [2]", Some(Unreadable::Malformed), 1);
}

#[test]
fn too_many_removals_in_a_file_make_it_unreadable() {
    let mut value = good();
    let queue = value["queue"].as_array_mut().unwrap();
    for number in 0..1025 {
        queue.push(json!({"drop": {"sandbox": sandbox(1), "name": format!("p{number}")}}));
    }
    reads_as(&bytes(&value), Some(Unreadable::TooManyPoints), 1);
}

#[test]
fn a_stored_name_without_its_sandbox_or_order_makes_the_file_unreadable() {
    for missing in ["sandbox", "order"] {
        let mut value = good();
        let mut stored = json!({"point": {
            "sandbox": sandbox(1), "name": "p", "order": "1", "layer": null, "own": false,
        }});
        stored["point"].as_object_mut().unwrap().remove(missing);
        value["queue"].as_array_mut().unwrap().push(stored);
        reads_as(&bytes(&value), Some(Unreadable::Malformed), 1);
    }
}
