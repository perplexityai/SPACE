//! The guest agent and the node are built and replaced apart. Both get the
//! volume calls from one file, `spaced/volumes/v1/volumes.proto`, so a guest
//! that runs already must be able to read what a newer node sends: no field
//! gets another number, and no second file says what the calls are.

use std::path::{Path, PathBuf};

use prost::Message as _;
use prost_types::FileDescriptorSet;

const THE_FILE: &str = "spaced/volumes/v1/volumes.proto";

// Every field of the calls that have an attachment ID or a VM run. A new field
// is added here; a number that is here is never changed.
const FIELDS: [(&str, &[(&str, i32)]); 5] = [
    (
        "MountVolumeRequest",
        &[
            ("slot", 1),
            ("filesystem_uuid", 5),
            ("volume_id", 6),
            ("entries", 8),
            ("time_left", 9),
            ("vm_run_id", 10),
            ("attachment_id", 11),
        ],
    ),
    (
        "UnmountVolumeRequest",
        &[
            ("slot", 1),
            ("volume_id", 3),
            ("time_left", 5),
            ("vm_run_id", 6),
            ("attachment_id", 7),
            ("filesystem_uuid", 8),
        ],
    ),
    ("GetVolumeSlotRequest", &[("slot", 1)]),
    ("GetVolumeSlotResponse", &[("content", 1), ("vm_run_id", 2)]),
    (
        "VolumeSlotContent",
        &[("volume_id", 1), ("state", 3), ("attachment_id", 4)],
    ),
];

#[test]
fn the_volume_calls_keep_their_field_numbers() {
    let set = FileDescriptorSet::decode(
        &include_bytes!(concat!(env!("OUT_DIR"), "/volumes_descriptor_set.bin"))[..],
    )
    .unwrap();
    let file = set.file.iter().find(|file| file.name() == THE_FILE);
    let file = file.expect("the file of the volume calls is compiled here");
    for (name, pinned) in FIELDS {
        let message = file.message_type.iter().find(|had| had.name() == name);
        let message = message.unwrap_or_else(|| panic!("{name} is gone"));
        let mut fields: Vec<_> = message
            .field
            .iter()
            .map(|field| (field.name(), field.number()))
            .collect();
        fields.sort_by_key(|(_, number)| *number);
        assert_eq!(fields, pinned, "{name}");
    }
}

#[test]
fn one_file_says_what_the_volume_calls_are() {
    // The path is relative under Bazel, so it is cut and not walked up.
    let crate_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let protos = crate_dir.ancestors().nth(5).unwrap().join("proto");
    let mut say_so = Vec::new();
    find(&protos, &mut say_so);
    assert_eq!(say_so, [protos.join(THE_FILE)]);
}

fn find(directory: &Path, say_so: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            find(&path, say_so);
        } else if path
            .extension()
            .is_some_and(|extension| extension == "proto")
        {
            let text = std::fs::read_to_string(&path).unwrap();
            // The node API has a `GetVolumeSlot` of its own, for another
            // caller. These three are only between the node and its guest.
            let of_the_guest = [
                "MountVolumeRequest",
                "UnmountVolumeRequest",
                "VolumeSlotContent",
            ];
            if of_the_guest
                .iter()
                .any(|name| text.contains(&format!("message {name} ")))
            {
                say_so.push(path);
            }
        }
    }
}
