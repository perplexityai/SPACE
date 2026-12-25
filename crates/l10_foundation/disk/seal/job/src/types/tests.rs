use uuid::Uuid;

use crate::test_support::{NOW, VOLUME, id, input, job_dir, layer, name};
use crate::{
    Durability, Error, InputError, JobDir, LayerId, MAX_FILE_NAME_BYTES, MAX_LAYERS,
    MAX_NAME_BYTES, NameError, PointName, PointOrder, SandboxId, VolumeId, note,
};

fn refused(layers: &[crate::LocalLayer]) -> InputError {
    let (temporary, dir) = job_dir();
    let result = note(&dir, &input(layers), None, NOW);
    assert!(!temporary.path().join(crate::file::FILE_NAME).exists());
    match result {
        Err(Error::Input(error)) => error,
        other => panic!("expected an input error, got {other:?}"),
    }
}

#[test]
fn a_repeated_layer_is_refused() {
    let error = refused(&[layer(1), layer(1)]);
    assert_eq!(error, InputError::DuplicateLayer { layer: id(1) });
}

#[test]
fn one_layer_too_many_is_refused() {
    let layers: Vec<_> = (1..=256).map(layer).collect();
    assert_eq!(refused(&layers), InputError::TooManyLayers { count: 256 });
    let (_temporary, dir) = job_dir();
    let most: Vec<_> = (1..=MAX_LAYERS as u128).map(layer).collect();
    note(&dir, &input(&most), None, NOW).unwrap();
}

#[test]
fn a_layer_of_another_volume_is_refused() {
    let mut other = layer(2);
    other.home = VolumeId::new(Uuid::from_u128(0xbad));
    assert_ne!(other.home, VOLUME);
    let error = refused(&[layer(1), other]);
    assert_eq!(error, InputError::OtherHome { layer: id(2) });
}

#[test]
fn a_file_name_that_is_not_plain_is_refused() {
    for bad in ["a/b", "..", ".", "", "a\0b"] {
        let mut broken = layer(1);
        broken.file_name = bad.to_owned();
        let error = refused(&[broken]);
        assert_eq!(error, InputError::FileName { layer: id(1) }, "{bad:?}");
    }
}

#[test]
fn an_empty_name_is_refused() {
    assert_eq!(PointName::new(""), Err(NameError::Empty));
}

#[test]
fn a_name_over_the_limit_is_refused() {
    PointName::new(&"n".repeat(255)).unwrap();
    assert_eq!(PointName::new(&"n".repeat(256)), Err(NameError::TooLong));
}

#[test]
fn a_name_with_nul_is_refused() {
    assert_eq!(PointName::new("a\0b"), Err(NameError::Nul));
}

#[test]
fn a_stored_name_is_checked_when_read() {
    assert_eq!(
        serde_json::from_str::<PointName>("\"release\"").unwrap(),
        name("release")
    );
    serde_json::from_str::<PointName>("\"\"").unwrap_err();
}

#[test]
fn the_job_directory_must_be_a_directory() {
    let (temporary, dir) = job_dir();
    let plain = temporary.path().join("plain");
    std::fs::write(&plain, b"data").unwrap();
    JobDir::open(&plain, Durability::Ephemeral).unwrap_err();
    assert_eq!(dir.layer_path(&layer(1)), temporary.path().join("layer-1"));
}

#[test]
fn a_file_name_over_the_limit_is_refused() {
    let (_temporary, dir) = job_dir();
    let mut long = layer(1);
    long.file_name = "f".repeat(MAX_FILE_NAME_BYTES);
    note(&dir, &input(std::slice::from_ref(&long)), None, NOW).unwrap();
    long.file_name.push('f');
    let error = refused(&[long]);
    assert_eq!(error, InputError::FileName { layer: id(1) });
}

#[test]
fn the_name_limit_counts_bytes_and_not_characters() {
    let mut text = "\u{20ac}".repeat(85);
    assert_eq!(text.len(), MAX_NAME_BYTES);
    PointName::new(&text).unwrap();
    text.push('a');
    assert_eq!(PointName::new(&text), Err(NameError::TooLong));
}

#[test]
fn ids_and_names_give_back_the_text_they_were_made_from() {
    let uuid = Uuid::from_u128(0x5eed);
    assert_eq!(VolumeId::new(uuid).to_string(), uuid.to_string());
    assert_eq!(LayerId::new(uuid).to_string(), uuid.to_string());
    assert_eq!(SandboxId::new(uuid).to_string(), uuid.to_string());
    assert_eq!(name("release").as_str(), "release");
    assert_eq!(name("release").to_string(), "release");
    assert_eq!(VolumeId::new(uuid).as_uuid(), uuid);
    assert_eq!(LayerId::new(uuid).as_uuid(), uuid);
    assert_eq!(SandboxId::new(uuid).as_uuid(), uuid);
}

#[test]
fn orders_compare_as_numbers() {
    // As text, "9" would sort above "10".
    assert!(PointOrder::new(9) < PointOrder::new(10));
    assert_eq!(PointOrder::new(u64::MAX).get(), u64::MAX);
    assert_eq!(PointOrder::new(0).to_string(), "0");
}

#[test]
fn a_stored_order_is_a_number_and_never_text() {
    let read = serde_json::from_str::<PointOrder>("7").unwrap();
    assert_eq!(read, PointOrder::new(7));
    serde_json::from_str::<PointOrder>("\"7\"").unwrap_err();
    serde_json::from_str::<PointOrder>("-1").unwrap_err();
}
