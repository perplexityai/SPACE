use super::*;

/// Asserts that a result is the error that the pattern names. The last
/// argument says which case of a loop it was.
macro_rules! assert_refused {
    ($result:expr, $error:pat $(if $guard:expr)?) => {
        assert_refused!($result, $error $(if $guard)?, "")
    };
    ($result:expr, $error:pat $(if $guard:expr)?, $case:expr) => {{
        let result = $result;
        assert!(matches!(result, Err($error) $(if $guard)?), "{:?}: {result:?}", $case);
    }};
}
pub(crate) use assert_refused;

pub(crate) fn id(number: u128) -> Uuid {
    Uuid::from_u128(number)
}

fn layer(number: u128) -> Layer {
    let local = LocalFile {
        file: format!("layer-{number}"),
        digest: Some(format!("{number:064x}")),
    };
    Layer {
        id: id(number),
        size: 1,
        key: Some(format!("key-{number}")),
        stored: false,
        object: None,
        local: Some(local),
    }
}

/// A record that passes the check, with the layers 1 to `layers`.
pub(crate) fn record(layers: u128) -> Record {
    Record {
        boot_id: "boot-a".into(),
        volume_id: "volume-a".into(),
        holder: "holder-a".into(),
        bind_counter: 7,
        list_version: 3,
        node_counter: 5,
        serve_counter: 4,
        layers: (1..=layers).map(layer).collect(),
        write: WriteFile {
            id: id(1000),
            parent: (layers > 0).then(|| id(layers)),
            data: "write.data".into(),
            index: "write.index".into(),
        },
        device_id: 9,
        owner_tag: 11,
        phase: Phase::Starting,
        at_rest: false,
        flushed_at_stop: false,
        file_system_made: false,
        writes_in_doubt: false,
        rest_asked: false,
        recoveries: vec![4],
        deleted: false,
        coming_write: None,
        held_seal: None,
    }
}

const ID_1: &str = r#""00000000-0000-0000-0000-000000000001""#;
const ID_1000: &str = r#""00000000-0000-0000-0000-0000000003e8""#;
const DIGEST_1: &str = r#""0000000000000000000000000000000000000000000000000000000000000001""#;
const LOCAL: &str = concat!(
    r#"{"file":"layer-1","digest":"#,
    r#""0000000000000000000000000000000000000000000000000000000000000001"}"#,
);
const LAYERS: &str = concat!(
    r#"[{"id":"00000000-0000-0000-0000-000000000001","size":1,"key":"key-1","#,
    r#""local":{"file":"layer-1","digest":"#,
    r#""0000000000000000000000000000000000000000000000000000000000000001"}}]"#,
);
const WRITE: &str = concat!(
    r#"{"id":"00000000-0000-0000-0000-0000000003e8","#,
    r#""parent":"00000000-0000-0000-0000-000000000001","#,
    r#""data":"write.data","index":"write.index"}"#,
);

/// The file of `record(1)`.
const TEXT: &str = concat!(
    r#"{"version":2,"boot_id":"boot-a","volume_id":"volume-a","holder":"holder-a","#,
    r#""bind_counter":7,"list_version":3,"node_counter":5,"serve_counter":4,"layers":"#,
    r#"[{"id":"00000000-0000-0000-0000-000000000001","size":1,"key":"key-1","#,
    r#""local":{"file":"layer-1","digest":"#,
    r#""0000000000000000000000000000000000000000000000000000000000000001"}}],"write":"#,
    r#"{"id":"00000000-0000-0000-0000-0000000003e8","#,
    r#""parent":"00000000-0000-0000-0000-000000000001","#,
    r#""data":"write.data","index":"write.index"},"#,
    r#""device_id":9,"owner_tag":11,"phase":"starting","recoveries":[4]}"#,
);

/// Each field of [`TEXT`]: its key, its value, and a value that its type
/// does not take. The last four may be absent.
const FIELDS: [(&str, &str, &str); 22] = [
    ("boot_id", r#""boot-a""#, "1"),
    ("volume_id", r#""volume-a""#, "1"),
    ("holder", r#""holder-a""#, "1"),
    ("bind_counter", "7", r#""7""#),
    ("list_version", "3", r#""3""#),
    ("node_counter", "5", r#""5""#),
    ("layers", LAYERS, "{}"),
    ("id", ID_1, "1"),
    ("size", "1", r#""1""#),
    ("file", r#""layer-1""#, "1"),
    ("write", WRITE, r#""write""#),
    ("id", ID_1000, "1"),
    ("data", r#""write.data""#, "1"),
    ("index", r#""write.index""#, "1"),
    ("device_id", "9", r#""9""#),
    ("owner_tag", "11", r#""11""#),
    ("phase", r#""starting""#, r#""paused""#),
    ("recoveries", "[4]", "{}"),
    ("key", r#""key-1""#, "1"),
    ("local", LOCAL, r#""local""#),
    ("digest", DIGEST_1, "1"),
    ("parent", ID_1, "1"),
];

/// Decodes [`TEXT`] with its one `from` replaced by `to`.
fn swapped(from: &str, to: &str) -> Result<Record, RecordError> {
    assert_eq!(
        TEXT.matches(from).count(),
        1,
        "{from} is not once in the text"
    );
    decode(TEXT.replace(from, to).as_bytes())
}

/// Decodes [`TEXT`] with the field `key`, and the comma that goes with it,
/// replaced by what `change` makes of the field.
fn with_field(
    key: &str,
    value: &str,
    change: impl Fn(&str) -> String,
) -> Result<Record, RecordError> {
    let field = format!("\"{key}\":{value}");
    let before = format!("{field},");
    let field = if TEXT.contains(&before) {
        before
    } else {
        format!(",{field}")
    };
    swapped(&field, &change(&field))
}

/// How the bytes of a file are no record.
pub(crate) fn malformed_as(read: Result<Option<Record>, RecordError>) -> Malformed {
    match read {
        Err(RecordError::Malformed(how)) => how,
        other => panic!("{other:?}"),
    }
}

fn how(decoded: Result<Record, RecordError>) -> Malformed {
    malformed_as(decoded.map(Some))
}

/// The rule that `record` breaks: the same before a write and at a parse.
fn broken(record: &Record) -> Check {
    let check = record.check().unwrap_err();
    assert_refused!(encode(record), RecordError::Invalid(found) if found == check);
    let parsed = decode(&to_bytes(record).unwrap());
    assert_refused!(parsed, RecordError::Invalid(found) if found == check);
    check
}

#[test]
fn a_record_is_written_as_one_fixed_text_and_read_back_equal() {
    assert_eq!(str::from_utf8(&encode(&record(1)).unwrap()), Ok(TEXT));
    let mut sparse = record(2);
    sparse.layers[0].local = None;
    sparse.layers[1].key = None;
    sparse.layers[1].local.as_mut().unwrap().digest = None;
    sparse.volume_id = "é\"\\ ".into();
    let mut records = vec![record(0), record(1), record(MAX_LAYERS as u128), sparse];
    let failed = [FailReason::TriesUsedUp, FailReason::NotOurs].map(Phase::Failed);
    for phase in [Phase::Serving, Phase::Stopping].into_iter().chain(failed) {
        let mut full = record(2);
        full.phase = phase;
        full.recoveries = (1..=MAX_RECOVERIES as u64).collect();
        records.push(full);
    }
    for record in records {
        let bytes = encode(&record).unwrap();
        assert_eq!(decode(&bytes).unwrap(), record);
    }
}

#[test]
fn a_record_with_a_failed_flush_is_read_back_byte_for_byte() {
    let failed = r#"{"failed":"flush_failed"}"#;
    let text = TEXT.replace(r#""starting""#, failed);
    let read = decode(text.as_bytes()).unwrap();
    assert_eq!(read.phase, Phase::Failed(FailReason::FlushFailed));
    assert_eq!(str::from_utf8(&encode(&read).unwrap()), Ok(text.as_str()));
}

/// The phase texts that were written before a flush could be a reason.
#[test]
fn every_record_text_of_the_older_reader_still_reads() {
    let phases = [
        (r#""starting""#, Phase::Starting),
        (r#""serving""#, Phase::Serving),
        (r#""stopping""#, Phase::Stopping),
        (
            r#"{"failed":"tries_used_up"}"#,
            Phase::Failed(FailReason::TriesUsedUp),
        ),
        (
            r#"{"failed":"not_ours"}"#,
            Phase::Failed(FailReason::NotOurs),
        ),
    ];
    for (written, phase) in phases {
        let text = TEXT.replace(r#""starting""#, written);
        let read = decode(text.as_bytes()).unwrap();
        assert_eq!(read.phase, phase);
        assert_eq!(str::from_utf8(&encode(&read).unwrap()), Ok(text.as_str()));
    }
}

#[test]
fn the_write_file_of_a_failed_volume_never_becomes_a_layer() {
    let reasons = [
        FailReason::TriesUsedUp,
        FailReason::NotOurs,
        FailReason::FlushFailed,
    ];
    for reason in reasons {
        assert!(!Phase::Failed(reason).can_seal_write_file(), "{reason:?}");
    }
    for phase in [Phase::Starting, Phase::Serving, Phase::Stopping] {
        assert!(phase.can_seal_write_file(), "{phase:?}");
    }
}

#[test]
fn a_record_at_rest_is_read_back_and_one_that_is_not_keeps_the_old_bytes() {
    let starting = r#""phase":"starting""#;
    let at_rest = TEXT.replace(starting, r#""phase":"stopping","at_rest":true"#);
    let mut rested = record(1);
    rested.phase = Phase::Stopping;
    rested.at_rest = true;
    assert_eq!(str::from_utf8(&encode(&rested).unwrap()), Ok(&*at_rest));
    assert_eq!(decode(at_rest.as_bytes()).unwrap(), rested);

    let not_at_rest = TEXT.replace(starting, r#""phase":"stopping""#);
    rested.at_rest = false;
    for (record, text) in [(record(1), TEXT), (rested, &not_at_rest)] {
        assert_eq!(str::from_utf8(&encode(&record).unwrap()), Ok(text));
        assert_eq!(decode(text.as_bytes()).unwrap(), record);
    }
    let said = |value| at_rest.replace(r#""at_rest":true"#, value);
    let written = said(r#""at_rest":false"#);
    assert_eq!(how(decode(written.as_bytes())), Malformed::OtherBytes);
    let null = said(r#""at_rest":null"#);
    assert_eq!(how(decode(null.as_bytes())), Malformed::Parse);
}

#[test]
fn the_mark_is_refused_in_every_phase_but_stopping() {
    let failed = [
        FailReason::TriesUsedUp,
        FailReason::NotOurs,
        FailReason::FlushFailed,
    ]
    .map(Phase::Failed);
    let mut marked = record(1);
    marked.at_rest = true;
    for phase in [Phase::Starting, Phase::Serving].into_iter().chain(failed) {
        marked.phase = phase;
        assert_eq!(broken(&marked), Check::RestPhase, "{phase:?}");
    }
    marked.phase = Phase::Stopping;
    assert_eq!(marked.check(), Ok(()));
}

#[test]
fn what_is_kept_of_a_replaced_record_is_both_fields_or_neither() {
    for field in ["replaced_owner_tag", "replaced_bind_counter"] {
        let one = format!("{{\"version\":2,\"{field}\":1,");
        let text = TEXT.replacen("{\"version\":2,", &one, 1);
        assert_ne!(text, TEXT);
        assert_eq!(
            how(decode(text.as_bytes())),
            Malformed::OtherBytes,
            "{field}"
        );
    }
}

#[test]
fn another_version_is_refused_with_its_number_before_the_rest_is_read() {
    for found in [
        0,
        1,
        3,
        u64::from(u32::MAX),
        u64::from(u32::MAX) + 1,
        u64::MAX,
    ] {
        let in_record = TEXT.replace("\"version\":2", &format!("\"version\":{found}"));
        let in_other = format!("{{\"later\":[],\"version\":{found}}}");
        for text in [in_record, in_other] {
            let refused = decode(text.as_bytes());
            assert_refused!(refused, RecordError::UnsupportedVersion { found: it } if it == found);
        }
    }
    // A field of this version beside the record is not read before that.
    let other = decode(br#"{"version":3,"replaced_owner_tag":"later"}"#);
    assert_refused!(other, RecordError::UnsupportedVersion { found: 3 });
    for version in "-1 1.0 1.5 1e0 \"1\" null [1] 18446744073709551616".split(' ') {
        let refused = with_field("version", "2", |_| format!("\"version\":{version},"));
        assert_eq!(how(refused), Malformed::Parse, "{version}");
    }
    for change in [|_: &str| String::new(), |field: &str| field.repeat(2)] {
        assert_eq!(how(with_field("version", "2", change)), Malformed::Parse);
    }
}

#[test]
fn a_required_field_that_is_absent_or_null_is_refused() {
    for (key, value, _) in &FIELDS[..18] {
        let absent = with_field(key, value, |_| String::new());
        assert_eq!(how(absent), Malformed::Parse, "{key}");
        let null = with_field(key, value, |field| field.replace(value, "null"));
        assert_eq!(how(null), Malformed::Parse, "{key}");
    }
}

#[test]
fn a_field_that_is_repeated_or_of_another_type_is_refused() {
    for (key, value, other) in FIELDS {
        let repeated = with_field(key, value, |field| field.repeat(2));
        assert_eq!(how(repeated), Malformed::Parse, "{key}");
        let of_other_type = with_field(key, value, |field| field.replace(value, other));
        assert_eq!(how(of_other_type), Malformed::Parse, "{key}");
    }
}

#[test]
fn a_field_that_may_be_absent_is_absent_and_never_null() {
    let absent = |key, value| with_field(key, value, |_| String::new());
    assert_eq!(absent("key", "\"key-1\"").unwrap().layers[0].key, None);
    assert_eq!(absent("local", LOCAL).unwrap().layers[0].local, None);
    let mut layers = absent("digest", DIGEST_1).unwrap().layers;
    assert_eq!(layers.remove(0).local.unwrap().digest, None);
    let no_parent = absent("parent", ID_1);
    assert_refused!(no_parent, RecordError::Invalid(Check::WriteParent));
    for (key, value, _) in &FIELDS[18..21] {
        let null = with_field(key, value, |field| field.replace(value, "null"));
        assert_eq!(how(null), Malformed::OtherBytes, "{key}");
    }
}

#[test]
fn a_file_that_says_the_record_in_other_bytes_is_refused() {
    let id = ID_1000.trim_matches('"');
    let array = format!("[{ID_1000},{ID_1},\"write.data\",\"write.index\"]");
    let in_order = "\"device_id\":9,\"owner_tag\":11";
    let cases = [
        // An unknown field at each level.
        ("\"boot_id\"", "\"extra\":1,\"boot_id\"".to_owned()),
        ("\"size\"", "\"extra\":1,\"size\"".to_owned()),
        ("\"file\"", "\"extra\":1,\"file\"".to_owned()),
        ("\"data\"", "\"extra\":1,\"data\"".to_owned()),
        // An array in the place of a map.
        (LOCAL, format!("[\"layer-1\",{DIGEST_1}]")),
        (WRITE, array),
        // Another spelling of an ID.
        (id, id.to_uppercase()),
        (id, format!("{{{id}}}")),
        (id, id.replace('-', "")),
        (id, format!("urn:uuid:{id}")),
        // Another spelling of a text and of a phase, other spacing and order.
        ("boot-a", "boot-\\u0061".to_owned()),
        ("\"starting\"", "{\"starting\":null}".to_owned()),
        ("\"device_id\":9", "\"device_id\": 9".to_owned()),
        (in_order, "\"owner_tag\":11,\"device_id\":9".to_owned()),
        ("[4]}", "[4]}\n".to_owned()),
    ];
    for (from, to) in cases {
        assert_eq!(how(swapped(from, &to)), Malformed::OtherBytes, "{to}");
    }
    let array = "[1,\"boot-a\",\"volume-a\",7,3,5,[],[],9,11,\"starting\",[]]";
    for array in [array, "[1]", "[2]", "[]"] {
        assert_eq!(how(decode(array.as_bytes())), Malformed::Parse, "{array}");
    }
}

#[test]
fn a_number_is_taken_up_to_the_largest_of_its_type_and_only_as_a_whole_number() {
    let numbers = [
        ("\"bind_counter\":7", u64::MAX),
        ("\"list_version\":3", u64::MAX),
        ("\"node_counter\":5", u64::MAX),
        ("\"size\":1", u64::MAX),
        ("\"owner_tag\":11", u64::MAX),
        ("\"recoveries\":[4", u64::MAX),
        ("\"device_id\":9", u32::MAX.into()),
    ];
    for (field, largest) in numbers {
        let key = field.trim_end_matches(|digit: char| digit.is_ascii_digit());
        let text = TEXT.replace(field, &format!("{key}{largest}"));
        let taken = swapped(field, &format!("{key}{largest}")).unwrap();
        assert_eq!(encode(&taken).unwrap(), text.as_bytes(), "{key}");
        let past = u128::from(largest) + 1;
        for number in format!("{past} 18446744073709551616 -1 -0 1.0 1e3").split(' ') {
            let refused = swapped(field, &format!("{key}{number}"));
            assert_eq!(how(refused), Malformed::Parse, "{key}{number}");
        }
    }
}

#[test]
fn a_file_name_is_one_plain_component_of_at_most_255_bytes() {
    let places: [fn(&mut Record) -> &mut String; 3] = [
        |record| &mut record.layers[0].local.as_mut().unwrap().file,
        |record| &mut record.write.data,
        |record| &mut record.write.index,
    ];
    let longest = format!("a{}", "é".repeat(127));
    assert_eq!(longest.len(), MAX_NAME_BYTES);
    let too_long = "é".repeat(128);
    let bad = [
        "", ".", "..", "a/b", "/", "a\0b", "a\nb", "a\u{7f}", "a\u{85}",
    ];
    let own = [
        RECORD_FILE,
        RECORD_DELETED_FILE,
        PENDING_FILE,
        LOCK_FILE,
        FLUSH_FAILED_FILE,
        &too_long,
    ];
    for place in places {
        let mut named = record(1);
        *place(&mut named) = longest.clone();
        assert_eq!(named.check(), Ok(()));
        for name in bad.into_iter().chain(own) {
            *place(&mut named) = name.into();
            assert_eq!(broken(&named), Check::Name, "{name:?}");
        }
    }
    for (first, second) in [(0, 1), (0, 2), (1, 2)] {
        let mut named = record(1);
        *places[first](&mut named) = "same".into();
        *places[second](&mut named) = "same".into();
        assert_eq!(broken(&named), Check::NameRepeated, "{first} and {second}");
    }
    let mut twice = record(2);
    twice.layers[1].local = twice.layers[0].local.clone();
    assert_eq!(broken(&twice), Check::NameRepeated);
}

#[test]
fn a_text_is_bounded_in_bytes_and_has_no_control_character() {
    type Place = fn(&mut Record) -> &mut String;
    let key: Place = |record| record.layers[0].key.as_mut().unwrap();
    let texts: [(Place, usize, Check); 4] = [
        (|record| &mut record.boot_id, MAX_ID_BYTES, Check::BootId),
        (
            |record| &mut record.volume_id,
            MAX_ID_BYTES,
            Check::VolumeId,
        ),
        (|record| &mut record.holder, MAX_ID_BYTES, Check::Holder),
        (key, MAX_TEXT_BYTES, Check::Key),
    ];
    for (place, most, check) in texts {
        let mut with = record(1);
        *place(&mut with) = "é".repeat(most / 2);
        assert_eq!(with.check(), Ok(()), "{check:?}");
        let too_long = format!("a{}", "é".repeat(most / 2));
        for text in ["", "a\0b", "a\tb", "a\u{9b}", &too_long] {
            *place(&mut with) = text.into();
            assert_eq!(broken(&with), check, "{text:?}");
        }
    }
}

#[test]
fn the_layers_and_the_write_file_obey_the_list_rules() {
    type Spoil = fn(&mut Record);
    let most = MAX_LAYERS as u128;
    let no_source: Spoil = |record| {
        record.layers[0].key = None;
        record.layers[0].local = None;
    };
    let cases: [(u128, Spoil, Check); 9] = [
        (
            most,
            |record| record.layers.insert(0, layer(256)),
            Check::LayerCount,
        ),
        (
            1,
            |record| record.recoveries.resize(MAX_RECOVERIES + 1, 0),
            Check::RecoveryCount,
        ),
        (1, no_source, Check::LayerSource),
        (3, |record| record.layers[0].id = id(2), Check::IdRepeated),
        (3, |record| record.write.id = id(2), Check::IdRepeated),
        (
            0,
            |record| record.write.parent = Some(id(1)),
            Check::WriteParent,
        ),
        (1, |record| record.write.parent = None, Check::WriteParent),
        (
            most,
            |record| record.write.parent = Some(id(1)),
            Check::WriteParent,
        ),
        (
            most,
            |record| record.write.parent = Some(id(999)),
            Check::WriteParent,
        ),
    ];
    for (layers, spoil, check) in cases {
        let mut spoiled = record(layers);
        assert_eq!(spoiled.check(), Ok(()));
        spoil(&mut spoiled);
        assert_eq!(broken(&spoiled), check, "{layers} layers");
    }
}

#[test]
fn an_error_shows_no_byte_of_the_file() {
    let refused = swapped("volume-a", "volume-a\\q").unwrap_err();
    let shown = format!("{refused} {refused:?}");
    assert_eq!(
        shown,
        "the record file is malformed: Parse Malformed(Parse)"
    );
}

/// The record with every limit at its top, each text made of `fill`.
fn largest(fill: char) -> Record {
    let grown = |bytes: usize| fill.to_string().repeat(bytes / fill.len_utf8());
    // The last 16 characters make each name another one.
    let name = |number: usize| -> String {
        let last = (0..16).map(|bit| if number >> bit & 1 == 0 { '"' } else { '\\' });
        grown(MAX_NAME_BYTES - 16).chars().chain(last).collect()
    };
    let mut largest = record(MAX_LAYERS as u128);
    largest.boot_id = grown(MAX_ID_BYTES);
    largest.volume_id = grown(MAX_ID_BYTES);
    largest.holder = grown(MAX_ID_BYTES);
    largest.bind_counter = u64::MAX;
    largest.list_version = u64::MAX;
    largest.node_counter = u64::MAX;
    for (number, layer) in largest.layers.iter_mut().enumerate() {
        layer.size = u64::MAX;
        layer.key = Some(grown(MAX_TEXT_BYTES));
        layer.stored = true;
        let local = layer.local.as_mut().unwrap();
        local.file = name(number);
        assert!(local.digest.is_some());
    }
    assert!(largest.write.parent.is_some());
    largest.write.data = name(MAX_LAYERS);
    largest.write.index = name(MAX_LAYERS + 1);
    largest.device_id = u32::MAX;
    largest.owner_tag = u64::MAX;
    // Longer than any failed phase, together with its flush mark.
    largest.phase = Phase::Stopping;
    largest.flushed_at_stop = true;
    largest.file_system_made = true;
    largest.deleted = true;
    largest.recoveries = vec![u64::MAX; MAX_RECOVERIES];
    largest.serve_counter = u64::MAX;
    largest.coming_write = Some(ComingWrite {
        id: id(1001),
        data: name(MAX_LAYERS + 2),
        index: name(MAX_LAYERS + 3),
        old_data_len: u64::MAX,
        old_index_len: u64::MAX,
        virtual_size: u64::MAX,
        syncing: true,
    });
    largest.held_seal = Some(id(1001));
    largest
}

#[test]
fn the_largest_record_is_705_390_bytes_and_one_more_of_anything_breaks_a_rule() {
    type Grow = fn(&mut Record);
    // By hand: 13 for the version, 269 + 271 + 268 for the three IDs,
    // 3 * 36 for the three counters, 255 layers of 2,750 and their 254
    // commas and the key with its brackets (701,516), 1,143 for the write
    // file, 23 + 33 for the device and the owner, 19 for the phase, 62 for
    // the three marks, 350 for the recoveries, 1,314 for the serve counter,
    // the coming write and the held seal, and 1 for the last brace.
    let quotes = largest('"');
    assert_eq!(quotes.check(), Ok(()));
    let bytes = encode(&quotes).unwrap();
    assert_eq!(bytes.len(), 705_390);
    assert!(bytes.len() < MAX_RECORD_BYTES);
    assert_eq!(decode(&bytes).unwrap(), quotes);
    // The record of a replace keeps two numbers of the old one beside it.
    let replaced = Some(Replaced {
        owner_tag: u64::MAX,
        bind_counter: u64::MAX,
    });
    let after = encode_after(&quotes, replaced).unwrap();
    assert_eq!(after.len(), 705_477);
    assert!(after.len() < MAX_RECORD_BYTES);
    let (record, kept) = decode_after(&after).unwrap();
    assert_eq!(record, quotes);
    let kept = kept.map(|kept| (kept.owner_tag, kept.bind_counter));
    assert_eq!(kept, Some((u64::MAX, u64::MAX)));
    // No character takes more than two bytes for one of its own: the
    // other one that is written as two is the same size, and the rest are
    // smaller.
    assert_eq!(encode(&largest('\\')).unwrap().len(), 705_390);
    assert!(encode(&largest('a')).unwrap().len() < 705_390);
    assert!(encode(&largest('é')).unwrap().len() < 705_390);
    assert!(encode(&largest('\u{10348}')).unwrap().len() < 705_390);
    // The shorter phases and the other reason make a smaller file.
    let mut other = quotes.clone();
    other.phase = Phase::Failed(FailReason::TriesUsedUp);
    other.flushed_at_stop = false;
    assert!(encode(&other).unwrap().len() < 705_390);

    let more: [(Grow, Check); 8] = [
        (|record| record.boot_id.push('"'), Check::BootId),
        (|record| record.volume_id.push('"'), Check::VolumeId),
        (|record| record.holder.push('"'), Check::Holder),
        (
            |record| record.layers[254].key.as_mut().unwrap().push('"'),
            Check::Key,
        ),
        (
            |record| record.layers[254].local.as_mut().unwrap().file.push('"'),
            Check::Name,
        ),
        (|record| record.write.data.push('"'), Check::Name),
        (|record| record.write.index.push('"'), Check::Name),
        (|record| record.recoveries.push(0), Check::RecoveryCount),
    ];
    for (grow, check) in more {
        let mut grown = quotes.clone();
        grow(&mut grown);
        assert_eq!(grown.check(), Err(check));
        assert!(matches!(encode(&grown), Err(RecordError::Invalid(found)) if found == check));
    }
    let mut one_more = quotes.clone();
    let mut layer = one_more.layers[0].clone();
    layer.id = id(256);
    layer.local = None;
    one_more.layers.insert(0, layer);
    assert_eq!(one_more.check(), Err(Check::LayerCount));
    // A digest of 65 characters.
    let mut longer = quotes;
    let digest = longer.layers[0].local.as_mut().unwrap().digest.as_mut();
    digest.unwrap().push('0');
    assert_eq!(longer.check(), Err(Check::Digest));
}

/// A record with an unfinished seal whose new write file is 1001.
fn sealing() -> Record {
    let mut record = record(1);
    record.phase = Phase::Serving;
    record.coming_write = Some(ComingWrite {
        id: id(1001),
        data: "next.data".into(),
        index: "next.index".into(),
        old_data_len: 8192,
        old_index_len: 4096,
        virtual_size: 1 << 30,
        syncing: false,
    });
    record.held_seal = Some(id(1001));
    record
}

#[test]
fn an_unfinished_seal_is_written_last_and_a_record_without_one_reads_as_before() {
    let tail = concat!(
        r#","coming_write":{"id":"00000000-0000-0000-0000-0000000003e9","#,
        r#""data":"next.data","index":"next.index","old_data_len":8192,"#,
        r#""old_index_len":4096,"virtual_size":1073741824},"#,
        r#""held_seal":"00000000-0000-0000-0000-0000000003e9"}"#,
    );
    let old = TEXT.replace(r#""phase":"starting""#, r#""phase":"serving""#);
    let new = format!("{}{tail}", old.strip_suffix('}').unwrap());
    assert_eq!(encode(&sealing()).unwrap(), new.as_bytes());
    assert_eq!(decode(new.as_bytes()).unwrap(), sealing());
    let read = decode(TEXT.as_bytes()).unwrap();
    assert_eq!((read.coming_write, read.held_seal), (None, None));
}

#[test]
fn an_unfinished_seal_uses_no_id_and_no_name_twice_and_no_record_at_rest_has_one() {
    let with = |change: fn(&mut ComingWrite)| {
        let mut record = sealing();
        change(record.coming_write.as_mut().unwrap());
        broken(&record)
    };
    assert_eq!(with(|coming| coming.id = id(1000)), Check::IdRepeated);
    assert_eq!(with(|coming| coming.id = id(1)), Check::IdRepeated);
    assert_eq!(
        with(|coming| coming.data = "write.data".into()),
        Check::NameRepeated
    );
    assert_eq!(
        with(|coming| coming.index = "layer-1".into()),
        Check::NameRepeated
    );
    assert_eq!(with(|coming| coming.data = "a/b".into()), Check::Name);
    let mut rested = sealing();
    rested.phase = Phase::Stopping;
    rested.at_rest = true;
    assert_eq!(broken(&rested), Check::SealAtRest);
}
