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
        local: Some(local),
        object: None,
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
        recoveries: vec![4],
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
    r#"{"version":1,"boot_id":"boot-a","volume_id":"volume-a","holder":"holder-a","#,
    r#""bind_counter":7,"list_version":3,"node_counter":5,"layers":"#,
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
        let one = format!("{{\"version\":1,\"{field}\":1,");
        let text = TEXT.replacen("{\"version\":1,", &one, 1);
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
    for found in [0, 2, u64::from(u32::MAX), u64::from(u32::MAX) + 1, u64::MAX] {
        let in_record = TEXT.replace("\"version\":1", &format!("\"version\":{found}"));
        let in_other = format!("{{\"later\":[],\"version\":{found}}}");
        for text in [in_record, in_other] {
            let refused = decode(text.as_bytes());
            assert_refused!(refused, RecordError::UnsupportedVersion { found: it } if it == found);
        }
    }
    // A field of this version beside the record is not read before that.
    let other = decode(br#"{"version":2,"replaced_owner_tag":"later"}"#);
    assert_refused!(other, RecordError::UnsupportedVersion { found: 2 });
    for version in "-1 1.0 1.5 1e0 \"1\" null [1] 18446744073709551616".split(' ') {
        let refused = with_field("version", "1", |_| format!("\"version\":{version},"));
        assert_eq!(how(refused), Malformed::Parse, "{version}");
    }
    for change in [|_: &str| String::new(), |field: &str| field.repeat(2)] {
        assert_eq!(how(with_field("version", "1", change)), Malformed::Parse);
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
        let digest = local.digest.clone().unwrap();
        layer.object = Some(ObjectFacts {
            etag: grown(MAX_ID_BYTES),
            sha256: digest.clone(),
            meta_sha256: digest,
        });
    }
    assert!(largest.write.parent.is_some());
    largest.write.data = name(MAX_LAYERS);
    largest.write.index = name(MAX_LAYERS + 1);
    largest.device_id = u32::MAX;
    largest.owner_tag = u64::MAX;
    largest.phase = Phase::Failed(FailReason::TriesUsedUp);
    largest.recoveries = vec![u64::MAX; MAX_RECOVERIES];
    largest
}

#[test]
fn the_largest_record_is_814_700_bytes_and_one_more_of_anything_breaks_a_rule() {
    type Grow = fn(&mut Record);
    // The layers carry `stored` and `object`, 448 bytes more in each. The
    // rest by hand: 13 for the version, 269 + 271 + 268 for the three IDs,
    // 3 * 36 for the three counters, 255 layers of 2,736 and their 254
    // commas and the key with its brackets (697,946), 1,143 for the write
    // file, 23 + 33 for the device and the owner, 35 for the phase, 350
    // for the recoveries and 1 for the last brace.
    let quotes = largest('"');
    assert_eq!(quotes.check(), Ok(()));
    let bytes = encode(&quotes).unwrap();
    assert_eq!(bytes.len(), 814_700);
    assert!(bytes.len() < MAX_RECORD_BYTES);
    assert_eq!(decode(&bytes).unwrap(), quotes);
    // The record of a replace keeps two numbers of the old one beside it.
    let replaced = Some(Replaced {
        owner_tag: u64::MAX,
        bind_counter: u64::MAX,
    });
    let after = encode_after(&quotes, replaced).unwrap();
    assert_eq!(after.len(), 814_787);
    assert!(after.len() < MAX_RECORD_BYTES);
    let (record, kept) = decode_after(&after).unwrap();
    assert_eq!(record, quotes);
    let kept = kept.map(|kept| (kept.owner_tag, kept.bind_counter));
    assert_eq!(kept, Some((u64::MAX, u64::MAX)));
    // No character takes more than two bytes for one of its own: the
    // other one that is written as two is the same size, and the rest are
    // smaller.
    assert_eq!(encode(&largest('\\')).unwrap().len(), 814_700);
    assert!(encode(&largest('a')).unwrap().len() < 814_700);
    assert!(encode(&largest('é')).unwrap().len() < 814_700);
    assert!(encode(&largest('\u{10348}')).unwrap().len() < 814_700);
    // The shorter phases and the other reason make a smaller file.
    let mut other = quotes.clone();
    other.phase = Phase::Failed(FailReason::NotOurs);
    assert!(encode(&other).unwrap().len() < 814_700);
    // Without the two fields the file has the size that it had before them.
    let mut before = quotes.clone();
    for layer in &mut before.layers {
        layer.stored = false;
        layer.object = None;
    }
    assert_eq!(encode(&before).unwrap().len(), 700_460);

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

/// A volume directory with its end directory, the path of the mark, and the
/// text of a mark that reads.
fn end_directory() -> (tempfile::TempDir, std::path::PathBuf, &'static str) {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(END_DIR)).unwrap();
    let path = root.path().join(END_DIR).join(END_MARK_FILE);
    (
        root,
        path,
        "v2 7 9 a-boot 0190000000007000800000000000000a\n",
    )
}

#[test]
fn a_written_end_mark_is_read_until_it_is_cleared() {
    let (root, _, _) = end_directory();
    let mark = EndMark {
        device_id: 7,
        owner_tag: 9,
        boot_id: "a-boot".to_owned(),
    };
    let published = write_end_mark(root.path(), &mark).unwrap();
    assert_eq!(published.mark, mark);
    let read = read_end_mark(root.path()).unwrap();
    assert_eq!(read, Some(published.clone()));
    assert!(clear_end_mark(root.path(), &published).unwrap());
    assert_eq!(read_end_mark(root.path()).unwrap(), None);
}

#[test]
fn an_end_mark_of_format_v1_is_refused_by_name_and_kept() {
    let (root, path, _) = end_directory();
    std::fs::write(&path, "v1 7 9 a-boot\n").unwrap();
    let refused = read_end_mark(root.path()).unwrap_err();
    assert!(refused.to_string().contains("format v1"), "{refused}");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "v1 7 9 a-boot\n");
}

#[test]
fn a_link_in_place_of_the_end_mark_is_not_followed() {
    let (root, path, text) = end_directory();
    let other = root.path().join("other");
    std::fs::write(&other, text).unwrap();
    std::os::unix::fs::symlink(&other, path).unwrap();
    read_end_mark(root.path()).unwrap_err();
}

#[test]
fn a_link_in_place_of_the_end_directory_is_not_followed() {
    let (root, path, text) = end_directory();
    std::fs::write(path, text).unwrap();
    let other = root.path().join("other");
    std::fs::rename(root.path().join(END_DIR), &other).unwrap();
    std::os::unix::fs::symlink(&other, root.path().join(END_DIR)).unwrap();
    read_end_mark(root.path()).unwrap_err();
}

/// A read of a FIFO with no writer would not return.
#[test]
fn a_fifo_in_place_of_the_end_mark_is_an_error_at_once() {
    let (root, path, _) = end_directory();
    nix::unistd::mkfifo(&path, nix::sys::stat::Mode::S_IRWXU).unwrap();
    let (answer, answered) = std::sync::mpsc::channel();
    let directory = root.path().to_owned();
    std::thread::spawn(move || answer.send(read_end_mark(&directory).is_err()));
    let limit = std::time::Duration::from_secs(5);
    assert_eq!(answered.recv_timeout(limit), Ok(true));
}

#[test]
fn a_directory_in_place_of_the_end_mark_is_an_error() {
    let (root, path, _) = end_directory();
    std::fs::create_dir(path).unwrap();
    read_end_mark(root.path()).unwrap_err();
}

#[test]
fn an_end_mark_that_is_too_long_is_an_error() {
    let (root, path, text) = end_directory();
    std::fs::write(path, format!("{text}{}", " ".repeat(300))).unwrap();
    read_end_mark(root.path()).unwrap_err();
}

/// Another user of the group reads the mark, also when its writer's umask or a
/// file left behind would not let it.
#[test]
fn an_end_mark_is_readable_by_the_group() {
    use std::os::unix::fs::PermissionsExt as _;

    let directory = tempfile::tempdir().unwrap();
    let end = directory.path().join(END_DIR);
    std::fs::create_dir(&end).unwrap();
    let left = end.join(END_MARK_FILE);
    std::fs::write(&left, b"").unwrap();
    std::fs::set_permissions(&left, std::fs::Permissions::from_mode(0o600)).unwrap();
    let mark = EndMark {
        device_id: 1,
        owner_tag: 7,
        boot_id: "boot".to_owned(),
    };
    write_end_mark(directory.path(), &mark).unwrap();
    let written = std::fs::metadata(end.join(END_MARK_FILE)).unwrap();
    assert_eq!(written.permissions().mode() & 0o777, 0o640);
    let read = read_end_mark(directory.path()).unwrap();
    assert_eq!(read.map(|read| read.mark), Some(mark));
}

/// The writer makes its file anew: a link left at the name is replaced, and what
/// it names is left as it was.
#[test]
fn an_end_mark_is_not_written_through_a_link() {
    let directory = tempfile::tempdir().unwrap();
    let end = directory.path().join(END_DIR);
    std::fs::create_dir(&end).unwrap();
    let other = directory.path().join("other");
    std::fs::write(&other, b"kept").unwrap();
    std::os::unix::fs::symlink(&other, end.join(END_MARK_FILE)).unwrap();
    let mark = EndMark {
        device_id: 1,
        owner_tag: 7,
        boot_id: "boot".to_owned(),
    };
    write_end_mark(directory.path(), &mark).unwrap();
    assert_eq!(std::fs::read(&other).unwrap(), b"kept");
    let read = read_end_mark(directory.path()).unwrap();
    assert_eq!(read.map(|read| read.mark), Some(mark));
}

/// A word that cannot be opened cannot be locked, and it may say failed.
#[test]
fn a_removal_keeps_a_word_that_it_cannot_open() {
    use std::os::unix::fs::PermissionsExt as _;

    if !pplx_space_test_env::unprivileged_or_skip("be refused a file of mode 000") {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("word");
    let opened = temp.path().join("opened");
    let run = crate::RunMark::create(&path, 7, "made-up-boot", &opened)
        .unwrap()
        .run_id();
    crate::set_run_mark_failed(&path).unwrap();
    let mode = |bits| std::fs::set_permissions(&path, std::fs::Permissions::from_mode(bits));
    mode(0o000).unwrap();
    let refused = std::fs::File::open(&path).unwrap_err();
    assert_eq!(refused.kind(), std::io::ErrorKind::PermissionDenied);
    let removed = crate::remove_run_mark_unless_failed(&path, crate::WordOf::Run(run));
    mode(0o600).unwrap();
    removed.unwrap_err();
    let left = crate::read_run_mark(&path).unwrap().unwrap().word;
    assert_eq!(left, crate::RunWord::Failed);
}

/// The memory of this process is a plain file that opens and locks, and a read
/// at its start gives an I/O error.
#[cfg(target_os = "linux")]
#[test]
fn a_removal_keeps_a_word_that_it_cannot_read() {
    let path = std::path::Path::new("/proc/self/mem");
    let unread = crate::look_at_run_mark(path).unwrap_err();
    assert_ne!(unread.kind(), std::io::ErrorKind::InvalidData);
    let run = crate::WordOf::Run(crate::RunId(uuid::Uuid::now_v7()));
    let refused = crate::remove_run_mark_unless_failed(path, run).unwrap_err();
    assert!(refused.to_string().contains("can't read"), "{refused}");
}

#[test]
fn a_held_word_replaced_at_its_path_is_not_good_while_another_name_keeps_it() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("word");
    let other = temp.path().join("other");
    let opened = temp.path().join("opened");
    let mark = crate::RunMark::create(&path, 7, "made-up-boot", &opened).unwrap();
    std::fs::hard_link(&path, temp.path().join("kept")).unwrap();
    drop(crate::RunMark::create(&other, 8, "made-up-boot", &opened).unwrap());
    std::fs::rename(&other, &path).unwrap();
    assert!(!mark.reads_good());
    assert!(mark.is_failed().unwrap());
}

#[cfg(target_os = "linux")]
#[test]
fn a_removal_that_waited_reads_the_word_that_is_at_the_path_now() {
    let temp = tempfile::tempdir().unwrap();
    let folder = temp.path().canonicalize().unwrap();
    let path = folder.join("word");
    let other = folder.join("other");
    let opened = folder.join("opened");
    drop(crate::RunMark::create(&path, 7, "made-up-boot", &opened).unwrap());
    std::fs::hard_link(&path, temp.path().join("kept")).unwrap();
    drop(crate::RunMark::create(&other, 8, "made-up-boot", &opened).unwrap());
    crate::set_run_mark_failed(&other).unwrap();
    // The run of the word that is replaced: read from it, the removal would
    // take the path's new word away.
    let of = crate::WordOf::Run(crate::read_run_mark(&path).unwrap().unwrap().run);
    let removed = std::thread::scope(|scope| {
        // Locked in here: a panic drops the lock before the scope joins.
        let held = std::fs::File::open(&path).unwrap();
        held.lock().unwrap();
        let removal = scope.spawn(|| crate::remove_run_mark_unless_failed(&path, of));
        crate::run_mark::tests::wait_for_second_open(&path);
        std::fs::rename(&other, &path).unwrap();
        held.unlock().unwrap();
        removal.join().unwrap()
    });
    assert!(!removed.unwrap());
    let left = crate::read_run_mark(&path).unwrap().unwrap().word;
    assert_eq!(left, crate::RunWord::Failed);
}
