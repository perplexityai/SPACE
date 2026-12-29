use super::*;

/// `btrfs send` of a read-only snapshot holding one synthetic text file,
/// captured from a real kernel: header, `SUBVOL`, `MKFILE`, two `WRITE`s and
/// metadata commands, then `END`.
const STREAM: &[u8] = include_bytes!("../../fixtures/btrfs_send_v1.stream");

fn check(pieces: &[&[u8]]) -> Result<(), FramingError> {
    let mut framing = SendStreamFraming::new();
    for piece in pieces {
        framing.feed(piece)?;
    }
    framing.finish()
}

#[test]
fn crc_matches_the_kernel_send_parameters() {
    assert_eq!(CRC32C.checksum(b"123456789"), CRC32C_RAW.check);
}

#[test]
fn a_kernel_stream_passes_however_it_is_chunked() {
    assert_eq!(check(&[STREAM]), Ok(()));
    let bytes: Vec<&[u8]> = STREAM.chunks(1).collect();
    assert_eq!(check(&bytes), Ok(()));
}

/// Every split point, dealt round-robin across one case per shard, since
/// each split re-checks the whole stream.
const SPLIT_SHARDS: usize = 32;

#[rstest::rstest]
fn a_kernel_stream_passes_split_anywhere(
    #[values(
        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
        25, 26, 27, 28, 29, 30, 31
    )]
    shard: usize,
) {
    for split in (shard..=STREAM.len()).step_by(SPLIT_SHARDS) {
        let (head, tail) = STREAM.split_at(split);
        assert_eq!(check(&[head, tail]), Ok(()), "split at {split}");
    }
}

/// A restarted send: the partial first stream stops inside a command, and the
/// restart's complete stream follows it.
#[test]
fn a_restarted_send_fails_at_the_interrupted_command() {
    let cut = STREAM.len() / 2;
    let restarted = [&STREAM[..cut], STREAM].concat();
    assert!(matches!(
        check(&[&restarted]),
        Err(FramingError::Crc { offset, .. }) if (offset as usize) < cut
    ));
}

#[test]
fn a_second_stream_after_end_fails() {
    assert_eq!(
        check(&[STREAM, STREAM]),
        Err(FramingError::DataAfterEnd {
            offset: STREAM.len() as u64
        })
    );
}

#[test]
fn a_stream_without_its_end_fails() {
    assert!(matches!(
        check(&[&STREAM[..STREAM.len() - 1]]),
        Err(FramingError::Truncated { .. })
    ));
    assert!(matches!(
        check(&[]),
        Err(FramingError::Truncated { offset: 0 })
    ));
}

#[test]
fn a_corrupted_byte_fails_its_command() {
    let mut corrupted = STREAM.to_vec();
    let middle = corrupted.len() / 2;
    corrupted[middle] ^= 0x01;
    assert!(matches!(
        check(&[&corrupted]),
        Err(FramingError::Crc { .. })
    ));
}

#[test]
fn a_stream_without_the_header_fails() {
    assert_eq!(check(&[&STREAM[1..]]), Err(FramingError::BadMagic));
}

#[test]
fn only_v1_commands_are_accepted_even_under_a_v1_header() {
    // The receiver dispatches commands independently of the header version.
    // In particular, a v1 label must not admit ENCODED_WRITE (25). Each
    // command follows the stream's subvolume, so the command gate alone
    // decides.
    for version in [1_u32, 2, 3] {
        for cmd in [0_u16, 22, 23, 24, 25, u16::MAX] {
            let commands = stream_of(&[SUBVOL, (cmd, &[])]);
            let stream = [
                &MAGIC[..],
                &version.to_le_bytes(),
                &commands[STREAM_HEADER..],
            ]
            .concat();
            let accepted = version == 1 && cmd == 22;
            let result = check(&[&stream]);
            assert_eq!(result.is_ok(), accepted, "version={version}, command={cmd}");
            if version == 1 && !accepted {
                assert!(
                    matches!(result, Err(FramingError::Command { cmd: got, .. }) if got == cmd),
                    "command={cmd}: {result:?}"
                );
            }
            assert_eq!(
                salvage(&stream).is_some(),
                accepted,
                "salvage version={version}, command={cmd}"
            );
        }
        // Standalone SUBVOL (command 1) is also gated by stream version in both
        // direct framing and salvage.
        let subvol_only = stream_of(&[SUBVOL]);
        let versioned = [
            &MAGIC[..],
            &version.to_le_bytes(),
            &subvol_only[STREAM_HEADER..],
        ]
        .concat();
        let accepted = version == 1;
        assert_eq!(
            check(&[&versioned]).is_ok(),
            accepted,
            "version={version}, standalone SUBVOL"
        );
        assert_eq!(
            salvage(&versioned).is_some(),
            accepted,
            "salvage version={version}, standalone SUBVOL"
        );
    }
}

fn salvage(bytes: &[u8]) -> Option<u64> {
    salvage_until(bytes, &|| false)
}

fn salvage_until(bytes: &[u8], stopped: &dyn Fn() -> bool) -> Option<u64> {
    use std::io::Write;
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(bytes).unwrap();
    last_complete_stream(&file, stopped).unwrap()
}

#[test]
fn a_valid_stream_needs_no_salvage() {
    assert_eq!(salvage(STREAM), Some(0));
}

/// Bytes appended while the search runs are not read: the file is searched
/// to the length it had when the search began.
#[test]
fn the_search_reads_only_what_the_file_held_when_it_began() {
    use std::io::Write;
    let cut = 100;
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&[&STREAM[..cut], STREAM].concat()).unwrap();
    let appender = file.try_clone().unwrap();
    let grown = std::cell::Cell::new(false);
    let grow = || {
        if !grown.replace(true) {
            (&appender)
                .write_all(b"appended after the search began")
                .unwrap();
        }
        false
    };
    assert_eq!(
        last_complete_stream(&file, &grow).unwrap(),
        Some(cut as u64)
    );
}

/// Wherever the kernel interrupted the first send, the restart's complete
/// stream is found where it begins: every cut through the stream header, the
/// first commands and the tail, and a prime stride through the rest.
#[test]
fn a_restarted_send_salvages_its_complete_stream_wherever_it_was_cut() {
    let len = STREAM.len();
    let cuts = (1..len.min(128))
        .chain((128..len).step_by(61))
        .chain(len.saturating_sub(64).max(1)..len);
    for cut in cuts {
        let restarted = [&STREAM[..cut], STREAM].concat();
        assert_eq!(salvage(&restarted), Some(cut as u64), "cut at {cut}");
    }
}

#[test]
fn repeated_restarts_salvage_the_last_complete_stream() {
    let (a, b) = (STREAM.len() / 3, STREAM.len() / 2);
    let restarted = [&STREAM[..a], &STREAM[..b], STREAM].concat();
    assert_eq!(salvage(&restarted), Some((a + b) as u64));
}

#[test]
fn nothing_is_salvaged_without_a_complete_valid_stream() {
    let cut = STREAM.len() / 2;
    assert_eq!(salvage(&[&STREAM[..cut], &STREAM[..cut]].concat()), None);
    let mut corrupted = [&STREAM[..cut], STREAM].concat();
    let last = corrupted.len() - STREAM.len() / 2;
    corrupted[last] ^= 0x01;
    assert_eq!(salvage(&corrupted), None);
    assert_eq!(salvage(&[]), None);
    assert_eq!(salvage(&STREAM[1..]), None);
}

/// A header-shaped prefix that does not start a valid stream is passed over.
#[test]
fn a_header_shaped_prefix_is_not_salvaged() {
    let fake = [&STREAM[..17], b"not a command".as_slice(), STREAM].concat();
    assert_eq!(salvage(&fake), Some(30));
}

/// A stream header split across the scan's reads is still found.
#[test]
fn a_header_across_a_read_boundary_is_found() {
    for before in [
        SALVAGE_CHUNK - 9,
        SALVAGE_CHUNK - 1,
        SALVAGE_CHUNK,
        SALVAGE_CHUNK + 3,
    ] {
        let prefixed = [vec![0u8; before].as_slice(), STREAM].concat();
        assert_eq!(
            salvage(&prefixed),
            Some(before as u64),
            "{before} bytes before"
        );
    }
}

/// Header-shaped runs whose first command fails do not use up the partial
/// stream budget; only the much larger lookalike cap ends the search.
#[test]
fn header_lookalikes_do_not_use_up_the_partial_stream_budget() {
    let lookalike = [&STREAM[..17], b"x".as_slice()].concat();
    for count in [MAX_PARTIAL_STREAMS, MAX_HEADER_LOOKALIKES - 1] {
        let prefixed = [lookalike.repeat(count).as_slice(), STREAM].concat();
        assert_eq!(
            salvage(&prefixed),
            Some((count * lookalike.len()) as u64),
            "{count} lookalikes"
        );
    }
    let prefixed = [lookalike.repeat(MAX_HEADER_LOOKALIKES).as_slice(), STREAM].concat();
    assert_eq!(salvage(&prefixed), None);
}

#[test]
fn the_search_stops_after_its_partial_stream_budget() {
    let cut = STREAM.len() / 2;
    for (count, expected) in [
        (
            MAX_PARTIAL_STREAMS - 1,
            Some(((MAX_PARTIAL_STREAMS - 1) * cut) as u64),
        ),
        (MAX_PARTIAL_STREAMS, None),
    ] {
        let restarted = [STREAM[..cut].repeat(count).as_slice(), STREAM].concat();
        assert_eq!(salvage(&restarted), expected, "{count} partial streams");
    }
}

/// A stop requested mid-search ends it without a salvage, even when a
/// complete stream follows.
#[test]
fn a_stopped_search_salvages_nothing() {
    let restarted = [&STREAM[..STREAM.len() / 2], STREAM].concat();
    assert_eq!(salvage_until(&restarted, &|| true), None);
    let checks = std::cell::Cell::new(0);
    let stop_after_first_read = || {
        checks.set(checks.get() + 1);
        checks.get() > 1
    };
    assert_eq!(salvage_until(&restarted, &stop_after_first_read), None);
}

/// A stream whose first command is `cmd` with the given attributes and a valid
/// CRC, as `incremental_parent_uuid` reads it.
fn stream_starting_with(cmd: u16, attrs: &[(u16, &[u8])]) -> tempfile::NamedTempFile {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), stream_of(&[(cmd, attrs)])).unwrap();
    file
}

/// An incremental stream names its parent by the `CLONE_UUID` of its first
/// command, `SNAPSHOT`; a full stream, which starts with `SUBVOL`, has none.
#[test]
fn an_incremental_stream_names_its_parent_s_received_uuid() {
    let full = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(full.path(), STREAM).unwrap();
    assert_eq!(
        incremental_parent_uuid(&std::fs::File::open(full.path()).unwrap()).unwrap(),
        None
    );

    let parent = uuid::Uuid::from_bytes([7; 16]);
    let incremental = stream_starting_with(
        SNAPSHOT_COMMAND,
        &[
            (15, b"subvol"),
            (1, &[1; 16]),
            (2, &5u64.to_le_bytes()),
            (CLONE_UUID_ATTR, parent.as_bytes()),
            (21, &3u64.to_le_bytes()),
        ],
    );
    assert_eq!(
        incremental_parent_uuid(&std::fs::File::open(incremental.path()).unwrap()).unwrap(),
        Some(parent)
    );

    let unnamed = stream_starting_with(SNAPSHOT_COMMAND, &[(15, b"subvol"), (1, &[1; 16])]);
    incremental_parent_uuid(&std::fs::File::open(unnamed.path()).unwrap()).unwrap_err();
    let other = stream_starting_with(3, &[(15, b"file")]);
    incremental_parent_uuid(&std::fs::File::open(other.path()).unwrap()).unwrap_err();
    // A SUBVOL names no parent, but its attributes must still be well formed.
    let full = stream_starting_with(SUBVOL_COMMAND, &[(15, b"subvol"), (1, &[1; 16])]);
    assert_eq!(
        incremental_parent_uuid(&std::fs::File::open(full.path()).unwrap()).unwrap(),
        None
    );
    let malformed = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        malformed.path(),
        stream_of_payloads(&[(SUBVOL_COMMAND, &[0])]),
    )
    .unwrap();
    incremental_parent_uuid(&std::fs::File::open(malformed.path()).unwrap()).unwrap_err();
    // A first command that fails its CRC names nothing.
    let mut corrupted = std::fs::read(incremental.path()).unwrap();
    corrupted[STREAM_HEADER + COMMAND_HEADER] ^= 1;
    let corrupt = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(corrupt.path(), corrupted).unwrap();
    incremental_parent_uuid(&std::fs::File::open(corrupt.path()).unwrap()).unwrap_err();
}

/// A command and its attributes.
type Command<'a> = (u16, &'a [(u16, &'a [u8])]);

/// One stream of `commands`, each with its CRC, followed by `END`.
fn stream_of(commands: &[Command<'_>]) -> Vec<u8> {
    let payloads: Vec<(u16, Vec<u8>)> = commands
        .iter()
        .map(|(cmd, attrs)| (*cmd, encode(attrs)))
        .collect();
    let payloads: Vec<(u16, &[u8])> = payloads
        .iter()
        .map(|(cmd, payload)| (*cmd, payload.as_slice()))
        .collect();
    stream_of_payloads(&payloads)
}

fn encode(attrs: &[(u16, &[u8])]) -> Vec<u8> {
    let mut payload = Vec::new();
    for (attr, value) in attrs {
        payload.extend(attr.to_le_bytes());
        payload.extend(u16::try_from(value.len()).unwrap().to_le_bytes());
        payload.extend_from_slice(value);
    }
    payload
}

/// One stream of commands with the given raw payloads, then `END`.
fn stream_of_payloads(commands: &[(u16, &[u8])]) -> Vec<u8> {
    let mut stream = MAGIC.to_vec();
    stream.extend(1_u32.to_le_bytes());
    for (cmd, payload) in commands
        .iter()
        .chain(std::iter::once(&(END_COMMAND, &[][..])))
    {
        let mut header = [0_u8; 10];
        header[..4].copy_from_slice(&u32::try_from(payload.len()).unwrap().to_le_bytes());
        header[4..6].copy_from_slice(&cmd.to_le_bytes());
        let mut digest = CRC32C.digest();
        digest.update(&header);
        digest.update(payload);
        header[6..10].copy_from_slice(&digest.finalize().to_le_bytes());
        stream.extend(header);
        stream.extend_from_slice(payload);
    }
    stream
}

fn check_expecting(parent: Option<&[u8]>, stream: &[u8]) -> Result<(), FramingError> {
    let parent = parent.map(|parent| uuid::Uuid::from_slice(parent).unwrap());
    let mut framing = SendStreamFraming::expecting_parent(parent);
    framing.feed(stream)?;
    framing.finish()
}

const OWN: &[u8] = &[1; 16];
const PARENT: &[u8] = &[7; 16];
const OTHER: &[u8] = &[9; 16];
const SNAPSHOT: Command<'static> = (
    SNAPSHOT_COMMAND,
    &[(15, b"subvol"), (1, OWN), (CLONE_UUID_ATTR, PARENT)],
);
const SUBVOL: Command<'static> = (SUBVOL_COMMAND, &[(15, b"subvol"), (1, OWN)]);

fn clone_from<'a>(source: &'a [u8], path: &'a [u8]) -> [(u16, &'a [u8]); 3] {
    [
        (15, b"rootfs.ext4"),
        (CLONE_UUID_ATTR, source),
        (CLONE_PATH_ATTR, path),
    ]
}

#[test]
fn a_command_creating_a_special_file_is_rejected() {
    for cmd in [MKNOD_COMMAND, MKFIFO_COMMAND, MKSOCK_COMMAND] {
        let stream = stream_of(&[SNAPSHOT, (cmd, &[(15, b"dev")])]);
        assert!(
            matches!(
                check(&[&stream]),
                Err(FramingError::SpecialFile { cmd: rejected, .. }) if rejected == cmd
            ),
            "command {cmd}"
        );
        assert_eq!(salvage(&stream), None, "command {cmd}");
    }
}

#[test]
fn a_clone_from_the_stream_s_parent_or_itself_passes() {
    let incremental = stream_of(&[
        SNAPSHOT,
        (CLONE_COMMAND, &clone_from(PARENT, b"rootfs.ext4")),
        (CLONE_COMMAND, &clone_from(PARENT, b"dir/rootfs.ext4")),
        (CLONE_COMMAND, &clone_from(PARENT, b"./a..b/c..")),
        (CLONE_COMMAND, &clone_from(OWN, b"rootfs.ext4")),
    ]);
    assert_eq!(check(&[&incremental]), Ok(()));
    assert_eq!(salvage(&incremental), Some(0));

    let full = stream_of(&[
        SUBVOL,
        (CLONE_COMMAND, &clone_from(OWN, b"rootfs.ext4")),
        (CLONE_COMMAND, &clone_from(OWN, b"dir/copy.ext4")),
    ]);
    assert_eq!(check(&[&full]), Ok(()));
    assert_eq!(salvage(&full), Some(0));
}

#[test]
fn a_clone_from_another_subvolume_is_rejected() {
    let rejected = |commands: &[Command<'_>]| {
        matches!(
            check(&[&stream_of(commands)]),
            Err(FramingError::CloneSource { .. })
        )
    };
    assert!(rejected(&[
        SNAPSHOT,
        (CLONE_COMMAND, &clone_from(OTHER, b"rootfs.ext4"))
    ]));
    // A full stream has no parent to clone from, only its own UUID.
    for source in [PARENT, OTHER] {
        assert!(rejected(&[
            SUBVOL,
            (CLONE_COMMAND, &clone_from(source, b"rootfs.ext4"))
        ]));
    }
    // Without an own UUID on the first command, even a self-clone has no anchor.
    assert!(rejected(&[
        (SUBVOL_COMMAND, &[(15, b"subvol")]),
        (CLONE_COMMAND, &clone_from(OWN, b"rootfs.ext4"))
    ]));
    // A clone without a source is refused rather than left to the receiver.
    assert!(rejected(&[
        SNAPSHOT,
        (CLONE_COMMAND, &[(CLONE_PATH_ATTR, b"rootfs.ext4")])
    ]));
}

#[test]
fn a_clone_path_leaving_the_parent_is_rejected() {
    let paths: [&[u8]; 9] = [
        b"",
        b".",
        b"./",
        b"./.",
        b"../rootfs.ext4",
        b"dir/../../rootfs.ext4",
        b"/rootfs.ext4",
        b"rootfs.ext4\0",
        b"..",
    ];
    for path in paths {
        for (first, source) in [(SNAPSHOT, PARENT), (SNAPSHOT, OWN), (SUBVOL, OWN)] {
            let stream = stream_of(&[first, (CLONE_COMMAND, &clone_from(source, path))]);
            assert!(
                matches!(check(&[&stream]), Err(FramingError::ClonePath { .. })),
                "{path:?}"
            );
        }
    }
    let unnamed = stream_of(&[SNAPSHOT, (CLONE_COMMAND, &[(CLONE_UUID_ATTR, PARENT)])]);
    assert!(matches!(
        check(&[&unnamed]),
        Err(FramingError::ClonePath { .. })
    ));
}

#[test]
fn a_repeated_or_malformed_attribute_is_rejected() {
    let attributes = |commands: &[Command<'_>]| {
        matches!(
            check(&[&stream_of(commands)]),
            Err(FramingError::Attributes { .. })
        )
    };
    // The receiver takes the last of a repeated attribute.
    assert!(attributes(&[(
        SNAPSHOT_COMMAND,
        &[
            (15, b"subvol"),
            (CLONE_UUID_ATTR, PARENT),
            (CLONE_UUID_ATTR, OTHER)
        ]
    )]));
    assert!(attributes(&[
        SNAPSHOT,
        (
            CLONE_COMMAND,
            &[
                (CLONE_UUID_ATTR, PARENT),
                (CLONE_PATH_ATTR, b"rootfs.ext4"),
                (CLONE_PATH_ATTR, b"../rootfs.ext4")
            ]
        )
    ]));
    // A SNAPSHOT without a parent, or with one of the wrong size; or a
    // SUBVOL/SNAPSHOT with a malformed own UUID.
    assert!(attributes(&[(SNAPSHOT_COMMAND, &[(15, b"subvol")])]));
    assert!(attributes(&[(
        SNAPSHOT_COMMAND,
        &[(15, b"subvol"), (CLONE_UUID_ATTR, &[7; 15])]
    )]));
    assert!(attributes(&[(
        SUBVOL_COMMAND,
        &[(15, b"subvol"), (UUID_ATTR, &[1; 15])]
    )]));
    assert!(attributes(&[(
        SNAPSHOT_COMMAND,
        &[
            (15, b"subvol"),
            (UUID_ATTR, &[1; 15]),
            (CLONE_UUID_ATTR, PARENT)
        ]
    )]));
    // Bytes after the last attribute that do not form one.
    let mut payload = encode(SNAPSHOT.1);
    payload.extend_from_slice(&[CLONE_UUID_ATTR as u8, 0, 16]);
    assert!(matches!(
        check(&[&stream_of_payloads(&[(SNAPSHOT_COMMAND, &payload)])]),
        Err(FramingError::Attributes { .. })
    ));
    // The parent lookup the receiver is prepared with reads it the same way.
    let repeated = stream_starting_with(
        SNAPSHOT_COMMAND,
        &[
            (15, b"subvol"),
            (CLONE_UUID_ATTR, PARENT),
            (CLONE_UUID_ATTR, OTHER),
        ],
    );
    incremental_parent_uuid(&std::fs::File::open(repeated.path()).unwrap()).unwrap_err();
    let short_subvol_uuid =
        stream_starting_with(SUBVOL_COMMAND, &[(15, b"subvol"), (UUID_ATTR, &[1; 15])]);
    assert_eq!(
        incremental_parent_uuid(&std::fs::File::open(short_subvol_uuid.path()).unwrap())
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidData
    );
    let short_snapshot_uuid = stream_starting_with(
        SNAPSHOT_COMMAND,
        &[
            (15, b"subvol"),
            (UUID_ATTR, &[1; 15]),
            (CLONE_UUID_ATTR, PARENT),
        ],
    );
    assert_eq!(
        incremental_parent_uuid(&std::fs::File::open(short_snapshot_uuid.path()).unwrap())
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidData
    );
    // An absent A_UUID remains accepted by both readers.
    let no_uuid_subvol = stream_starting_with(SUBVOL_COMMAND, &[(15, b"subvol")]);
    assert_eq!(
        incremental_parent_uuid(&std::fs::File::open(no_uuid_subvol.path()).unwrap()).unwrap(),
        None
    );
    check(&[&stream_of(&[(SUBVOL_COMMAND, &[(15, b"subvol")])])]).unwrap();
}

#[test]
fn only_one_initial_subvol_or_snapshot_is_accepted() {
    let subvolume = |commands: &[Command<'_>]| {
        let stream = stream_of(commands);
        matches!(check(&[&stream]), Err(FramingError::Subvolume { .. }))
            && salvage(&stream).is_none()
    };
    // The receiver starts another subvolume at a later SNAPSHOT or SUBVOL.
    assert!(subvolume(&[
        SNAPSHOT,
        (
            SNAPSHOT_COMMAND,
            &[(15, b"other"), (CLONE_UUID_ATTR, OTHER)]
        )
    ]));
    assert!(subvolume(&[SNAPSHOT, SUBVOL]));
    assert!(subvolume(&[SUBVOL, SNAPSHOT]));
    // The first command starts the stream's subvolume.
    assert!(subvolume(&[(3, &[(15, b"file")])]));
    assert!(subvolume(&[(3, &[(15, b"file")]), SNAPSHOT]));
}

#[test]
fn a_receive_prepared_for_a_parent_accepts_only_streams_naming_it() {
    let incremental = stream_of(&[
        SNAPSHOT,
        (CLONE_COMMAND, &clone_from(PARENT, b"rootfs.ext4")),
    ]);
    let full = stream_of(&[SUBVOL]);
    assert_eq!(check_expecting(Some(PARENT), &incremental), Ok(()));
    assert!(matches!(
        check_expecting(Some(OTHER), &incremental),
        Err(FramingError::Parent { .. })
    ));
    assert!(matches!(
        check_expecting(None, &incremental),
        Err(FramingError::Parent { .. })
    ));
    assert_eq!(check_expecting(None, &full), Ok(()));
    assert!(matches!(
        check_expecting(Some(PARENT), &full),
        Err(FramingError::Parent { .. })
    ));
}

/// A restarted send's salvage receives the complete stream that follows the
/// partial one. It must name the parent the receive was prepared for.
#[test]
fn a_salvaged_stream_must_name_the_prepared_parent() {
    let prepared = stream_of(&[SNAPSHOT, (3, &[(15, b"rootfs.ext4")])]);
    let other = stream_of(&[
        (
            SNAPSHOT_COMMAND,
            &[(15, b"subvol"), (CLONE_UUID_ATTR, OTHER)],
        ),
        (3, &[(15, b"rootfs.ext4")]),
    ]);
    let cut = prepared.len() - 4;
    let file = [&prepared[..cut], &other].concat();
    assert_eq!(salvage(&file), Some(cut as u64));
    assert!(matches!(
        check_expecting(Some(PARENT), &file[cut..]),
        Err(FramingError::Parent { .. })
    ));
    assert_eq!(check_expecting(Some(OTHER), &file[cut..]), Ok(()));
}

/// node-manager prepares a receive for the parent of the first stream, or,
/// when a send restarted inside its first command, of the complete stream
/// the receive salvages.
#[test]
fn the_received_stream_s_parent_falls_back_to_the_salvaged_stream() {
    let parent_of = |bytes: &[u8]| {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), bytes).unwrap();
        received_stream_parent_uuid(&std::fs::File::open(file.path()).unwrap(), &|| false)
    };
    let parent = Some(uuid::Uuid::from_slice(PARENT).unwrap());
    let incremental = stream_of(&[SNAPSHOT, (3, &[(15, b"rootfs.ext4")])]);
    assert_eq!(parent_of(&incremental).unwrap(), parent);
    assert_eq!(parent_of(&stream_of(&[SUBVOL])).unwrap(), None);
    // A send restarted anywhere in the first stream, including inside its
    // first command's CLONE_UUID, where the bytes of the next stream's header
    // would otherwise complete the attribute.
    for cut in 0..incremental.len() {
        let restarted = [&incremental[..cut], &incremental[..]].concat();
        assert_eq!(parent_of(&restarted).unwrap(), parent, "cut at {cut}");
    }
    // The first stream's error stands when no complete stream follows.
    parent_of(&incremental[..20]).unwrap_err();
    parent_of(&[&incremental[..20], &incremental[..incremental.len() - 1]].concat()).unwrap_err();
}

#[test]
fn last_complete_stream_expecting_parent_respects_the_prepared_parent() {
    use std::io::Write;
    let parent = uuid::Uuid::from_slice(PARENT).unwrap();
    let other_parent = uuid::Uuid::from_slice(OTHER).unwrap();
    let expected_stream = stream_of(&[SNAPSHOT, (3, &[(15, b"rootfs.ext4")])]);
    let wrong_stream = stream_of(&[
        (
            SNAPSHOT_COMMAND,
            &[(15, b"subvol"), (CLONE_UUID_ATTR, OTHER)],
        ),
        (3, &[(15, b"rootfs.ext4")]),
    ]);
    let cut = expected_stream.len() - 4;

    // A complete stream naming a different parent is ignored when expecting
    // `parent`, and accepted when expecting `other_parent`.
    let mut wrong_only = tempfile::tempfile().unwrap();
    wrong_only
        .write_all(&[&expected_stream[..cut], &wrong_stream].concat())
        .unwrap();
    assert_eq!(
        last_complete_stream_expecting_parent(&wrong_only, Some(parent), &|| false).unwrap(),
        None
    );
    assert_eq!(
        last_complete_stream_expecting_parent(&wrong_only, Some(other_parent), &|| false).unwrap(),
        Some(cut as u64)
    );

    // When a matching stream follows a wrong-parent one, salvage selects it.
    let mut mixed = tempfile::tempfile().unwrap();
    mixed
        .write_all(&[&expected_stream[..cut], &wrong_stream, &expected_stream].concat())
        .unwrap();
    assert_eq!(
        last_complete_stream_expecting_parent(&mixed, Some(parent), &|| false).unwrap(),
        Some((cut + wrong_stream.len()) as u64)
    );
}

#[test]
fn received_stream_parent_lookup_respects_stop_and_does_not_salvage_non_stream_errors() {
    let parent = uuid::Uuid::from_slice(PARENT).unwrap();
    let incremental = stream_of(&[SNAPSHOT, (3, &[(15, b"rootfs.ext4")])]);
    let intact = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(intact.path(), &incremental).unwrap();
    let file = std::fs::File::open(intact.path()).unwrap();

    // A stopped lookup stops before reading even an intact first command, and
    // propagates `Interrupted` without falling back to salvage.
    let err = received_stream_parent_uuid(&file, &|| true).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);
    let err = incremental_parent_uuid_within(&file, &|| true).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);

    // Returning `Some(offset)` on recovery when offset > 0.
    let cut = 20;
    let restarted = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        restarted.path(),
        [&incremental[..cut], &incremental[..]].concat(),
    )
    .unwrap();
    let restarted_file = std::fs::File::open(restarted.path()).unwrap();
    assert_eq!(
        received_stream_parent_and_offset(&restarted_file, &|| false).unwrap(),
        (Some(parent), Some(cut as u64))
    );
    // Immediate stop returns Interrupted before reading.
    let err = received_stream_parent_and_offset(&restarted_file, &|| true).unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);

    // Stopping after `last_complete_stream` finds the salvaged offset — once
    // recovery enters the salvaged reader's first-command reads — must still
    // return `Interrupted` rather than falling back to the initial stream error.
    let total_calls = std::cell::Cell::new(0usize);
    assert_eq!(
        received_stream_parent_and_offset(&restarted_file, &|| {
            total_calls.set(total_calls.get() + 1);
            false
        })
        .unwrap(),
        (Some(parent), Some(cut as u64))
    );
    let total = total_calls.get();
    assert!(
        total >= 3,
        "expected initial read, salvage scan, and salvaged reader checks"
    );
    for stop_at in [total - 1, total] {
        let calls = std::cell::Cell::new(0usize);
        let err = received_stream_parent_and_offset(&restarted_file, &|| {
            let next = calls.get() + 1;
            calls.set(next);
            next >= stop_at
        })
        .unwrap_err();
        assert_eq!(
            err.kind(),
            std::io::ErrorKind::Interrupted,
            "stop_at={stop_at} (total={total})"
        );
    }

    // A non-stream read error (EBADF on a write-only descriptor) must return
    // the raw OS error without starting a salvage search. Counting `stopped`
    // calls proves only the check before the first read ran.
    let write_only = std::fs::OpenOptions::new()
        .write(true)
        .open(restarted.path())
        .unwrap();
    let calls = std::cell::Cell::new(0usize);
    let err = received_stream_parent_and_offset(&write_only, &|| {
        calls.set(calls.get() + 1);
        false
    })
    .unwrap_err();
    assert_eq!(err.raw_os_error(), Some(nix::libc::EBADF));
    assert_eq!(
        calls.get(),
        1,
        "non-stream error must not enter salvage search"
    );
}

#[test]
fn validating_command_filter_emits_exact_bytes_across_chunk_boundaries() {
    for chunk_size in [1, 3, 7, 17, 64, STREAM.len()] {
        let mut filter = ValidatingCommandFilter::new();
        let mut emitted = Vec::new();
        for chunk in STREAM.chunks(chunk_size) {
            filter
                .feed(chunk, |bytes| {
                    emitted.extend_from_slice(bytes);
                    Ok::<(), ()>(())
                })
                .expect("valid stream chunk");
        }
        filter.finish().expect("valid END");
        assert_eq!(emitted, STREAM, "chunk_size={chunk_size}");
        assert_eq!(filter.parent_uuid(), Some(None));
    }
}

#[test]
fn validating_command_filter_extracts_incremental_parent_uuid() {
    let parent = uuid::Uuid::from_bytes([0x42; 16]);
    let mut payload = Vec::new();
    for (attr, value) in [
        (15u16, b"subvol".as_slice()),
        (CLONE_UUID_ATTR, parent.as_bytes().as_slice()),
    ] {
        payload.extend_from_slice(&attr.to_le_bytes());
        payload.extend_from_slice(&u16::try_from(value.len()).unwrap().to_le_bytes());
        payload.extend_from_slice(value);
    }
    let mut stream = MAGIC.to_vec();
    stream.extend_from_slice(&1u32.to_le_bytes());
    let mut cmd_hdr = [0u8; 10];
    cmd_hdr[0..4].copy_from_slice(&u32::try_from(payload.len()).unwrap().to_le_bytes());
    cmd_hdr[4..6].copy_from_slice(&SNAPSHOT_COMMAND.to_le_bytes());
    let mut digest = CRC32C.digest();
    digest.update(&cmd_hdr);
    digest.update(&payload);
    cmd_hdr[6..10].copy_from_slice(&digest.finalize().to_le_bytes());
    stream.extend_from_slice(&cmd_hdr);
    stream.extend_from_slice(&payload);
    // Append valid END command.
    let mut end_hdr = [0u8; 10];
    end_hdr[4..6].copy_from_slice(&END_COMMAND.to_le_bytes());
    let mut end_digest = CRC32C.digest();
    end_digest.update(&end_hdr);
    end_hdr[6..10].copy_from_slice(&end_digest.finalize().to_le_bytes());
    stream.extend_from_slice(&end_hdr);

    let mut filter = ValidatingCommandFilter::new();
    let mut emitted = Vec::new();
    filter
        .feed(&stream, |bytes| {
            emitted.extend_from_slice(bytes);
            Ok::<(), ()>(())
        })
        .expect("valid incremental stream");
    filter.finish().expect("valid END");
    assert_eq!(emitted, stream);
    assert_eq!(filter.parent_uuid(), Some(Some(parent)));
}

#[test]
fn validating_command_filter_withholds_corrupt_or_disallowed_commands() {
    // Flip a bit in the final END command's CRC: prior commands pass, END is NOT emitted.
    let mut corrupt = STREAM.to_vec();
    let last = corrupt.len() - 1;
    corrupt[last] ^= 0xff;
    let mut filter = ValidatingCommandFilter::new();
    let mut emitted = Vec::new();
    let err = filter
        .feed(&corrupt, |bytes| {
            emitted.extend_from_slice(bytes);
            Ok::<(), ()>(())
        })
        .unwrap_err();
    assert!(matches!(
        err,
        FilterError::Framing(FramingError::Crc { .. })
    ));
    assert_eq!(emitted.len(), STREAM.len() - 10);

    // Trailing data after END is rejected before emission.
    let mut trailing = STREAM.to_vec();
    trailing.push(0x00);
    let mut filter = ValidatingCommandFilter::new();
    let mut emitted = Vec::new();
    let err = filter
        .feed(&trailing, |bytes| {
            emitted.extend_from_slice(bytes);
            Ok::<(), ()>(())
        })
        .unwrap_err();
    assert!(matches!(
        err,
        FilterError::Framing(FramingError::DataAfterEnd { .. })
    ));
    assert!(matches!(
        filter.finish().unwrap_err(),
        FramingError::DataAfterEnd { .. }
    ));
    assert_eq!(emitted, STREAM);

    // CRC-valid SNAPSHOT missing CLONE_UUID is rejected before recording parent or emitting.
    let make_first_cmd_stream = |cmd: u16, attrs: &[(u16, &[u8])]| {
        let mut payload = Vec::new();
        for (attr, value) in attrs {
            payload.extend_from_slice(&attr.to_le_bytes());
            payload.extend_from_slice(&u16::try_from(value.len()).unwrap().to_le_bytes());
            payload.extend_from_slice(value);
        }
        let mut stream = MAGIC.to_vec();
        stream.extend_from_slice(&1u32.to_le_bytes());
        let mut cmd_hdr = [0u8; 10];
        cmd_hdr[0..4].copy_from_slice(&u32::try_from(payload.len()).unwrap().to_le_bytes());
        cmd_hdr[4..6].copy_from_slice(&cmd.to_le_bytes());
        let mut digest = CRC32C.digest();
        digest.update(&cmd_hdr);
        digest.update(&payload);
        cmd_hdr[6..10].copy_from_slice(&digest.finalize().to_le_bytes());
        stream.extend_from_slice(&cmd_hdr);
        stream.extend_from_slice(&payload);
        stream
    };

    for (bad_stream, expected_framing) in [
        (
            make_first_cmd_stream(SNAPSHOT_COMMAND, &[(15u16, b"subvol")]),
            FramingError::Attributes {
                offset: 17,
                cmd: SNAPSHOT_COMMAND,
            },
        ),
        (
            make_first_cmd_stream(
                SNAPSHOT_COMMAND,
                &[(15u16, b"subvol"), (CLONE_UUID_ATTR, &[0x42u8; 15])],
            ),
            FramingError::Attributes {
                offset: 17,
                cmd: SNAPSHOT_COMMAND,
            },
        ),
        (
            make_first_cmd_stream(END_COMMAND, &[]),
            FramingError::Subvolume {
                offset: 17,
                cmd: END_COMMAND,
            },
        ),
    ] {
        let mut filter = ValidatingCommandFilter::new();
        let mut emitted = Vec::new();
        let err = filter
            .feed(&bad_stream, |bytes| {
                emitted.extend_from_slice(bytes);
                Ok::<(), ()>(())
            })
            .unwrap_err();
        assert!(matches!(
            err,
            FilterError::Framing(ref framing) if framing == &expected_framing
        ));
        assert_eq!(filter.parent_uuid(), None);
        assert_eq!(emitted, &bad_stream[..17]);
        assert_eq!(filter.finish().unwrap_err(), expected_framing);
    }

    // Disallowed v2 opcode (23 = ENCODED_WRITE) is rejected before emission.
    let mut bad_cmd = STREAM[..17].to_vec();
    bad_cmd.extend_from_slice(&0u32.to_le_bytes());
    bad_cmd.extend_from_slice(&23u16.to_le_bytes());
    bad_cmd.extend_from_slice(&0u32.to_le_bytes());
    let mut filter = ValidatingCommandFilter::new();
    let mut emitted = Vec::new();
    let err = filter
        .feed(&bad_cmd, |bytes| {
            emitted.extend_from_slice(bytes);
            Ok::<(), ()>(())
        })
        .unwrap_err();
    assert!(matches!(
        err,
        FilterError::Framing(FramingError::Command { cmd: 23, .. })
    ));
    assert_eq!(emitted, &STREAM[..17]);

    // Truncated stream fails finish().
    let mut filter = ValidatingCommandFilter::new();
    filter
        .feed(&STREAM[..STREAM.len() - 5], |_| Ok::<(), ()>(()))
        .expect("partial feed");
    assert!(matches!(
        filter.finish().unwrap_err(),
        FramingError::Truncated { .. }
    ));
}
