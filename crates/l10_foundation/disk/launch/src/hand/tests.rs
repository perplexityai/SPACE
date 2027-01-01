use std::fs::{File, OpenOptions};
use std::os::fd::OwnedFd;
use std::path::Path;

use rustix::net::{AddressFamily, SocketFlags, SocketType, socketpair};
use uuid::Uuid;

use super::{
    HandAnswer, HandError, HandVolume, HandedLayer, LayerFiles, LayerForm, LayerSocket, LetGo,
    NextWriteFile, PIECE_BYTES, Shape, WrongFile,
};
use crate::{Recovery, RoomLimits};

fn request(layers: &[(u64, LayerForm)]) -> HandVolume {
    HandVolume {
        volume: Uuid::from_u128(1),
        device_id: 3,
        owner_tag: 9,
        seq: 1,
        boot_id: "boot".to_owned(),
        recovery: Recovery::On,
        room: RoomLimits::default(),
        shape: Shape {
            queues: 1,
            depth: 64,
            io_buf: 1 << 19,
            flags: 0,
        },
        recovering: false,
        device_file: false,
        layers: layers
            .iter()
            .map(|&(size, form)| HandedLayer {
                id: Uuid::from_u128(size.into()),
                size,
                form,
            })
            .collect(),
        lock_name: "/volumes/one/device.lock".into(),
        socket: "/server/s.sock".into(),
    }
}

fn file(folder: &Path, length: u64, write: bool) -> OwnedFd {
    let path = folder.join(Uuid::now_v7().to_string());
    File::create(&path).unwrap().set_len(length).unwrap();
    let opened = OpenOptions::new().read(true).write(write).open(&path);
    opened.unwrap().into()
}

fn socket(kind: SocketType) -> OwnedFd {
    let pair = socketpair(AddressFamily::UNIX, kind, SocketFlags::CLOEXEC, None);
    pair.unwrap().0
}

/// The files of a volume with a whole layer of 100 bytes below a partial one
/// of one piece and a byte.
fn files(folder: &Path) -> Vec<OwnedFd> {
    let mut files = vec![file(folder, 1, false)];
    files.extend((0..8).map(|_| file(folder, 0, true)));
    files.push(file(folder, 100, false));
    files.push(socket(SocketType::SEQPACKET));
    files.push(file(folder, PIECE_BYTES + 1, false));
    files.push(file(folder, 2, false));
    files
}

fn two_layers() -> HandVolume {
    request(&[
        (100, LayerForm::Whole),
        (PIECE_BYTES + 1, LayerForm::Partial),
    ])
}

#[test]
fn a_line_is_read_back_and_counts_its_files() {
    let asked = two_layers();
    assert_eq!(asked.file_count(), 13);
    let line = asked.encode().unwrap();
    assert!(line.starts_with(br#"{"version":1,"verb":"hand_volume","files":13,"#));
    assert_eq!(HandVolume::decode(&line, 13), Ok(asked));
    let short = HandError::WrongFileCount { want: 13, got: 12 };
    assert_eq!(HandVolume::decode(&line, 12), Err(short));
}

#[test]
fn a_count_that_the_layers_do_not_give_is_refused() {
    let line = String::from_utf8(two_layers().encode().unwrap()).unwrap();
    let line = line.replace("\"files\":13", "\"files\":12");
    // As many files arrived as the layers give, so only the line is wrong.
    let refused = HandError::WrongFileCount { want: 13, got: 13 };
    assert_eq!(HandVolume::decode(line.as_bytes(), 13), Err(refused));
}

#[test]
fn an_unknown_field_an_empty_layer_and_seq_zero_are_refused() {
    let line = String::from_utf8(request(&[]).encode().unwrap()).unwrap();
    let more = line.replace("\"files\"", "\"more\":1,\"files\"");
    let bad = Err(HandError::BadRequest);
    assert_eq!(HandVolume::decode(more.as_bytes(), 10), bad);
    let mut zero = request(&[]);
    zero.seq = 0;
    assert_eq!(HandVolume::decode(&zero.encode().unwrap(), 10), bad);
    let empty = request(&[(0, LayerForm::Whole)]);
    assert_eq!(HandVolume::decode(&empty.encode().unwrap(), 11), bad);
}

#[test]
fn each_file_gets_its_place() {
    let folder = tempfile::tempdir().unwrap();
    let sorted = two_layers().sort(files(folder.path())).unwrap();
    assert!(sorted.device.is_none());
    assert_eq!(sorted.record.metadata().unwrap().len(), 1);
    match &sorted.layers[..] {
        [
            LayerFiles::Whole(whole),
            LayerFiles::Partial { part, present },
        ] => {
            assert_eq!(whole.metadata().unwrap().len(), 100);
            assert_eq!(part.metadata().unwrap().len(), PIECE_BYTES + 1);
            assert_eq!(present.metadata().unwrap().len(), 2);
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn the_form_of_a_layer_says_how_long_its_present_file_is() {
    let folder = tempfile::tempdir().unwrap();
    let forms = [
        (LayerForm::Partial, 2, 17),
        (LayerForm::SmallPartial, 17, 2),
    ];
    for (form, fits, other) in forms {
        let asked = request(&[(100, LayerForm::Whole), (PIECE_BYTES + 1, form)]);
        let with = |length| {
            let mut files = files(folder.path());
            files[12] = file(folder.path(), length, false);
            asked.sort(files)
        };
        assert!(with(fits).is_ok(), "{form:?}");
        let refused = HandError::WrongFile {
            position: 12,
            why: WrongFile::Length,
        };
        assert_eq!(with(other).unwrap_err(), refused, "{form:?}");
    }
}

#[test]
fn a_file_of_another_access_length_or_kind_is_refused() {
    let folder = tempfile::tempdir().unwrap();
    let cases: [(usize, OwnedFd, WrongFile); 6] = [
        (0, file(folder.path(), 1, true), WrongFile::Access),
        (2, file(folder.path(), 0, false), WrongFile::Access),
        (9, file(folder.path(), 99, false), WrongFile::Length),
        (10, socket(SocketType::STREAM), WrongFile::Kind),
        (11, socket(SocketType::SEQPACKET), WrongFile::Kind),
        (12, file(folder.path(), 1, false), WrongFile::Length),
    ];
    for (position, wrong, why) in cases {
        let mut files = files(folder.path());
        files[position] = wrong;
        let refused = two_layers().sort(files).unwrap_err();
        assert_eq!(refused, HandError::WrongFile { position, why });
    }
}

#[test]
fn an_answer_is_read_back_from_its_line() {
    let old = HandAnswer::OldMessage { held: 4, got: 4 };
    let line = old.encode().unwrap();
    assert_eq!(
        line,
        b"{\"version\":1,\"answer\":\"old_message\",\"held\":4,\"got\":4}\n"
    );
    assert_eq!(HandAnswer::decode(&line), Ok(old));
    let taken = HandAnswer::Taken.encode().unwrap();
    assert_eq!(HandAnswer::decode(&taken), Ok(HandAnswer::Taken));
    let other = br#"{"version":2,"answer":"taken"}"#;
    assert_eq!(HandAnswer::decode(other), Err(HandError::BadRequest));
}

#[test]
fn a_lock_name_that_is_no_full_path_is_refused() {
    let mut asked = request(&[]);
    asked.lock_name = "device.lock".into();
    let line = asked.encode().unwrap();
    assert_eq!(HandVolume::decode(&line, 10), Err(HandError::BadRequest));
}

#[test]
fn the_later_messages_of_a_volume_read_as_they_are_written() {
    let next = NextWriteFile {
        volume: Uuid::from_u128(1),
        owner_tag: 7,
        seq: 2,
        write: Uuid::from_u128(3),
    };
    let line = next.encode().unwrap();
    assert_eq!(NextWriteFile::decode(&line, 5), Ok(next));
    let short = HandError::WrongFileCount { want: 5, got: 4 };
    assert_eq!(NextWriteFile::decode(&line, 4), Err(short));
    let let_go = LetGo {
        volume: Uuid::from_u128(1),
        owner_tag: 7,
        seq: 3,
    };
    let line = let_go.encode().unwrap();
    assert_eq!(LetGo::decode(&line, 0), Ok(let_go));
    assert_eq!(NextWriteFile::decode(&line, 0), Err(HandError::BadRequest));
    let fresh = LayerSocket {
        volume: Uuid::from_u128(1),
        owner_tag: 7,
        seq: 4,
    };
    let line = fresh.encode().unwrap();
    assert_eq!(LayerSocket::decode(&line, 1), Ok(fresh));
    let none = HandError::WrongFileCount { want: 1, got: 0 };
    assert_eq!(LayerSocket::decode(&line, 0), Err(none));
    assert_eq!(LetGo::decode(&line, 1), Err(HandError::BadRequest));
}

#[test]
fn a_socket_that_is_not_a_volume_socket_by_its_full_path_is_refused() {
    for socket in ["s.sock", "/server/other.sock", "/server/../s.sock"] {
        let mut asked = request(&[]);
        asked.socket = socket.into();
        let line = asked.encode().unwrap();
        let got = HandVolume::decode(&line, asked.file_count());
        assert_eq!(got, Err(HandError::BadRequest), "{socket}");
    }
}
