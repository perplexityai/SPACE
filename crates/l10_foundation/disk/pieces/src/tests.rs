use super::*;

const PIECE: usize = PIECE_SIZE as usize;

/// A layer of two whole pieces and 5 bytes, no two pieces alike.
fn layer() -> Vec<u8> {
    let mut layer = vec![1; PIECE];
    layer.extend(vec![2; PIECE]);
    layer.extend([3; 5]);
    layer
}

fn list_of(layer: &[u8]) -> PieceList {
    PieceList::read_layer(layer).expect("a list")
}

/// Changes the bytes of the list of `layer()` and names them by their own
/// SHA-256, as a writer of a wrong list would.
fn verify_changed(change: impl FnOnce(&mut Vec<u8>)) -> Result<PieceList, Error> {
    let layer = layer();
    let mut bytes = list_of(&layer).encode();
    change(&mut bytes);
    // The name of a list of format 2 is the sum of its header and top.
    let root = sha256(bytes.get(..88).unwrap_or(&bytes));
    PieceList::verify(&bytes, &root, layer.len() as u64)
}

#[test]
fn the_bytes_are_those_of_format_1() {
    let mut expected = b"SPCPIECE".to_vec();
    expected.extend([1, 0, 0, 0]);
    expected.extend([0, 0, 0x40, 0]);
    expected.extend([3, 0, 0, 0, 0, 0, 0, 0]);
    // The whole layer, then its one piece.
    expected.extend(sha256(b"abc"));
    expected.extend(sha256(b"abc"));
    let list = PieceList::verify(&expected, &sha256(&expected), 3).expect("a list");
    assert_eq!(list.encode(), expected);

    let mut expected = b"SPCPIECE".to_vec();
    expected.extend([2, 0, 0, 0]);
    expected.extend([0, 0, 4, 0]);
    expected.extend([3, 0, 0, 0, 0, 0, 0, 0]);
    // The whole layer, the sum of its one group, then its one piece.
    expected.extend(sha256(b"abc"));
    expected.extend(sha256(&sha256(b"abc")));
    expected.extend(sha256(b"abc"));
    assert_eq!(list_of(b"abc").encode(), expected);
}

#[test]
fn a_verified_list_checks_each_piece_at_its_own_length() {
    let layer = layer();
    let made = list_of(&layer);
    let list = PieceList::verify(&made.encode(), &made.root(), layer.len() as u64).expect("a list");
    assert_eq!(list.piece_count(), 3);
    assert_eq!(list.whole_sha256(), sha256(&layer));
    for index in 0..3 {
        let range = list.piece_range(index).expect("a piece");
        let piece = &layer[range.start as usize..range.end as usize];
        assert_eq!(list.check_piece(index, piece), Ok(()), "piece {index}");
    }
    assert_eq!(
        list.piece_range(2),
        Some(2 * PIECE_SIZE..2 * PIECE_SIZE + 5)
    );
    assert_eq!(list.piece_range(3), None);

    let mut padded = vec![3; 5];
    padded.resize(PIECE, 0);
    assert_eq!(list.check_piece(2, &padded), Err(Error::PieceLength(2)));
    assert_eq!(list.check_piece(2, &[3; 4]), Err(Error::PieceLength(2)));
    assert_eq!(
        list.check_piece(2, &[3, 3, 3, 3, 0]),
        Err(Error::OtherPiece(2))
    );
    assert_eq!(
        list.check_piece(0, &layer[PIECE..2 * PIECE]),
        Err(Error::OtherPiece(0))
    );
    assert_eq!(list.check_piece(3, &[]), Err(Error::NoPiece(3)));
}

#[test]
fn the_parts_in_which_the_bytes_come_do_not_change_the_list() {
    let layer = layer();
    let mut builder = Builder::default();
    for part in layer.chunks(PIECE - 7) {
        builder.update(part).expect("room");
    }
    assert_eq!(builder.finish(), Ok(list_of(&layer)));
}

#[test]
fn a_list_of_another_layer_of_the_same_size_is_not_taken() {
    let layer = layer();
    let mut other = layer.clone();
    other[0] ^= 1;
    let listed = list_of(&other).encode();
    assert_eq!(
        PieceList::verify(&listed, &list_of(&layer).root(), layer.len() as u64),
        Err(Error::OtherList)
    );
}

#[test]
fn a_wrong_list_is_refused_by_name_although_its_sum_is_right() {
    let size = layer().len() as u64;
    let length = list_len(size).expect("a length");
    assert_eq!(verify_changed(|b| b[0] = b'x'), Err(Error::NotAList));
    assert_eq!(verify_changed(|b| b[8] = 3), Err(Error::Format(3)));
    // A later format may be shorter than the header of this one.
    assert_eq!(
        verify_changed(|b| {
            b[8] = 3;
            b.truncate(12);
        }),
        Err(Error::Format(3))
    );
    assert_eq!(
        verify_changed(|b| b[14] = 0x20),
        Err(Error::PieceSize(2 << 20))
    );
    assert_eq!(
        verify_changed(|b| b[16] ^= 1),
        Err(Error::OtherSize {
            listed: size ^ 1,
            expected: size
        })
    );
    assert_eq!(
        verify_changed(|b| b[16..24].fill(0xff)),
        Err(Error::LayerSize(u64::MAX))
    );
    assert_eq!(
        verify_changed(|b| {
            b.pop();
        }),
        Err(Error::Length {
            found: length - 1,
            expected: length
        })
    );
    assert_eq!(
        verify_changed(|b| b.push(0)),
        Err(Error::Length {
            found: length + 1,
            expected: length
        })
    );
    assert_eq!(verify_changed(|b| b.truncate(7)), Err(Error::NotAList));
}

#[test]
fn a_list_longer_than_any_is_refused_before_it_is_hashed() {
    let bytes = vec![0; MAX_LIST_BYTES as usize + 1];
    assert_eq!(
        PieceList::verify(&bytes, &[0; 32], 1),
        Err(Error::TooLong(MAX_LIST_BYTES + 1))
    );
}

#[test]
fn only_a_size_of_1_to_the_largest_layer_has_a_list() {
    assert_eq!(list_len(0), Err(Error::LayerSize(0)));
    assert_eq!(list_len(1), Ok(120));
    assert_eq!(list_len(PIECE_SIZE), Ok(120));
    assert_eq!(list_len(PIECE_SIZE + 1), Ok(152));
    assert_eq!(list_len(MAX_LAYER_BYTES), Ok(MAX_LIST_BYTES));
    assert_eq!(
        list_len(MAX_LAYER_BYTES + 1),
        Err(Error::LayerSize(MAX_LAYER_BYTES + 1))
    );
    assert_eq!(Builder::default().finish(), Err(Error::LayerSize(0)));
}

#[test]
fn a_layer_is_named_by_its_list_or_by_its_whole_sum_and_by_no_other() {
    let layer = layer();
    let list = list_of(&layer);
    assert!(list.named_by(&list.root()));
    assert!(list.named_by(&sha256(&layer)));
    assert!(!list.named_by(&sha256(&layer[1..])));
}

#[test]
fn the_bytes_of_a_layer_file_are_no_list_even_under_their_own_sum() {
    // A sealed layer starts with the magic of the disk engine's header.
    let mut layer = b"LSMT\x00\x01\x02\x00".to_vec();
    layer.resize(4096, 0);
    let sum = PieceList::read_layer(layer.as_slice())
        .unwrap()
        .whole_sha256();
    let refused = PieceList::verify(&layer, &sum, layer.len() as u64).err();
    assert_eq!(refused, Some(Error::NotAList));
}

#[test]
fn a_file_is_named_by_its_list_root_or_its_whole_sum_at_its_size() {
    let hex = |sum: Sha256Sum| sum.iter().map(|b| format!("{b:02x}")).collect::<String>();
    let layer = layer();
    let size = layer.len() as u64;
    let (whole, root) = (hex(sha256(&layer)), hex(list_of(&layer).root()));
    let named = |size, name: &str| is_named(io::Cursor::new(layer.as_slice()), size, name).unwrap();
    assert!(named(size, &whole));
    assert!(named(size, &root));
    assert!(!named(size + 1, &root));
    assert!(!named(size, &hex(sha256(&layer[1..]))));
    assert!(!is_named(io::Cursor::new([0_u8; 0]), 0, &root).unwrap());
}

#[test]
fn a_layer_is_listed_in_256_kib_pieces_and_a_changed_piece_sum_is_refused() {
    let layer = vec![7; (4 << 18) + 5];
    let list = list_of(&layer);
    assert_eq!((list.piece_size(), list.piece_count()), (256 << 10, 5));
    let size = layer.len() as u64;
    let mut bytes = list.encode();
    PieceList::verify(&bytes, &list.root(), size).unwrap();
    let refused = |bytes: &[u8]| PieceList::verify(bytes, &list.root(), size).unwrap_err();
    // Cut in the piece sums, and cut to the header and top that the name sums.
    for length in [bytes.len() - 32, 88] {
        assert!(matches!(refused(&bytes[..length]), Error::Length { .. }));
    }
    // Swapped for the list of another layer of the same size.
    let other = list_of(&vec![8; (4 << 18) + 5]).encode();
    assert_eq!(refused(&other), Error::OtherList);
    // The name covers the sums of the groups, and they cover the piece sums.
    *bytes.last_mut().expect("a byte") ^= 1;
    assert_eq!(refused(&bytes), Error::OtherList);
}

#[test]
fn an_old_list_of_one_piece_is_read_as_old_though_its_sum_is_a_new_head_sum_too() {
    let layer = vec![7; 1 << 20];
    let new = PieceList::read_layer(layer.as_slice()).unwrap();
    let size = layer.len() as u64;
    // The list of format 1, as a program of that format wrote it.
    let mut old = new.encode()[..56].to_vec();
    old[8..12].copy_from_slice(&OLD_FORMAT.to_le_bytes());
    old[12..16].copy_from_slice(&(OLD_PIECE_SIZE as u32).to_le_bytes());
    old.extend_from_slice(&sha256(&layer));
    assert_eq!(old.len(), 88);

    let found = PieceList::verify(&old, &sha256(&old), size).unwrap();

    assert_eq!(found.piece_size(), OLD_PIECE_SIZE);
    found.check_piece(0, &layer).unwrap();
}

#[test]
fn a_group_read_alone_is_checked_against_what_is_kept_of_the_list() {
    let size = 1025 * PIECE_SIZE;
    let list = PieceList::read_layer(std::io::repeat(7).take(size)).expect("a list");
    let outline = list.outline();
    let bytes = list.encode();
    let of = |group| {
        let range = outline.group_bytes(group).expect("a group");
        bytes[range.start as usize..range.end as usize].to_vec()
    };
    assert_eq!((of(0).len(), of(1).len()), (1024 * 32, 32));
    assert_eq!(outline.group_bytes(2), None);

    let last = outline.group(1, &of(1)).expect("the second group");

    last.check_piece(1024, &vec![7; PIECE]).expect("the piece");
    assert_eq!(
        last.check_piece(1023, &vec![7; PIECE]),
        Err(Error::NoPiece(1023))
    );
    assert_eq!(outline.group(0, &of(1)), Err(Error::OtherList));
    let mut changed = of(0);
    changed[0] ^= 1;
    assert_eq!(outline.group(0, &changed), Err(Error::OtherList));
}
