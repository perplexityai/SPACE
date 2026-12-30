//! The piece list of a sealed layer: the SHA-256 of every piece of the layer,
//! so that a piece can be checked alone.
//!
//! The list is stored beside the layer's object, at [`list_key`]. A list is
//! used only through [`PieceList::verify`], which checks the one trusted value
//! of the layer, the [root](PieceList::root) of its list, first.
//!
//! Integers are little-endian. Both formats start so:
//!
//! | offset | bytes | field |
//! |---|---|---|
//! | 0 | 8 | `SPCPIECE` |
//! | 8 | 4 | format, 2 or 1 |
//! | 12 | 4 | piece size, 262144 or 4194304 |
//! | 16 | 8 | layer size in bytes, 1 to 2^40 |
//! | 24 | 32 | SHA-256 of the whole layer |
//!
//! Format 2, which is written, has two levels. At 56 lies the top: the SHA-256
//! of each group of piece digests, of 1024 digests, the last group maybe
//! fewer. Then lie the digests of the pieces, 32 bytes per piece. The root is
//! the SHA-256 of the header and the top, so that a reader can check one group
//! without the others.
//!
//! Format 1, which is only read, has the digests of the pieces at 56, and its
//! root is the SHA-256 of all its bytes.
//!
//! The last piece may be short. Nothing follows the last digest.

use std::fs::File;
use std::io::{self, Read, Seek};
use std::ops::Range;
use std::path::Path;

use sha2::{Digest, Sha256};

/// The bytes of one piece of a list that is written. Only the last piece of a
/// layer may be shorter.
pub const PIECE_SIZE: u64 = 256 * 1024;
/// The bytes of one piece of a list of format 1.
pub const OLD_PIECE_SIZE: u64 = 4 * 1024 * 1024;
/// The format this crate writes. It also reads [`OLD_FORMAT`].
pub const FORMAT: u32 = 2;
/// The format of the lists of 4 MiB pieces.
pub const OLD_FORMAT: u32 = 1;
/// The piece digests that one digest of the top stands for.
const GROUP_PIECES: u64 = 1024;
/// The largest layer a list may describe.
pub const MAX_LAYER_BYTES: u64 = 1 << 40;
/// The longest list: the one of a layer of [`MAX_LAYER_BYTES`]. A caller
/// reads no more than this.
pub const MAX_LIST_BYTES: u64 = HEADER_BYTES
    + DIGEST_BYTES * (MAX_LAYER_BYTES / PIECE_SIZE)
    + DIGEST_BYTES * (MAX_LAYER_BYTES / PIECE_SIZE).div_ceil(GROUP_PIECES);

/// The first bytes of every list. No file that starts with them is a layer.
pub const MAGIC: &[u8; 8] = b"SPCPIECE";
const HEADER_BYTES: u64 = 56;
const DIGEST_BYTES: u64 = 32;

/// The entity tag that a node's record holds for the object of a layer that
/// it reads by pieces. The node never learns the object's own tag: it reads
/// through the volume manager and checks every piece. No store gives this tag,
/// so a program that reads the object itself, pinned to the record's tag, gets
/// no bytes.
pub const NO_ETAG: &str = "node";

/// A SHA-256.
pub type Sha256Sum = [u8; 32];

/// Why there is no list, or a piece is not the listed one.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("a piece list of {0} bytes is longer than any piece list")]
    TooLong(u64),
    /// These are not the bytes that the trusted SHA-256 names. They may be no
    /// list at all, and nothing in them was read.
    #[error("the piece list does not have the SHA-256 that names it")]
    OtherList,
    #[error("not a piece list")]
    NotAList,
    #[error(
        "piece list format {0} is not supported (this program reads {OLD_FORMAT} and {FORMAT})"
    )]
    Format(u32),
    #[error("a piece size of {0} bytes is not supported")]
    PieceSize(u32),
    #[error("a layer of {0} bytes cannot have a piece list")]
    LayerSize(u64),
    #[error("the piece list is of a layer of {listed} bytes, not of {expected}")]
    OtherSize { listed: u64, expected: u64 },
    #[error("the piece list has {found} bytes, not {expected}")]
    Length { found: u64, expected: u64 },
    #[error("the layer has no piece {0}")]
    NoPiece(u64),
    #[error("piece {0} does not have the length of the listed piece")]
    PieceLength(u64),
    #[error("piece {0} does not have the listed SHA-256")]
    OtherPiece(u64),
}

/// What the key of a layer's piece list adds to the key of its object.
pub const LIST_SUFFIX: &str = ".pieces";

/// The key of the list of the layer stored at `layer_key`.
pub fn list_key(layer_key: &str) -> String {
    format!("{layer_key}{LIST_SUFFIX}")
}

/// The key of the layer that `key` is of: the key before [`LIST_SUFFIX`] for
/// the key of a piece list, else `key` itself.
pub fn layer_key_of(key: &str) -> &str {
    key.strip_suffix(LIST_SUFFIX).unwrap_or(key)
}

fn pieces_of(size: u64, piece_size: u64) -> Result<u64, Error> {
    if size == 0 || size > MAX_LAYER_BYTES {
        return Err(Error::LayerSize(size));
    }
    Ok(size.div_ceil(piece_size))
}

/// The length of the header and the top of a list of format 2.
fn head_len(size: u64) -> Result<u64, Error> {
    let groups = pieces_of(size, PIECE_SIZE)?.div_ceil(GROUP_PIECES);
    Ok(HEADER_BYTES + DIGEST_BYTES * groups)
}

/// The length of the list of a layer of `size` bytes, as it is written.
pub fn list_len(size: u64) -> Result<u64, Error> {
    Ok(head_len(size)? + DIGEST_BYTES * pieces_of(size, PIECE_SIZE)?)
}

/// The length of the list of format 1 of a layer of `size` bytes. It differs
/// from [`list_len`] for every size, so a length says which list is meant.
pub fn old_list_len(size: u64) -> Result<u64, Error> {
    Ok(HEADER_BYTES + DIGEST_BYTES * pieces_of(size, OLD_PIECE_SIZE)?)
}

/// The piece size that the list beginning with `header` states. It checks
/// nothing else: only [`PieceList::verify`] says that a list is the right one.
pub fn stated_piece_size(header: &[u8]) -> Result<u64, Error> {
    let (magic, rest) = header.split_first_chunk::<8>().ok_or(Error::NotAList)?;
    if magic != MAGIC {
        return Err(Error::NotAList);
    }
    let (format, rest) = rest.split_first_chunk::<4>().ok_or(Error::NotAList)?;
    let listed = match u32::from_le_bytes(*format) {
        FORMAT => PIECE_SIZE,
        OLD_FORMAT => OLD_PIECE_SIZE,
        other => return Err(Error::Format(other)),
    };
    let (piece, _) = rest.split_first_chunk::<4>().ok_or(Error::NotAList)?;
    let piece = u32::from_le_bytes(*piece);
    if u64::from(piece) != listed {
        return Err(Error::PieceSize(piece));
    }
    Ok(listed)
}

/// The piece size of the copy whose list is kept at `list`. A copy with no
/// list kept there has the old pieces.
pub fn stated_piece_size_at(list: &Path) -> io::Result<u64> {
    let mut header = [0; 16];
    match File::open(list) {
        Ok(mut file) => file.read_exact(&mut header)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(OLD_PIECE_SIZE),
        Err(error) => return Err(error),
    }
    stated_piece_size(&header).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

/// What a reader keeps in memory of a list: all but the digests of the pieces,
/// with the SHA-256 of each group of them, so that a group can be read from the
/// list's file when it is needed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outline {
    size: u64,
    piece_size: u64,
    sums: Vec<Sha256Sum>,
}

/// The digests of one group of pieces, checked against the [`Outline`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Group {
    first: u64,
    digests: Vec<Sha256Sum>,
}

impl Group {
    /// The bytes of memory that the digests take.
    pub fn held_bytes(&self) -> u64 {
        self.digests.len() as u64 * DIGEST_BYTES
    }

    /// `Ok` when `bytes` have the listed SHA-256 of piece `index`. The caller
    /// has checked their length.
    pub fn check_piece(&self, index: u64, bytes: &[u8]) -> Result<(), Error> {
        let listed = index
            .checked_sub(self.first)
            .and_then(|at| usize::try_from(at).ok())
            .and_then(|at| self.digests.get(at))
            .ok_or(Error::NoPiece(index))?;
        if *listed != sha256(bytes) {
            return Err(Error::OtherPiece(index));
        }
        Ok(())
    }
}

impl Outline {
    pub fn piece_size(&self) -> u64 {
        self.piece_size
    }

    pub fn piece_count(&self) -> u64 {
        self.size.div_ceil(self.piece_size)
    }

    /// Where piece `index` lies in the layer.
    pub fn piece_range(&self, index: u64) -> Option<Range<u64>> {
        if index >= self.piece_count() {
            return None;
        }
        let start = index * self.piece_size;
        Some(start..self.size.min(start + self.piece_size))
    }

    /// The group that holds the digest of piece `index`.
    pub fn group_of(index: u64) -> u64 {
        index / GROUP_PIECES
    }

    /// Where the digests of `group` lie in the list's bytes.
    pub fn group_bytes(&self, group: u64) -> Option<Range<u64>> {
        let count = self.piece_count();
        let first = group
            .checked_mul(GROUP_PIECES)
            .filter(|first| *first < count)?;
        let digests_at = match self.piece_size {
            PIECE_SIZE => HEADER_BYTES + DIGEST_BYTES * self.sums.len() as u64,
            _ => HEADER_BYTES,
        };
        let end = count.min(first + GROUP_PIECES);
        Some(digests_at + DIGEST_BYTES * first..digests_at + DIGEST_BYTES * end)
    }

    /// The group `group`, if `bytes` are its digests.
    pub fn group(&self, group: u64, bytes: &[u8]) -> Result<Group, Error> {
        let sum = usize::try_from(group).ok().and_then(|at| self.sums.get(at));
        if sum != Some(&sha256(bytes)) {
            return Err(Error::OtherList);
        }
        Ok(Group {
            first: group * GROUP_PIECES,
            digests: bytes.as_chunks::<32>().0.to_vec(),
        })
    }
}

/// The piece list of one layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceList {
    size: u64,
    whole: Sha256Sum,
    piece_size: u64,
    pieces: Vec<Sha256Sum>,
    /// The digests of format 1, of a list made from the layer itself: an
    /// older row may name the layer by them.
    older: Option<Vec<Sha256Sum>>,
}

impl PieceList {
    /// The list in `bytes`, if `bytes` are the list that `root` names and it
    /// is of a layer of `size` bytes. Nothing in `bytes` is read before the
    /// SHA-256 that names them is found to be `root`.
    pub fn verify(bytes: &[u8], root: &Sha256Sum, size: u64) -> Result<Self, Error> {
        let found = bytes.len() as u64;
        if found > MAX_LIST_BYTES {
            return Err(Error::TooLong(found));
        }
        // Where the header and the top end follows from the size that the
        // caller knows, not from the bytes.
        let head = head_len(size)
            .ok()
            .and_then(|head| usize::try_from(head).ok())
            .and_then(|head| bytes.get(..head));
        let by_head = head.is_some_and(|head| sha256(head) == *root);
        // Both are asked: for a small layer the old list is as long as the head
        // of a new one, and then the two sums are of the same bytes.
        let by_bytes = sha256(bytes) == *root;
        if !by_head && !by_bytes {
            return Err(Error::OtherList);
        }
        let (magic, rest) = bytes.split_first_chunk::<8>().ok_or(Error::NotAList)?;
        if magic != MAGIC {
            return Err(Error::NotAList);
        }
        // The format comes first: another one may have another header.
        let (format, rest) = rest.split_first_chunk::<4>().ok_or(Error::NotAList)?;
        let format = u32::from_le_bytes(*format);
        // Each format has its own root: a list that only the other one names
        // is not of it.
        let listed_piece = match format {
            FORMAT if by_head => PIECE_SIZE,
            OLD_FORMAT if by_bytes => OLD_PIECE_SIZE,
            FORMAT | OLD_FORMAT => return Err(Error::NotAList),
            other => return Err(Error::Format(other)),
        };
        let (piece_size, rest) = rest.split_first_chunk::<4>().ok_or(Error::NotAList)?;
        let piece_size = u32::from_le_bytes(*piece_size);
        if u64::from(piece_size) != listed_piece {
            return Err(Error::PieceSize(piece_size));
        }
        let (listed, rest) = rest.split_first_chunk::<8>().ok_or(Error::NotAList)?;
        let listed = u64::from_le_bytes(*listed);
        pieces_of(listed, listed_piece)?;
        if listed != size {
            return Err(Error::OtherSize {
                listed,
                expected: size,
            });
        }
        let expected = match format {
            FORMAT => list_len(size)?,
            _ => old_list_len(size)?,
        };
        if found != expected {
            return Err(Error::Length { found, expected });
        }
        let (whole, digests) = rest.split_first_chunk::<32>().ok_or(Error::NotAList)?;
        let (mut digests, _) = digests.as_chunks::<32>();
        if format == FORMAT {
            let groups = pieces_of(size, PIECE_SIZE)?.div_ceil(GROUP_PIECES);
            let groups = usize::try_from(groups).map_err(|_| Error::NotAList)?;
            let (top, leaves) = digests.split_at_checked(groups).ok_or(Error::NotAList)?;
            if !top.iter().eq(tops(leaves).iter()) {
                return Err(Error::OtherList);
            }
            digests = leaves;
        }
        Ok(Self {
            size,
            whole: *whole,
            piece_size: listed_piece,
            pieces: digests.to_vec(),
            older: None,
        })
    }

    fn header(&self) -> Vec<u8> {
        let format = match self.piece_size {
            PIECE_SIZE => FORMAT,
            _ => OLD_FORMAT,
        };
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&format.to_le_bytes());
        // Both piece sizes fit.
        bytes.extend_from_slice(&(self.piece_size as u32).to_le_bytes());
        bytes.extend_from_slice(&self.size.to_le_bytes());
        bytes.extend_from_slice(&self.whole);
        bytes
    }

    fn head(&self) -> Vec<u8> {
        let mut bytes = self.header();
        if self.piece_size == PIECE_SIZE {
            bytes.extend_from_slice(tops(&self.pieces).as_flattened());
        }
        bytes
    }

    pub fn outline(&self) -> Outline {
        Outline {
            size: self.size,
            piece_size: self.piece_size,
            sums: tops(&self.pieces),
        }
    }

    /// The bytes of the list.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = self.head();
        bytes.extend_from_slice(self.pieces.as_flattened());
        bytes
    }

    /// The value that names the layer by this list.
    pub fn root(&self) -> Sha256Sum {
        match self.piece_size {
            PIECE_SIZE => sha256(&self.head()),
            _ => sha256(&self.encode()),
        }
    }

    /// The bytes of one piece, but the last.
    pub fn piece_size(&self) -> u64 {
        self.piece_size
    }

    /// The size of the layer in bytes.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// The SHA-256 of the whole layer.
    pub fn whole_sha256(&self) -> Sha256Sum {
        self.whole
    }

    /// The list of this layer that `root` names: this one, or, of a list made
    /// from the layer, the one of format 1.
    pub fn listed_as(mut self, root: &Sha256Sum) -> Option<Self> {
        if self.root() == *root {
            return Some(self);
        }
        let older = Self {
            size: self.size,
            whole: self.whole,
            piece_size: OLD_PIECE_SIZE,
            pieces: self.older.take()?,
            older: None,
        };
        (older.root() == *root).then_some(older)
    }

    /// The root of the list of format 1 of the layer, of a list made from
    /// the layer.
    pub fn old_root(&self) -> Option<Sha256Sum> {
        let older = self.older.as_deref()?;
        let head = Self {
            size: self.size,
            whole: self.whole,
            piece_size: OLD_PIECE_SIZE,
            pieces: Vec::new(),
            older: None,
        };
        let mut sha256 = Sha256::new_with_prefix(head.header());
        sha256.update(older.as_flattened());
        Some(sha256.finalize().into())
    }

    /// Each root that names the layer by a list.
    pub fn roots(&self) -> impl Iterator<Item = Sha256Sum> + use<> {
        std::iter::once(self.root()).chain(self.old_root())
    }

    /// [`Self::named_by`] of a name in lower-case hex.
    pub fn named_by_hex(&self, name: &str) -> bool {
        let mut sum = Sha256Sum::default();
        let mut digits = name.bytes();
        for byte in &mut sum {
            let pair = [digits.next(), digits.next()].map(|digit| match digit {
                Some(digit @ b'0'..=b'9') => Some(digit - b'0'),
                Some(digit @ b'a'..=b'f') => Some(digit - b'a' + 10),
                _ => None,
            });
            let [Some(high), Some(low)] = pair else {
                return false;
            };
            *byte = high << 4 | low;
        }
        digits.next().is_none() && self.named_by(&sum)
    }

    /// Whether `sum` names this layer: the SHA-256 of the whole layer, as a
    /// layer with no list is named, or the root of its list, of either format
    /// for a list made from the layer. The caller has checked that the bytes
    /// it listed have the length of the layer.
    pub fn named_by(&self, sum: &Sha256Sum) -> bool {
        *sum == self.whole || self.roots().any(|root| root == *sum)
    }

    /// The number of pieces of the layer.
    pub fn piece_count(&self) -> u64 {
        self.pieces.len() as u64
    }

    /// Where piece `index` lies in the layer.
    pub fn piece_range(&self, index: u64) -> Option<Range<u64>> {
        if index >= self.piece_count() {
            return None;
        }
        let start = index * self.piece_size;
        Some(start..self.size.min(start + self.piece_size))
    }

    /// `Ok` when `bytes` are the whole of piece `index`.
    pub fn check_piece(&self, index: u64, bytes: &[u8]) -> Result<(), Error> {
        let range = self.piece_range(index).ok_or(Error::NoPiece(index))?;
        if bytes.len() as u64 != range.end - range.start {
            return Err(Error::PieceLength(index));
        }
        let listed = usize::try_from(index)
            .ok()
            .and_then(|at| self.pieces.get(at));
        if listed != Some(&sha256(bytes)) {
            return Err(Error::OtherPiece(index));
        }
        Ok(())
    }

    /// The list of the layer that `layer` reads to its end. An error of the
    /// kind `InvalidData` holds an [`Error::LayerSize`].
    pub fn read_layer(mut layer: impl Read) -> io::Result<Self> {
        let mut builder = Builder::default();
        let mut bytes = vec![0; 1 << 20];
        loop {
            match layer.read(&mut bytes) {
                Ok(0) => break,
                Ok(read) => builder
                    .update(bytes.get(..read).unwrap_or_default())
                    .map_err(invalid)?,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        builder.finish().map_err(invalid)
    }
}

/// Makes the list of a layer from its bytes, given in order in any parts.
#[derive(Default)]
pub struct Builder {
    size: u64,
    whole: Sha256,
    pieces: Cut,
    older: Cut,
}

/// The digests of the pieces of one size.
#[derive(Default)]
struct Cut {
    piece: Sha256,
    pieces: Vec<Sha256Sum>,
}

impl Cut {
    /// Takes `bytes`, which lie at `at` of the layer.
    fn update(&mut self, piece_size: u64, mut at: u64, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let left = piece_size - at % piece_size;
            let take = usize::try_from(left).map_or(bytes.len(), |left| left.min(bytes.len()));
            let (now, later) = bytes.split_at(take);
            self.piece.update(now);
            at += take as u64;
            bytes = later;
            if at.is_multiple_of(piece_size) {
                self.end_piece();
            }
        }
    }

    fn end_piece(&mut self) {
        let piece = std::mem::take(&mut self.piece);
        self.pieces.push(piece.finalize().into());
    }

    fn finish(mut self, piece_size: u64, size: u64) -> Vec<Sha256Sum> {
        if !size.is_multiple_of(piece_size) {
            self.end_piece();
        }
        self.pieces
    }
}

impl Builder {
    /// Takes the next bytes of the layer.
    pub fn update(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let size = self.size.saturating_add(bytes.len() as u64);
        if size > MAX_LAYER_BYTES {
            return Err(Error::LayerSize(size));
        }
        self.whole.update(bytes);
        self.pieces.update(PIECE_SIZE, self.size, bytes);
        self.older.update(OLD_PIECE_SIZE, self.size, bytes);
        self.size = size;
        Ok(())
    }

    /// The list of all bytes taken. An empty layer has none.
    pub fn finish(self) -> Result<PieceList, Error> {
        list_len(self.size)?;
        Ok(PieceList {
            size: self.size,
            whole: self.whole.finalize().into(),
            piece_size: PIECE_SIZE,
            pieces: self.pieces.finish(PIECE_SIZE, self.size),
            older: Some(self.older.finish(OLD_PIECE_SIZE, self.size)),
        })
    }
}

/// The top of a list of format 2.
fn tops(pieces: &[Sha256Sum]) -> Vec<Sha256Sum> {
    let groups = pieces.chunks(GROUP_PIECES as usize);
    groups.map(|group| sha256(group.as_flattened())).collect()
}

/// The length and the SHA-256 of what `layer` reads to its end: what a layer
/// named by its whole digest needs, at half the work of its list.
pub fn read_whole(mut layer: impl Read) -> io::Result<(u64, Sha256Sum)> {
    let (mut size, mut whole) = (0_u64, Sha256::new());
    let mut bytes = vec![0; 1 << 20];
    loop {
        match layer.read(&mut bytes) {
            Ok(0) => return Ok((size, whole.finalize().into())),
            Ok(read) => {
                whole.update(bytes.get(..read).unwrap_or_default());
                size += read as u64;
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
}

/// The SHA-256 of `bytes`: of a list as an object of the store, which for a
/// list of format 2 is not its root.
pub fn sha256(bytes: &[u8]) -> Sha256Sum {
    Sha256::digest(bytes).into()
}

fn invalid(error: Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

/// Whether `layer` has `size` bytes and `name` names them: the SHA-256 of the
/// whole file, or else that of its piece list, in lower-case hex. A layer's
/// recorded digest is either of the two, so every check of a file against it
/// goes through here.
pub fn is_named(mut layer: impl Read + Seek, size: u64, name: &str) -> io::Result<bool> {
    let hex = |sum: Sha256Sum| sum.iter().map(|b| format!("{b:02x}")).collect::<String>();
    layer.rewind()?;
    let (length, whole) = read_whole(&mut layer)?;
    if length != size {
        return Ok(false);
    }
    if hex(whole) == name {
        return Ok(true);
    }
    // Only a layer named by its list costs a second read.
    layer.rewind()?;
    match PieceList::read_layer(layer) {
        Ok(list) => Ok(list.size() == size && list.named_by_hex(name)),
        // No list is made of no bytes, or of more than a list can have.
        // The reader's own errors, of any kind, go up.
        Err(error)
            if matches!(
                error.get_ref().and_then(|inner| inner.downcast_ref()),
                Some(Error::LayerSize(_))
            ) =>
        {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests;
