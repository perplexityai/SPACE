//! The piece list of a sealed layer: the SHA-256 of every 4 MiB piece of the
//! layer, so that a piece can be checked alone.
//!
//! The list is stored beside the layer's object, at [`list_key`], and the
//! SHA-256 of its bytes is the one trusted value of the layer. A list is used
//! only through [`PieceList::verify`], which checks that value first.
//!
//! Format 1, integers little-endian:
//!
//! | offset | bytes | field |
//! |---|---|---|
//! | 0 | 8 | `SPCPIECE` |
//! | 8 | 4 | format, 1 |
//! | 12 | 4 | piece size, 4194304 |
//! | 16 | 8 | layer size in bytes, 1 to 2^40 |
//! | 24 | 32 | SHA-256 of the whole layer |
//! | 56 | 32 per piece | SHA-256 of each piece; the last one may be short |
//!
//! Nothing follows the last digest.

use std::io::{self, Read, Seek};
use std::ops::Range;

use sha2::{Digest, Sha256};

/// The bytes of one piece. Only the last piece of a layer may be shorter.
pub const PIECE_SIZE: u64 = 4 * 1024 * 1024;
/// The format this crate writes and reads.
pub const FORMAT: u32 = 1;
/// The largest layer a list may describe.
pub const MAX_LAYER_BYTES: u64 = 1 << 40;
/// The longest list: the one of a layer of [`MAX_LAYER_BYTES`]. A caller
/// reads no more than this.
pub const MAX_LIST_BYTES: u64 = HEADER_BYTES + DIGEST_BYTES * (MAX_LAYER_BYTES / PIECE_SIZE);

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
    #[error("piece list format {0} is not supported (this program reads {FORMAT})")]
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

/// The length of the list of a layer of `size` bytes.
pub fn list_len(size: u64) -> Result<u64, Error> {
    if size == 0 || size > MAX_LAYER_BYTES {
        return Err(Error::LayerSize(size));
    }
    Ok(HEADER_BYTES + DIGEST_BYTES * size.div_ceil(PIECE_SIZE))
}

/// The piece list of one layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceList {
    size: u64,
    whole: Sha256Sum,
    pieces: Vec<Sha256Sum>,
}

impl PieceList {
    /// The list in `bytes`, if `bytes` are the list that `root` names and it
    /// is of a layer of `size` bytes. Nothing in `bytes` is read before their
    /// SHA-256 is found to be `root`.
    pub fn verify(bytes: &[u8], root: &Sha256Sum, size: u64) -> Result<Self, Error> {
        let found = bytes.len() as u64;
        if found > MAX_LIST_BYTES {
            return Err(Error::TooLong(found));
        }
        if sha256(bytes) != *root {
            return Err(Error::OtherList);
        }
        let (magic, rest) = bytes.split_first_chunk::<8>().ok_or(Error::NotAList)?;
        if magic != MAGIC {
            return Err(Error::NotAList);
        }
        // The format comes first: another one may have another header.
        let (format, rest) = rest.split_first_chunk::<4>().ok_or(Error::NotAList)?;
        let format = u32::from_le_bytes(*format);
        if format != FORMAT {
            return Err(Error::Format(format));
        }
        let (piece_size, rest) = rest.split_first_chunk::<4>().ok_or(Error::NotAList)?;
        let piece_size = u32::from_le_bytes(*piece_size);
        if u64::from(piece_size) != PIECE_SIZE {
            return Err(Error::PieceSize(piece_size));
        }
        let (listed, rest) = rest.split_first_chunk::<8>().ok_or(Error::NotAList)?;
        let listed = u64::from_le_bytes(*listed);
        let expected = list_len(listed)?;
        if listed != size {
            return Err(Error::OtherSize {
                listed,
                expected: size,
            });
        }
        if found != expected {
            return Err(Error::Length { found, expected });
        }
        let (whole, digests) = rest.split_first_chunk::<32>().ok_or(Error::NotAList)?;
        let (pieces, _) = digests.as_chunks::<32>();
        Ok(Self {
            size,
            whole: *whole,
            pieces: pieces.to_vec(),
        })
    }

    /// The bytes of the list.
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&FORMAT.to_le_bytes());
        // 4 MiB fits.
        bytes.extend_from_slice(&(PIECE_SIZE as u32).to_le_bytes());
        bytes.extend_from_slice(&self.size.to_le_bytes());
        bytes.extend_from_slice(&self.whole);
        bytes.extend_from_slice(self.pieces.as_flattened());
        bytes
    }

    /// The SHA-256 of the bytes of the list: the value that names the layer.
    pub fn root(&self) -> Sha256Sum {
        sha256(&self.encode())
    }

    /// The size of the layer in bytes.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// The SHA-256 of the whole layer.
    pub fn whole_sha256(&self) -> Sha256Sum {
        self.whole
    }

    /// Whether `sum` names this layer: the SHA-256 of its list, or of the
    /// whole layer, as a layer with no list is named. The caller has checked
    /// that the bytes it listed have the length of the layer.
    pub fn named_by(&self, sum: &Sha256Sum) -> bool {
        *sum == self.whole || *sum == self.root()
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
        let start = index * PIECE_SIZE;
        Some(start..self.size.min(start + PIECE_SIZE))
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
    piece: Sha256,
    pieces: Vec<Sha256Sum>,
}

impl Builder {
    /// Takes the next bytes of the layer.
    pub fn update(&mut self, mut bytes: &[u8]) -> Result<(), Error> {
        let size = self.size.saturating_add(bytes.len() as u64);
        if size > MAX_LAYER_BYTES {
            return Err(Error::LayerSize(size));
        }
        self.whole.update(bytes);
        while !bytes.is_empty() {
            let left = PIECE_SIZE - self.size % PIECE_SIZE;
            let take = usize::try_from(left).map_or(bytes.len(), |left| left.min(bytes.len()));
            let (now, later) = bytes.split_at(take);
            self.piece.update(now);
            self.size += take as u64;
            bytes = later;
            if self.size.is_multiple_of(PIECE_SIZE) {
                self.end_piece();
            }
        }
        Ok(())
    }

    /// The list of all bytes taken. An empty layer has none.
    pub fn finish(mut self) -> Result<PieceList, Error> {
        list_len(self.size)?;
        if !self.size.is_multiple_of(PIECE_SIZE) {
            self.end_piece();
        }
        Ok(PieceList {
            size: self.size,
            whole: self.whole.finalize().into(),
            pieces: self.pieces,
        })
    }

    fn end_piece(&mut self) {
        let piece = std::mem::take(&mut self.piece);
        self.pieces.push(piece.finalize().into());
    }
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

fn sha256(bytes: &[u8]) -> Sha256Sum {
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
        Ok(list) => Ok(list.size() == size && hex(list.root()) == name),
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
