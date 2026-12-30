//! The messages of the layer socket, on which a server that was handed a
//! volume asks the node manager for the pieces of its partial layers.
//!
//! The socket is a `SOCK_SEQPACKET` pair, one for each volume, and the node
//! manager keeps its end at the hand-over. Each message is [`MESSAGE_BYTES`]
//! long and its integers little-endian. A message has no version: another
//! layout raises the version of the hand-over.
//!
//! | message | bytes 0..8 | bytes 8..12 | bytes 12..16 |
//! |---|---|---|---|
//! | ask | number | layer | piece |
//! | answer | number | status | zero |
//!
//! The number is the server's, and is never used twice on one socket. The layer
//! is a position in the handed layer list, oldest first, from 0, whole layers
//! counted. The piece counts from 0, in the piece size of the layer's copy:
//! [`PIECE_BYTES`](crate::hand::PIECE_BYTES) or
//! [`SMALL_PIECE_BYTES`](crate::hand::SMALL_PIECE_BYTES).
//!
//! A node manager that has no room to keep a piece can answer an ask whose
//! number has [`TAKES_FILE`] with [`Status::Passed`]: the checked bytes of the
//! piece are in a sealed memory file that goes with the answer. It can not be
//! written or grown, and the reader checks that before it reads. The server
//! gives it back with an ask of the same number and layer [`RELEASE`]; the node
//! manager empties it then, or after a few seconds without one. No other answer
//! has a file, and a server that did not say it takes one is never sent one.

/// The length of every message.
pub const MESSAGE_BYTES: usize = 16;
/// The most asks of one socket that are open at once.
pub const MOST_OPEN_ASKS: usize = 128;
/// In the number of an ask: a file can come with the answer.
pub const TAKES_FILE: u64 = 1 << 63;
/// In place of a layer: the file of the ask of this number is read.
pub const RELEASE: u32 = u32::MAX;

/// "Make this piece present."
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ask {
    pub number: u64,
    pub layer: u32,
    pub piece: u32,
}

impl Ask {
    #[must_use]
    pub fn encode(self) -> [u8; MESSAGE_BYTES] {
        encode(self.number, self.layer, self.piece)
    }

    /// `None` when `message` has another length.
    #[must_use]
    pub fn decode(message: &[u8]) -> Option<Self> {
        let (number, layer, piece) = decode(message)?;
        Some(Self {
            number,
            layer,
            piece,
        })
    }
}

/// What the node manager says of an ask.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// The piece is checked, written, synced and marked.
    Present,
    /// Not now: the same piece can be asked for again.
    Later,
    /// The piece cannot be given.
    Failed,
    /// No read of the volume is served.
    Refused,
    /// The bytes of the piece are in the file that goes with this answer.
    Passed,
}

impl Status {
    fn code(self) -> u32 {
        match self {
            Self::Present => 0,
            Self::Later => 1,
            Self::Failed => 2,
            Self::Refused => 3,
            Self::Passed => 4,
        }
    }
}

/// The answer to the ask of `number`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Answer {
    pub number: u64,
    pub status: Status,
}

impl Answer {
    #[must_use]
    pub fn encode(self) -> [u8; MESSAGE_BYTES] {
        encode(self.number, self.status.code(), 0)
    }

    /// `None` when `message` has another length. A status that is not known
    /// is [`Status::Failed`].
    #[must_use]
    pub fn decode(message: &[u8]) -> Option<Self> {
        let (number, status, _) = decode(message)?;
        let status = match status {
            0 => Status::Present,
            1 => Status::Later,
            3 => Status::Refused,
            4 => Status::Passed,
            _ => Status::Failed,
        };
        Some(Self { number, status })
    }
}

fn encode(number: u64, first: u32, second: u32) -> [u8; MESSAGE_BYTES] {
    let mut message = [0; MESSAGE_BYTES];
    message[..8].copy_from_slice(&number.to_le_bytes());
    message[8..12].copy_from_slice(&first.to_le_bytes());
    message[12..].copy_from_slice(&second.to_le_bytes());
    message
}

fn decode(message: &[u8]) -> Option<(u64, u32, u32)> {
    let message: &[u8; MESSAGE_BYTES] = message.try_into().ok()?;
    let (number, rest) = message.split_first_chunk()?;
    let (first, rest) = rest.split_first_chunk()?;
    let second = rest.first_chunk()?;
    Some((
        u64::from_le_bytes(*number),
        u32::from_le_bytes(*first),
        u32::from_le_bytes(*second),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_messages_have_the_agreed_layout() {
        let ask = Ask {
            number: 0x0102,
            layer: 3,
            piece: 4,
        };
        let bytes = [2, 1, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 4, 0, 0, 0];
        assert_eq!(ask.encode(), bytes);
        assert_eq!(Ask::decode(&bytes), Some(ask));
        assert_eq!(Ask::decode(&bytes[..15]), None);
        assert_eq!(Ask::decode(&[0; 17]), None);

        for (status, code) in [
            (Status::Present, 0),
            (Status::Later, 1),
            (Status::Failed, 2),
            (Status::Refused, 3),
            (Status::Passed, 4),
        ] {
            let answer = Answer {
                number: 0x0102,
                status,
            };
            let bytes = [2, 1, 0, 0, 0, 0, 0, 0, code, 0, 0, 0, 0, 0, 0, 0];
            assert_eq!(answer.encode(), bytes);
            assert_eq!(Answer::decode(&bytes), Some(answer));
        }
        let unknown = encode(7, 9, 0);
        let answer = Answer::decode(&unknown).expect("an answer");
        assert_eq!(answer.status, Status::Failed);
    }
}
