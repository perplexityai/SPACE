//! Streaming content hashing: [`ContentHasher`] feeds bytes to the SHA-256 or
//! BLAKE3 hasher that a [`HashAlg`] names and finishes with a typed [`Digest`].

#![forbid(unsafe_code)]

use pplx_space_content_digest::{Digest, HashAlg};
use sha2::Digest as _;

/// Streaming verification of the algorithm named by a content digest.
/// Checksums whose algorithm is fixed rather than named use that hasher directly.
pub enum ContentHasher {
    Sha256(sha2::Sha256),
    Blake3(Box<blake3::Hasher>),
}

impl ContentHasher {
    pub fn new(algorithm: HashAlg) -> Self {
        match algorithm {
            HashAlg::Sha256 => Self::Sha256(sha2::Sha256::new()),
            HashAlg::Blake3 => Self::Blake3(Box::new(blake3::Hasher::new())),
        }
    }

    pub fn update(&mut self, bytes: &[u8]) {
        match self {
            Self::Sha256(hasher) => hasher.update(bytes),
            Self::Blake3(hasher) => {
                hasher.update(bytes);
            }
        }
    }

    pub fn finish(self) -> Digest {
        match self {
            Self::Sha256(hasher) => Digest::sha256(hasher.finalize().into()),
            Self::Blake3(hasher) => Digest::blake3(*hasher.finalize().as_bytes()),
        }
    }
}
