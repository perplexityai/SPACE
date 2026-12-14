//! BYOK artifact-protection policy for vol-mgr's transfer pipeline.
//!
//! The streaming AES-256-GCM *mechanics* (the SPACEAEA wire format,
//! the chunked AEAD, the file/stream entry points) live in the
//! domain-neutral [`pplx_space_aes_gcm_stream`] crate so other
//! consumers — and future btrfs full/diff stream handling — can reuse
//! them without depending on vol-mgr. This module re-exports them,
//! supplies the format's magic, and
//! adds the BYOK-domain *policy*: which AAD binds a wrapped DEK and
//! its ciphertext to a specific identity.
//!
//! Volume Manager remains the orchestrator/authority: it owns the
//! key lifecycle (credmgr `IssueDek`/`UnwrapDek`) and decides the AAD;
//! `aes-gcm-stream` only knows "encrypt these bytes under this key+AAD".

use std::io::{Read, Write};
use std::path::Path;

pub use pplx_space_aes_gcm_stream::{
    CHUNK_SIZE, CryptoError, HEADER_LEN, KEY_LEN, decrypted_sibling, encrypted_sibling,
};

/// Magic bytes at byte 0 of every encrypted file. Eight bytes so the
/// header is fixed-size and the magic alone is enough to refuse
/// running plaintext-format inputs through the decryptor.
const FILE_MAGIC: &[u8; 8] = b"SPACEAEA";

/// [`pplx_space_aes_gcm_stream::encrypt_file_blocking`] with [`FILE_MAGIC`].
pub fn encrypt_file_blocking(
    src: &Path,
    dst: &Path,
    dek: &[u8],
    aad: &[u8],
) -> Result<(), CryptoError> {
    pplx_space_aes_gcm_stream::encrypt_file_blocking(src, dst, FILE_MAGIC, dek, aad)
}

/// [`pplx_space_aes_gcm_stream::encrypt_stream_blocking`] with [`FILE_MAGIC`].
pub fn encrypt_stream_blocking<R: Read, W: Write>(
    src: &mut R,
    dst: &mut W,
    dek: &[u8],
    aad: &[u8],
) -> Result<(), CryptoError> {
    pplx_space_aes_gcm_stream::encrypt_stream_blocking(src, dst, FILE_MAGIC, dek, aad)
}

/// [`pplx_space_aes_gcm_stream::decrypt_file_blocking`] with [`FILE_MAGIC`].
pub fn decrypt_file_blocking(
    src: &Path,
    dst: &Path,
    dek: &[u8],
    aad: &[u8],
) -> Result<(), CryptoError> {
    pplx_space_aes_gcm_stream::decrypt_file_blocking(src, dst, FILE_MAGIC, dek, aad)
}

/// [`pplx_space_aes_gcm_stream::decrypt_stream_blocking`] with [`FILE_MAGIC`].
pub fn decrypt_stream_blocking<R: Read, W: Write>(
    src: &mut R,
    dst: &mut W,
    dek: &[u8],
    aad: &[u8],
) -> Result<(), CryptoError> {
    pplx_space_aes_gcm_stream::decrypt_stream_blocking(src, dst, FILE_MAGIC, dek, aad)
}

pub use pplx_space_byok_model::artifact_wrap_aad as wrap_aad;

use crate::artifact::ArtifactEntryRole;

/// AAD bound into every per-chunk AES-256-GCM encryption of one file
/// (entry) within an artifact set.
///
/// Layout: `wrap_aad || 0x00 || role_bytes`, where `wrap_aad` is the
/// artifact-level AAD from [`wrap_aad`] and `role` is the entry's
/// validated role label. Because the role is bound into the chunk AEAD,
/// feeding a `memfile` ciphertext into the `rootfs` slot (same artifact,
/// same DEK) fails authentication — the entries are not interchangeable.
/// The NUL separator keeps `entry_aad` unambiguous against any artifact
/// whose UUID bytes happened to end with the role bytes.
pub fn entry_aad(wrap_aad: &[u8], role: &ArtifactEntryRole) -> Vec<u8> {
    let role = role.as_str().as_bytes();
    let mut out = Vec::with_capacity(wrap_aad.len() + 1 + role.len());
    out.extend_from_slice(wrap_aad);
    out.push(0);
    out.extend_from_slice(role);
    out
}

#[cfg(test)]
mod tests;
