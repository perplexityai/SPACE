use super::*;
use uuid::Uuid;

fn org() -> OrgId {
    OrgId::from_uuid(Uuid::parse_str("019e31d9-79a6-7132-b90f-007f1c62ddea").unwrap())
}
fn sbx(last: &str) -> SandboxId {
    SandboxId::from_uuid(
        Uuid::parse_str(&format!("019d84bd-280d-7331-99c6-b63377f3a3{last}")).unwrap(),
    )
}

#[test]
fn wrap_aad_is_deterministic_and_prefixed() {
    let a = wrap_aad(org(), &sbx("a2"));
    let b = wrap_aad(org(), &sbx("a2"));
    assert_eq!(a, b, "same inputs must produce the same AAD");
    assert_eq!(&a[..WRAP_AAD_PREFIX.len()], WRAP_AAD_PREFIX);
    assert_eq!(a.len(), WRAP_AAD_PREFIX.len() + 1 + 16 + 16);
}

#[test]
fn wrap_aad_differs_per_sandbox() {
    assert_ne!(wrap_aad(org(), &sbx("a2")), wrap_aad(org(), &sbx("aa")));
}

/// `wrap_aad` intentionally does NOT bind `artifact_id`: every
/// artifact already has its own DEK (fresh `IssueDek` per push),
/// so cross-artifact swap protection comes from key isolation,
/// not from the AAD. A wrap from one artifact can be supplied at
/// pull time even when the caller has lost the original
/// `artifact_id` — important because cluster-api's sidecar
/// persists the wrap but not the artifact_id. This compile-time
/// check pins the signature so a future change can't quietly
/// re-add the binding.
#[test]
fn entry_aad_differs_per_role_and_extends_wrap_aad() {
    let base = wrap_aad(org(), &sbx("a2"));
    let memfile = entry_aad(&base, &ArtifactEntryRole::parse("memfile").unwrap());
    let rootfs = entry_aad(&base, &ArtifactEntryRole::parse("rootfs").unwrap());
    assert_ne!(memfile, rootfs, "distinct roles must produce distinct AAD");
    assert_eq!(&memfile[..base.len()], base.as_slice());
    assert_eq!(
        memfile[base.len()],
        0,
        "role is NUL-separated from wrap_aad"
    );
}

/// Two entries of the same artifact share one DEK but must NOT be
/// cryptographically interchangeable. Encrypting under the `memfile`
/// entry AAD and decrypting under the `rootfs` entry AAD (same DEK,
/// same artifact) must fail authentication — so a `memfile`
/// ciphertext can't be served into the `rootfs` slot.
#[test]
fn entry_ciphertext_cannot_be_replayed_into_another_role_slot() {
    use std::io::Cursor;

    let base = wrap_aad(org(), &sbx("a2"));
    let memfile_aad = entry_aad(&base, &ArtifactEntryRole::parse("memfile").unwrap());
    let rootfs_aad = entry_aad(&base, &ArtifactEntryRole::parse("rootfs").unwrap());
    let dek = [7u8; KEY_LEN];
    let plaintext = b"the quick brown fox jumps over the lazy dog".repeat(100);

    let mut ciphertext = Vec::new();
    encrypt_stream_blocking(
        &mut Cursor::new(&plaintext),
        &mut ciphertext,
        &dek,
        &memfile_aad,
    )
    .expect("encrypt under memfile AAD");

    // Right role round-trips.
    let mut ok = Vec::new();
    decrypt_stream_blocking(&mut Cursor::new(&ciphertext), &mut ok, &dek, &memfile_aad)
        .expect("decrypt under the matching memfile AAD");
    assert_eq!(ok, plaintext);

    // Wrong role (same DEK, same artifact) is rejected by the AEAD.
    let mut wrong = Vec::new();
    let err = decrypt_stream_blocking(&mut Cursor::new(&ciphertext), &mut wrong, &dek, &rootfs_aad)
        .expect_err("decrypt under a different entry's AAD must fail");
    assert!(
        matches!(err, CryptoError::AuthFailed),
        "expected AuthFailed, got {err:?}"
    );
}

/// Ciphertext an earlier build of this service wrote for
/// `fixed plaintext` under key bytes `0..32` and AAD `fixed-aad`.
const EARLIER_CIPHERTEXT_HEX: &str = "535041434541454101000bed9adb41492349f3c146ff3d46\
    c90f66189e90550da729d3aa39ca7e7991db9e721c653cdf";

fn fixed_key() -> Vec<u8> {
    (0..KEY_LEN as u8).collect()
}

/// The on-disk format, magic included, must stay readable by and
/// written for both old and new binaries.
#[test]
fn ciphertext_from_an_earlier_build_decrypts_and_new_output_keeps_its_magic() {
    let earlier: Vec<u8> = EARLIER_CIPHERTEXT_HEX
        .as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    let mut plaintext = Vec::new();
    decrypt_stream_blocking(
        &mut earlier.as_slice(),
        &mut plaintext,
        &fixed_key(),
        b"fixed-aad",
    )
    .unwrap();
    assert_eq!(plaintext, b"fixed plaintext");

    let mut fresh = Vec::new();
    encrypt_stream_blocking(
        &mut b"fixed plaintext".as_slice(),
        &mut fresh,
        &fixed_key(),
        b"fixed-aad",
    )
    .unwrap();
    assert_eq!(&fresh[..8], b"SPACEAEA");
    assert_eq!(&fresh[..8], &earlier[..8]);
    assert_eq!(fresh.len(), earlier.len());

    // Any other magic is refused before authentication.
    let err = pplx_space_aes_gcm_stream::decrypt_stream_blocking(
        &mut earlier.as_slice(),
        &mut Vec::new(),
        b"OTHERMAG",
        &fixed_key(),
        b"fixed-aad",
    )
    .unwrap_err();
    assert!(matches!(err, CryptoError::BadHeader), "got {err:?}");
}
