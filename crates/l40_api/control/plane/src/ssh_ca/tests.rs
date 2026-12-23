use super::*;
use ssh_key::{Algorithm, Certificate};

#[test]
fn signs_short_lived_user_cert_bound_to_sandbox_and_principal() {
    let ca = SshUserCa::generate_ephemeral();
    let user_key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).expect("user key");
    let user_pub = user_key.public_key().to_openssh().expect("user pub");

    let signed = ca
        .sign_user_certificate(
            &user_pub,
            "sbx-abc123",
            "sess-xyz",
            "user",
            Duration::from_secs(300),
            None,
        )
        .expect("sign cert");

    let parsed = Certificate::from_openssh(&signed.certificate_openssh).expect("parse cert");
    assert_eq!(parsed.cert_type(), CertType::User);
    assert_eq!(parsed.key_id(), "space:sbx-abc123:sess-xyz");
    assert_eq!(parsed.valid_principals(), &["user".to_string()]);
    assert_eq!(
        parsed.valid_before() - parsed.valid_after(),
        300 + CLOCK_SKEW_LEEWAY_SECS
    );
    assert!(ca.ca_public_key_openssh().starts_with("ssh-ed25519 "));
}

#[test]
fn rejects_invalid_username_and_public_key() {
    let ca = SshUserCa::generate_ephemeral();
    let user_key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).expect("user key");
    let user_pub = user_key.public_key().to_openssh().expect("user pub");

    assert!(matches!(
        ca.sign_user_certificate(
            &user_pub,
            "sbx-1",
            "s-1",
            "../root",
            Duration::from_secs(60),
            None
        ),
        Err(SshCaError::InvalidUsername(_))
    ));
    assert!(matches!(
        ca.sign_user_certificate(
            "not-a-key",
            "sbx-1",
            "s-1",
            "user",
            Duration::from_secs(60),
            None
        ),
        Err(SshCaError::InvalidPublicKey(_))
    ));
}

#[test]
fn a_certificate_never_outlasts_the_ssh_window() {
    let ca = SshUserCa::generate_ephemeral();
    let user_key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).expect("user key");
    let user_pub = user_key.public_key().to_openssh().expect("user pub");
    let sign = |not_after| {
        ca.sign_user_certificate(
            &user_pub,
            "sbx-1",
            "s-1",
            "user",
            Duration::from_secs(300),
            Some(not_after),
        )
    };

    let window = time::OffsetDateTime::now_utc() + time::Duration::seconds(60);
    let signed = sign(window).expect("window is open");
    let parsed = Certificate::from_openssh(&signed.certificate_openssh).expect("parse cert");
    assert_eq!(
        i64::try_from(parsed.valid_before()).expect("fits"),
        window.unix_timestamp()
    );
    assert!(matches!(
        sign(time::OffsetDateTime::now_utc() - time::Duration::seconds(1)),
        Err(SshCaError::WindowExpired)
    ));
}
