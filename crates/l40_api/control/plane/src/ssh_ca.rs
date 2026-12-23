//! Short-lived OpenSSH User Certificate Authority for owner-controlled SSH.
//!
//! Signs ephemeral Ed25519/client public keys into short-lived OpenSSH user
//! certificates (`CertType::User`) bound to `(sandbox_id, user, session_id,
//! valid_after..valid_before)`. Workers only receive the CA public key
//! (`SPACE_SSH_USER_CA_PUBLIC_KEY`) and never hold the signing private key.

use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ssh_key::certificate::{Builder as CertBuilder, CertType};
use ssh_key::{PrivateKey, PublicKey};

const CLOCK_SKEW_LEEWAY_SECS: u64 = 30;
pub const DEFAULT_SSH_SESSION_TTL_SECS: u64 = 300;
pub const MAX_SSH_SESSION_TTL_SECS: u64 = 3600;

#[derive(Debug, thiserror::Error)]
pub enum SshCaError {
    #[error("invalid SSH public key: {0}")]
    InvalidPublicKey(String),
    #[error("invalid SSH username: {0}")]
    InvalidUsername(String),
    #[error("the SSH access window has expired")]
    WindowExpired,
    #[error("failed to sign SSH user certificate: {0}")]
    SignFailed(String),
}

#[derive(Clone, Debug)]
pub struct SignedSshCertificate {
    pub certificate_openssh: String,
    pub expires_at: jiff::Timestamp,
}

#[derive(Clone)]
pub struct SshUserCa {
    ca_key: PrivateKey,
}

pub fn global_ssh_ca() -> Result<Arc<SshUserCa>, String> {
    static GLOBAL_CA: OnceLock<Mutex<Option<Arc<SshUserCa>>>> = OnceLock::new();
    let cell = GLOBAL_CA.get_or_init(|| Mutex::new(None));
    let mut guard = cell.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(ca) = guard.as_ref() {
        return Ok(Arc::clone(ca));
    }
    let ca = Arc::new(SshUserCa::from_env()?);
    *guard = Some(Arc::clone(&ca));
    Ok(ca)
}

impl SshUserCa {
    /// Load the SSH User CA key from `SPACE_SSH_USER_CA_PRIVATE_KEY` (PEM) or
    /// `SPACE_SSH_USER_CA_PRIVATE_KEY_FILE`.
    ///
    /// An unset key is an error, not a reason to generate one: no worker would
    /// trust it, and every API replica would sign with a different key.
    pub fn from_env() -> Result<Self, String> {
        if let Ok(pem) = std::env::var("SPACE_SSH_USER_CA_PRIVATE_KEY")
            && !pem.trim().is_empty()
        {
            return Self::from_openssh_pem(&pem)
                .map_err(|error| format!("SPACE_SSH_USER_CA_PRIVATE_KEY is invalid: {error}"));
        }
        if let Ok(path) = std::env::var("SPACE_SSH_USER_CA_PRIVATE_KEY_FILE")
            && !path.trim().is_empty()
        {
            let pem = std::fs::read_to_string(&path).map_err(|error| {
                format!("SPACE_SSH_USER_CA_PRIVATE_KEY_FILE ({path}) could not be read: {error}")
            })?;
            return Self::from_openssh_pem(&pem).map_err(|error| {
                format!("SPACE_SSH_USER_CA_PRIVATE_KEY_FILE ({path}) is invalid: {error}")
            });
        }
        Err(
            "neither SPACE_SSH_USER_CA_PRIVATE_KEY nor SPACE_SSH_USER_CA_PRIVATE_KEY_FILE is set"
                .to_string(),
        )
    }

    pub fn from_openssh_pem(pem: &str) -> Result<Self, String> {
        let ca_key = PrivateKey::from_openssh(pem).map_err(|e| e.to_string())?;
        Ok(Self { ca_key })
    }

    #[cfg(test)]
    pub fn generate_ephemeral() -> Self {
        let ca_key = PrivateKey::random(&mut rand::rng(), ssh_key::Algorithm::Ed25519)
            .expect("Ed25519 CA keygen must not fail");
        Self { ca_key }
    }

    #[cfg(test)]
    pub fn ca_public_key_openssh(&self) -> String {
        self.ca_key
            .public_key()
            .to_openssh()
            .expect("Ed25519 CA public key encoding must not fail")
    }

    /// Sign `public_key_openssh` for `ttl`, but never past `not_after`: the
    /// absolute end of the sandbox's SSH window, so time spent before signing
    /// cannot push the certificate beyond it.
    pub fn sign_user_certificate(
        &self,
        public_key_openssh: &str,
        sandbox_id: &str,
        session_id: &str,
        user: &str,
        ttl: Duration,
        not_after: Option<time::OffsetDateTime>,
    ) -> Result<SignedSshCertificate, SshCaError> {
        validate_ssh_username(user)?;
        let user_pub = PublicKey::from_openssh(public_key_openssh.trim())
            .map_err(|e| SshCaError::InvalidPublicKey(e.to_string()))?;

        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| SshCaError::SignFailed("system clock precedes UNIX_EPOCH".to_string()))?
            .as_secs();
        let ttl_secs = ttl.as_secs().clamp(1, MAX_SSH_SESSION_TTL_SECS);
        let valid_after = now_secs.saturating_sub(CLOCK_SKEW_LEEWAY_SECS);
        let mut valid_before = now_secs.saturating_add(ttl_secs);
        if let Some(not_after) = not_after {
            valid_before =
                valid_before.min(u64::try_from(not_after.unix_timestamp()).unwrap_or_default());
        }
        if valid_before <= now_secs {
            return Err(SshCaError::WindowExpired);
        }

        let mut builder = CertBuilder::new_with_random_nonce(
            &mut rand::rng(),
            user_pub,
            valid_after,
            valid_before,
        )
        .map_err(|e| SshCaError::SignFailed(e.to_string()))?;

        let serial: u64 = rand::random();
        builder
            .serial(serial)
            .map_err(|e| SshCaError::SignFailed(e.to_string()))?;
        builder
            .key_id(format!("space:{sandbox_id}:{session_id}"))
            .map_err(|e| SshCaError::SignFailed(e.to_string()))?;
        builder
            .cert_type(CertType::User)
            .map_err(|e| SshCaError::SignFailed(e.to_string()))?;
        builder
            .valid_principal(user)
            .map_err(|e| SshCaError::SignFailed(e.to_string()))?;
        builder
            .extension("permit-pty", "")
            .map_err(|e| SshCaError::SignFailed(e.to_string()))?;
        builder
            .extension("permit-port-forwarding", "")
            .map_err(|e| SshCaError::SignFailed(e.to_string()))?;

        let cert = builder
            .sign(&self.ca_key)
            .map_err(|e| SshCaError::SignFailed(e.to_string()))?;
        let certificate_openssh = cert
            .to_openssh()
            .map_err(|e| SshCaError::SignFailed(e.to_string()))?;
        let expires_at =
            jiff::Timestamp::from_second(i64::try_from(valid_before).unwrap_or(i64::MAX))
                .map_err(|e| SshCaError::SignFailed(e.to_string()))?;

        Ok(SignedSshCertificate {
            certificate_openssh,
            expires_at,
        })
    }
}

fn validate_ssh_username(user: &str) -> Result<(), SshCaError> {
    if user.is_empty() || user.len() > 32 {
        return Err(SshCaError::InvalidUsername(
            "username must be between 1 and 32 characters".to_string(),
        ));
    }
    if !user
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(SshCaError::InvalidUsername(
            "username contains invalid characters".to_string(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
