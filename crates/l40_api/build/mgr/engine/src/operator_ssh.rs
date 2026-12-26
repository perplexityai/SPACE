//! The operators' break-glass login: `sshd` on the guest's vsock, started by
//! systemd per connection, accepting only certificates from the operator CA. It
//! needs neither `spaced` nor guest networking. See `docs/operator-ssh.md`.

use std::path::{Path, PathBuf};

use ssh_key::{Algorithm, PublicKey};

use crate::{BuildError, guest_session::GuestSession};

const CA_FILE_ENV: &str = "SPACE_BUILDER_OPERATOR_SSH_CA_FILE";

/// Writes the login under the root it is given, `/` by default, with the CA's
/// public keys on stdin.
const INSTALLER: &str = include_str!("operator_ssh/install.sh");

/// Install the login in the guest being built, when the operator configured a CA.
pub(crate) async fn configure_guest(session: &GuestSession) -> Result<(), BuildError> {
    if let Some(keys) = ca_public_keys()? {
        session.exchange(INSTALLER, keys.as_bytes(), 0).await?;
    }
    Ok(())
}

/// A scratch build boots no guest: it runs the installer on the seed's root.
pub(crate) fn write_seed_inputs(parent: &Path) -> Result<Option<PathBuf>, BuildError> {
    let Some(keys) = ca_public_keys()? else {
        return Ok(None);
    };
    let dir = parent.join("operator-ssh");
    std::fs::create_dir(&dir)
        .and_then(|()| std::fs::write(dir.join("install.sh"), INSTALLER))
        .and_then(|()| std::fs::write(dir.join("ca.pub"), keys))
        .map_err(|source| BuildError::Io {
            operation: "write operator SSH installer for the seed",
            source,
        })?;
    Ok(Some(dir))
}

fn ca_public_keys() -> Result<Option<String>, BuildError> {
    let Some(path) = std::env::var_os(CA_FILE_ENV).filter(|path| !path.is_empty()) else {
        return Ok(None);
    };
    let keys = std::fs::read_to_string(&path).map_err(|source| BuildError::Io {
        operation: "read operator SSH CA public keys",
        source,
    })?;
    if !are_public_keys(&keys) {
        return Err(BuildError::message(format!(
            "{CA_FILE_ENV} must name a file of OpenSSH Ed25519 public keys, one per line"
        )));
    }
    Ok(Some(keys))
}

/// Every template carries this file, so a private key must not get through.
fn are_public_keys(keys: &str) -> bool {
    let mut lines = keys
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .peekable();
    lines.peek().is_some()
        && lines.all(|line| {
            PublicKey::from_openssh(line).is_ok_and(|key| key.algorithm() == Algorithm::Ed25519)
        })
}

#[cfg(test)]
mod tests;
