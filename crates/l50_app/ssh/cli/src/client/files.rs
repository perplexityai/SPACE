//! What the client keeps on the laptop, all in one directory only its user can
//! read:
//!
//! ```text
//! login.json            API URL and key
//! id_ed25519[.pub]      the key certificates are issued for
//! ssh_config            included from ~/.ssh/config
//! hosts/<host>/config   names the sandbox, so editors can list it
//! hosts/<host>/<user>-cert.pub, known_hosts
//! ```

use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::{Deserialize, Serialize};

use super::{HOST_SUFFIX, HostId};

const BLOCK_START: &str = "# >>> space-ssh >>>";
const BLOCK_END: &str = "# <<< space-ssh <<<";
const CLOSES_AT: &str = "# closes at ";

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Login {
    pub api_url: String,
    pub api_key: String,
}

pub(super) struct Files {
    home: PathBuf,
    dir: PathBuf,
}

impl Files {
    pub(super) fn locate() -> Result<Self, String> {
        let home = home_dir()?;
        let config = std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .filter(|dir| dir.is_absolute())
            .unwrap_or_else(|| home.join(".config"));
        Ok(Self::new(home, config.join("space-ssh")))
    }

    pub(super) fn in_dir(dir: PathBuf) -> Result<Self, String> {
        Ok(Self::new(home_dir()?, dir))
    }

    pub(super) fn new(home: PathBuf, dir: PathBuf) -> Self {
        Self { home, dir }
    }

    pub(super) fn login(&self) -> Result<Login, String> {
        let path = self.dir.join("login.json");
        let text = match std::fs::read(&path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err("not logged in; run space-ssh setup".to_owned());
            }
            Err(error) => return Err(at(&path)(error)),
        };
        serde_json::from_slice(&text)
            .map_err(|_| format!("{} is damaged; run space-ssh setup again", path.display()))
    }

    pub(super) fn save_login(&self, login: &Login) -> Result<(), String> {
        let text = serde_json::to_vec(login).map_err(|error| error.to_string())?;
        self.write(&self.dir.join("login.json"), &text)
    }

    pub(super) fn ensure_key(&self) -> Result<(), String> {
        let key = self.dir.join("id_ed25519");
        // Either file can be missing after an interrupted setup.
        if key.exists() && key.with_extension("pub").exists() {
            return Ok(());
        }
        let _ = std::fs::remove_file(&key);
        let status = Command::new("ssh-keygen")
            .args(["-q", "-t", "ed25519", "-N", "", "-C", "space-ssh", "-f"])
            .arg(&key)
            .status()
            .map_err(|error| format!("cannot run ssh-keygen: {error}"))?;
        if !status.success() {
            return Err("ssh-keygen could not create a key".to_owned());
        }
        Ok(())
    }

    pub(super) fn public_key(&self) -> Result<String, String> {
        let path = self.dir.join("id_ed25519.pub");
        std::fs::read_to_string(&path)
            .map(|key| key.trim().to_owned())
            .map_err(|_| "no SSH key; run space-ssh setup".to_owned())
    }

    pub(super) fn write_ssh_config(&self) -> Result<(), String> {
        let program = std::env::current_exe()
            .map_err(|error| format!("cannot find the space-ssh program: {error}"))?;
        let text = ssh_config(&self.dir, &program)?;
        self.write(&self.dir.join("ssh_config"), text.as_bytes())
    }

    /// Include the client's configuration from the user's. Returns whether the
    /// user's file changed.
    pub(super) fn include_from(&self, ssh_config: &Path) -> Result<bool, String> {
        let path = match ssh_config.strip_prefix("~") {
            Ok(rest) => self.home.join(rest),
            Err(_) => ssh_config.to_owned(),
        };
        // A linked file, as dotfile managers make, stays a link.
        let path = match path.canonicalize() {
            Ok(target) => target,
            Err(_) if path.is_symlink() => {
                return Err(format!("{} links to a missing file", path.display()));
            }
            Err(_) => path,
        };
        let (old, mode) = match std::fs::read_to_string(&path) {
            Ok(text) => {
                let metadata = std::fs::metadata(&path).map_err(at(&path))?;
                (text, metadata.permissions().mode())
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (String::new(), 0o600),
            Err(error) => return Err(at(&path)(error)),
        };
        let include = quoted(&self.dir.join("ssh_config"))?;
        let new = with_include(&old, &include)
            .ok_or_else(|| format!("{} has {BLOCK_START} without {BLOCK_END}", path.display()))?;
        if new == old {
            return Ok(false);
        }
        create_parent(&path)?;
        write_private(&path, new.as_bytes(), mode)?;
        Ok(true)
    }

    /// Named by host, which is what `ssh` can put in a path.
    fn host_dir(&self, sandbox: &HostId) -> PathBuf {
        self.dir
            .join("hosts")
            .join(format!("{sandbox}{HOST_SUFFIX}"))
    }

    pub(super) fn add_host(&self, sandbox: &HostId, closes_at: Option<u64>) -> Result<(), String> {
        let mut text = String::new();
        if let Some(closes_at) = closes_at {
            text.push_str(&format!("{CLOSES_AT}{closes_at}\n"));
        }
        text.push_str(&format!("Host {sandbox}{HOST_SUFFIX}\n    User user\n"));
        self.write(&self.host_dir(sandbox).join("config"), text.as_bytes())
    }

    pub(super) fn remove_host(&self, sandbox: &HostId) -> Result<(), String> {
        let dir = self.host_dir(sandbox);
        match std::fs::remove_dir_all(&dir) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(at(&dir)(error)),
            _ => Ok(()),
        }
    }

    /// Drop the sandboxes whose window has passed from the list editors show.
    pub(super) fn forget_closed_hosts(&self, now: u64) -> Result<(), String> {
        let Ok(hosts) = std::fs::read_dir(self.dir.join("hosts")) else {
            return Ok(());
        };
        for host in hosts.flatten() {
            let closed = std::fs::read_to_string(host.path().join("config"))
                .ok()
                .and_then(|text| text.lines().next()?.strip_prefix(CLOSES_AT)?.parse().ok())
                .is_some_and(|closes_at: u64| closes_at <= now);
            if closed {
                std::fs::remove_dir_all(host.path()).map_err(at(&host.path()))?;
            }
        }
        Ok(())
    }

    pub(super) fn save_certificate(
        &self,
        sandbox: &HostId,
        user: &str,
        certificate: &str,
        host_key: &str,
    ) -> Result<(), String> {
        // The name comes from the `ssh` command line and becomes a file name.
        if user.starts_with(['.', '-'])
            || !user
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        {
            return Err(format!("{user:?} is not a valid user name"));
        }
        use base64::Engine as _;
        use base64::engine::general_purpose::STANDARD;
        const PREFIX: &[u8] = b"\0\0\0\x0bssh-ed25519\0\0\0\x20";
        let blob = host_key
            .strip_prefix("ssh-ed25519 ")
            .and_then(|encoded| STANDARD.decode(encoded).ok())
            .filter(|blob| blob.len() == PREFIX.len() + 32 && blob.starts_with(PREFIX))
            .ok_or("expected a single Ed25519 host key")?;
        let dir = self.host_dir(sandbox);
        self.write(
            &dir.join("known_hosts"),
            format!(
                "{sandbox}{HOST_SUFFIX} ssh-ed25519 {}\n",
                STANDARD.encode(blob)
            )
            .as_bytes(),
        )?;
        self.write(
            &dir.join(format!("{user}-cert.pub")),
            format!("{}\n", certificate.trim()).as_bytes(),
        )
    }

    fn write(&self, path: &Path, contents: &[u8]) -> Result<(), String> {
        create_parent(path)?;
        write_private(path, contents, 0o600)
    }
}

fn home_dir() -> Result<PathBuf, String> {
    std::env::home_dir()
        .filter(|home| home.is_absolute())
        .ok_or_else(|| "cannot find your home directory".to_owned())
}

/// Existing directories keep their permissions.
fn create_parent(path: &Path) -> Result<(), String> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(parent)
        .map_err(at(parent))
}

/// Replace `path` in one step, so an `ssh` that reads it meanwhile sees the old
/// or the new contents.
fn write_private(path: &Path, contents: &[u8], mode: u32) -> Result<(), String> {
    let parent = path.parent().unwrap_or(Path::new("."));
    let mut file = tempfile::NamedTempFile::new_in(parent).map_err(at(parent))?;
    file.write_all(contents).map_err(at(path))?;
    file.as_file()
        .set_permissions(std::fs::Permissions::from_mode(mode))
        .map_err(at(path))?;
    file.persist(path).map_err(|error| at(path)(error.error))?;
    Ok(())
}

fn at(path: &Path) -> impl Fn(std::io::Error) -> String + '_ {
    move |error| format!("{}: {error}", path.display())
}

/// `path` as one argument in an SSH configuration, where `%` starts a token.
fn quoted(path: &Path) -> Result<String, String> {
    Ok(format!("\"{}\"", plain(path)?))
}

fn plain(path: &Path) -> Result<String, String> {
    match path.to_str() {
        Some(text) if !text.contains(['"', '\'', '\\', '\n']) => Ok(text.replace('%', "%%")),
        _ => Err(format!(
            "{} has a character that SSH configuration cannot hold",
            path.display()
        )),
    }
}

/// The configuration for every sandbox. OpenSSH keeps the first value it finds
/// for an option, so the last block applies only when the certificate command
/// failed. It keeps `ssh` from looking the name up on the network. Names with a
/// quote never reach the shell: OpenSSH before 10.3 can expand `%r` unchecked.
fn ssh_config(dir: &Path, program: &Path) -> Result<String, String> {
    let hosts = quoted(&dir.join("hosts/*/config"))?;
    let key = quoted(&dir.join("id_ed25519"))?;
    let certs = plain(&dir.join("hosts"))?;
    let program = plain(program)?;
    let plain_dir = plain(dir)?;
    Ok(format!(
        r#"# Written by `space-ssh setup`, which overwrites changes.
Include {hosts}

Host sbx_*{HOST_SUFFIX}
    User user
    Port 22

Match originalhost "sbx_*{HOST_SUFFIX},!*'*" user "*,!*'*" exec "'{program}' certificate --dir '{plain_dir}' '%n' '%r'"
    ProxyCommand '{program}' connect --dir '{plain_dir}' '%n'
    IdentityFile {key}
    CertificateFile "{certs}/%n/%r-cert.pub"
    IdentitiesOnly yes
    IdentityAgent none
    PreferredAuthentications publickey
    UserKnownHostsFile "{certs}/%n/known_hosts"
    GlobalKnownHostsFile /dev/null
    StrictHostKeyChecking yes
    UpdateHostKeys no
    ForwardAgent no
    ServerAliveInterval 15

Host sbx_*{HOST_SUFFIX}
    ProxyCommand false
"#
    ))
}

/// `config` with the managed block. A new block goes first: after a `Host` line
/// it would apply to that host only.
fn with_include(config: &str, include: &str) -> Option<String> {
    let block = format!("{BLOCK_START}\nInclude {include}\n{BLOCK_END}\n");
    let Some(start) = config.find(BLOCK_START) else {
        let gap = if config.is_empty() { "" } else { "\n" };
        return Some(format!("{block}{gap}{config}"));
    };
    let (before, rest) = config.split_at(start);
    let (_, after) = rest.split_once(BLOCK_END)?;
    let after = after.strip_prefix('\n').unwrap_or(after);
    Some(format!("{before}{block}{after}"))
}

#[cfg(test)]
mod tests;
