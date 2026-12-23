//! Plain `ssh sbx_<id>.space` from a laptop, and so from any editor that uses
//! OpenSSH.
//!
//! `setup` saves a login and an SSH configuration. For every connection that
//! configuration runs two hidden commands: `certificate`, which has a new
//! certificate signed before `ssh` reads its files, and `connect`, which
//! carries the bytes. Only `enable` opens SSH; connecting never does.

mod api;
mod files;

use std::io::{IsTerminal, Read};
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Subcommand;
use pplx_space_sandbox_model::SandboxId;

use api::{Api, GuestConfig, Timeout};
use files::{Files, Login};

/// Distinct from any real host: `_` is not allowed in a DNS host name.
const HOST_SUFFIX: &str = ".space";
const APPLY_DEADLINE: Duration = Duration::from_secs(60);
const APPLY_POLL_INTERVAL: Duration = Duration::from_millis(500);

#[derive(Subcommand)]
pub enum ClientCommand {
    /// Save a login and add sandboxes to your SSH configuration
    ///
    /// Reads the API key from SPACE_API_KEY, or from standard input when that
    /// is a pipe. Run it again to change the login or after moving space-ssh.
    Setup {
        /// SPACE Public API base URL (or set SPACE_API_URL)
        #[arg(long)]
        api_url: Option<String>,
        /// SSH configuration to add to
        #[arg(long, default_value = "~/.ssh/config")]
        ssh_config: PathBuf,
    },
    /// Open SSH to a sandbox for a limited time
    Enable {
        /// Sandbox ID (sbx_...)
        sandbox: HostId,
        /// How long SSH stays open: 30m, 8h (24h at most), or none for no limit
        #[arg(long = "for", default_value = "5m")]
        duration: Timeout,
    },
    /// Close SSH to a sandbox and end its sessions
    Disable {
        /// Sandbox ID (sbx_...)
        sandbox: HostId,
    },
    /// Get a certificate for the connection `ssh` is about to make
    #[command(hide = true)]
    Certificate {
        /// Given explicitly: an editor may not have your shell's environment
        #[arg(long)]
        dir: PathBuf,
        sandbox: HostId,
        user: String,
    },
    /// Carry the connection `ssh` is making
    #[command(hide = true)]
    Connect {
        #[arg(long)]
        dir: PathBuf,
        sandbox: HostId,
    },
}

/// A public sandbox ID, given as `sbx_<id>` or as its host name.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostId(String);

impl std::str::FromStr for HostId {
    type Err = &'static str;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        const EXPECTED: &str =
            "expected a sandbox ID such as sbx_00000000-0000-7000-8000-000000000001";
        let id = text.strip_suffix(HOST_SUFFIX).unwrap_or(text);
        let uuid = id.strip_prefix("sbx_").ok_or(EXPECTED)?;
        // Exactly the canonical text: the ID becomes a file and a host name.
        match uuid.parse::<SandboxId>() {
            Ok(parsed) if parsed.to_string() == uuid => Ok(Self(id.to_owned())),
            _ => Err(EXPECTED),
        }
    }
}

impl std::fmt::Display for HostId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

pub async fn run(command: ClientCommand) -> Result<(), String> {
    let files = match &command {
        ClientCommand::Certificate { dir, .. } | ClientCommand::Connect { dir, .. } => {
            Files::in_dir(dir.clone())?
        }
        _ => Files::locate()?,
    };
    match command {
        ClientCommand::Setup {
            api_url,
            ssh_config,
        } => setup(&files, api_url, ssh_config).await,
        ClientCommand::Enable { sandbox, duration } => enable(&files, &sandbox, duration).await,
        ClientCommand::Disable { sandbox } => disable(&files, &sandbox).await,
        ClientCommand::Certificate { sandbox, user, .. } => {
            certificate(&files, &sandbox, &user).await
        }
        ClientCommand::Connect { sandbox, .. } => {
            let login = files.login()?;
            crate::proxy::run_proxy(&login.api_url, &sandbox.0, &login.api_key).await
        }
    }
}

async fn setup(files: &Files, api_url: Option<String>, ssh_config: PathBuf) -> Result<(), String> {
    let saved = files.login().ok();
    let api_url = api_url
        .or_else(|| env("SPACE_API_URL"))
        .or_else(|| saved.as_ref().map(|login| login.api_url.clone()))
        .ok_or("--api-url or SPACE_API_URL is required")?;
    let api_url = api_url.trim().trim_end_matches('/').to_owned();
    let api_key = match env("SPACE_API_KEY") {
        Some(key) => key,
        None => match (piped_key()?, saved) {
            (Some(key), _) => key,
            (None, Some(login)) if login.api_url == api_url => login.api_key,
            _ => return Err("set SPACE_API_KEY, or pipe the API key to this command".to_owned()),
        },
    };
    let login = Login {
        api_url,
        api_key: api_key.trim().to_owned(),
    };
    Api::new(login.clone())?.check_login().await?;

    files.write_ssh_config()?;
    files.ensure_key()?;
    let changed = files.include_from(&ssh_config)?;
    files.save_login(&login)?;
    println!("Logged in to {}.", login.api_url);
    println!(
        "{} {}.",
        if changed { "Updated" } else { "No change to" },
        ssh_config.display()
    );
    println!("Next: space-ssh enable sbx_... --for 8h");
    Ok(())
}

fn piped_key() -> Result<Option<String>, String> {
    let mut stdin = std::io::stdin();
    if stdin.is_terminal() {
        return Ok(None);
    }
    let mut key = String::new();
    stdin
        .read_to_string(&mut key)
        .map_err(|error| format!("cannot read the API key: {error}"))?;
    Ok(Some(key).filter(|key| !key.trim().is_empty()))
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

async fn enable(files: &Files, sandbox: &HostId, duration: Timeout) -> Result<(), String> {
    let api = Api::new(files.login()?)?;
    finish_enable(files, &api, sandbox, duration)
        .await
        .map_err(|error| {
            format!(
                "{error}\nIf the API accepted the request, it may still open SSH. To cancel it: space-ssh disable {sandbox}"
            )
        })
}

async fn finish_enable(
    files: &Files,
    api: &Api,
    sandbox: &HostId,
    duration: Timeout,
) -> Result<(), String> {
    let generation = api.enable_ssh(sandbox, duration).await?.generation;
    let applied = wait_until_applied(api, sandbox, generation, true)
        .await?
        .ok_or_else(|| {
            format!(
                "{sandbox} has not opened SSH yet. It opens once the sandbox runs; check that it is not suspended"
            )
        })?;
    if !applied.ssh_is_open() {
        return Err(format!("another request closed SSH to {sandbox} meanwhile"));
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    files.forget_closed_hosts(now)?;
    let (closes_at, window) = open_window(&applied);
    files.add_host(sandbox, closes_at)?;
    println!("SSH to {sandbox} is open {window}.");
    if applied.ssh_allows_root() {
        println!(
            "Another request allows root login meanwhile, so root sessions may still be open."
        );
    }
    println!("Connect: ssh {sandbox}{HOST_SUFFIX}");
    Ok(())
}

/// When SSH closes, and how to say so. This is the applied window, because
/// another request may have replaced the one that this command asked for.
fn open_window(applied: &GuestConfig) -> (Option<u64>, String) {
    match applied.ssh_closes_at() {
        Some(at) => {
            let at = at.to_offset(time::UtcOffset::UTC);
            let (hour, minute, second) = at.to_hms();
            (
                Some(u64::try_from(at.unix_timestamp()).unwrap_or(0)),
                format!("until {} {hour:02}:{minute:02}:{second:02} UTC", at.date()),
            )
        }
        None => (None, "until you disable it".to_owned()),
    }
}

async fn disable(files: &Files, sandbox: &HostId) -> Result<(), String> {
    let api = Api::new(files.login()?)?;
    let requested = api.disable_ssh(sandbox).await?;
    if requested.ssh_is_open() {
        return Err(format!(
            "another request reopened SSH to {sandbox} before disable was confirmed"
        ));
    }
    let applied = wait_until_applied(&api, sandbox, requested.generation, false)
        .await?
        .ok_or_else(|| {
            format!(
                "{sandbox} takes no new SSH connections, but has not confirmed that open ones ended. A suspended sandbox does so once it runs"
            )
        })?;
    if applied.ssh_is_open() {
        return Err(format!("another request opened SSH to {sandbox} again"));
    }
    files.remove_host(sandbox)?;
    println!("SSH to {sandbox} is closed.");
    Ok(())
}

/// The setting once the sandbox applied `generation` or a later one, which may
/// come from someone else. `None` if that takes too long.
async fn wait_until_applied(
    api: &Api,
    sandbox: &HostId,
    generation: u64,
    opening: bool,
) -> Result<Option<GuestConfig>, String> {
    let deadline = tokio::time::Instant::now() + APPLY_DEADLINE;
    loop {
        let current = api.guest_config(sandbox).await?;
        // The state is that of the current generation.
        if current.generation >= generation {
            if !opening && current.ssh_is_open() {
                return Err(format!(
                    "another request reopened SSH to {sandbox} before disable was confirmed"
                ));
            }
            match current.apply_state.as_deref() {
                Some("applied") if current.applied_generation == current.generation => {
                    return Ok(Some(current));
                }
                Some("failed") => {
                    return Err(format!(
                        "the sandbox could not change SSH and will try again: {:?}",
                        current.apply_error.as_deref().unwrap_or("no reason given")
                    ));
                }
                Some("not_applicable") => {
                    return Err(format!("{sandbox} does not support SSH access"));
                }
                _ => {}
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Ok(None);
        }
        tokio::time::sleep(APPLY_POLL_INTERVAL).await;
    }
}

async fn certificate(files: &Files, sandbox: &HostId, user: &str) -> Result<(), String> {
    let public_key = files.public_key()?;
    let signed = Api::new(files.login()?)?
        .sign(sandbox, user, &public_key)
        .await?;
    files.save_certificate(sandbox, user, &signed.certificate, &signed.host_key_public)
}

#[cfg(test)]
mod tests;
