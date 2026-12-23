//! Embedded `russh` + `russh-sftp` SSH server for `spaced-guest-svc`.
//!
//! Terminates owner SSH sessions directly inside `spaced` over the vsock gRPC
//! `Ssh.Relay` bidirectional byte stream — no port 22 or `sshd` listener is
//! required.
//!
//! Security invariants enforced here:
//! - A per-sandbox boot key on tmpfs, outside disk snapshots.
//! - Authentication accepts ONLY valid short-lived OpenSSH User Certificates
//!   signed by a configured SPACE User CA, bound to `(sandbox_id, user, expiry)`.
//! - Disabling SSH via `ConfigureGuest` cancels all active sessions immediately.
//! - `direct-tcpip` (`ssh -L`) validates `port <= 65535` and restricts targets
//!   strictly to loopback (`127.0.0.1`, `::1`, `localhost`).
//! - `env_request` accepts only a small allowlist of terminal/locale variables.
//! - Disabling SSH kills the process group of every program SSH started that is
//!   still running. A client that only disconnects takes away its programs'
//!   input, output and terminal, as `sshd` does: editors reconnect to a server
//!   they left running.
//! - Structured `audit = "ssh"` tracing events record session lifecycle and
//!   refused operations.

use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Write;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nix::unistd::{Pid, User};
use pplx_space_guest_process::GuestUserName;
use pplx_space_pty::{PtyIo, configure_child_pty, open_pty_pair, set_winsize};
use pplx_space_spaced_guest_execution::{
    AttachedCommand, AttachedProgram, ExecutionService, WorkerExecutable,
};
use pplx_space_spaced_guest_protocol::proto::bridge_guest::{
    SshAccessConfig, SshAccessState, SshRelayFrame,
};
use russh::keys::ssh_key::{Certificate, HashAlg, LineEnding, certificate::CertType};
use russh::keys::{Algorithm, PrivateKey, PublicKey};
use russh::server::{Auth, ChannelOpenHandle, Handle, Msg, Session, VerifiedPublicKey};
use russh::{Channel, ChannelId, ChannelOpenFailure, MethodKind, MethodSet, Pty};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Child;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tokio_util::task::task_tracker::TaskTrackerToken;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

const DEFAULT_HOST_KEY_PATH: &str = "/run/space-ssh/host_ed25519_key";
const HOST_KEY_DIR_MODE: u32 = 0o700;
const HOST_KEY_FILE_MODE: u32 = 0o600;
const SSH_DUPLEX_BUFFER_BYTES: usize = 64 * 1024;
const SSH_RELAY_CHUNK_BYTES: usize = 16 * 1024;
const SSH_RELAY_CHANNEL_CAPACITY: usize = 64;
const SSH_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
const SSH_KEEPALIVE_MAX: usize = 3;
const SSH_INACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_ENV_VALUE_LEN: usize = 256;
/// `SSH_EXTENDED_DATA_STDERR` (RFC 4254 section 5.2).
const STDERR_DATA: u32 = 1;
/// Selects the SFTP worker mode of the daemon binary, which
/// `super::ssh_sftp` serves.
pub(super) const SFTP_WORKER_MODE_ENV: &str = "SPACE_SPACED_SFTP_WORKER";
/// How long a cancelled session may take to end before it is left behind.
const SSH_TEARDOWN_TIMEOUT: Duration = Duration::from_secs(5);

const ALLOWED_CLIENT_ENV_VARS: &[&str] = &[
    "TERM",
    "COLORTERM",
    "LANG",
    "LC_CTYPE",
    "LC_ALL",
    "TZ",
    "NO_COLOR",
];

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct SshHostKeyIdentity {
    pub(super) public_key_openssh: String,
    pub(super) fingerprint_sha256: String,
}

struct SshPolicyState {
    enabled: bool,
    allow_root: bool,
    trusted_user_ca_keys: Vec<PublicKey>,
    expected_sandbox_id: String,
    session_cancellation: CancellationToken,
    /// Child of `session_cancellation` that also fires when root login is
    /// turned off.
    root_cancellation: CancellationToken,
}

impl SshPolicyState {
    /// End every session. Later ones run under a new token.
    fn end_sessions(&mut self) {
        self.session_cancellation.cancel();
        self.session_cancellation = CancellationToken::new();
        self.root_cancellation = self.session_cancellation.child_token();
    }

    /// Refuse root logins and end the ones there are.
    fn revoke_root(&mut self) {
        self.allow_root = false;
        self.root_cancellation.cancel();
        self.root_cancellation = self.session_cancellation.child_token();
    }
}

/// How SSH channels start processes.
pub(super) struct SshLauncher {
    pub(super) execution: ExecutionService,
    /// The daemon's own executable, re-entered as the SFTP worker. `None`
    /// refuses the SFTP subsystem.
    pub(super) sftp_worker: Option<WorkerExecutable>,
}

pub(super) struct SshRuntime {
    launcher: SshLauncher,
    host_key_path: PathBuf,
    host_key: RwLock<Option<BootKey>>,
    policy: RwLock<SshPolicyState>,
}

struct BootKey {
    sandbox: String,
    pair: (Arc<PrivateKey>, SshHostKeyIdentity),
}

impl SshRuntime {
    pub(super) fn new(launcher: SshLauncher) -> Self {
        Self::with_host_key_path(PathBuf::from(DEFAULT_HOST_KEY_PATH), launcher)
    }

    pub(super) fn with_host_key_path(host_key_path: PathBuf, launcher: SshLauncher) -> Self {
        let session_cancellation = CancellationToken::new();
        Self {
            launcher,
            host_key_path,
            host_key: RwLock::new(None),
            policy: RwLock::new(SshPolicyState {
                enabled: false,
                allow_root: false,
                trusted_user_ca_keys: Vec::new(),
                expected_sandbox_id: String::new(),
                root_cancellation: session_cancellation.child_token(),
                session_cancellation,
            }),
        }
    }

    /// Agent restarts in one boot reuse the key. A fork never selects the
    /// parent's key, even if its initial memory came from the parent.
    pub(super) fn ensure_host_key(&self) -> Result<(Arc<PrivateKey>, SshHostKeyIdentity), Status> {
        let sandbox = self
            .policy
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .expected_sandbox_id
            .clone();
        self.key_for(&sandbox)
    }

    fn key_for(&self, sandbox: &str) -> Result<(Arc<PrivateKey>, SshHostKeyIdentity), Status> {
        let mut guard = self.host_key.write().unwrap_or_else(|e| e.into_inner());
        if let Some(cached) = guard.as_ref()
            && cached.sandbox == sandbox
        {
            return Ok(cached.pair.clone());
        }
        if !sandbox
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
        {
            return Err(Status::invalid_argument("invalid SSH sandbox identity"));
        }
        #[cfg(target_os = "linux")]
        if self.host_key_path == Path::new(DEFAULT_HOST_KEY_PATH)
            && !rustix::fs::statfs("/run")
                .is_ok_and(|fs| i128::from(fs.f_type) == i128::from(libc::TMPFS_MAGIC))
        {
            return Err(Status::failed_precondition("SSH requires a volatile /run"));
        }
        let path = self.host_key_path.with_extension(sandbox);
        let key = load_or_create_host_key(&path)?;
        let identity = host_key_identity(&key)?;
        let pair = (Arc::new(key), identity);
        *guard = Some(BootKey {
            sandbox: sandbox.to_owned(),
            pair: pair.clone(),
        });
        Ok(pair)
    }

    pub(super) fn apply_config(&self, config: &SshAccessConfig) -> Result<(), Status> {
        let enabled = match SshAccessState::try_from(config.state) {
            Ok(SshAccessState::Disabled) => false,
            Ok(SshAccessState::Enabled) => true,
            Ok(SshAccessState::Unspecified) | Err(_) => {
                return Err(Status::invalid_argument(
                    "access.ssh.state must be disabled or enabled",
                ));
            }
        };

        // First, because what follows can fail.
        if enabled {
            self.apply_revocations(config)?;
        }

        // Only opening SSH needs keys. A guest that cannot create its own or
        // read the CA's must still be able to close SSH.
        let mut ca_keys = Vec::new();
        let ca_lines = if enabled {
            self.key_for(&config.sandbox_id)?;
            config.user_ca_public_key.as_str()
        } else {
            ""
        };
        for line in ca_lines.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let parsed = PublicKey::from_openssh(trimmed).map_err(|error| {
                Status::invalid_argument(format!("invalid trusted SSH User CA public key: {error}"))
            })?;
            ca_keys.push(parsed);
        }
        if enabled && ca_keys.is_empty() {
            return Err(Status::failed_precondition(
                "SSH requires a trusted user CA",
            ));
        }

        let mut policy = self.policy.write().unwrap_or_else(|e| e.into_inner());
        if !policy.expected_sandbox_id.is_empty() && policy.expected_sandbox_id != config.sandbox_id
        {
            policy.end_sessions();
        }
        let was_enabled = policy.enabled;
        policy.enabled = enabled;
        policy.allow_root = config.allow_root;
        policy.trusted_user_ca_keys = ca_keys;
        if !config.sandbox_id.is_empty() {
            policy.expected_sandbox_id = config.sandbox_id.clone();
        }
        if !enabled {
            policy.end_sessions();
            if was_enabled {
                tracing::info!(
                    audit = "ssh",
                    event = "ssh_disabled_teardown",
                    sandbox_id = %policy.expected_sandbox_id,
                    "SSH access disabled; active SSH sessions terminated"
                );
            }
        }
        Ok(())
    }

    /// Apply only what `config` takes away, for when a setting it came with
    /// could not be changed.
    pub(super) fn apply_revocations(&self, config: &SshAccessConfig) -> Result<(), Status> {
        if config.state != SshAccessState::Enabled as i32 {
            return self.apply_config(config);
        }
        if !config.allow_root {
            self.policy
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .revoke_root();
        }
        Ok(())
    }

    pub(super) fn is_enabled(&self) -> bool {
        self.policy
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .enabled
    }

    /// Fires when SSH is next disabled. Each session runs under a child of it.
    pub(super) fn revocation_token(&self) -> CancellationToken {
        self.policy
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .session_cancellation
            .clone()
    }

    pub(super) fn build_server_config(&self) -> Result<Arc<russh::server::Config>, Status> {
        let (host_key, _) = self.ensure_host_key()?;
        let config = russh::server::Config {
            server_id: russh::SshId::Standard(Cow::Borrowed("SSH-2.0-SPACE_spaced")),
            keys: vec![(*host_key).clone()],
            // Certificates are the only way in; offer nothing else.
            methods: MethodSet::from(&[MethodKind::PublicKey][..]),
            keepalive_interval: Some(SSH_KEEPALIVE_INTERVAL),
            keepalive_max: SSH_KEEPALIVE_MAX,
            inactivity_timeout: Some(SSH_INACTIVITY_TIMEOUT),
            auth_rejection_time: Duration::from_millis(500),
            auth_rejection_time_initial: Some(Duration::from_millis(0)),
            ..russh::server::Config::default()
        };
        Ok(Arc::new(config))
    }

    fn verify_user_certificate(
        &self,
        user: &str,
        uid: u32,
        certificate: &Certificate,
    ) -> Result<VerifiedCertificate, String> {
        let policy = self.policy.read().unwrap_or_else(|e| e.into_inner());
        if !policy.enabled {
            return Err("SSH access is disabled".to_string());
        }
        let root = uid == 0 || user == "root";
        if root && !policy.allow_root {
            return Err("root SSH login is disabled".to_string());
        }
        if certificate.cert_type() != CertType::User {
            return Err("certificate is not a user certificate".to_string());
        }
        // OpenSSH's rule: refuse a restriction that is not enforced here. SPACE
        // signs none.
        if !certificate.critical_options().is_empty() {
            return Err("certificate has critical options".to_string());
        }
        if policy.trusted_user_ca_keys.is_empty() {
            return Err("no trusted SSH User CA keys configured".to_string());
        }
        let ca_matches = policy
            .trusted_user_ca_keys
            .iter()
            .any(|ca| ca.key_data() == certificate.signature_key());
        if !ca_matches {
            return Err("certificate signing CA is not trusted".to_string());
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| "system clock precedes UNIX_EPOCH".to_string())?
            .as_secs();
        if now < certificate.valid_after() {
            return Err("certificate is not yet valid".to_string());
        }
        if now > certificate.valid_before() {
            return Err("certificate has expired".to_string());
        }
        if !certificate.valid_principals().iter().any(|p| p == user) {
            return Err(format!("certificate does not authorize principal '{user}'"));
        }
        if !policy.expected_sandbox_id.is_empty() {
            let expected_prefix = format!("space:{}:", policy.expected_sandbox_id);
            if !certificate.key_id().starts_with(&expected_prefix) {
                return Err(format!(
                    "certificate key_id does not match sandbox '{}'",
                    policy.expected_sandbox_id
                ));
            }
        }
        Ok(VerifiedCertificate {
            sandbox_id: policy.expected_sandbox_id.clone(),
            key_id: certificate.key_id().to_string(),
            revoked: if root {
                policy.root_cancellation.clone()
            } else {
                policy.session_cancellation.clone()
            },
        })
    }
}

struct VerifiedCertificate {
    sandbox_id: String,
    key_id: String,
    /// Fires when the policy stops allowing this login.
    revoked: CancellationToken,
}

fn load_or_create_host_key(path: &Path) -> Result<PrivateKey, Status> {
    let failed = |step: &str, error: &dyn std::fmt::Display| {
        let path = path.display();
        Status::internal(format!("failed to {step} SSH host key '{path}': {error}"))
    };
    if path.exists() {
        let pem = std::fs::read_to_string(path).map_err(|error| failed("read", &error))?;
        return PrivateKey::from_openssh(&pem).map_err(|error| failed("parse", &error));
    }

    let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)
        .map_err(|error| failed("generate", &error))?;
    let pem = key
        .to_openssh(LineEnding::LF)
        .map_err(|error| failed("encode", &error))?;
    let tmp_path = path.with_extension(format!("tmp.{}", Uuid::now_v7()));
    let install = || {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
            std::fs::set_permissions(parent, std::fs::Permissions::from_mode(HOST_KEY_DIR_MODE))?;
        }
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(HOST_KEY_FILE_MODE)
            .open(&tmp_path)?;
        file.write_all(pem.as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&tmp_path, path)
    };
    install().map_err(|error: std::io::Error| {
        let _ = std::fs::remove_file(&tmp_path);
        failed("install", &error)
    })?;
    Ok(key)
}

fn host_key_identity(key: &PrivateKey) -> Result<SshHostKeyIdentity, Status> {
    let public = key.public_key();
    let public_key_openssh = public.to_openssh().map_err(|error| {
        Status::internal(format!("failed to encode SSH host public key: {error}"))
    })?;
    let fingerprint_sha256 = public.fingerprint(HashAlg::Sha256).to_string();
    Ok(SshHostKeyIdentity {
        public_key_openssh,
        fingerprint_sha256,
    })
}

pub(super) fn validate_direct_tcpip_target(
    host: &str,
    port: u32,
) -> Result<(String, u16), &'static str> {
    let port_u16 = u16::try_from(port).map_err(|_| "port out of valid TCP range (0..=65535)")?;
    if port_u16 == 0 {
        return Err("port 0 is not allowed");
    }
    let normalized = host.trim();
    if normalized == "127.0.0.1" {
        Ok(("127.0.0.1".to_string(), port_u16))
    } else if normalized == "::1" {
        Ok(("::1".to_string(), port_u16))
    } else if normalized.eq_ignore_ascii_case("localhost") {
        Ok(("127.0.0.1".to_string(), port_u16))
    } else {
        Err("direct-tcpip forwarding is restricted to loopback targets")
    }
}

pub(super) fn is_allowed_env_var(name: &str, value: &str) -> bool {
    ALLOWED_CLIENT_ENV_VARS.contains(&name)
        && value.len() <= MAX_ENV_VALUE_LEN
        && !value.bytes().any(|b| b == 0)
}

/// A terminal dimension, or `None` for one to ignore: a client without a
/// terminal sends zero (RFC 4254 section 6.2).
fn terminal_cells(count: u32) -> Option<u16> {
    u16::try_from(count).ok().filter(|count| *count > 0)
}

/// The account name, if the account exists.
fn existing_guest_user(name: &str) -> Option<(GuestUserName, u32)> {
    let user = User::from_name(name).ok().flatten()?;
    Some((GuestUserName::parse(user.name).ok()?, user.uid.as_raw()))
}

struct PtySpec {
    term: String,
    cols: u16,
    rows: u16,
    xpixel: u16,
    ypixel: u16,
}

/// A session channel that has not started its one program yet.
#[derive(Default)]
struct PendingChannel {
    env: Vec<(String, String)>,
    pty: Option<PtySpec>,
}

enum ActiveChannel {
    Pty {
        stdin_tx: mpsc::Sender<Vec<u8>>,
        pty_master: Arc<OwnedFd>,
        cancel: CancellationToken,
    },
    Pipe {
        stdin_tx: mpsc::Sender<Vec<u8>>,
        cancel: CancellationToken,
    },
    DirectTcpip {
        stdin_tx: mpsc::Sender<Vec<u8>>,
        cancel: CancellationToken,
    },
}

impl ActiveChannel {
    fn cancel_token(&self) -> &CancellationToken {
        match self {
            ActiveChannel::Pty { cancel, .. }
            | ActiveChannel::Pipe { cancel, .. }
            | ActiveChannel::DirectTcpip { cancel, .. } => cancel,
        }
    }

    /// Close the program's input and output. Closing a terminal hangs it up,
    /// which ends a shell and its jobs unless they ignore `SIGHUP`.
    fn disconnect(self) {
        self.cancel_token().cancel();
    }
}

/// The channels whose program or forwarded connection is still running. The
/// task that serves a channel retires it: russh does not report a close that
/// this side sent first.
#[derive(Clone, Default)]
struct ActiveChannels(Arc<Mutex<HashMap<ChannelId, ActiveChannel>>>);

impl ActiveChannels {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<ChannelId, ActiveChannel>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Release what a finished channel holds.
    fn retire(&self, channel: ChannelId) {
        if let Some(finished) = self.lock().remove(&channel) {
            finished.disconnect();
        }
    }
}

pub(super) struct SshSessionHandler {
    runtime: Arc<SshRuntime>,
    session_id: String,
    sandbox_id: String,
    cert_key_id: String,
    user: Option<(GuestUserName, u32)>,
    /// Fires when SSH is disabled or no longer allows this user.
    revoked: CancellationToken,
    /// Fires with `revoked`, and when the client is gone.
    session_cancel: CancellationToken,
    pending_channels: HashMap<ChannelId, PendingChannel>,
    active_channels: ActiveChannels,
}

impl SshSessionHandler {
    pub(super) fn new(
        runtime: Arc<SshRuntime>,
        revoked: CancellationToken,
        session_cancel: CancellationToken,
    ) -> Self {
        Self {
            runtime,
            session_id: Uuid::now_v7().to_string(),
            sandbox_id: String::new(),
            cert_key_id: String::new(),
            user: None,
            revoked,
            session_cancel,
            pending_channels: HashMap::new(),
            active_channels: ActiveChannels::default(),
        }
    }

    /// Start the one program a session channel may run (RFC 4254 section 6.5).
    /// `event` names it in the audit log. Returns whether it started.
    async fn start_program(
        &mut self,
        channel: ChannelId,
        event: &'static str,
        program: AttachedProgram<'_>,
        handle: Handle,
    ) -> bool {
        let Some((user, uid)) = self.user.clone() else {
            return false;
        };
        let Some(pending) = self.pending_channels.remove(&channel) else {
            tracing::warn!(
                audit = "ssh",
                event = "ssh_channel_request_refused",
                sandbox_id = %self.sandbox_id,
                session_id = %self.session_id,
                requested = event,
                "SSH channel already started a program"
            );
            return false;
        };
        tracing::info!(
            audit = "ssh",
            event,
            sandbox_id = %self.sandbox_id,
            user = %user,
            session_id = %self.session_id,
            has_pty = pending.pty.is_some(),
            "starting SSH channel program"
        );
        let prepared = self
            .runtime
            .launcher
            .execution
            .attached_command(user, uid, program, &pending.env)
            .await
            .map_err(|status| status.message().to_string());
        // Access may have ended while the program was prepared.
        let prepared = match prepared {
            Ok(_) if self.revoked.is_cancelled() => Err("SSH access ended".to_string()),
            prepared => prepared,
        };
        // SFTP is a binary protocol, so a terminal requested for it is ignored.
        let is_worker = matches!(program, AttachedProgram::Worker { .. });
        let started = prepared.and_then(|command| match pending.pty {
            Some(pty_spec) if !is_worker => {
                self.spawn_pty_command(channel, command, pty_spec, handle)
            }
            _ => self.spawn_pipe_command(channel, command, handle),
        });
        if let Err(error) = &started {
            tracing::warn!(%error, requested = event, "failed to start SSH channel program");
        }
        started.is_ok()
    }

    fn spawn_pty_command(
        &mut self,
        channel_id: ChannelId,
        mut attached: AttachedCommand,
        pty_spec: PtySpec,
        handle: Handle,
    ) -> Result<(), String> {
        let cmd = attached.command_mut();
        cmd.env("TERM", &pty_spec.term);
        let winsize = libc::winsize {
            ws_row: pty_spec.rows,
            ws_col: pty_spec.cols,
            ws_xpixel: pty_spec.xpixel,
            ws_ypixel: pty_spec.ypixel,
        };
        let (master_fd, slave_fd) =
            open_pty_pair(&winsize).map_err(|err| format!("failed to open PTY pair: {err}"))?;
        let slave_raw = slave_fd.as_raw_fd();
        // Before the spawn, so a failure here leaves no program behind.
        let master_dup = master_fd
            .try_clone()
            .map_err(|err| format!("failed to clone PTY master fd: {err}"))?;
        let mut pty_io = PtyIo::new(master_dup)
            .map_err(|err| format!("failed to wrap PTY master in AsyncFd: {err}"))?;
        let pty_master = Arc::new(master_fd);

        let setup_pty = move || {
            // SAFETY: `slave_raw` is an open PTY slave fd owned by the parent
            // until after `spawn()` returns, and `configure_child_pty` calls
            // only async-signal-safe syscalls (`setsid`, `ioctl(TIOCSCTTY)`, `dup2`).
            unsafe { configure_child_pty(slave_raw) }
        };
        // SAFETY: `pre_exec` runs `setup_pty` between `fork` and `exec` in the
        // child process.
        unsafe {
            cmd.pre_exec(setup_pty);
        }

        let mut child = attached
            .spawn()
            .map_err(|err| format!("failed to spawn PTY command: {err}"))?;
        drop(slave_fd);

        let child_pid = child
            .id()
            .ok_or_else(|| "spawned PTY child exited before PID was read".to_string())?;
        let child_pgid = Pid::from_raw(child_pid as i32);

        let (stdin_tx, mut stdin_rx) = mpsc::channel::<Vec<u8>>(64);
        let cancel = self.session_cancel.child_token();

        self.active_channels.lock().insert(
            channel_id,
            ActiveChannel::Pty {
                stdin_tx,
                pty_master,
                cancel: cancel.clone(),
            },
        );
        let active_channels = self.active_channels.clone();
        let revoked = self.revoked.clone();

        let mut pty_reader = pty_io.clone();
        let read_handle = handle.clone();
        let read_cancel = cancel.clone();
        tokio::spawn(async move {
            let ended = read_cancel
                .run_until_cancelled(send_output(&mut pty_reader, &read_handle, channel_id, None))
                .await;
            if ended.is_none() {
                // The last open handle to the terminal: closing it hangs up.
                drop(pty_reader);
            }
            let exit_code = wait_unless_revoked(&mut child, child_pgid, &revoked).await;
            active_channels.retire(channel_id);
            let _ = read_handle.exit_status_request(channel_id, exit_code).await;
            let _ = read_handle.eof(channel_id).await;
            let _ = read_handle.close(channel_id).await;
        });

        let write_cancel = cancel.clone();
        tokio::spawn(async move {
            write_cancel
                .run_until_cancelled(write_input(&mut stdin_rx, &mut pty_io))
                .await;
        });
        Ok(())
    }

    fn spawn_pipe_command(
        &mut self,
        channel_id: ChannelId,
        mut attached: AttachedCommand,
        handle: Handle,
    ) -> Result<(), String> {
        let cmd = attached.command_mut();
        cmd.stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());

        // SAFETY: `pre_exec` runs between `fork` and `exec` in the child
        // process; `setsid(2)` is async-signal-safe and puts the child in its
        // own process group, which `wait_unless_revoked` signals.
        unsafe {
            cmd.pre_exec(|| {
                nix::unistd::setsid().map_err(std::io::Error::from)?;
                Ok(())
            });
        }

        let mut child = attached
            .spawn()
            .map_err(|err| format!("failed to spawn command: {err}"))?;
        let child_pid = child
            .id()
            .ok_or_else(|| "spawned child exited before PID was read".to_string())?;
        let child_pgid = Pid::from_raw(child_pid as i32);

        let mut child_stdin = child.stdin.take();
        let mut child_stdout = child.stdout.take();
        let mut child_stderr = child.stderr.take();

        let (stdin_tx, mut stdin_rx) = mpsc::channel::<Vec<u8>>(64);
        let cancel = self.session_cancel.child_token();

        self.active_channels.lock().insert(
            channel_id,
            ActiveChannel::Pipe {
                stdin_tx,
                cancel: cancel.clone(),
            },
        );
        let active_channels = self.active_channels.clone();
        let revoked = self.revoked.clone();

        let write_cancel = cancel.clone();
        tokio::spawn(async move {
            if let Some(mut stdin) = child_stdin.take() {
                write_cancel
                    .run_until_cancelled(write_input(&mut stdin_rx, &mut stdin))
                    .await;
            }
        });

        let io_cancel = cancel.clone();
        tokio::spawn(async move {
            io_cancel
                .run_until_cancelled(async {
                    tokio::join!(
                        async {
                            if let Some(out) = child_stdout.as_mut() {
                                send_output(out, &handle, channel_id, None).await;
                            }
                        },
                        async {
                            if let Some(err) = child_stderr.as_mut() {
                                send_output(err, &handle, channel_id, Some(STDERR_DATA)).await;
                            }
                        }
                    )
                })
                .await;
            drop((child_stdout, child_stderr));

            let exit_code = wait_unless_revoked(&mut child, child_pgid, &revoked).await;
            active_channels.retire(channel_id);
            let _ = handle.exit_status_request(channel_id, exit_code).await;
            let _ = handle.eof(channel_id).await;
            let _ = handle.close(channel_id).await;
        });
        Ok(())
    }
}

impl Drop for SshSessionHandler {
    fn drop(&mut self) {
        for (_, channel) in self.active_channels.lock().drain() {
            channel.disconnect();
        }
        if let Some((user, _)) = &self.user {
            tracing::info!(
                audit = "ssh",
                event = "ssh_session_close",
                sandbox_id = %self.sandbox_id,
                user = %user,
                session_id = %self.session_id,
                cert_key_id = %self.cert_key_id,
                "SSH session closed"
            );
        }
    }
}

impl russh::server::Handler for SshSessionHandler {
    type Error = russh::Error;

    async fn auth_none(&mut self, user: &str) -> Result<Auth, Self::Error> {
        tracing::warn!(
            audit = "ssh",
            event = "ssh_auth_rejected",
            user,
            session_id = %self.session_id,
            reason = "none auth disabled",
            "rejected SSH auth attempt"
        );
        Ok(Auth::reject())
    }

    async fn auth_password(&mut self, user: &str, _password: &str) -> Result<Auth, Self::Error> {
        tracing::warn!(
            audit = "ssh",
            event = "ssh_auth_rejected",
            user,
            session_id = %self.session_id,
            reason = "password auth disabled",
            "rejected SSH auth attempt"
        );
        Ok(Auth::reject())
    }

    async fn auth_publickey(
        &mut self,
        user: &str,
        _public_key: VerifiedPublicKey<'_>,
    ) -> Result<Auth, Self::Error> {
        tracing::warn!(
            audit = "ssh",
            event = "ssh_auth_rejected",
            user,
            session_id = %self.session_id,
            reason = "raw publickey auth disabled; OpenSSH user certificate required",
            "rejected SSH auth attempt"
        );
        Ok(Auth::reject())
    }

    async fn auth_openssh_certificate(
        &mut self,
        user: &str,
        certificate: &Certificate,
    ) -> Result<Auth, Self::Error> {
        let Some(resolved_user) = existing_guest_user(user) else {
            return Ok(Auth::reject());
        };
        let verified =
            match self
                .runtime
                .verify_user_certificate(user, resolved_user.1, certificate)
            {
                Ok(v) => v,
                Err(reason) => {
                    tracing::warn!(
                        audit = "ssh",
                        event = "ssh_auth_rejected",
                        user,
                        session_id = %self.session_id,
                        reason = %reason,
                        "rejected SSH user certificate"
                    );
                    return Ok(Auth::reject());
                }
            };

        self.sandbox_id = verified.sandbox_id;
        self.cert_key_id = verified.key_id;
        self.user = Some(resolved_user);
        self.revoked = verified.revoked.clone();
        let session_cancel = self.session_cancel.clone();
        tokio::spawn(async move {
            let revoked = verified.revoked.cancelled();
            if session_cancel.run_until_cancelled(revoked).await.is_some() {
                session_cancel.cancel();
            }
        });

        tracing::info!(
            audit = "ssh",
            event = "ssh_session_open",
            sandbox_id = %self.sandbox_id,
            user,
            session_id = %self.session_id,
            cert_key_id = %self.cert_key_id,
            "authenticated SSH session via OpenSSH user certificate"
        );
        Ok(Auth::Accept)
    }

    async fn channel_open_session(
        &mut self,
        channel: Channel<Msg>,
        reply: ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.pending_channels
            .insert(channel.id(), PendingChannel::default());
        reply.accept().await;
        Ok(())
    }

    async fn channel_open_direct_tcpip(
        &mut self,
        channel: Channel<Msg>,
        host_to_connect: &str,
        port_to_connect: u32,
        originator_address: &str,
        originator_port: u32,
        reply: ChannelOpenHandle,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        let (target_host, target_port) =
            match validate_direct_tcpip_target(host_to_connect, port_to_connect) {
                Ok(target) => target,
                Err(reason) => {
                    tracing::warn!(
                        audit = "ssh",
                        event = "ssh_direct_tcpip_refused",
                        sandbox_id = %self.sandbox_id,
                        session_id = %self.session_id,
                        host = host_to_connect,
                        port = port_to_connect,
                        originator_address,
                        originator_port,
                        reason,
                        "refused SSH direct-tcpip port forward"
                    );
                    reply
                        .reject(ChannelOpenFailure::AdministrativelyProhibited)
                        .await;
                    return Ok(());
                }
            };

        let connect = tokio::net::TcpStream::connect((target_host.as_str(), target_port));
        let stream = match self.session_cancel.run_until_cancelled(connect).await {
            None => return Ok(()),
            Some(Ok(s)) => s,
            Some(Err(error)) => {
                tracing::warn!(
                    audit = "ssh",
                    event = "ssh_direct_tcpip_connect_failed",
                    sandbox_id = %self.sandbox_id,
                    session_id = %self.session_id,
                    host = %target_host,
                    port = target_port,
                    %error,
                    "failed to connect loopback direct-tcpip target"
                );
                reply.reject(ChannelOpenFailure::ConnectFailed).await;
                return Ok(());
            }
        };

        let channel_id = channel.id();
        let handle = session.handle();
        let (mut tcp_read, mut tcp_write) = stream.into_split();
        let (stdin_tx, mut stdin_rx) = mpsc::channel::<Vec<u8>>(64);
        let cancel = self.session_cancel.child_token();

        self.active_channels.lock().insert(
            channel_id,
            ActiveChannel::DirectTcpip {
                stdin_tx,
                cancel: cancel.clone(),
            },
        );
        let active_channels = self.active_channels.clone();

        let io_cancel = cancel.clone();
        tokio::spawn(async move {
            // Each direction ends on its own; the channel closes after both.
            io_cancel
                .run_until_cancelled(async {
                    tokio::join!(
                        async {
                            send_output(&mut tcp_read, &handle, channel_id, None).await;
                            let _ = handle.eof(channel_id).await;
                        },
                        async {
                            write_input(&mut stdin_rx, &mut tcp_write).await;
                            let _ = tcp_write.shutdown().await;
                        }
                    )
                })
                .await;
            active_channels.retire(channel_id);
            let _ = handle.close(channel_id).await;
        });

        reply.accept().await;
        Ok(())
    }

    async fn env_request(
        &mut self,
        channel: ChannelId,
        variable_name: &str,
        variable_value: &str,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        if !is_allowed_env_var(variable_name, variable_value) {
            tracing::warn!(
                audit = "ssh",
                event = "ssh_env_rejected",
                sandbox_id = %self.sandbox_id,
                session_id = %self.session_id,
                variable_name,
                "rejected disallowed SSH env_request variable"
            );
            session.channel_failure(channel)?;
            return Ok(());
        }
        let Some(pending) = self.pending_channels.get_mut(&channel) else {
            session.channel_failure(channel)?;
            return Ok(());
        };
        // Allowlisted names only, so this stays small.
        pending.env.retain(|(name, _)| name != variable_name);
        pending
            .env
            .push((variable_name.to_string(), variable_value.to_string()));
        session.channel_success(channel)?;
        Ok(())
    }

    async fn pty_request(
        &mut self,
        channel: ChannelId,
        term: &str,
        col_width: u32,
        row_height: u32,
        pix_width: u32,
        pix_height: u32,
        _modes: &[(Pty, u32)],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        let term = if term.is_empty() || term.len() > MAX_ENV_VALUE_LEN || term.contains('\0') {
            "xterm-256color".to_string()
        } else {
            term.to_string()
        };
        let Some(pending) = self.pending_channels.get_mut(&channel) else {
            session.channel_failure(channel)?;
            return Ok(());
        };
        pending.pty = Some(PtySpec {
            term,
            cols: terminal_cells(col_width).unwrap_or(80),
            rows: terminal_cells(row_height).unwrap_or(24),
            xpixel: u16::try_from(pix_width).unwrap_or(0),
            ypixel: u16::try_from(pix_height).unwrap_or(0),
        });
        session.channel_success(channel)?;
        Ok(())
    }

    async fn window_change_request(
        &mut self,
        channel: ChannelId,
        col_width: u32,
        row_height: u32,
        pix_width: u32,
        pix_height: u32,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        if let Some(ActiveChannel::Pty { pty_master, .. }) =
            self.active_channels.lock().get(&channel)
            && let (Some(ws_row), Some(ws_col)) =
                (terminal_cells(row_height), terminal_cells(col_width))
        {
            let winsize = libc::winsize {
                ws_row,
                ws_col,
                ws_xpixel: u16::try_from(pix_width).unwrap_or(0),
                ws_ypixel: u16::try_from(pix_height).unwrap_or(0),
            };
            let _ = set_winsize(pty_master.as_ref(), &winsize);
        }
        Ok(())
    }

    async fn shell_request(
        &mut self,
        channel: ChannelId,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        let started = self
            .start_program(
                channel,
                "ssh_channel_shell",
                AttachedProgram::LoginShell,
                session.handle(),
            )
            .await;
        reply_started(session, channel, started)
    }

    async fn exec_request(
        &mut self,
        channel: ChannelId,
        data: &[u8],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        let Ok(line) = std::str::from_utf8(data) else {
            session.channel_failure(channel)?;
            return Ok(());
        };
        let started = self
            .start_program(
                channel,
                "ssh_channel_exec",
                AttachedProgram::ShellCommand(line),
                session.handle(),
            )
            .await;
        reply_started(session, channel, started)
    }

    async fn subsystem_request(
        &mut self,
        channel: ChannelId,
        name: &str,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        let runtime = Arc::clone(&self.runtime);
        let (Some(executable), "sftp") = (runtime.launcher.sftp_worker.as_ref(), name) else {
            tracing::warn!(
                audit = "ssh",
                event = "ssh_subsystem_refused",
                sandbox_id = %self.sandbox_id,
                session_id = %self.session_id,
                subsystem = name,
                "refused unsupported SSH subsystem"
            );
            session.channel_failure(channel)?;
            return Ok(());
        };
        let started = self
            .start_program(
                channel,
                "ssh_channel_sftp",
                AttachedProgram::Worker {
                    executable,
                    mode_env: SFTP_WORKER_MODE_ENV,
                },
                session.handle(),
            )
            .await;
        reply_started(session, channel, started)
    }

    async fn data(
        &mut self,
        channel: ChannelId,
        data: &[u8],
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        let tx = match self.active_channels.lock().get(&channel) {
            Some(ActiveChannel::Pty { stdin_tx, .. })
            | Some(ActiveChannel::Pipe { stdin_tx, .. })
            | Some(ActiveChannel::DirectTcpip { stdin_tx, .. }) => Some(stdin_tx.clone()),
            None => None,
        };
        if let Some(tx) = tx {
            // Runs on the session's own task, so nothing else on this connection
            // moves while a program leaves its input unread. russh refills the
            // channel window on arrival, which leaves waiting here as the only
            // bound (https://github.com/Eugeny/russh/issues/829). Cancelling the
            // session drops the receiver, which ends the wait.
            let _ = tx.send(data.to_vec()).await;
        }
        Ok(())
    }

    async fn channel_eof(
        &mut self,
        channel: ChannelId,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        if let Some(
            ActiveChannel::Pipe { stdin_tx, .. } | ActiveChannel::DirectTcpip { stdin_tx, .. },
        ) = self.active_channels.lock().get_mut(&channel)
        {
            // Replace with a closed sender: the writer task drains what is
            // queued, then closes the command's stdin or the TCP write half.
            let (closed_tx, _rx) = mpsc::channel(1);
            *stdin_tx = closed_tx;
        }
        Ok(())
    }

    async fn channel_close(
        &mut self,
        channel: ChannelId,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.pending_channels.remove(&channel);
        let active = self.active_channels.lock().remove(&channel);
        if let Some(active) = active {
            active.disconnect();
        }
        Ok(())
    }
}

/// The program's exit code. When SSH is disabled, first kills everything in its
/// process group. That comes before reaping the program, which keeps the group's
/// ID from being reused.
async fn wait_unless_revoked(child: &mut Child, pgid: Pid, revoked: &CancellationToken) -> u32 {
    let exited = tokio::select! {
        biased;
        () = revoked.cancelled() => {
            let _ = nix::sys::signal::killpg(pgid, nix::sys::signal::Signal::SIGKILL);
            child.wait().await
        }
        exited = child.wait() => exited,
    };
    exited
        .ok()
        .and_then(|status| status.code())
        .and_then(|code| u32::try_from(code).ok())
        .unwrap_or(1)
}

/// Copy `source` to the client until it ends or the session does. `extended`
/// selects an extended data stream.
async fn send_output(
    source: &mut (impl tokio::io::AsyncRead + Unpin),
    handle: &Handle,
    channel: ChannelId,
    extended: Option<u32>,
) {
    let mut buf = [0u8; 8192];
    while let Ok(n @ 1..) = source.read(&mut buf).await {
        let Some(chunk) = buf.get(..n).map(<[u8]>::to_vec) else {
            return;
        };
        let sent = match extended {
            Some(stream) => handle.extended_data(channel, stream, chunk).await.is_ok(),
            None => handle.data(channel, chunk).await.is_ok(),
        };
        if !sent {
            return;
        }
    }
}

/// Write queued client input to `sink` until the client ends it.
async fn write_input(
    input: &mut mpsc::Receiver<Vec<u8>>,
    sink: &mut (impl tokio::io::AsyncWrite + Unpin),
) {
    while let Some(bytes) = input.recv().await {
        if sink.write_all(&bytes).await.is_err() {
            return;
        }
    }
}

fn reply_started(
    session: &mut Session,
    channel: ChannelId,
    started: bool,
) -> Result<(), russh::Error> {
    if started {
        session.channel_success(channel)
    } else {
        session.channel_failure(channel)
    }
}

/// Serve one SSH connection until it ends or `cancel` fires. Waits at most
/// [`SSH_TEARDOWN_TIMEOUT`] for a cancelled session to end.
async fn serve_session<S>(
    config: Arc<russh::server::Config>,
    stream: S,
    handler: SshSessionHandler,
    cancel: CancellationToken,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    // `run_stream` returns once the session task has started, not when it ends.
    let started = tokio::select! {
        started = russh::server::run_stream(config, stream, handler) => started,
        () = cancel.cancelled() => return,
    };
    let mut session = match started {
        Ok(session) => session,
        Err(error) => {
            tracing::debug!(%error, "SSH session did not start");
            return;
        }
    };
    tokio::select! {
        result = &mut session => {
            if let Err(error) = result {
                tracing::debug!(%error, "SSH session ended");
            }
            return;
        }
        () = cancel.cancelled() => {}
    }
    let handle = session.handle();
    let ended = tokio::time::timeout(SSH_TEARDOWN_TIMEOUT, async {
        let _ = handle
            .disconnect(
                russh::Disconnect::ByApplication,
                "SSH access ended".to_string(),
                String::new(),
            )
            .await;
        let _ = session.await;
    })
    .await;
    tracing::info!(
        audit = "ssh",
        event = "ssh_session_cancelled",
        ended = ended.is_ok(),
        "SSH session cancelled"
    );
}

pub(super) async fn handle_ssh_relay(
    admission: TaskTrackerToken,
    runtime: Arc<SshRuntime>,
    service_shutdown: CancellationToken,
    request: Request<Streaming<SshRelayFrame>>,
) -> Result<Response<ReceiverStream<Result<SshRelayFrame, Status>>>, Status> {
    if !runtime.is_enabled() {
        return Err(Status::failed_precondition("SSH access is disabled"));
    }
    let server_config = runtime.build_server_config()?;
    let revoked = runtime.revocation_token();
    let session_cancel = revoked.child_token();
    let mut inbound = request.into_inner();

    let (bridge_io, ssh_io) = tokio::io::duplex(SSH_DUPLEX_BUFFER_BYTES);
    let (mut bridge_read, mut bridge_write) = tokio::io::split(bridge_io);
    let (outbound_tx, outbound_rx) =
        mpsc::channel::<Result<SshRelayFrame, Status>>(SSH_RELAY_CHANNEL_CAPACITY);

    let handler = SshSessionHandler::new(Arc::clone(&runtime), revoked, session_cancel.clone());

    let ssh_cancel = session_cancel.clone();
    let ssh_shutdown = service_shutdown.clone();
    tokio::spawn(async move {
        let _admission = admission;
        let stop = ssh_cancel.clone();
        tokio::select! {
            () = serve_session(server_config, ssh_io, handler, ssh_cancel) => {}
            () = async { ssh_shutdown.cancelled().await; stop.cancel(); std::future::pending::<()>().await } => {}
        }
    });

    // Either direction ending means the client is gone. The session normally
    // ends by itself then; cancelling it covers one that is waiting on a program
    // that does not read its input.
    let client_gone = |cancel: CancellationToken| async move {
        tokio::time::sleep(SSH_TEARDOWN_TIMEOUT).await;
        cancel.cancel();
    };

    let in_cancel = session_cancel.clone();
    let in_gone = client_gone(session_cancel.clone());
    tokio::spawn(async move {
        in_cancel
            .run_until_cancelled(async {
                while let Ok(Some(chunk)) = inbound.message().await {
                    if !chunk.data.is_empty() && bridge_write.write_all(&chunk.data).await.is_err()
                    {
                        break;
                    }
                }
                let _ = bridge_write.shutdown().await;
                in_gone.await;
            })
            .await;
    });

    let out_gone = client_gone(session_cancel.clone());
    tokio::spawn(async move {
        session_cancel
            .run_until_cancelled(async {
                let forward = async {
                    let mut buf = vec![0u8; SSH_RELAY_CHUNK_BYTES];
                    while let Ok(n @ 1..) = bridge_read.read(&mut buf).await {
                        let Some(data) = buf.get(..n).map(<[u8]>::to_vec) else {
                            break;
                        };
                        if outbound_tx.send(Ok(SshRelayFrame { data })).await.is_err() {
                            break;
                        }
                    }
                };
                tokio::select! {
                    () = forward => {}
                    () = outbound_tx.closed() => {}
                }
                // Ends the response now; the wait below is only for the session.
                drop(outbound_tx);
                out_gone.await;
            })
            .await;
    });

    Ok(Response::new(ReceiverStream::new(outbound_rx)))
}

#[cfg(test)]
mod tests;
