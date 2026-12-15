//! macOS local VM worker. The host never mounts the guest disk or runs its commands.
use crate::worker::WorkerError;
use std::{io, path::Path, process::Stdio, time::Duration};
use tokio::process::Command;
#[cfg(target_os = "macos")]
mod network;
#[cfg(target_os = "macos")]
mod operator;

pub(super) const RUNTIME: &str = "libkrun";
pub(super) const TEMPLATE: &str = "linux:local";
pub(super) const ROOT_DISK: &str = "rootfs.ext4";
pub(super) const SSH_AUTH: &str = "ssh";

/// The launchd job (not the API controller) owns the guest shutdown pipe.
/// This also works with bundles built before independent jobs were introduced.
pub(super) async fn run_job(
    bundle: &Path,
    workspace: &Path,
    socket: &Path,
    lock: &Path,
    policy_store: Option<&Path>,
    report: &tokio::sync::watch::Sender<crate::health::Gateway>,
    shutdown: &tokio_util::sync::CancellationToken,
) -> Result<(), WorkerError> {
    let mut launch = launcher(bundle)?;
    launch
        .arg(workspace.join(ROOT_DISK))
        .arg(socket)
        .arg(lock)
        .arg(bundle.join(ROOT_DISK))
        .arg("start");
    let auth = workspace.join(SSH_AUTH);
    let new_bundle = bundle.join("guest-ssh-tcp-v1").is_file();
    let ssh = auth.is_dir() && new_bundle;
    if ssh {
        tokio::fs::symlink(&auth, socket.with_extension("auth")).await?;
        launch.env("SPACE_LOCAL_SSH_SEED", auth.join("seed"));
    }
    #[cfg(target_os = "macos")]
    let operator = operator::Endpoints::prepare(&mut launch, socket, ssh, new_bundle)?;
    let backend = async {
        if let Some(db) = policy_store {
            #[cfg(target_os = "macos")]
            {
                use pplx_space_local_store::policy::WorkerPolicy;
                let id = workspace
                    .file_name()
                    .and_then(|s| s.to_str())
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| io::Error::other("invalid sandbox workspace"))?;
                let generation = pplx_space_public_api::OperationId::from_uuid(
                    crate::grace::generation(socket)?,
                );
                let feed = WorkerPolicy::open(db, id, generation)
                    .await
                    .map_err(io::Error::other)?;
                return network::run(launch, bundle, workspace, feed, report, shutdown).await;
            }
            #[cfg(not(target_os = "macos"))]
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("libkrun networking requires macOS: {}", db.display()),
            )
            .into());
        }
        #[cfg(not(target_os = "macos"))]
        let _ = report;
        run_vm(launch, shutdown).await
    };
    #[cfg(target_os = "macos")]
    {
        operator.while_running(backend).await
    }
    #[cfg(not(target_os = "macos"))]
    {
        backend.await
    }
}

async fn run_vm(
    mut launch: Command,
    shutdown: &tokio_util::sync::CancellationToken,
) -> Result<(), WorkerError> {
    if shutdown.is_cancelled() {
        return Ok(());
    }
    let mut child = launch.stdin(Stdio::piped()).spawn()?;
    drop(launch);
    let lifetime = child.stdin.take();
    let status = tokio::select! {
        status = child.wait() => status?,
        () = shutdown.cancelled() => {
            drop(lifetime);
            match tokio::time::timeout(Duration::from_secs(15), child.wait()).await {
                Ok(status)=>status?,
                Err(_)=>{
                    tokio::time::timeout(Duration::from_secs(2), child.kill()).await
                        .map_err(|_|io::Error::other("VM could not be reaped"))??;
                    return Err(tonic::Status::deadline_exceeded("VM did not confirm shutdown").into());
                }
            }
        }
    };
    if !status.success() {
        return Err(
            tonic::Status::failed_precondition(format!("VM helper exited: {status}")).into(),
        );
    }
    Ok(())
}

#[cfg(target_os = "macos")]
pub(super) async fn prepare_disk(bundle: &Path, workspace: &Path) -> io::Result<()> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let src = CString::new(bundle.join(ROOT_DISK).as_os_str().as_bytes())?;
    let dst = workspace.join(ROOT_DISK);
    let ssh = bundle.join("guest-ssh-tcp-v1").is_file();
    let workspace = workspace.to_path_buf();
    tokio::task::spawn_blocking(move || {
        // clonefile is atomic and never overwrites an existing destination.
        let dest = CString::new(dst.as_os_str().as_bytes())?;
        const CLONE_NOFOLLOW: u32 = 0x0001; // Darwin <sys/clonefile.h>
        // SAFETY: both C strings outlive the call.
        if unsafe { libc::clonefile(src.as_ptr(), dest.as_ptr(), CLONE_NOFOLLOW) } == 0 {
            // Provision only on a successful NEW clone. Upgrading a helper
            // must not advertise SSH for a disk created from an older image.
            if ssh && let Err(error) = provision_ssh(&workspace) {
                std::fs::remove_file(&dst)?;
                return Err(error);
            }
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::AlreadyExists
            && std::fs::symlink_metadata(&dst)?.is_file()
        {
            return Ok(());
        }
        Err(error)
    })
    .await
    .map_err(io::Error::other)?
}
#[cfg(not(target_os = "macos"))]
pub(super) async fn prepare_disk(_: &Path, _: &Path) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "libkrun requires macOS",
    ))
}

#[cfg(target_os = "macos")]
fn provision_ssh(workspace: &Path) -> io::Result<()> {
    use std::{fs, io::Write, os::unix::fs::OpenOptionsExt};
    let staging = tempfile::tempdir_in(workspace)?;
    let dir = staging.path();
    for name in ["identity", "host"] {
        let status = std::process::Command::new("/usr/bin/ssh-keygen")
            .args(["-q", "-t", "ed25519", "-N", "", "-C", "", "-f"])
            .arg(dir.join(name))
            .stdin(Stdio::null())
            .status()?;
        if !status.success() {
            return Err(io::Error::other("could not provision sandbox SSH keys"));
        }
    }
    fs::write(
        dir.join("known_hosts"),
        format!("space-local {}", fs::read_to_string(dir.join("host.pub"))?),
    )?;
    let mut seed = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(dir.join("seed"))?;
    let login = fs::read_to_string(dir.join("identity.pub"))?;
    writeln!(seed, "{}", login.trim_end())?;
    seed.write_all(&fs::read(dir.join("host"))?)?;
    if seed.metadata()?.len() > 4096 {
        return Err(io::Error::other("SSH seed exceeds one block"));
    }
    seed.set_len(4096)?;
    fs::remove_file(dir.join("host"))?;
    fs::remove_file(dir.join("host.pub"))?;
    fs::remove_file(dir.join("identity.pub"))?;
    fs::rename(dir, workspace.join(SSH_AUTH))
}

/// Remove only endpoints and the credential alias for a reaped generation.
pub(super) async fn unlink_sockets(socket: &Path) -> io::Result<()> {
    for path in [
        socket.to_owned(),
        socket.with_extension("off"),
        socket.with_extension("host"),
        socket.with_extension("ssh"),
        socket.with_extension("auth"),
    ] {
        match tokio::fs::remove_file(path).await {
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            result => result?,
        }
    }
    Ok(())
}

pub(super) fn launcher(bundle: &Path) -> Result<Command, WorkerError> {
    if !cfg!(all(target_os = "macos", target_arch = "aarch64")) || !bundle.is_absolute() {
        return Err(tonic::Status::failed_precondition(
            "libkrun requires macOS/arm64 and an absolute runtime bundle path",
        )
        .into());
    }
    let mut command = Command::new(bundle.join("space-libkrun-vm"));
    command
        .env_clear()
        .env("DYLD_LIBRARY_PATH", bundle)
        .kill_on_drop(true);
    Ok(command)
}

pub(super) async fn probe(bundle: &Path) -> Result<(), WorkerError> {
    for name in [ROOT_DISK, "libkrunfw.5.dylib"] {
        if !tokio::fs::metadata(bundle.join(name)).await?.is_file() {
            return Err(tonic::Status::failed_precondition(format!(
                "missing libkrun artifact: {name}"
            ))
            .into());
        }
    }
    let status = tokio::time::timeout(
        Duration::from_secs(5),
        launcher(bundle)?
            .arg("--probe")
            .stdin(Stdio::null())
            .status(),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "libkrun probe timed out"))??;
    if !status.success() {
        return Err(tonic::Status::failed_precondition(
            "libkrun helper could not initialize hardware virtualization",
        )
        .into());
    }
    Ok(())
}
