use pplx_space_execution_spec::RuntimeKind;
use pplx_space_node_runtime_core::{cgroup_paths, control::guest_socket_path};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_spaced_client::vsock::firecracker_vsock_handshake;
use std::io;
use std::path::Path;
use std::time::Duration;
use tokio::io::{AsyncWriteExt, copy, stdin, stdout};
use tokio::net::UnixStream;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Relay stdin and stdout to `port` on the guest's vsock until the guest closes.
pub(crate) async fn relay(sandbox_id: SandboxId, port: u32) -> io::Result<()> {
    let stream = tokio::time::timeout(CONNECT_TIMEOUT, connect(sandbox_id, port)).await??;
    let (mut from_guest, mut to_guest) = stream.into_split();
    let upload = async {
        copy(&mut stdin(), &mut to_guest).await?;
        to_guest.shutdown().await?;
        // The guest may still be answering.
        std::future::pending::<io::Result<()>>().await
    };
    let download = async {
        let mut output = stdout();
        copy(&mut from_guest, &mut output).await?;
        output.flush().await
    };
    tokio::select! {
        result = upload => result,
        result = download => result,
    }
}

async fn connect(sandbox_id: SandboxId, port: u32) -> io::Result<UnixStream> {
    // The socket's place depends on the VMM, which only sandbox-manager records.
    for runtime in [RuntimeKind::Firecracker, RuntimeKind::CloudHypervisor] {
        let path = guest_socket_path(runtime, &sandbox_id.to_string()).map_err(io::Error::other)?;
        match UnixStream::connect(&path).await {
            Ok(mut stream) => {
                require_vmm(&stream, sandbox_id)?;
                firecracker_vsock_handshake(&mut stream, port).await?;
                return Ok(stream);
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        "no running VM for this sandbox on this node",
    ))
}

/// The sandbox's other host processes share the VMM's UID, so they can replace
/// its socket. They cannot leave their own cgroup.
fn require_vmm(stream: &UnixStream, sandbox_id: SandboxId) -> io::Result<()> {
    let pid = stream.peer_cred()?.pid().unwrap_or_default();
    let cgroup = std::fs::read_to_string(format!("/proc/{pid}/cgroup"))
        .map_err(|error| io::Error::other(format!("read the cgroup of peer {pid}: {error}")))?;
    if in_vm_cgroup(&cgroup, sandbox_id) {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("process {pid} on the VM's socket is not this sandbox's VMM"),
    ))
}

/// `cgroup` is a `/proc/<pid>/cgroup`, whose path starts at the reader's own
/// cgroup namespace.
fn in_vm_cgroup(cgroup: &str, sandbox_id: SandboxId) -> bool {
    let vm = cgroup_paths::jailer_cgroup_path(&sandbox_id.to_string());
    let vm = vm.strip_prefix("/sys/fs/cgroup").unwrap_or(&vm);
    cgroup
        .lines()
        .filter_map(|line| line.strip_prefix("0::"))
        .any(|path| Path::new(path).ends_with(vm))
}

#[cfg(test)]
mod tests;
