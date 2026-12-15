//! Fence local exec dispatch against idle retirement. The controller holds a
//! shared lock from before activation through the start/stream handoff. The
//! worker must hold the exclusive side AND have no execution obligations.
//! The OS releases a crashed controller's locks; retained records live in the worker.
use std::{fs::File, path::Path};
use tokio::fs::OpenOptions;
use tonic::Status;

async fn gate(lock: &Path) -> std::io::Result<File> {
    Ok(OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(lock.with_extension("dispatch"))
        .await?
        .into_std()
        .await)
}

pub(crate) async fn dispatch(lock: &Path) -> Result<File, Status> {
    let file = gate(lock).await.map_err(crate::manager::io_error)?;
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            match file.try_lock_shared() {
                Ok(()) => return Ok(file),
                Err(std::fs::TryLockError::WouldBlock) => {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await
                }
                Err(std::fs::TryLockError::Error(e)) => return Err(crate::manager::io_error(e)),
            }
        }
    })
    .await
    .map_err(|_| Status::unavailable("idle retirement still owns dispatch gate"))?
}

#[cfg(target_os = "macos")]
pub(crate) async fn retire_when_idle(
    execution: &pplx_space_spaced_guest_execution::ExecutionService,
    lock: &Path,
    socket: &Path,
    shutdown: &tokio_util::sync::CancellationToken,
) {
    loop {
        // No timer or probe on explicit-start sandboxes. A fresh worker gets
        // time for its initiating request even if the controller disappears.
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        let gate = match gate(lock).await {
            Ok(file) => file,
            Err(e) => {
                tracing::warn!(%e,"idle gate unavailable; keeping worker");
                continue;
            }
        };
        if gate.try_lock().is_err() {
            continue;
        }
        let Some(_hold) = execution.hold_idle_process_endpoint() else {
            continue;
        };
        // An exec arriving after this point must wait for this generation's
        // exit before launching another. Never discard a command on ambiguity.
        if let Err(e) = tokio::fs::write(socket.with_extension("idle"), b"idle\n").await {
            tracing::warn!(%e,"could not fence idle generation; keeping worker");
            continue;
        }
        execution.cancel();
        shutdown.cancel();
        return;
    }
}
