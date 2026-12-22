//! Unix domain socket gRPC server for [`SpaceComputeDriver`].
//!
//! The configured socket path is owned through an exclusive advisory lock on
//! the sibling file `<socket>.lock`, held for as long as the driver serves. A
//! second driver configured with the same path fails to start instead of
//! unlinking the first driver's live socket. The lock file stays in place on
//! shutdown: unlinking it would let a starting driver lock a fresh inode while
//! a third still waits on the old one, so two drivers could both believe they
//! own the path.
//!
//! The lock coordinates drivers that take it. For anything else at the path
//! the driver fails closed where it can: it never replaces a non-socket entry,
//! reclaims a socket only when a connection attempt is refused, and removes on
//! shutdown only the socket it bound. Those checks and the removal are separate
//! system calls, so the socket's directory must be writable only by the
//! operator account that runs the driver.

use std::ffi::OsString;
use std::fs::{File, Metadata, OpenOptions, TryLockError};
use std::io::ErrorKind;
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pplx_space_openshell_protocol::openshell::compute::v1::compute_driver_server::ComputeDriverServer;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;

use crate::config::{ConfigError, DriverConfig};
use crate::service::SpaceComputeDriver;
use crate::space_api::SpaceApi;

#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    #[error("invalid SPACE OpenShell driver configuration")]
    Config(#[from] ConfigError),
    #[error("Unix socket {path} is already served by another driver")]
    SocketInUse { path: PathBuf },
    #[error("refusing to replace {path}: it exists and is not a Unix socket")]
    PathIsNotSocket { path: PathBuf },
    #[error("failed to lock Unix socket ownership file {path}")]
    Lock {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("failed to prepare Unix socket at {path}")]
    Prepare {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("failed to bind Unix socket at {path}")]
    Bind {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("Unix socket ownership task did not complete")]
    OwnershipTask(#[source] tokio::task::JoinError),
    #[error("OpenShell ComputeDriver gRPC server failed")]
    Transport(#[from] tonic::transport::Error),
}

/// Binds the configured Unix domain socket and serves `ComputeDriver` until
/// `shutdown_token` is cancelled. Sandboxes run through `space_api`.
pub async fn serve(
    config: DriverConfig,
    space_api: Arc<dyn SpaceApi>,
    shutdown_token: CancellationToken,
) -> Result<(), ServeError> {
    config.validate()?;

    let socket_path = config.socket_path.clone();
    // Locking, probing and binding are blocking filesystem and socket calls.
    let (ownership, listener) = {
        let socket_path = socket_path.clone();
        tokio::task::spawn_blocking(move || SocketOwnership::claim(socket_path))
            .await
            .map_err(ServeError::OwnershipTask)??
    };
    let listener = UnixListener::from_std(listener).map_err(|source| ServeError::Bind {
        path: socket_path.clone(),
        source,
    })?;
    let incoming = UnixListenerStream::new(listener);

    tracing::info!(
        socket = %socket_path.display(),
        space_api_endpoint = %config.space_api_endpoint.origin_for_log(),
        network_policy = %serde_json::to_string(&config.network_policy).unwrap_or_default(),
        "listening for OpenShell Gateway ComputeDriver requests"
    );

    let service = SpaceComputeDriver::new(config, space_api, shutdown_token.clone());
    // Learn which sandboxes exist without making the Gateway wait: the socket
    // already accepts connections, so the read runs beside the server, and
    // shutdown ends it. A request that needs the answer first reads SPACE
    // itself, and fails if it cannot.
    let reconcile = {
        let service = service.clone();
        let shutdown_token = shutdown_token.clone();
        async move {
            tokio::select! {
                () = shutdown_token.cancelled() => {}
                reconciled = service.reconcile() => match reconciled {
                    Ok(sandboxes) => tracing::info!(sandboxes, "reconciled sandboxes from SPACE"),
                    Err(error) => tracing::warn!(
                        error = &error as &dyn std::error::Error,
                        "could not reconcile sandboxes from SPACE at startup; retrying on demand"
                    ),
                },
            }
        }
    };
    let server = Server::builder()
        .add_service(ComputeDriverServer::new(service))
        .serve_with_incoming_shutdown(incoming, shutdown_token.cancelled_owned());
    let (result, ()) = tokio::join!(server, reconcile);
    let result = result.map_err(ServeError::Transport);

    match tokio::task::spawn_blocking(move || ownership.release()).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => tracing::warn!(
            socket = %socket_path.display(),
            error = %err,
            "failed to remove Unix socket on shutdown"
        ),
        Err(err) => tracing::warn!(
            socket = %socket_path.display(),
            error = %err,
            "Unix socket cleanup task did not complete"
        ),
    }

    result
}

/// Exclusive ownership of the configured socket path for one serving driver.
///
/// Dropping it releases the lock without removing the socket; the next driver
/// then reclaims the socket as stale.
struct SocketOwnership {
    socket_path: PathBuf,
    /// The socket this instance bound, so shutdown never removes an entry that
    /// something else put at the path.
    bound: SocketIdentity,
    _lock: File,
}

impl SocketOwnership {
    fn claim(socket_path: PathBuf) -> Result<(Self, std::os::unix::net::UnixListener), ServeError> {
        let prepare = |source| ServeError::Prepare {
            path: socket_path.clone(),
            source,
        };
        if let Some(parent) = socket_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(prepare)?;
        }

        let lock_path = lock_path_for(&socket_path);
        let lock_error = |source| ServeError::Lock {
            path: lock_path.clone(),
            source,
        };
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(&lock_path)
            .map_err(lock_error)?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(ServeError::SocketInUse { path: socket_path });
            }
            Err(TryLockError::Error(source)) => return Err(lock_error(source)),
        }

        match std::fs::symlink_metadata(&socket_path) {
            Ok(meta) => {
                let Some(existing) = SocketIdentity::of(&meta) else {
                    return Err(ServeError::PathIsNotSocket { path: socket_path });
                };
                // A listener that does not take the lock (an older driver or
                // another program) still answers; only a refused connection
                // shows that the socket file is stale.
                if !connection_is_refused(&socket_path).map_err(prepare)? {
                    return Err(ServeError::SocketInUse { path: socket_path });
                }
                // If the entry changed since the probe it is left alone and
                // the bind below fails.
                existing.remove_if_still_at(&socket_path).map_err(prepare)?;
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(source) => return Err(prepare(source)),
        }

        let bind_error = |source| ServeError::Bind {
            path: socket_path.clone(),
            source,
        };
        let listener = std::os::unix::net::UnixListener::bind(&socket_path).map_err(bind_error)?;
        listener.set_nonblocking(true).map_err(bind_error)?;
        let meta = std::fs::symlink_metadata(&socket_path).map_err(bind_error)?;
        let Some(bound) = SocketIdentity::of(&meta) else {
            return Err(ServeError::PathIsNotSocket { path: socket_path });
        };
        let ownership = Self {
            socket_path,
            bound,
            _lock: lock,
        };
        Ok((ownership, listener))
    }

    /// Removes the socket only if it is still the one this instance bound,
    /// then releases the lock.
    fn release(self) -> std::io::Result<()> {
        if !self.bound.remove_if_still_at(&self.socket_path)? {
            tracing::warn!(
                socket = %self.socket_path.display(),
                "leaving Unix socket path that this driver no longer owns"
            );
        }
        Ok(())
    }
}

/// Device and inode of a Unix socket file.
#[derive(Clone, Copy, PartialEq, Eq)]
struct SocketIdentity {
    dev: u64,
    ino: u64,
}

impl SocketIdentity {
    /// Returns the identity of the entry `meta` describes if it is a socket.
    fn of(meta: &Metadata) -> Option<Self> {
        meta.file_type().is_socket().then(|| Self {
            dev: meta.dev(),
            ino: meta.ino(),
        })
    }

    /// Removes `path` if it still holds this socket. Returns `false` when a
    /// different entry is there now; a missing entry counts as removed.
    fn remove_if_still_at(self, path: &Path) -> std::io::Result<bool> {
        match std::fs::symlink_metadata(path) {
            Ok(meta) if Self::of(&meta) == Some(self) => {
                std::fs::remove_file(path)?;
                Ok(true)
            }
            Ok(_) => Ok(false),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(true),
            Err(err) => Err(err),
        }
    }
}

/// Reports whether a connection to the socket at `path` is refused, which
/// means no process listens on it.
///
/// The attempt is non-blocking: a blocking connect to a listener whose accept
/// queue is full waits until that listener accepts, which would stall startup
/// and shutdown. A full queue reports `WouldBlock` here and counts as a live
/// listener.
fn connection_is_refused(path: &Path) -> std::io::Result<bool> {
    let socket = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)?;
    socket.set_nonblocking(true)?;
    match socket.connect(&socket2::SockAddr::unix(path)?) {
        Ok(()) => Ok(false),
        Err(err) if err.kind() == ErrorKind::WouldBlock => Ok(false),
        Err(err) if err.kind() == ErrorKind::ConnectionRefused => Ok(true),
        Err(err) => Err(err),
    }
}

fn lock_path_for(socket_path: &Path) -> PathBuf {
    let mut lock_path = OsString::from(socket_path.as_os_str());
    lock_path.push(".lock");
    PathBuf::from(lock_path)
}

#[cfg(test)]
mod tests;
