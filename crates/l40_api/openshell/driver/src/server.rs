//! Unix domain socket gRPC server for [`SpaceComputeDriver`].

use std::future::Future;
use std::path::{Path, PathBuf};

use pplx_space_openshell_protocol::openshell::compute::v1::compute_driver_server::ComputeDriverServer;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;

use crate::config::{ConfigError, DriverConfig};
use crate::service::SpaceComputeDriver;

#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    #[error("invalid SPACE OpenShell driver configuration")]
    Config(#[from] ConfigError),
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
    #[error("OpenShell ComputeDriver gRPC server failed")]
    Transport(#[from] tonic::transport::Error),
}

/// Binds the configured Unix domain socket and serves `ComputeDriver` until
/// `shutdown` resolves.
pub async fn serve<F>(config: DriverConfig, shutdown: F) -> Result<(), ServeError>
where
    F: Future<Output = ()> + Send,
{
    config.validate()?;

    let socket_path = config.socket_path.clone();
    prepare_socket_path(&socket_path).map_err(|source| ServeError::Prepare {
        path: socket_path.clone(),
        source,
    })?;

    let listener = UnixListener::bind(&socket_path).map_err(|source| ServeError::Bind {
        path: socket_path.clone(),
        source,
    })?;
    let incoming = UnixListenerStream::new(listener);

    tracing::info!(
        socket = %socket_path.display(),
        space_api_endpoint = %config.space_api_endpoint,
        "listening for OpenShell Gateway ComputeDriver requests"
    );

    let service = SpaceComputeDriver::new(config);
    let result = Server::builder()
        .add_service(ComputeDriverServer::new(service))
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await
        .map_err(ServeError::Transport);

    if let Err(err) = std::fs::remove_file(&socket_path)
        && err.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(
            socket = %socket_path.display(),
            error = %err,
            "failed to remove Unix socket on shutdown"
        );
    }

    result
}

fn prepare_socket_path(socket_path: &Path) -> std::io::Result<()> {
    if let Some(parent) = socket_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    if let Err(err) = std::fs::remove_file(socket_path)
        && err.kind() != std::io::ErrorKind::NotFound
    {
        return Err(err);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
