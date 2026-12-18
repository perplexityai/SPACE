//! Thin binary entry point for the SPACE OpenShell external compute driver.

use std::path::PathBuf;

use clap::Parser;
use pplx_space_openshell_driver::config::DEFAULT_SANDBOX_IMAGE;
use pplx_space_openshell_driver::{DriverConfig, serve};

#[derive(Debug, Parser)]
#[command(
    name = "space-openshell-driver-svc",
    about = "SPACE external compute driver for the OpenShell Gateway",
    version
)]
struct Cli {
    /// Local Unix domain socket path to listen on.
    #[arg(long, env = "OPENSHELL_DRIVER_SOCKET_PATH")]
    socket_path: PathBuf,

    /// SPACE native API base URL (e.g. http://127.0.0.1:8080).
    #[arg(long, env = "SPACE_API_ENDPOINT")]
    space_api_endpoint: String,

    /// Default SPACE sandbox template advertised in GetCapabilities.
    #[arg(
        long,
        env = "SPACE_DEFAULT_IMAGE",
        default_value = DEFAULT_SANDBOX_IMAGE
    )]
    default_image: String,

    /// Whether the OpenShell Gateway manages sandbox stop/start across restarts.
    #[arg(
        long,
        env = "OPENSHELL_GATEWAY_MANAGES_LIFECYCLE",
        default_value_t = true
    )]
    gateway_manages_lifecycle: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let config = DriverConfig {
        socket_path: cli.socket_path,
        space_api_endpoint: cli.space_api_endpoint,
        default_image: cli.default_image,
        gateway_manages_lifecycle: cli.gateway_manages_lifecycle,
    };

    serve(config, shutdown_signal()).await?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
    tracing::info!("received shutdown signal; stopping SPACE OpenShell driver");
}
