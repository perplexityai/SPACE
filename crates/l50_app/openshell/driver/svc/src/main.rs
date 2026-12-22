//! Thin binary entry point for the SPACE OpenShell external compute driver.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use clap::Parser;
use pplx_space_openshell_driver::config::DEFAULT_SANDBOX_IMAGE;
use pplx_space_openshell_driver::{
    DriverConfig, HttpSpaceApi, NetworkPolicyV1, SpaceApiEndpoint, SpaceApiToken,
    parse_network_policy, serve,
};

/// Environment variable holding the bearer token for the SPACE native API.
/// The driver creates, lists and deletes sandboxes as this token's
/// organization.
///
/// There is no flag for it: a command-line argument is visible to every user
/// who can list processes.
const SPACE_API_TOKEN_ENV: &str = "SPACE_API_TOKEN";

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
    ///
    /// Kept as text and parsed in `driver_config`, and hidden from `--help`,
    /// so a URL that carries a credential is never echoed.
    #[arg(long, env = "SPACE_API_ENDPOINT", hide_env_values = true)]
    space_api_endpoint: String,

    /// Permit plaintext bearer tokens on an isolated development network only.
    #[arg(long, env = "SPACE_ALLOW_INSECURE_HTTP", default_value_t = false)]
    allow_insecure_http: bool,

    /// Default SPACE sandbox template advertised in GetCapabilities.
    #[arg(
        long,
        env = "SPACE_DEFAULT_IMAGE",
        default_value = DEFAULT_SANDBOX_IMAGE
    )]
    default_image: String,

    /// Whether the OpenShell Gateway manages sandbox stop/start across
    /// restarts. Takes an explicit value: `--gateway-manages-lifecycle=true`.
    ///
    /// Leave this off until the driver implements StartSandbox and
    /// StopSandbox: with it on, the Gateway calls both across its own restarts
    /// and records a failed start against the sandbox.
    #[arg(
        long,
        env = "OPENSHELL_GATEWAY_MANAGES_LIFECYCLE",
        action = clap::ArgAction::Set,
        default_value_t = false
    )]
    gateway_manages_lifecycle: bool,

    /// SPACE network policy (NetworkPolicyV1 JSON) every sandbox is created
    /// with. Deny-all when unset. Startup fails on a policy SPACE would
    /// refuse.
    ///
    /// DEMO SHORTCUT (not PLA-8991): the same policy for every sandbox; the
    /// OpenShell spec.policy is neither translated nor applied.
    #[arg(long, env = "OPENSHELL_DRIVER_NETWORK_POLICY")]
    network_policy: Option<String>,
}

fn driver_config(cli: Cli) -> anyhow::Result<DriverConfig> {
    let space_api_endpoint =
        SpaceApiEndpoint::parse_with_transport(&cli.space_api_endpoint, cli.allow_insecure_http)
            .context("invalid --space-api-endpoint / SPACE_API_ENDPOINT")?;
    let network_policy = match cli.network_policy.as_deref() {
        None => NetworkPolicyV1::deny_all(),
        Some(raw) => parse_network_policy(raw)
            .context("invalid --network-policy / OPENSHELL_DRIVER_NETWORK_POLICY")?,
    };
    Ok(DriverConfig {
        socket_path: cli.socket_path,
        space_api_endpoint,
        default_image: cli.default_image,
        gateway_manages_lifecycle: cli.gateway_manages_lifecycle,
        network_policy,
    })
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let config = driver_config(Cli::parse())?;
    let space_api_token = std::env::var(SPACE_API_TOKEN_ENV)
        .ok()
        .with_context(|| format!("{SPACE_API_TOKEN_ENV} is not set"))?
        .parse::<SpaceApiToken>()
        .with_context(|| format!("invalid {SPACE_API_TOKEN_ENV}"))?;
    let space_api = HttpSpaceApi::new(config.space_api_endpoint.clone(), &space_api_token)
        .context("failed to build the SPACE API client")?;

    // Installs the SIGINT and SIGTERM handlers before the driver starts serving.
    let shutdown_token = pplx_space_service_lifecycle::shutdown::shutdown_token();
    serve(config, Arc::new(space_api), shutdown_token).await?;
    Ok(())
}

#[cfg(test)]
mod tests;
