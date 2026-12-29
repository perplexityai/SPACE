//! Thin binary entry point for the SPACE OpenShell external compute driver.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use clap::Parser;
use pplx_space_openshell_driver::admission::{GatewayTls, gateway_endpoint};
use pplx_space_openshell_driver::config::DEFAULT_SANDBOX_IMAGE;
use pplx_space_openshell_driver::policy::BaselineAllow;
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

    /// Opt in to running the operator's pinned image when a client requests
    /// another revision of the same template. The gateway retains the request.
    #[arg(
        long,
        env = "OPENSHELL_DRIVER_ADMIT_DEFAULT_IMAGE_REVISIONS",
        default_value_t = false
    )]
    admit_default_image_revisions: bool,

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

    /// Gateway supervisor RPC listener. Plaintext is limited to loopback.
    #[arg(long, env = "OPENSHELL_GATEWAY_ENDPOINT", hide_env_values = true)]
    gateway_endpoint: Option<String>,
    /// Dedicated Secret for renewable sandbox sessions, disabled by default.
    #[arg(
        long,
        env = "OPENSHELL_DRIVER_SESSION_SECRET",
        requires = "gateway_endpoint"
    )]
    session_secret: Option<String>,
    #[arg(long, env = "OPENSHELL_GATEWAY_CA_CERT")]
    gateway_ca_cert: Option<PathBuf>,
    #[arg(long, env = "OPENSHELL_GATEWAY_CLIENT_CERT")]
    gateway_client_cert: Option<PathBuf>,
    #[arg(long, env = "OPENSHELL_GATEWAY_CLIENT_KEY")]
    gateway_client_key: Option<PathBuf>,

    /// Static policy when sync is disabled. Sync requires deny-all at create.
    #[arg(long, env = "OPENSHELL_DRIVER_NETWORK_POLICY")]
    network_policy: Option<String>,

    /// Hosts every synced policy without HTTP rules allows, comma-separated.
    /// Each is `host` (port 443) or `host:port`; `*.example.com` is a wildcard.
    #[arg(
        long,
        env = "OPENSHELL_DRIVER_BASELINE_ALLOW_DOMAINS",
        value_delimiter = ',',
        num_args = 0..
    )]
    baseline_allow_domains: Vec<String>,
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
    let baseline_allow_domains = cli
        .baseline_allow_domains
        .iter()
        .map(|domain| domain.trim())
        .filter(|domain| !domain.is_empty())
        .map(|domain| {
            domain
                .parse::<BaselineAllow>()
                .map_err(anyhow::Error::msg)
                .context("invalid OPENSHELL_DRIVER_BASELINE_ALLOW_DOMAINS entry")
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let gateway = cli
        .gateway_endpoint
        .as_deref()
        .map(SpaceApiEndpoint::parse)
        .transpose()
        .context("invalid OPENSHELL_GATEWAY_ENDPOINT; expected HTTPS or loopback HTTP")?;
    let tls = match (
        gateway.as_ref().map(|url| url.as_url().scheme()),
        cli.gateway_ca_cert,
        cli.gateway_client_cert,
        cli.gateway_client_key,
    ) {
        (Some("https"), Some(ca), cert, key) => Some(GatewayTls {
            ca: std::fs::read(ca).context("reading gateway CA")?,
            client: match (cert, key) {
                (Some(cert), Some(key)) => Some((
                    std::fs::read(cert).context("reading gateway client certificate")?,
                    std::fs::read(key).context("reading gateway client key")?,
                )),
                (None, None) => None,
                _ => anyhow::bail!("gateway client certificate and key must be provided together"),
            },
        }),
        (None | Some("http"), None, None, None) => None,
        _ => anyhow::bail!("HTTPS requires a gateway CA; TLS settings require HTTPS"),
    };
    anyhow::ensure!(
        gateway.is_none() || network_policy == NetworkPolicyV1::deny_all(),
        "OPENSHELL_DRIVER_NETWORK_POLICY must be unset or deny-all with gateway sync"
    );
    Ok(DriverConfig {
        session_store: cli
            .session_secret
            .map(pplx_space_openshell_driver::session_store::SessionStore::in_cluster)
            .transpose()?,
        gateway_endpoint: gateway
            .map(|url| gateway_endpoint(url.as_url(), tls))
            .transpose()
            .context("invalid gateway transport")?,
        socket_path: cli.socket_path,
        space_api_endpoint,
        default_image: cli.default_image,
        admit_default_image_revisions: cli.admit_default_image_revisions,
        gateway_manages_lifecycle: cli.gateway_manages_lifecycle,
        network_policy,
        baseline_allow_domains,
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

    let cli = Cli::parse();
    let config = tokio::task::spawn_blocking(move || driver_config(cli)).await??;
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
