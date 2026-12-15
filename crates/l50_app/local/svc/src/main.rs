use anyhow::Context as _;
use clap::Parser;
use pplx_space_local_server::{LocalRunConfig, LocalRuntime, SERVICE_NAME};
use pplx_space_unix_socket_path::UnixSocketPath;

#[derive(Parser)]
#[command(
    name = "space-local-svc",
    about = "SPACE local deployment service",
    version
)]
struct Cli {
    /// Absolute Unix socket path in an existing, owner-only deployment directory.
    #[arg(long, value_parser = |value: &str| UnixSocketPath::parse(value))]
    socket: UnixSocketPath,
    /// Durable deployment state; defaults to the socket directory.
    #[arg(long)]
    state_directory: Option<std::path::PathBuf>,
    /// Stop a new activation after this much awake time without its controller (default: 10m).
    #[arg(long,value_parser=parse_grace)]
    controller_grace: Option<std::time::Duration>,
    /// Override the libkrun bundle installed at <state-directory>/libkrun (macOS/arm64).
    #[arg(long)]
    libkrun_bundle: Option<std::path::PathBuf>,
    /// Private activation-scoped worker input; never a controller-wide policy.
    #[arg(long, hide=true, requires_all = ["worker_workspace","libkrun_bundle"])]
    worker_policy_store: Option<std::path::PathBuf>,
    /// Enabled runtimes, e.g. seatbelt,libkrun. By default:
    /// Seatbelt plus installed libkrun, or libkrun alone for an explicit bundle.
    #[arg(long, value_delimiter = ',', conflicts_with = "worker_workspace")]
    runtimes: Vec<LocalRuntime>,
    /// Exit when the launching application's stdin pipe closes.
    #[arg(long)]
    parent_lifetime: bool,
    #[arg(long, hide = true, requires = "worker_lock")]
    worker_workspace: Option<std::path::PathBuf>,
    #[arg(long, hide = true, requires = "worker_workspace")]
    worker_lock: Option<std::path::PathBuf>,
    #[arg(
        long,
        hide = true,
        requires = "worker_workspace",
        conflicts_with = "libkrun_bundle"
    )]
    worker_on_demand: bool,
}

fn parse_grace(value: &str) -> Result<std::time::Duration, String> {
    let seconds =
        pplx_space_durations::parse_simple_duration_secs(value).map_err(|e| e.to_string())?;
    if seconds == 0 {
        return Err("controller grace must be at least 1s".into());
    }
    Ok(std::time::Duration::from_secs(seconds))
}

impl From<Cli> for LocalRunConfig {
    fn from(cli: Cli) -> Self {
        let config = Self::new(cli.socket)
            .with_state_directory(cli.state_directory)
            .with_controller_grace(cli.controller_grace)
            .with_libkrun_bundle(cli.libkrun_bundle)
            .with_worker_policy_store(cli.worker_policy_store)
            .with_runtimes(cli.runtimes)
            .with_parent_lifetime(cli.parent_lifetime);
        match (cli.worker_workspace, cli.worker_lock) {
            (Some(workspace), Some(lock)) => config
                .with_worker(workspace, lock)
                .with_on_demand_worker(cli.worker_on_demand),
            _ => config,
        }
    }
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    pplx_space_tokio_runtime::build_multi_thread_runtime()
        .context("failed to configure local service runtime")?
        .block_on(async {
            let telemetry = pplx_space_service_host::init_service(SERVICE_NAME)?;
            let shutdown = pplx_space_service_lifecycle::shutdown::shutdown_token();
            let result = pplx_space_local_server::run(cli.into(), shutdown).await;
            pplx_space_service_host::shutdown_telemetry(telemetry).await;
            Ok(result?)
        })
}
