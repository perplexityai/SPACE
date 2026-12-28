use clap::{ArgAction, Parser};
#[cfg(unix)]
use pplx_space_spaced_guest_server::platform::current::SpacedGuestRunConfig;

#[derive(Parser)]
#[command(
    name = "spaced-svc",
    about = "SPACE guest daemon",
    version,
    disable_version_flag = true
)]
struct Cli {
    /// Print version.
    #[arg(
        short = 'v',
        long = "version",
        action = ArgAction::Version,
        required = false
    )]
    _version: (),

    /// Hold the calling unit's cgroup open and do nothing else, for
    /// `space-workloads.service`: systemd removes an empty cgroup, and this
    /// binary is in every guest, where `sleep` may not be.
    #[cfg(unix)]
    #[arg(long = "hold-cgroup", hide = true)]
    hold_cgroup: bool,

    /// Confine the daemon's workloads. Requires Landlock unless --best-effort is set.
    #[cfg(target_os = "linux")]
    #[arg(long, conflicts_with_all = ["hold_cgroup", "select", "initialize_update"])]
    confine: bool,

    /// Wait for a host-supplied sandbox profile before serving process and file requests.
    #[cfg(target_os = "linux")]
    #[arg(long, conflicts_with_all = ["confine", "hold_cgroup", "select", "initialize_update"])]
    require_confinement: bool,

    /// Allow RPC-only checks when the guest lacks Landlock ABI 3.
    #[cfg(target_os = "linux")]
    #[arg(long, requires = "confine")]
    best_effort: bool,

    /// Grant read access to a file or directory tree (repeatable).
    #[cfg(target_os = "linux")]
    #[arg(long, requires = "confine", value_name = "PATH")]
    read_only: Vec<std::path::PathBuf>,

    /// Grant read and write access to a file or directory tree (repeatable).
    #[cfg(target_os = "linux")]
    #[arg(long, requires = "confine", value_name = "PATH")]
    read_write: Vec<std::path::PathBuf>,

    /// Grant execution of one absolute program path (repeatable).
    #[cfg(target_os = "linux")]
    #[arg(long, requires = "confine", value_name = "PATH")]
    execute: Vec<std::path::PathBuf>,

    /// Grant execution of a regular file or beneath a directory (repeatable).
    #[cfg(target_os = "linux")]
    #[arg(long, requires = "confine", value_name = "PATH")]
    execute_root: Vec<std::path::PathBuf>,

    /// Select the committed or single-trial release before systemd starts us.
    #[cfg(target_os = "linux")]
    #[arg(long, hide = true, conflicts_with = "hold_cgroup")]
    select: bool,

    /// Initialize an offline, prepopulated slot A during image assembly.
    #[cfg(any(target_os = "linux", windows))]
    #[arg(long, hide = true)]
    #[cfg_attr(target_os = "linux", arg(conflicts_with_all = ["hold_cgroup", "select"]))]
    initialize_update: Option<std::path::PathBuf>,

    /// Settle a stopped or expired agent through SCM (fixed image recovery ABI).
    #[cfg(windows)]
    #[arg(long, hide = true, conflicts_with = "console")]
    recover_update: bool,

    /// Accepted for installed expiry tasks; recovery also retries stopped services.
    #[cfg(windows)]
    #[arg(long, hide = true, requires = "recover_update")]
    expired_only: bool,

    /// Run the Windows service in the foreground for diagnostics.
    #[cfg(windows)]
    #[arg(long)]
    console: bool,
}

#[cfg(unix)]
impl From<Cli> for SpacedGuestRunConfig {
    fn from(cli: Cli) -> Self {
        #[cfg(target_os = "linux")]
        use pplx_space_spaced_guest_server::ConfinementMode;
        #[cfg(target_os = "linux")]
        let confinement = if cli.require_confinement {
            ConfinementMode::HostManaged
        } else if cli.confine {
            ConfinementMode::Fixed(pplx_space_spaced_guest_server::Confinement {
                landlock: if cli.best_effort {
                    pplx_space_spaced_guest_server::LandlockPolicy::BestEffort
                } else {
                    pplx_space_spaced_guest_server::LandlockPolicy::Required
                },
                read_only: cli.read_only,
                read_write: cli.read_write,
                execute: cli.execute,
                execute_roots: cli.execute_root,
            })
        } else {
            ConfinementMode::Disabled
        };
        #[cfg(not(target_os = "linux"))]
        let _ = cli;
        Self {
            service_config: None,
            #[cfg(target_os = "linux")]
            confinement,
        }
    }
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    #[cfg(any(target_os = "linux", windows))]
    if let Some(root) = &cli.initialize_update {
        return Ok(pplx_space_spaced_guest_update::initialize_at(root)?);
    }
    #[cfg(target_os = "linux")]
    if cli.select {
        return Ok(pplx_space_spaced_guest_update::select_installed()?);
    }
    #[cfg(windows)]
    if cli.recover_update {
        return Ok(pplx_space_spaced_guest_server::platform::windows::recover(
            cli.expired_only,
        )?);
    }
    #[cfg(unix)]
    if cli.hold_cgroup {
        // No runtime, telemetry or cgroup setup: SIGTERM from the unit's stop
        // ends the process with the default disposition.
        loop {
            std::thread::park();
        }
    }
    #[cfg(unix)]
    {
        Ok(pplx_space_spaced_guest_server::platform::current::run(
            cli.into(),
        )?)
    }
    #[cfg(windows)]
    {
        if cli.console {
            tracing_subscriber::fmt()
                .with_max_level(tracing_subscriber::filter::LevelFilter::DEBUG)
                .init();
        } else {
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
                .with_writer(|| pplx_space_spaced_guest_server::platform::windows::EventLogWriter)
                .init();
        }
        Ok(pplx_space_spaced_guest_server::platform::windows::run(
            cli.console,
        )?)
    }
}
