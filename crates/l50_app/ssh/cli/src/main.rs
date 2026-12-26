mod client;
mod proxy;

use pplx_space_sbx_mgr_client::proto::{GetEnvRequest, StateRequest};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::{Command, exit};

use clap::Parser;
use pplx_space_execution_spec::{ExecutionMetadata, GuestOperatingSystem};
use pplx_space_guest_process::DEFAULT_GUEST_USER;
use pplx_space_sandbox_model::ids::sandbox_label_or_id as sandbox_label;
use pplx_space_sandbox_model::{OneOrMany, SandboxId, SandboxSelector};

const GUEST_IP: std::net::Ipv4Addr = pplx_space_net_common::guest_link::GUEST;

#[derive(Parser)]
#[command(
    name = "space-ssh",
    about = "SSH into a running sandbox",
    version,
    disable_version_flag = true,
    // `space-ssh <id> setup` still runs `setup` in that sandbox.
    args_conflicts_with_subcommands = true,
    subcommand_negates_reqs = true
)]
struct Cli {
    #[command(subcommand)]
    client: Option<client::ClientCommand>,

    /// Print version.
    #[arg(short = 'v', long = "version", action = clap::ArgAction::Version)]
    _version: (),

    /// Sandbox ID (`sbx_...` in --proxy mode, or UUID prefix / short random label)
    #[arg(required = true)]
    id: Option<String>,

    /// SSH user (Linux: user; Windows: Administrator; otherwise SSH configuration)
    #[arg(long)]
    user: Option<String>,

    /// SSH identity file (required for direct Linux network SSH)
    #[arg(short = 'i', long)]
    identity_file: Option<PathBuf>,

    /// Run as an OpenSSH ProxyCommand over the SPACE Public API WebSocket SSH relay
    /// (reads SPACE_API_KEY from the environment; never accepts secrets on argv)
    #[arg(long)]
    proxy: bool,

    /// SPACE Public API base URL for --proxy mode (or set SPACE_API_URL)
    #[arg(long)]
    api_url: Option<String>,

    /// Command to run (default: interactive shell)
    #[arg(trailing_var_arg = true)]
    command: Vec<String>,
}

#[tokio::main]
async fn main() {
    let mut cli = Cli::parse();

    if let Some(command) = cli.client.take() {
        // No `init_logging`, for the reason given for `--proxy` below.
        pplx_space_rustls_provider::install_default_rustls_crypto_provider();
        if let Err(error) = client::run(command).await {
            eprintln!("space-ssh: {error}");
            exit(1);
        }
        // As for `--proxy`: a pending read of stdin must not keep this alive.
        exit(0);
    }
    let id = cli.id.clone().unwrap_or_default();

    if cli.proxy {
        // Install the workspace rustls crypto provider so `wss://` works even
        // in standalone `space-ssh` builds, and intentionally skip `init_logging`
        // so `RUST_LOG=tungstenite=trace` can never emit the `Authorization`
        // header to stderr during the WebSocket handshake.
        pplx_space_rustls_provider::install_default_rustls_crypto_provider();
        let api_url = cli.api_url.or_else(|| {
            std::env::var("SPACE_API_URL")
                .ok()
                .filter(|v| !v.trim().is_empty())
        });
        let Some(api_url) = api_url.as_deref() else {
            eprintln!("ERROR: --api-url or SPACE_API_URL is required in --proxy mode");
            exit(1);
        };
        let api_key = std::env::var("SPACE_API_KEY").unwrap_or_default();
        if api_key.trim().is_empty() {
            eprintln!("ERROR: SPACE_API_KEY environment variable is required for --proxy");
            exit(1);
        }
        if let Err(err) = proxy::run_proxy(api_url, id.trim(), &api_key).await {
            eprintln!("ERROR: {err}");
            exit(1);
        }
        // Exit explicitly so a pending blocking `tokio::io::stdin()` read on
        // the runtime's blocking pool cannot keep the process alive after the
        // relay closes.
        exit(0);
    }

    pplx_space_common_cli::init_logging("space-ssh");

    let mut client = pplx_space_common_cli::unwrap_or_exit(
        pplx_space_sbx_mgr_client::connect().await,
        "cannot connect to sbx-manager (is space-sbx-manager running?)",
    );

    let selector: SandboxSelector = match id.parse() {
        Ok(sel) => sel,
        Err(err) => {
            eprintln!("ERROR: invalid sandbox selector '{id}': {err}");
            exit(1);
        }
    };

    let sandboxes = pplx_space_sbx_mgr_client::list_all_sandboxes(&mut client)
        .await
        .unwrap_or_else(|error| pplx_space_common_cli::exit_error(error));

    if sandboxes.is_empty() {
        pplx_space_common_cli::exit_message("No sandboxes found.");
    }

    let listed = match selector.find(sandboxes.iter(), |sandbox| {
        sandbox
            .sandbox_id
            .parse::<SandboxId>()
            .unwrap_or_else(|error| {
                eprintln!(
                    "ERROR: sbx-manager returned invalid sandbox id '{}': {error}",
                    sandbox.sandbox_id
                );
                exit(1);
            })
    }) {
        Some(OneOrMany::One(sandbox)) => sandbox,
        Some(OneOrMany::Many(matches)) => {
            eprintln!("Ambiguous sandbox id '{id}', matches:");
            for sandbox in &matches {
                eprintln!("  {}", sandbox_label(&sandbox.sandbox_id));
            }
            exit(1);
        }
        None => {
            pplx_space_common_cli::exit_message(format!("No sandbox matching '{id}'"));
        }
    };
    let sandbox = client
        .state(StateRequest {
            sandbox_ids: vec![listed.sandbox_id.clone()],
        })
        .await
        .unwrap_or_else(|error| pplx_space_common_cli::exit_error(error))
        .into_inner()
        .sandboxes
        .into_iter()
        .next()
        .unwrap_or_else(|| {
            pplx_space_common_cli::exit_message(format!(
                "Sandbox {} disappeared before state lookup.",
                sandbox_label(&listed.sandbox_id)
            ))
        });

    let lifecycle = sandbox
        .observed_status()
        .unwrap_or_else(|error| pplx_space_common_cli::exit_error(error));
    if !sandbox.pid.is_some_and(is_alive) {
        eprintln!(
            "Sandbox {} is not running (state: {}).",
            sandbox_label(&sandbox.sandbox_id),
            lifecycle.label()
        );
        exit(1);
    }

    let guest_os = sandbox
        .execution
        .as_ref()
        .map(ExecutionMetadata::try_from)
        .transpose()
        .unwrap_or_else(|error| pplx_space_common_cli::exit_error(error))
        .map(|execution| execution.guest().os)
        .unwrap_or(GuestOperatingSystem::Linux);
    match guest_os {
        GuestOperatingSystem::Windows | GuestOperatingSystem::Macos => {
            let sandbox_id = sandbox
                .sandbox_id
                .parse::<SandboxId>()
                .unwrap_or_else(|error| pplx_space_common_cli::exit_error(error));
            // Do not request Linux guest environment injection or enter a
            // caller-selected namespace. The node channel resolves and fences
            // its endpoint; OpenSSH authenticates the guest independently.
            let mut command = native_ssh_command(&cli, sandbox_id, guest_os);
            exit_with_command(&mut command);
        }
        GuestOperatingSystem::Linux => {}
    }

    let ns = sandbox.namespace.as_deref().unwrap_or_else(|| {
        eprintln!(
            "Sandbox {} has no network namespace.",
            sandbox_label(&sandbox.sandbox_id)
        );
        exit(1);
    });
    let sandbox_env = client
        .get_env(GetEnvRequest {
            sandbox_id: sandbox.sandbox_id.clone(),
        })
        .await
        .unwrap_or_else(|error| {
            pplx_space_common_cli::exit_error(format!("failed to fetch sandbox env: {error}"))
        })
        .into_inner()
        .env;
    let (sandbox_env, issues) = pplx_space_guest_process::EnvMap::sanitize(sandbox_env);
    for issue in issues {
        eprintln!("WARNING: sandbox env sanitized: {issue:?}");
    }
    let sandbox_env: BTreeMap<String, String> = sandbox_env.into();

    let mut command = linux_ssh_command(&cli, ns, &sandbox_env).unwrap_or_else(|| {
        pplx_space_common_cli::exit_message(
            "Direct Linux SSH requires --identity-file. For operator access over vsock, see docs/operator-ssh.md.",
        )
    });
    exit_with_command(&mut command);
}

fn linux_ssh_command(
    cli: &Cli,
    ns: &str,
    sandbox_env: &BTreeMap<String, String>,
) -> Option<Command> {
    let identity = cli.identity_file.as_ref()?;
    let user = cli.user.as_deref().unwrap_or(DEFAULT_GUEST_USER);
    let mut command = Command::new("sudo");
    command
        .arg("nsenter")
        .arg(format!("--net=/var/run/netns/{ns}"))
        .args(["ssh", "-i"])
        .arg(identity)
        .args([
            "-o",
            "IdentitiesOnly=yes",
            "-o",
            "IdentityFile=none",
            "-o",
            "StrictHostKeyChecking=no",
            "-o",
            "UserKnownHostsFile=/dev/null",
            "-o",
            "LogLevel=ERROR",
            "-l",
            user,
        ]);
    for (key, value) in sandbox_env {
        let Some(value) = openssh_set_env_value(value) else {
            eprintln!("WARNING: skipping sandbox env '{key}' for ssh: value contains newline");
            continue;
        };
        command.arg("-o").arg(format!("SetEnv={key}={value}"));
    }
    command.arg(GUEST_IP.to_string()).args(&cli.command);
    Some(command)
}

fn native_ssh_command(cli: &Cli, sandbox_id: SandboxId, guest_os: GuestOperatingSystem) -> Command {
    let mut command = Command::new("ssh");
    command
        .arg("-o")
        .arg(format!(
            "ProxyCommand=sudo -n /space/bin/space-nodemgr guest-channel {sandbox_id} --port 22"
        ))
        .args(["-o", "StrictHostKeyChecking=yes"]);
    if let Some(identity) = &cli.identity_file {
        command.arg("-i").arg(identity);
    }
    let user = cli.user.as_deref().or(match guest_os {
        GuestOperatingSystem::Windows => Some("Administrator"),
        GuestOperatingSystem::Linux | GuestOperatingSystem::Macos => None,
    });
    if let Some(user) = user {
        command.args(["-l", user]);
    }
    // A sandbox-specific SSH host name keeps keys separate even though every
    // guest uses the same address. Credentials and known_hosts belong to the
    // calling operator, not to root or to a hard-coded fleet key.
    command
        .arg(format!("space-{sandbox_id}"))
        .args(&cli.command);
    command
}

fn exit_with_command(command: &mut Command) -> ! {
    let status = command.status().unwrap_or_else(|error| {
        pplx_space_common_cli::exit_error(format!("failed to run ssh: {error}"))
    });

    exit(status.code().unwrap_or(1))
}

fn is_alive(pid: u32) -> bool {
    std::path::Path::new(&format!("/proc/{pid}")).exists()
}

fn openssh_set_env_value(value: &str) -> Option<String> {
    if value.contains('\n') || value.contains('\r') {
        return None;
    }
    if value
        .chars()
        .all(|ch| !ch.is_whitespace() && ch != '"' && ch != '\\')
    {
        return Some(value.to_string());
    }

    let mut quoted = String::with_capacity(value.len() + 2);
    quoted.push('"');
    for ch in value.chars() {
        if ch == '"' || ch == '\\' {
            quoted.push('\\');
        }
        quoted.push(ch);
    }
    quoted.push('"');
    Some(quoted)
}

#[cfg(test)]
mod tests;
