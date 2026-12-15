use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use comfy_table::{Table, presets::NOTHING};
use pplx_space_local_client::{LocalClient, UnixSocketPath, proto};
use std::process::ExitCode;
use std::time::Duration;
mod exec;
mod health;
mod policy;

fn inventory_table<const N: usize>(headers: [&str; N]) -> Table {
    let mut table = Table::new();
    table.load_style(NOTHING).set_header(headers);
    table
}

fn sandbox_table(sandboxes: Vec<proto::Sandbox>) -> Table {
    let mut table = inventory_table(["SANDBOX_ID", "RUNTIME", "STATE", "HEALTH", "HOST_PID"]);
    for s in sandboxes {
        let health = health::label(&s).to_owned();
        let pid = s
            .host_runtime_pid
            .map_or_else(|| "-".into(), |p| p.to_string());
        table.add_row([s.sandbox_id, s.runtime, s.state, health, pid]);
    }
    table
}

#[derive(Parser)]
#[command(
    name = "space-local",
    about = "Control one running local SPACE deployment"
)]
struct Cli {
    /// Explicit socket of the controller to manage. Never starts a deployment.
    #[arg(long, env = "SPACE_LOCAL_SOCKET", value_parser = |s: &str| UnixSocketPath::parse(s))]
    socket: UnixSocketPath,
    /// Reuse this key to retry a lifecycle mutation after an ambiguous result.
    #[arg(long, global = true)]
    idempotency_key: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Show each configured runtime, its isolation class and readiness.
    Runtimes,
    /// List all non-deleted sandboxes in this deployment, including stopped ones.
    List,
    /// Prepare a sandbox without starting a worker. Prints its ID.
    Create {
        /// Boot an explicit-start runtime immediately (libkrun).
        #[arg(long)]
        autostart: bool,
        /// Optional runtime constraint; otherwise the template selects it.
        #[arg(long)]
        runtime: Option<String>,
        /// Local template, e.g. linux:local (libkrun) or host:default (Seatbelt).
        #[arg(long)]
        template: String,
        /// Set a full sandbox policy before the first packet (default: inherit).
        #[arg(long, value_enum)]
        network_policy: Option<policy::Mode>,
        /// Override the template with an address policy from a SPACE V1 JSON file.
        #[arg(long, conflicts_with = "network_policy")]
        network_policy_file: Option<std::path::PathBuf>,
    },
    /// Show workspace metadata, host components and currently running SPACE-managed commands.
    Get {
        id: String,
        /// Print only the host workspace directory (Seatbelt) or VM disk file (libkrun).
        #[arg(long)]
        path: bool,
    },
    /// Show current host component health without enumerating guest commands.
    Health { id: String },
    /// Read or update sandbox egress policy, or the default for a template.
    NetworkPolicy(policy::Args),
    /// Execute an argv in a ready workspace or running VM. Use -- before the program.
    Exec(exec::ExecArgs),
    /// Reconnect to the original command. Never starts or repeats a command.
    Attach {
        id: String,
        process_id: String,
        #[arg(long, default_value_t = 0)]
        cursor: u64,
    },
    /// Boot a stopped sandbox from its retained workspace.
    Start { id: String },
    /// Stop execution and retain the workspace.
    Stop { id: String },
    /// Delete the sandbox and its workspace.
    Delete { id: String },
}

async fn wait(client: &LocalClient, mut op: proto::Operation) -> Result<()> {
    let id = op.operation_id.clone();
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            match op.state.as_str() {
                "succeeded" => return Ok(()),
                "queued" | "running" => {}
                _ => bail!(
                    "{}: {}",
                    op.state,
                    op.error.map(|e| e.message).unwrap_or_default()
                ),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            op = client
                .api()
                .get_operation(proto::GetOperationRequest {
                    operation_id: id.clone(),
                })
                .await?
                .into_inner();
        }
    })
    .await
    .with_context(|| format!("timed out waiting for {id}; the operation was not canceled"))?
    .with_context(|| format!("operation {id}"))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<ExitCode> {
    let args = Cli::parse();
    let client = LocalClient::connect(&args.socket)
        .await
        .with_context(|| format!("connect to {}", args.socket.as_path().display()))?;
    let mut api = client.api();
    if let Command::NetworkPolicy(args) = args.command {
        policy::run(&mut api, args).await?;
        return Ok(ExitCode::SUCCESS);
    }
    if let Command::Exec(args) = args.command {
        return exec::run(&mut api, args).await;
    }
    if let Command::Attach {
        id,
        process_id,
        cursor,
    } = args.command
    {
        let stream = api
            .connect_exec(proto::ConnectExecRequest {
                sandbox_id: id,
                process_id,
                output_cursor: Some(cursor),
            })
            .await?
            .into_inner();
        return exec::consume(stream, cursor).await;
    }
    if let Command::Runtimes = args.command {
        let inventory = api
            .list_runtimes(proto::ListRuntimesRequest {})
            .await?
            .into_inner();
        let mut table = inventory_table(["RUNTIME", "ISOLATION_CLASS", "STATUS", "TEMPLATES"]);
        for entry in &inventory.runtimes {
            table.add_row([
                &entry.runtime,
                &entry.isolation_class,
                &format!("{:?}", entry.status()),
                &entry.templates.join(","),
            ]);
        }
        println!("{table}");
        for entry in inventory.runtimes {
            if !entry.reason.is_empty() {
                eprintln!("{}: {}", entry.runtime, entry.reason);
            }
        }
        if !inventory.complete {
            bail!("controller reported an incomplete runtime inventory");
        }
        return Ok(ExitCode::SUCCESS);
    }
    if let Command::List = args.command {
        let reply = match api.list_sandboxes(proto::ListSandboxesRequest {}).await {
            Err(e) if e.code() == tonic::Code::Unimplemented => {
                bail!(
                    "this controller does not support ListSandboxes; restart the app or service with an updated space-local-svc"
                )
            }
            result => result?,
        };
        println!("{}", sandbox_table(reply.into_inner().sandboxes));
        return Ok(ExitCode::SUCCESS);
    }
    let inspect = match &args.command {
        Command::Get { id, path } => Some((id, *path, false)),
        Command::Health { id } => Some((id, false, true)),
        _ => None,
    };
    if let Some((id, path, health_only)) = inspect {
        let s = api
            .get_sandbox(proto::GetSandboxRequest {
                sandbox_id: id.clone(),
                include_processes: !path && !health_only,
            })
            .await?
            .into_inner();
        if path {
            println!("{}", s.host_path.context("controller did not report a host path; if using an older space-local-svc, restart it with the updated binary")?);
        } else if health_only {
            println!("sandbox: {} ({})", s.sandbox_id, s.state);
            print!("{}", health::detail(&s));
        } else {
            println!(
                "{}  {}  {}  {}",
                s.sandbox_id,
                s.runtime,
                s.state,
                s.host_path.as_deref().unwrap_or("(host path unavailable)")
            );
            println!(
                "activation: {}",
                match s.activation_mode() {
                    proto::ActivationMode::ExplicitStart => "explicit-start",
                    proto::ActivationMode::ExecOnDemand => "exec-on-demand",
                    proto::ActivationMode::Unspecified => "unknown",
                }
            );
            print!("{}", health::detail(&s));
            match s.running_processes {
                None => println!("activity: unknown (process snapshot unavailable)"),
                Some(snapshot) if snapshot.processes.is_empty() => {
                    println!("activity: idle (0 managed processes)")
                }
                Some(snapshot) => {
                    println!(
                        "activity: active ({} managed {})",
                        snapshot.processes.len(),
                        if snapshot.processes.len() == 1 {
                            "process"
                        } else {
                            "processes"
                        }
                    );
                    let pid = if s.runtime == "seatbelt" {
                        "HOST_PID"
                    } else {
                        "GUEST_PID"
                    };
                    let mut table = inventory_table(["PROCESS_ID", pid, "ARGV"]);
                    for p in snapshot.processes {
                        table.add_row([
                            p.process_id,
                            p.pid.map_or_else(|| "-".into(), |pid| pid.to_string()),
                            format!("{:?}", p.argv),
                        ]);
                    }
                    println!("{table}");
                }
            }
        }
        return Ok(ExitCode::SUCCESS);
    }
    let key = args
        .idempotency_key
        .unwrap_or_else(|| uuid::Uuid::now_v7().to_string());
    // Print before dispatch, so an interrupted caller can safely replay the request.
    eprintln!("idempotency key: {key}");
    let mutation = |sandbox_id| proto::SandboxMutationRequest {
        sandbox_id,
        idempotency_key: key.clone(),
    };
    let response = match args.command {
        Command::Create { runtime, template, autostart, network_policy, network_policy_file } => {
            let inventory = api.list_runtimes(proto::ListRuntimesRequest {}).await?.into_inner();
            let selected = match &runtime {
                Some(name) => inventory.runtimes.iter().find(|r| r.runtime == *name),
                None if inventory.runtimes.iter().all(|r|r.templates.is_empty()) => inventory.runtimes.first(),
                None => inventory.runtimes.iter().find(|r|r.templates.contains(&template)),
            };
            let on_demand = selected.is_some_and(|r| r.capabilities.iter().any(|c| c=="exec_on_demand"));
            if let Some(entry) = selected && entry.status() == proto::RuntimeStatus::Ready {
                if entry.runtime == "seatbelt" && !on_demand {
                    bail!("this controller does not advertise exec-on-demand Seatbelt; upgrade space-local-svc");
                }
                if !autostart && !entry.capabilities.iter().any(|c| c=="prepare_only") {
                    bail!("selected runtime does not advertise prepare-only create; upgrade space-local-svc");
                }
            }
            if on_demand && autostart {
                bail!("selected runtime creates an exec-ready workspace; omit --autostart");
            }
            let create=proto::CreateSandboxRequest {
                activation_mode: if on_demand { proto::ActivationMode::ExecOnDemand } else {proto::ActivationMode::Unspecified}.into(),
                autostart: Some(autostart),
                runtime: runtime.unwrap_or_default(),
                template,
                idempotency_key: key,
            };
            if let Some(value)=policy::read(network_policy,network_policy_file)? {
                api.create_sandbox_with_network_policy(proto::CreateSandboxWithNetworkPolicyRequest{create:Some(create),policy:Some((&value).into())}).await?
            }else{api.create_sandbox(create).await?}
        }
        Command::Start { id } => api.start_sandbox(mutation(id)).await?,
        Command::Stop { id } => api.stop_sandbox(mutation(id)).await?,
        Command::Delete { id } => api.delete_sandbox(mutation(id)).await?,
        Command::NetworkPolicy(_) | Command::Exec(_) | Command::Attach {..} | Command::Runtimes | Command::List | Command::Get { .. } | Command::Health { .. } => {
            unreachable!()
        }
    }
    .into_inner();
    let op = response.operation.context("controller omitted operation")?;
    wait(&client, op).await?;
    println!("{}", response.sandbox_id);
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_aligns_headers_and_mixed_runtime_rows() {
        let rows = [
            ("sbx_012345678901", "seatbelt", Some(12345)),
            ("sbx_987654321012", "libkrun", None),
        ]
        .map(|(id, runtime, pid)| proto::Sandbox {
            sandbox_id: id.into(),
            runtime: runtime.into(),
            state: "running".into(),
            host_path: None,
            host_runtime_pid: pid,
            ..Default::default()
        });
        let output = sandbox_table(rows.to_vec()).to_string();
        assert!(!output.contains('\t'));
        let mut lines = output.lines();
        let header = lines.next().unwrap();
        let runtime_column = header.find("RUNTIME").unwrap();
        let state_column = header.find("STATE").unwrap();
        let pid_column = header.find("HOST_PID").unwrap();
        for (name, expected) in [("seatbelt", "12345"), ("libkrun", "-")] {
            let row = lines.next().unwrap();
            assert_eq!(row.find(name), Some(runtime_column));
            assert_eq!(row.find("running"), Some(state_column));
            assert_eq!(row.get(pid_column..).map(str::trim_end), Some(expected));
            assert!(state_column >= runtime_column + name.len() + 2);
        }
    }
}
