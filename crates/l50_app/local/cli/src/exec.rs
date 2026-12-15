use anyhow::{Context, Result, bail};
use clap::Args;
use pplx_space_local_client::{LocalApiClient, proto};
use std::io::{Read, Write};
use std::process::ExitCode;

#[derive(Args)]
pub(super) struct ExecArgs {
    /// Sandbox ID from create or list.
    id: String,
    /// Forward stdin up to 128 KiB, then send EOF. No terminal is allocated.
    #[arg(long)]
    stdin: bool,
    /// Wall-clock limit in milliseconds.
    #[arg(long, default_value_t = 30_000, value_parser = clap::value_parser!(u64).range(1..=30_000))]
    timeout_ms: u64,
    /// Program and its arguments; passed literally without a host shell.
    #[arg(last = true, required = true, num_args = 1..)]
    argv: Vec<String>,
}

pub(super) async fn run(api: &mut LocalApiClient, args: ExecArgs) -> Result<ExitCode> {
    let mut stdin = Vec::new();
    if args.stdin {
        const LIMIT: u64 = 128 * 1024;
        std::io::stdin()
            .lock()
            .take(LIMIT + 1)
            .read_to_end(&mut stdin)?;
        if stdin.len() as u64 > LIMIT {
            bail!("stdin exceeds the local exec limit of 128 KiB");
        }
    }
    let sandbox = api
        .get_sandbox(proto::GetSandboxRequest {
            sandbox_id: args.id.clone(),
            include_processes: false,
        })
        .await?
        .into_inner();
    if !api
        .list_runtimes(proto::ListRuntimesRequest {})
        .await?
        .into_inner()
        .runtimes
        .iter()
        .any(|r| r.runtime == sandbox.runtime && r.capabilities.iter().any(|c| c == "connect_exec"))
    {
        bail!("controller does not support reattachable exec; upgrade space-local-svc");
    }
    let process_id = uuid::Uuid::now_v7().to_string();
    eprintln!("process id: {process_id}");
    let stream = api
        .exec(proto::ExecRequest {
            sandbox_id: args.id,
            process_id: Some(process_id),
            argv: args.argv,
            stdin,
            timeout_ms: Some(args.timeout_ms),
            ..Default::default()
        })
        .await?
        .into_inner();
    consume(stream, 0).await
}

pub(super) async fn consume(
    mut stream: tonic::Streaming<proto::ExecEvent>,
    mut cursor: u64,
) -> Result<ExitCode> {
    while let Some(event) = stream
        .message()
        .await
        .with_context(|| format!("exec stream interrupted; reattach with --cursor {cursor}"))?
    {
        let next = event.next_output_cursor;
        use proto::exec_event::Event;
        match event.event.context("received an empty exec event")? {
            Event::Stdout(bytes) => {
                let mut out = std::io::stdout().lock();
                out.write_all(&bytes)?;
                out.flush()?;
            }
            Event::Stderr(bytes) => {
                let mut err = std::io::stderr().lock();
                err.write_all(&bytes)?;
                err.flush()?;
            }
            Event::Exit(exit) => {
                use proto::exec_exit::Outcome;
                if exit.output_truncated {
                    eprintln!("space-local: sandbox output was truncated");
                }
                let code = match exit.outcome.context("missing exec exit outcome")? {
                    Outcome::ExitCode(code) => {
                        u8::try_from(code).context("invalid sandbox exit code")?
                    }
                    Outcome::Signal(signal) => u8::try_from(signal)
                        .ok()
                        .filter(|s| *s != 0)
                        .and_then(|s| 128u8.checked_add(s))
                        .with_context(|| format!("unexpected sandbox exit signal: {signal}"))?,
                    Outcome::TimedOut(_) => {
                        eprintln!("space-local: command timed out");
                        124
                    }
                };
                return Ok(ExitCode::from(code));
            }
        }
        if let Some(next) = next {
            cursor = next;
        }
    }
    bail!("exec stream closed without an exit status; reattach with --cursor {cursor}")
}
