use std::{
    io,
    path::{Path, PathBuf},
    process::Command,
};

use pplx_space_local_client::{LocalClient, UnixSocketPath, proto};

use super::Cli;

pub(super) async fn command(
    cli: &Cli,
    socket: PathBuf,
) -> Result<Command, Box<dyn std::error::Error>> {
    let client = LocalClient::connect(&UnixSocketPath::parse(socket)?).await?;
    let endpoint = client
        .api()
        .resolve_ssh_endpoint(proto::ResolveSshEndpointRequest {
            sandbox_id: cli.id.clone(),
        })
        .await?
        .into_inner()
        .unix_socket;
    ssh_command(cli, Path::new(&endpoint)).map_err(Into::into)
}

fn ssh_command(cli: &Cli, endpoint: &Path) -> io::Result<Command> {
    if !endpoint.is_absolute() || endpoint.extension().and_then(|s| s.to_str()) != Some("ssh") {
        return Err(io::Error::other(
            "controller did not return an absolute SSH endpoint",
        ));
    }
    let mut ssh = Command::new("/usr/bin/ssh");
    ssh.current_dir(endpoint.with_extension("auth"))
        .env("SPACE_SSH_ENDPOINT", endpoint)
        .env("SHELL", "/bin/sh")
        .args([
            "-F",
            "/dev/null",
            "-o",
            "ProxyCommand=/usr/bin/nc -U \"$SPACE_SSH_ENDPOINT\"",
            "-o",
            "UserKnownHostsFile=known_hosts",
            "-o",
            "GlobalKnownHostsFile=/dev/null",
            "-o",
            "StrictHostKeyChecking=yes",
            "-o",
            "UpdateHostKeys=no",
            "-o",
            "BatchMode=yes",
            "-o",
            "IdentitiesOnly=yes",
            "-o",
            "IdentityAgent=none",
            "-o",
            "ConnectTimeout=5",
            "-o",
            "ServerAliveInterval=15",
            "-i",
        ]);
    if let Some(identity) = &cli.identity_file {
        ssh.arg(std::path::absolute(identity)?);
    } else {
        ssh.arg("identity");
    }
    ssh.args(["-l", cli.user.as_deref().unwrap_or("user"), "space-local"])
        .args(&cli.command);
    Ok(ssh)
}
