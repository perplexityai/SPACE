//! What the node's installed net-gateway binary can do, learned by running it
//! with `--print-capabilities`.

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use tokio::io::AsyncReadExt;

/// How long the probe may take, from spawn to exit.
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
/// The most stdout the probe may print; more means it is not the probe.
const PROBE_OUTPUT_LIMIT: u64 = 4096;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CapabilitiesLine {
    capabilities: Vec<String>,
}

/// The capability set in one line of `{"capabilities":[...]}`, with an
/// optional trailing newline. Anything else is not the contract.
pub(crate) fn parse_capabilities_line(stdout: &[u8]) -> Option<BTreeSet<String>> {
    let line = stdout.strip_suffix(b"\n").unwrap_or(stdout);
    if line.is_empty() || line.contains(&b'\n') {
        return None;
    }
    let parsed: CapabilitiesLine = serde_json::from_slice(line).ok()?;
    Some(parsed.capabilities.into_iter().collect())
}

/// Run `program --print-capabilities` with no inherited environment or
/// input, within [`PROBE_TIMEOUT`] and [`PROBE_OUTPUT_LIMIT`]. A missing
/// binary, a non-zero exit, a timeout, oversized or malformed output all
/// mean no capabilities. The child is killed when the probe gives up.
pub(crate) async fn probe_capabilities(program: &Path) -> Option<BTreeSet<String>> {
    let mut child = tokio::process::Command::new(program)
        .arg(pplx_space_net_gateway_client::PRINT_CAPABILITIES_FLAG)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .ok()?;
    let mut stdout = child.stdout.take()?;
    let run = async {
        let mut output = Vec::new();
        (&mut stdout)
            .take(PROBE_OUTPUT_LIMIT + 1)
            .read_to_end(&mut output)
            .await
            .ok()?;
        let status = child.wait().await.ok()?;
        Some((status, output))
    };
    let (status, output) = tokio::time::timeout(PROBE_TIMEOUT, run).await.ok()??;
    if !status.success() || output.len() as u64 > PROBE_OUTPUT_LIMIT {
        return None;
    }
    parse_capabilities_line(&output)
}

#[cfg(test)]
mod tests;
