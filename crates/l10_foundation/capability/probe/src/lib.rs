//! What an installed program can do, learned by running it with
//! [`PRINT_CAPABILITIES_FLAG`], and the identity of the file it resolves to,
//! so a caller can tell when it changed.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, SystemTime};

use tokio::io::AsyncReadExt;

/// Run alone, this argument makes a program that supports it print the
/// capabilities of its build as one line, `{"capabilities":[...]}`, and exit.
pub const PRINT_CAPABILITIES_FLAG: &str = "--print-capabilities";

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
pub fn parse_capabilities_line(stdout: &[u8]) -> Option<BTreeSet<String>> {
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
pub async fn probe_capabilities(program: &Path) -> Option<BTreeSet<String>> {
    let mut child = tokio::process::Command::new(program)
        .arg(PRINT_CAPABILITIES_FLAG)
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

/// The installed binary as of a check: a change means a new build to probe.
/// The file's device and inode tell apart a build renamed over the path with
/// the same length and modification time, and its change time an in-place
/// rewrite that restored them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BinaryIdentity {
    path: PathBuf,
    device: u64,
    inode: u64,
    len: u64,
    modified: Option<SystemTime>,
    changed: (i64, i64),
}

impl BinaryIdentity {
    /// The file `program` resolved to, following every symlink.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// The identity of the file `program` resolves to, or `None` when it is
/// missing.
pub async fn binary_identity(program: &Path) -> Option<BinaryIdentity> {
    use std::os::unix::fs::MetadataExt;
    let path = tokio::fs::canonicalize(program).await.ok()?;
    let metadata = tokio::fs::metadata(&path).await.ok()?;
    Some(BinaryIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
        len: metadata.len(),
        modified: metadata.modified().ok(),
        changed: (metadata.ctime(), metadata.ctime_nsec()),
        path,
    })
}

#[cfg(test)]
mod tests;
