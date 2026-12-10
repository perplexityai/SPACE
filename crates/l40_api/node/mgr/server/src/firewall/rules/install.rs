//! Atomic installation of the owned table in one pinned network namespace.
//! No outcome is verification: read the table back after every one.

use std::fs::File;
use std::process::Output;
use std::time::Duration;

use serde_json::{Value, json};

use super::{FAMILY, Nft, TABLE, TableConstruction, nft};

/// What nft reported for one submission, which is not what Linux holds.
#[derive(Debug)]
#[must_use = "read the table back to verify"]
pub enum InstallOutcome {
    /// nft reported that the whole transaction committed.
    Committed,
    /// nft reported failure. The state is unknown until verified: nft can
    /// exit 1 after the kernel committed, as on an ACK receive overflow.
    Rejected { stderr: String },
    /// The transaction may or may not have committed, as after a timeout.
    Unknown { error: std::io::Error },
}

/// Replaces `ip space_firewall_rules` in the namespace `netns` pins with
/// `construction`, in one transaction. Never retries.
pub fn install(construction: &TableConstruction, netns: &File) -> InstallOutcome {
    install_with(construction, netns, &nft)
}

/// [`install`] through a substitute for nft.
pub(crate) fn install_with(
    construction: &TableConstruction,
    netns: &File,
    nft: &Nft<'_>,
) -> InstallOutcome {
    submit(
        replacing(construction),
        netns,
        nft,
        crate::host_command::MUTATION_BUDGET,
    )
}

/// Builds `ip space_firewall_rules` from `construction` in the namespace
/// `netns` pins only if it holds no such table; otherwise the kernel refuses
/// the whole transaction and nothing changes. Never retries. Without the
/// replace's delete, the batch frees no table, so it doesn't wait for one to
/// be released.
pub(crate) fn create_with(
    construction: &TableConstruction,
    netns: &File,
    nft: &Nft<'_>,
) -> InstallOutcome {
    submit(
        creating(construction),
        netns,
        nft,
        crate::host_command::MUTATION_BUDGET,
    )
}

fn replacing(construction: &TableConstruction) -> Vec<Value> {
    // The add makes the delete valid on first install. One batch, so the
    // kernel never commits the delete without the rebuild.
    let table = owned_table();
    prefixed(
        [json!({"add": table}), json!({"delete": table})],
        construction,
    )
}

fn creating(construction: &TableConstruction) -> Vec<Value> {
    prefixed([json!({"create": owned_table()})], construction)
}

fn owned_table() -> Value {
    json!({"table": {"family": FAMILY, "name": TABLE}})
}

fn prefixed<const N: usize>(prefix: [Value; N], construction: &TableConstruction) -> Vec<Value> {
    prefix
        .into_iter()
        .chain(construction.commands().iter().cloned())
        .collect()
}

fn submit(commands: Vec<Value>, netns: &File, nft: &Nft<'_>, budget: Duration) -> InstallOutcome {
    let transaction = json!({"nftables": commands}).to_string();
    outcome(nft(
        netns,
        &["-j", "-f", "-"],
        transaction.as_bytes(),
        budget,
    ))
}

fn outcome(result: std::io::Result<Output>) -> InstallOutcome {
    match result {
        Ok(output) if output.status.success() => InstallOutcome::Committed,
        // nft exits 1 when it reports a failure; any other exit, such as a
        // signal, is no report at all.
        Ok(output) if output.status.code() == Some(1) => InstallOutcome::Rejected {
            stderr: stderr(&output),
        },
        Ok(output) => InstallOutcome::Unknown {
            error: std::io::Error::other(format!(
                "nft ended with {}: {}",
                output.status,
                stderr(&output)
            )),
        },
        // The error does not say whether nft received the batch.
        Err(error) => InstallOutcome::Unknown { error },
    }
}

/// nft's trimmed stderr, cut to a size an error message can carry.
fn stderr(output: &Output) -> String {
    const LIMIT: usize = 4096;
    let mut text = String::from_utf8_lossy(&output.stderr).trim().to_string();
    if text.len() > LIMIT {
        let mut end = LIMIT;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
        text.push('…');
    }
    text
}

#[cfg(test)]
mod tests;
