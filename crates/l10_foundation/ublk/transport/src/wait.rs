// Ported from AgentENV storage/ublk/src/lib.rs L58-93 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Wait for the block node of a ublk device.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// Why the wait for a ublk block node ended without the node.
#[derive(Debug, thiserror::Error)]
pub enum WaitForDevError {
    /// The open failed with an error that a later try does not change.
    #[error("open {}", path.display())]
    Open {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    /// The node was missing or not readable at every try.
    #[error("ublk device did not become accessible at {}", path.display())]
    NotAccessible { path: PathBuf },
}

// The pauses between two tries, and how often each is taken. The last one is
// taken until the limit of the caller.
const INTERVAL_MS: [u64; 4] = [10, 100, 500, 1000];
const RETRY_TIMES: [i32; 4] = [5, 10, 10, 24];

/// Wait for ublk with id `dev_id` to become readable by the current process,
/// for at most `limit`, which has no default. The call blocks its thread.
///
/// The block node can appear before udev applies its group and mode rules. A
/// mere existence check therefore races non-root consumers such as
/// Firecracker's snapshot memory backend.
pub fn wait_for_ublk_dev(dev_id: u32, limit: Duration) -> Result<(), WaitForDevError> {
    wait_for_path(&block_node(dev_id), INTERVAL_MS, RETRY_TIMES, limit)
}

/// The path of the block node of the device `dev_id`.
fn block_node(dev_id: u32) -> PathBuf {
    PathBuf::from(format!("/dev/ublkb{dev_id}"))
}

fn wait_for_path<const N: usize>(
    p: &Path,
    interval_ms: [u64; N],
    retry_times: [i32; N],
    limit: Duration,
) -> Result<(), WaitForDevError> {
    wait_for_path_seen(p, interval_ms, retry_times, limit, || {})
}

/// As `wait_for_path`, and calls `failed_try` after each open that is to be
/// tried again, so that a test can change the file after a try.
fn wait_for_path_seen<const N: usize>(
    p: &Path,
    interval_ms: [u64; N],
    retry_times: [i32; N],
    limit: Duration,
    mut failed_try: impl FnMut(),
) -> Result<(), WaitForDevError> {
    let mut warned_permission = false;
    let last = interval_ms.last().copied().unwrap_or_default();
    let mut pauses = interval_ms
        .into_iter()
        .zip(retry_times)
        .flat_map(|(ms, times)| std::iter::repeat_n(ms, usize::try_from(times).unwrap_or(0)));
    let start = Instant::now();
    loop {
        match std::fs::File::open(p) {
            Ok(_) => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
                if !warned_permission {
                    tracing::warn!(
                        path = %p.display(),
                        "ublk device is not readable yet; udev rules may still be applying"
                    );
                    warned_permission = true;
                }
            }
            Err(error) => {
                return Err(WaitForDevError::Open {
                    path: p.to_path_buf(),
                    source: error,
                });
            }
        }
        failed_try();
        let left = limit.saturating_sub(start.elapsed());
        if left.is_zero() {
            break;
        }
        std::thread::sleep(left.min(Duration::from_millis(pauses.next().unwrap_or(last))));
    }
    Err(WaitForDevError::NotAccessible {
        path: p.to_path_buf(),
    })
}

#[cfg(test)]
mod added_tests;
