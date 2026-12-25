// Ported from AgentENV storage/ublk/src/lib.rs (lines 58 to 93) at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Wait for the block node of a ublk device.

use std::path::{Path, PathBuf};
use std::time::Duration;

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

// Total around 30 seconds timeout
const INTERVAL_MS: [u64; 4] = [10, 100, 500, 1000];
const RETRY_TIMES: [i32; 4] = [5, 10, 10, 24];

/// Wait for ublk with id `dev_id` to become readable by the current process.
///
/// The block node can appear before udev applies its group and mode rules. A
/// mere existence check therefore races non-root consumers such as
/// Firecracker's snapshot memory backend.
pub fn wait_for_ublk_dev(dev_id: u32) -> Result<(), WaitForDevError> {
    let p = format!("/dev/ublkb{}", dev_id);
    let p = Path::new(&p);
    wait_for_path(p, INTERVAL_MS, RETRY_TIMES)
}

fn wait_for_path<const N: usize>(
    p: &Path,
    interval_ms: [u64; N],
    retry_times: [i32; N],
) -> Result<(), WaitForDevError> {
    let mut warned_permission = false;
    for (interval, retry) in interval_ms.into_iter().zip(retry_times) {
        for _ in 0..retry {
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
            std::thread::sleep(Duration::from_millis(interval));
        }
    }
    Err(WaitForDevError::NotAccessible {
        path: p.to_path_buf(),
    })
}

#[cfg(test)]
mod added_tests;
