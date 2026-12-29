//! A probe of the control device: does the ublk driver answer, and which
//! features does it have. Original code, not from upstream.

use std::fs::File;
use std::path::Path;
use std::time::Duration;

use crate::ctrl::{
    CTRL_PATH, CtrlError, CtrlLimits, CtrlOpenError, CtrlPort, RingCtrlPort, UVMUblkCtrlBuilder,
    UringCmdRing, open_ctrl_file,
};

/// Why a probe gave no feature bits.
#[derive(Debug, thiserror::Error)]
pub enum ProbeError {
    /// The control device did not open.
    #[error(transparent)]
    Open(#[from] CtrlOpenError),
    /// `GET_FEATURES` was not sent, its completion did not come back, or the
    /// kernel refused it.
    #[error(transparent)]
    Ctrl(#[from] CtrlError),
    /// No completion came within the limit.
    #[error("no answer from the control device within {limit:?}")]
    TimedOut { limit: Duration },
}

/// Opens `/dev/ublk-control`, sends one `GET_FEATURES` through `ring` and
/// returns the feature bits. Loads no kernel module and does not retry.
///
/// The call makes no capability check: the driver answers `GET_FEATURES`
/// before any capability check of its own (`ublk_ctrl_uring_cmd` in the
/// kernel's `drivers/block/ublk_drv.c`; read, not run). A success does not
/// show that the caller can add a device.
///
/// `limit` bounds the wait for the completion, not a ring that blocks in the
/// send. On a timeout the call is dropped and the buffer of the reply stays
/// with the command until its completion. `ring` is dropped with the call; if
/// it then drops the command without a result, the buffer and the open control
/// file are never freed.
///
/// Needs a tokio runtime with time enabled.
pub async fn probe_control_device<R: UringCmdRing>(
    ring: R,
    limit: Duration,
) -> Result<u64, ProbeError> {
    probe_ring_at(Path::new(CTRL_PATH), ring, limit).await
}

/// [`probe_control_device`] through the control device at `path`.
pub(crate) async fn probe_ring_at<R: UringCmdRing>(
    path: &Path,
    ring: R,
    limit: Duration,
) -> Result<u64, ProbeError> {
    probe_at(path, |file| RingCtrlPort::new(file, ring), limit).await
}

/// Opens the control device at `path` and probes through the port that `port`
/// makes of the open file.
async fn probe_at<P: CtrlPort>(
    path: &Path,
    port: impl FnOnce(File) -> P,
    limit: Duration,
) -> Result<u64, ProbeError> {
    let file = open_ctrl_file(path)?;
    probe_with_port(port(file), limit).await
}

async fn probe_with_port<P: CtrlPort>(port: P, limit: Duration) -> Result<u64, ProbeError> {
    // `GET_FEATURES` changes nothing: the limit of the handle is not used.
    let limits = CtrlLimits::new(limit);
    let ctrl = UVMUblkCtrlBuilder::new().with_port(port, limits);
    match tokio::time::timeout(limit, ctrl.get_features()).await {
        Ok(features) => Ok(features?),
        Err(_elapsed) => Err(ProbeError::TimedOut { limit }),
    }
}
