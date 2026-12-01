//! Route process-directed stop signals away from non-repeatable blocking work.
use tokio_util::sync::CancellationToken;

pub use pplx_space_host_command::process_signals::InstallError;

/// Node-manager's [`pplx_space_host_command::process_signals::ProcessShutdownSignals`],
/// receiving on the `space-stop-signals` thread.
pub struct ProcessShutdownSignals(pplx_space_host_command::process_signals::ProcessShutdownSignals);

impl ProcessShutdownSignals {
    pub fn install() -> Result<Self, InstallError> {
        pplx_space_host_command::process_signals::ProcessShutdownSignals::install(
            "space-stop-signals",
        )
        .map(Self)
    }

    pub fn shutdown_token(&self) -> CancellationToken {
        self.0.shutdown_token()
    }
}
