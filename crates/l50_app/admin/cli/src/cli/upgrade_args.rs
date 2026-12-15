use std::path::PathBuf;

use pplx_space_durations::SimpleDuration;
use pplx_space_execution_spec::EnvironmentReference;

#[derive(clap::Args)]
pub(crate) struct RuntimeUpgradeRetireWarmPoolsArgs {
    /// Active target environment whose twin warm-pool configs remain enabled.
    #[arg(long = "to", value_name = "ENVIRONMENT")]
    pub(crate) to: EnvironmentReference,
    /// Retired source environment(s) (repeatable). Defaults to the source
    /// environments recorded in the local rollback state file.
    #[arg(long = "from", value_name = "ENVIRONMENT")]
    pub(crate) from: Vec<EnvironmentReference>,
    /// Retire enabled source manual warm-pool configs even when no ready
    /// replacement twin exists on the target environment.
    #[arg(long)]
    pub(crate) allow_twinless_disable: bool,
    /// Return immediately after retiring source warm-pool configs instead of
    /// polling until unclaimed retired warm slots reach 0.
    #[arg(long)]
    pub(crate) skip_drain_gate: bool,
    /// Poll interval while waiting for unclaimed retired warm slots to drain.
    #[arg(long, default_value = "5s")]
    pub(crate) poll_interval: SimpleDuration,
    /// End-to-end timeout for the warm-pool drain gate.
    #[arg(long, default_value = "5m")]
    pub(crate) timeout: SimpleDuration,
    /// Override the local `0600` rollback state file path.
    #[arg(long, value_name = "FILE")]
    pub(crate) state_file: Option<PathBuf>,
    /// Preview retiring warm-pool configs without mutating the cluster or
    /// writing the rollback state file.
    #[arg(long)]
    pub(crate) dry_run: bool,
    /// Emit structured JSON instead of a formatted report.
    #[arg(long)]
    pub(crate) json: bool,
}
