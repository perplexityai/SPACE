use std::{num::NonZeroUsize, path::PathBuf};

use pplx_space_durations::SimpleDuration;
use pplx_space_execution_spec::EnvironmentReference;

#[derive(clap::Args)]
pub(crate) struct RuntimeUpgradeCampaignArgs {
    /// Target environment template twins are built onto (must be the cluster
    /// default unless `--dry-run` is set).
    #[arg(long = "to", value_name = "ENVIRONMENT")]
    pub(crate) to: EnvironmentReference,
    /// Explicit source environment(s) to migrate off (repeatable). Defaults to
    /// every non-blocked non-target environment with at least one template
    /// release, ordered active/baseline default first and `allowed` before
    /// `deprecated`.
    #[arg(long = "from", value_name = "ENVIRONMENT")]
    pub(crate) from: Vec<EnvironmentReference>,
    /// Subjects upgraded before waiting for canary verification (`1` or `0`).
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u64).range(0..=1))]
    pub(crate) canary_size: u64,
    /// Maximum template twin items in flight across the cluster.
    #[arg(long, value_name = "N", default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..=i64::MAX as u64))]
    pub(crate) wave_size: u64,
    /// Failed items at which the campaign pauses itself.
    #[arg(long, value_name = "N", default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..=i64::MAX as u64))]
    pub(crate) failure_budget: u64,
    /// Resume a paused campaign once with `retry_failed = true` if it paused at
    /// its failure budget.
    #[arg(long)]
    pub(crate) retry_failed: bool,
    /// Stop and report once the canary item finishes (`done >= 1`,
    /// `in_flight == 0`) instead of automatically resuming rolling waves.
    #[arg(long)]
    pub(crate) pause_at_canary: bool,
    /// Poll interval while watching campaign progress (e.g. `15s`, `0.5s`).
    #[arg(long, default_value = "15s")]
    pub(crate) poll_interval: SimpleDuration,
    /// End-to-end deadline for network calls and polling across all source
    /// campaigns (e.g. `60m`, `2h`). Synchronous local state-file writes are
    /// not interrupted and can hold the command and lock past the deadline.
    #[arg(long, default_value = "60m")]
    pub(crate) timeout: SimpleDuration,
    /// Consecutive zero-item scan polls allowed before failing closed on a
    /// silent controller hold.
    #[arg(long, value_name = "N", default_value = "8")]
    pub(crate) max_zero_scan_polls: NonZeroUsize,
    /// Audit reason recorded on started/resumed campaigns.
    #[arg(
        long,
        default_value = "Upgrade template releases onto target runtime environment"
    )]
    pub(crate) reason: String,
    /// Override the local `0600` rollback state file path.
    #[arg(long, value_name = "FILE")]
    pub(crate) state_file: Option<PathBuf>,
    /// Preview discovered sources and attached campaigns without mutating the
    /// cluster or writing the rollback state file.
    #[arg(long)]
    pub(crate) dry_run: bool,
    /// Emit structured JSON instead of a formatted report.
    #[arg(long)]
    pub(crate) json: bool,
}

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
