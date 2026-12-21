#![forbid(unsafe_code)]

pub mod artifact;
mod btrfs_push;
mod btrfs_receive;
use pplx_space_cpu_admission::admission as codec_admission;
pub mod credentials;
pub mod crypto;
pub(crate) mod db;
pub mod executor;
mod materialization;
pub mod metrics;
pub mod run;
pub mod service;
pub mod staging;

pub use executor::{SnapshotUploadMode, StreamingPushBudget};

pub use run::{
    DEFAULT_CODEC_CONCURRENCY, DEFAULT_CODEC_PRIORITY_RESERVE, DEFAULT_FOREGROUND_PUSH_CONCURRENCY,
    DEFAULT_PULL_CONCURRENCY, DEFAULT_PUSH_CONCURRENCY, DEFAULT_SERVER_DRAIN_TIMEOUT_SECS,
    DEFAULT_SERVICE_MUTEX_TIMEOUT_SECS, DEFAULT_TRANSFER_DRAIN_TIMEOUT_SECS,
    DEFAULT_TRANSFER_MAX_ATTEMPTS, DEFAULT_TRANSFER_TIMEOUT_SECS, ParsePullPriorityBandError,
    PullPriorityBand, PushPriorityBand, RunVolmgrError, SERVICE_NAME,
    ValidatePullPriorityBandsError, ValidatePushPriorityBandsError, VolmgrRunConfig,
    default_push_priority_bands, run,
};

pub use pplx_space_object_store::ObjectCredentials;
pub use pplx_space_volmgr_client::VOLMGR_SOCKET;
pub use pplx_space_volmgr_client::proto;
