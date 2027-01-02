//! Rollback planning, pool helpers, and reporting modules for `space-admin-cli runtime upgrade rollback`.

pub(super) const ROLLBACK_CHECK: &str = "runtime upgrade rollback --dry-run";
pub(super) const WARM_POOL_CHECK: &str = "warm-pool list";

#[allow(dead_code)] // Consumed by the `runtime upgrade rollback` command handler.
pub(super) mod ops;
#[allow(dead_code)] // Consumed by the `runtime upgrade rollback` command handler.
pub(super) mod plan;
#[allow(dead_code)] // Consumed by the `runtime upgrade rollback` command handler.
pub(super) mod pools;
#[allow(dead_code)] // Consumed by the `runtime upgrade rollback` command handler.
pub(super) mod report;

#[cfg(test)]
mod plan_tests;
#[cfg(test)]
mod pools_tests;
